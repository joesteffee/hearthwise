//! Server-rendered web UI for Hearthwise.
//!
//! Pages: `/` (dashboard), `/energy`, `/automations`, plus a `/login` gate.
//! All HTML is built here with `format!` (no template crate); CSS/JS live in
//! `static/` and are embedded with `include_str!` — no CDN, no build step.
//!
//! Auth model (same credentials as the /v1 API, never a weaker path):
//! - The API keeps accepting `Authorization: Bearer <token>` exactly as before.
//! - Browsers cannot set headers, so `POST /login` (form field `token`) validates
//!   the token against the same local/agent token lists and sets an HttpOnly,
//!   SameSite=Strict cookie (`hw_token`, base64url-encoded, 12 h max-age).
//! - The API middleware and these pages accept the cookie OR the bearer header.
//!   `/mcp` stays header-only on purpose: it is agents-only and must not be
//!   unlockable through a browser navigation.
//! - Unauthenticated page navigations get a 302 to /login; the /v1 API keeps
//!   answering 401 JSON (it is an API, not a browser surface).

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::State,
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Router,
};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;

use crate::api::{constant_time_eq, AppState};
use crate::automations::{Action, Trigger};
use crate::config::Config;
use crate::entities::{Entity, EntityState};

const APP_CSS: &str = include_str!("../static/app.css");
const APP_JS: &str = include_str!("../static/app.js");

/// Cookie name for the browser session.
const COOKIE_NAME: &str = "hw_token";
/// 12 hours — "short-lived" for a house LAN session; re-login is one paste.
const COOKIE_MAX_AGE: i32 = 12 * 3600;

// ---------- router ----------

pub fn router(state: Arc<AppState>) -> Router<Arc<AppState>> {
    // Pages: every route behind the cookie-or-bearer gate.
    let pages: Router<Arc<AppState>> = Router::new()
        .route("/", get(dashboard))
        .route("/energy", get(energy))
        .route("/automations", get(automations_page))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_web_auth));

    Router::new()
        .merge(pages)
        .route("/login", get(login_page).post(login_submit))
        .route("/logout", post(logout))
        .route("/static/app.css", get(app_css))
        .route("/static/app.js", get(app_js))
        .route("/favicon.ico", get(favicon))
    // State is applied by api::router's with_state(); this router stays
    // Router<Arc<AppState>> so it can merge into the API app.
}

// ---------- auth helpers ----------

/// Bearer token from the `Authorization` header, if present.
fn bearer_token(headers: &HeaderMap) -> Option<String> {
    let auth = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = auth
        .strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))?;
    Some(token.trim().to_string())
}

/// Decode the `hw_token` cookie, if present. The value is base64url of the
/// raw token; anything undecodable is simply "no cookie".
pub fn cookie_token(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for pair in raw.split(';') {
        let pair = pair.trim();
        if let Some((k, v)) = pair.split_once('=') {
            if k.trim() == COOKIE_NAME {
                let v = v.trim();
                if v.is_empty() {
                    return None;
                }
                return URL_SAFE_NO_PAD
                    .decode(v)
                    .ok()
                    .and_then(|bytes| String::from_utf8(bytes).ok());
            }
        }
    }
    None
}

/// The credential a browser navigation may present: bearer header first,
/// then the session cookie.
pub fn session_token(headers: &HeaderMap) -> Option<String> {
    bearer_token(headers).or_else(|| cookie_token(headers))
}

/// True when `token` matches a configured local OR agent token (constant-time).
pub fn token_allowed(cfg: &Config, token: &str) -> bool {
    cfg.local_tokens()
        .iter()
        .any(|t| constant_time_eq(t, token))
        || cfg.agent_tokens()
            .iter()
            .any(|t| constant_time_eq(t, token))
}

/// Page gate: 302 to /login unless a valid cookie or bearer token is present.
async fn require_web_auth(
    State(state): State<Arc<AppState>>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let headers = req.headers().clone();
    let ok = session_token(&headers)
        .map(|t| token_allowed(&state.config, &t))
        .unwrap_or(false);
    if ok {
        next.run(req).await
    } else {
        redirect_to("/login")
    }
}

fn redirect_to(location: &str) -> Response {
    (
        StatusCode::FOUND,
        [(header::LOCATION, location.to_string())],
    )
        .into_response()
}

// ---------- login / logout ----------

async fn login_page(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let signed_in = session_token(&headers)
        .map(|t| token_allowed(&state.config, &t))
        .unwrap_or(false);
    if signed_in {
        return redirect_to("/");
    }
    Html(login_html(None)).into_response()
}

async fn login_submit(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let text = String::from_utf8_lossy(&body);
    match parse_form_field(&text, "token") {
        Some(token) if !token.is_empty() && token_allowed(&state.config, &token) => {
            let encoded = URL_SAFE_NO_PAD.encode(token.as_bytes());
            let cookie = format!(
                "{COOKIE_NAME}={encoded}; Path=/; HttpOnly; SameSite=Strict; Max-Age={COOKIE_MAX_AGE}"
            );
            (
                StatusCode::FOUND,
                [(header::SET_COOKIE, cookie), (header::LOCATION, "/".to_string())],
            )
                .into_response()
        }
        // Same generic page either way: no hint whether the token existed.
        _ => (
            StatusCode::UNAUTHORIZED,
            Html(login_html(Some("That token was not accepted."))),
        )
            .into_response(),
    }
}

async fn logout() -> Response {
    let cookie = format!("{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0");
    (
        StatusCode::FOUND,
        [(header::SET_COOKIE, cookie), (header::LOCATION, "/login".to_string())],
    )
        .into_response()
}

/// Minimal `application/x-www-form-urlencoded` field lookup (single-level
/// percent-decoding plus `+` as space). Avoids pulling in a form extractor
/// feature for one field.
fn parse_form_field(body: &str, key: &str) -> Option<String> {
    body.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        if urldecode(k.trim()) == key {
            Some(urldecode(v.trim()))
        } else {
            None
        }
    })
}

fn urldecode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
                match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(b) => {
                        out.push(b);
                        i += 3;
                    }
                    None => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---------- static assets ----------

async fn app_css() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], APP_CSS)
}

async fn app_js() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/javascript; charset=utf-8")], APP_JS)
}

async fn favicon() -> StatusCode {
    StatusCode::NO_CONTENT
}

// ---------- pages ----------

async fn dashboard(State(state): State<Arc<AppState>>) -> Html<String> {
    Html(layout("dashboard", "Dashboard", &dashboard_body(&state)))
}

async fn energy(State(state): State<Arc<AppState>>) -> Html<String> {
    let _ = &state; // energy data is filled client-side from /v1/history + /v1/metrics
    Html(layout("energy", "Energy", &energy_body()))
}

async fn automations_page(State(state): State<Arc<AppState>>) -> Html<String> {
    Html(layout(
        "automations",
        "Automations",
        &automations_body(&state),
    ))
}

// ---------- shared layout ----------

fn layout(active: &str, title: &str, body: &str) -> String {
    let nav = |name: &str, href: &str, label: &str| {
        let cls = if active == name { r#" class="active""# } else { "" };
        format!(r#"<a href="{href}"{cls}>{label}</a>"#)
    };
    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} · Hearthwise</title>
<link rel="stylesheet" href="/static/app.css">
</head>
<body data-page="{active}">
<header class="topbar">
  <a class="brand" href="/">Hearthwise</a>
  <nav>
    {nav_dashboard}
    {nav_energy}
    {nav_automations}
  </nav>
  <div class="topbar-right">
    <span id="conn" class="conn offline" title="connection to the Hearthwise API">
      <span class="conn-dot"></span><span id="conn-label">connecting…</span>
    </span>
    <form method="post" action="/logout">
      <button class="link-btn" type="submit">Log out</button>
    </form>
  </div>
</header>
<main>
{body}
</main>
<script src="/static/app.js"></script>
</body>
</html>
"#,
        nav_dashboard = nav("dashboard", "/", "Dashboard"),
        nav_energy = nav("energy", "/energy", "Energy"),
        nav_automations = nav("automations", "/automations", "Automations"),
        body = body,
    )
}

fn login_html(error: Option<&str>) -> String {
    let error_html = match error {
        Some(msg) => format!(r#"<p class="login-error">{}</p>"#, esc(msg)),
        None => String::new(),
    };
    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in · Hearthwise</title>
<link rel="stylesheet" href="/static/app.css">
</head>
<body class="login-body" data-page="login">
<main class="login-card">
  <h1>Hearthwise</h1>
  <p class="muted">Enter your local API token to sign in.</p>
  {error_html}
  <form method="post" action="/login">
    <label>Token
      <input type="password" name="token" autocomplete="current-password" autofocus required>
    </label>
    <button type="submit">Sign in</button>
  </form>
</main>
</body>
</html>
"#
    )
}

fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

// ---------- dashboard ----------

const DOMAIN_ORDER: [&str; 6] = [
    "light",
    "switch",
    "cover",
    "lock",
    "binary_sensor",
    "sensor",
];

fn domain_of(entity_id: &str) -> String {
    match entity_id.split_once('.') {
        Some((domain, _)) if !domain.is_empty() => domain.to_string(),
        _ => "other".to_string(),
    }
}

fn domain_label(domain: &str) -> &'static str {
    match domain {
        "light" => "Lights",
        "switch" => "Switches",
        "cover" => "Covers",
        "lock" => "Locks",
        "binary_sensor" => "Binary sensors",
        "sensor" => "Sensors",
        _ => "Other",
    }
}

fn is_control(entity: &Entity) -> bool {
    matches!(
        domain_of(&entity.id).as_str(),
        "light" | "switch" | "cover" | "lock"
    )
}

/// Human-readable state for a card. Mirrors `stateLabel` in static/app.js.
fn state_label(entity: &Entity) -> String {
    let domain = domain_of(&entity.id);
    let state = entity.state.to_string();
    match domain.as_str() {
        "lock" => match state.as_str() {
            "on" => "unlocked".to_string(),
            "off" => "locked".to_string(),
            _ => state,
        },
        "cover" => match state.as_str() {
            "on" => "open".to_string(),
            "off" => "closed".to_string(),
            _ => state,
        },
        _ => match entity.numeric_value() {
            Some(v) => {
                let num = if v.abs() >= 100.0 {
                    format!("{}", v.round() as i64)
                } else {
                    format!("{}", (v * 100.0).round() / 100.0)
                };
                match &entity.unit {
                    Some(unit) => format!("{num} {unit}"),
                    None => num,
                }
            }
            None => state,
        },
    }
}

/// Value to send when a control is clicked. Mirrors `toggleValue` in
/// static/app.js and the vocabulary `Entities::set` understands.
fn toggle_value(entity: &Entity) -> &'static str {
    let on = entity.state == EntityState::On;
    match domain_of(&entity.id).as_str() {
        "cover" => {
            if on {
                "closed"
            } else {
                "open"
            }
        }
        "lock" => {
            if on {
                "lock"
            } else {
                "unlock"
            }
        }
        _ => {
            if on {
                "off"
            } else {
                "on"
            }
        }
    }
}

fn card_html(entity: &Entity) -> String {
    let id = esc(&entity.id);
    let name = esc(&entity.display_name);
    let label = esc(&state_label(entity));
    let on_cls = if entity.state == EntityState::On {
        " is-on"
    } else {
        ""
    };
    if is_control(entity) {
        format!(
            r#"<button class="card{on_cls}" data-entity-id="{id}" data-toggle-value="{toggle}"><span class="card-name">{name}</span><span class="card-state">{label}</span></button>"#,
            toggle = toggle_value(entity),
        )
    } else {
        format!(
            r#"<div class="card readonly{on_cls}" data-entity-id="{id}"><span class="card-name">{name}</span><span class="card-state">{label}</span></div>"#,
        )
    }
}

fn dashboard_body(state: &AppState) -> String {
    let entities: Vec<Entity> = state.entities.list();
    let mut by_domain: std::collections::BTreeMap<String, Vec<&Entity>> =
        std::collections::BTreeMap::new();
    for entity in &entities {
        by_domain
            .entry(domain_of(&entity.id))
            .or_default()
            .push(entity);
    }

    let mut domains: Vec<String> = DOMAIN_ORDER
        .iter()
        .filter(|&&d| by_domain.contains_key(d))
        .map(|d| d.to_string())
        .collect();
    domains.extend(
        by_domain
            .keys()
            .filter(|d| !DOMAIN_ORDER.contains(&d.as_str()))
            .cloned(),
    ); // BTreeMap keys arrive sorted

    if domains.is_empty() {
        return r#"<h1>Dashboard</h1>
<p class="empty">No entities registered yet. They appear as MQTT discovery or module entities arrive.</p>"#
            .to_string();
    }

    let mut html = String::from(
        "<h1>Dashboard</h1>\n<p class=\"muted\">Click a light, switch, cover or lock to toggle \
         it. States refresh every 5&nbsp;s.</p>\n<div id=\"entity-grid\">\n",
    );
    for domain in &domains {
        let mut group = by_domain.remove(domain).unwrap_or_default();
        group.sort_by(|a, b| {
            (a.display_name.as_str(), a.id.as_str()).cmp(&(b.display_name.as_str(), b.id.as_str()))
        });
        html.push_str(&format!(
            "<section class=\"domain-group\"><h2>{} <span class=\"muted\">({})</span></h2>\n<div class=\"cards\">\n",
            esc(domain_label(domain)),
            group.len()
        ));
        for entity in &group {
            html.push_str(&card_html(entity));
            html.push('\n');
        }
        html.push_str("</div></section>\n");
    }
    html.push_str("</div>");
    html
}

// ---------- energy ----------

fn energy_body() -> String {
    format!(
        r#"<h1>Energy</h1>
<div class="stats">
  <div class="stat"><span class="stat-value" id="total-power">–</span><span class="stat-label">W right now (whole house)</span></div>
  <div class="stat"><span class="stat-value" id="total-energy">–</span><span class="stat-label">kWh total (whole house)</span></div>
  <div class="stat"><span class="stat-value" id="entity-count">–</span><span class="stat-label">entities known</span></div>
</div>
<div class="panel controls">
  <label>Add a chart <select id="entity-select"><option value="">loading…</option></select></label>
  <label>Range
    <select id="range-select">
      <option value="1h">1 h</option>
      <option value="6h">6 h</option>
      <option value="24h">24 h</option>
      <option value="7d">7 d</option>
      <option value="30d" selected>30 d</option>
      <option value="90d">90 d</option>
      <option value="365d">1 y</option>
    </select>
  </label>
  <button id="add-chart" type="button">Add chart</button>
</div>
<div id="charts">
  <div class="chart-box" data-entity-id="sensor.garage_power_meter_50_value_66049" data-title="Whole-house power (W)">
    <h2>Whole-house power (W)</h2>
    <div class="chart-slot"><div class="chart-msg">loading…</div></div>
  </div>
  <div class="chart-box" data-entity-id="sensor.garage_power_meter_50_value_65537" data-title="Whole-house energy (kWh, cumulative)">
    <h2>Whole-house energy (kWh, cumulative)</h2>
    <div class="chart-slot"><div class="chart-msg">loading…</div></div>
  </div>
</div>
<p class="muted">Charts are drawn as inline SVG from <code>/v1/history</code>; long ranges use hourly rollups, so history remains visible after raw samples age out. No chart library is loaded.</p>"#
    )
}
// ---------- automations ----------

fn describe_trigger(trigger: &Trigger) -> String {
    match trigger {
        Trigger::StateChange { entity_id, to } => match to {
            Some(value) => format!("when {entity_id} changes to {value}"),
            None => format!("when {entity_id} changes"),
        },
        Trigger::Time { at } => format!("at {at}"),
        Trigger::Solar { event, offset_minutes } => {
            let offset_str = offset_minutes
                .map(|o| if o == 0 { String::new() } else { format!(" {o:+}m") })
                .unwrap_or_default();
            format!("at {event}{offset_str}")
        }
        Trigger::Command { name } => format!("on command “{name}”"),
    }
}

fn describe_action(action: &Action) -> String {
    match action {
        Action::Notify { channel, message } => match channel {
            Some(channel) => format!("notify {channel}: {message}"),
            None => format!("notify: {message}"),
        },
        Action::SetEntity { entity_id, value } => format!("set {entity_id} = {value}"),
        Action::Log { message } => format!("log: {message}"),
    }
}

fn automations_body(state: &AppState) -> String {
    let automations = state.automations.list();
    if automations.is_empty() {
        return "<h1>Automations</h1>\n<p class=\"empty\">No automations defined.</p>".to_string();
    }
    let mut html = String::from("<h1>Automations</h1>\n<ul class=\"automation-list\">\n");
    for automation in &automations {
        let name = esc(&automation.name);
        let (badge_cls, badge_text) = if automation.enabled {
            ("enabled", "enabled")
        } else {
            ("disabled", "disabled")
        };
        let trigger = esc(&describe_trigger(&automation.trigger));
        let actions: Vec<String> = automation
            .action
            .iter()
            .map(|a| esc(&describe_action(a)))
            .collect();
        let actions = if actions.is_empty() {
            "(no actions)".to_string()
        } else {
            actions.join(" · ")
        };
        html.push_str(&format!(
            r#"<li class="automation">
  <div class="auto-main">
    <strong>{name}</strong> <span class="badge {badge_cls}">{badge_text}</span>
    <div class="auto-detail"><span class="auto-trigger">{trigger}</span> → <span class="auto-actions">{actions}</span></div>
  </div>
  <button class="run-btn" data-name="{name}" type="button">Run now</button>
  <span class="run-result" data-for="{name}"></span>
</li>
"#,
        ));
    }
    html.push_str("</ul>");
    html
}
