//! axum HTTP API: /health (open), /v1/* (Bearer-authenticated), /alexa/*.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, Method, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use serde_json::{json, Value};

use crate::automations::{Automations, RunOutcome};
use crate::config::Config;
use crate::db::Db;
use crate::entities::{Entities, Entity};

/// Shared app state.
#[derive(Clone)]
pub struct AppState {
    pub entities: Arc<Entities>,
    pub config: Arc<Config>,
    pub db: Arc<Mutex<Db>>,
    pub automations: Arc<Automations>,
    pub started_at: Instant,
    /// Live homekit status provider (or "disabled" when not configured).
    /// A closure, not a snapshot: accessories register over the first minutes.
    pub homekit_status: std::sync::Arc<dyn Fn() -> String + Send + Sync>,
}

impl AppState {
    pub fn uptime_sec(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }
}

/// Constant-time string comparison via SHA-256 of both inputs.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    use sha2::{Digest, Sha256};
    let ha = Sha256::digest(a.as_bytes());
    let hb = Sha256::digest(b.as_bytes());
    let mut diff = 0u8;
    for i in 0..32 { diff |= ha[i] ^ hb[i]; }
    diff == 0
}

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
    let auth = headers.get("authorization")?.to_str().ok()?;
    let token = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer "))?;
    Some(token.trim().to_string())
}

/// Auth required on /v1/*: accept EITHER the local or the agent tokens.
///
/// Credential sources, in order: the `Authorization: Bearer` header (the
/// original and still primary path) or the `hw_token` session cookie set by
/// `POST /login` — browsers cannot set headers, so the cookie exists purely
/// so a logged-in browser can poll the API. The API still answers 401 JSON
/// (never a redirect); header auth behaves exactly as before.
async fn require_auth(State(state): State<Arc<AppState>>, req: Request<axum::body::Body>, next: Next) -> Response {
    let headers = req.headers().clone();
    let token = match crate::web::session_token(&headers) {
        Some(t) => t,
        None => return (StatusCode::UNAUTHORIZED, Json(json!({"error":"missing Authorization header"}))).into_response(),
    };
    let cfg = state.config.clone();
    let ok = cfg.local_tokens().iter().any(|t| constant_time_eq(t, &token))
        || cfg.agent_tokens().iter().any(|t| constant_time_eq(t, &token));
    if !ok {
        // Deliberately identical 401 either way (no hint which token kind matched).
        return (StatusCode::UNAUTHORIZED, Json(json!({"error":"unauthorized"}))).into_response();
    }
    next.run(req).await
}

/// Agents-only auth for /mcp. Header-only on purpose: the browser session
/// cookie must not unlock an agents-only surface, so no cookie fallback here.
async fn require_agents_auth(State(state): State<Arc<AppState>>, req: Request<axum::body::Body>, next: Next) -> Response {
    let headers = req.headers().clone();
    let token = match extract_bearer(&headers) {
        Some(t) => t,
        None => return (StatusCode::UNAUTHORIZED, Json(json!({"error":"missing Authorization header"}))).into_response(),
    };
    let cfg = state.config.clone();
    let ok = cfg.agent_tokens().iter().any(|t| constant_time_eq(t, &token));
    if !ok {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error":"unauthorized"}))).into_response();
    }
    next.run(req).await
}

// ---------- routes ----------

async fn health_handler(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "uptime_sec": state.uptime_sec(),
        "entities": state.entities.len(),
    }))
}

#[derive(Serialize)]
struct EntitySummary {
    entity_id: String,
    display_name: String,
    platform: String,
    state: String,
    /// Last numeric value if the entity carries one (sensor readings); the
    /// web UI needs it to render sensor cards and total power.
    value: Option<f64>,
    unit: Option<String>,
    /// Resolved room, layered: yaml `entities:` override > zwave payload
    /// `nodeLocation` > None. Only z-wave entities carry one today — the
    /// ratgdo HA-discovery configs publish no `suggested_area`.
    room: Option<String>,
    updated_at: String,
}

async fn list_entities(State(state): State<Arc<AppState>>) -> Json<Value> {
    let list: Vec<EntitySummary> = state.entities.list().iter().map(|e| {
        EntitySummary {
            entity_id: e.id.clone(),
            display_name: e.display_name.clone(),
            platform: e.platform.to_string(),
            state: e.state.to_string(),
            value: e.numeric_value(),
            unit: e.unit.clone(),
            room: e.room.clone(),
            updated_at: e.updated_at.clone(),
        }
    }).collect();
    Json(json!({"entities": list}))
}

async fn get_entity(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match state.entities.get(&id) {
        Some(e) => Json(entity_detail_json(&e)).into_response(),
        None => (StatusCode::NOT_FOUND, Json(json!({"error": format!("unknown entity: {id}")}))).into_response(),
    }
}

fn entity_detail_json(e: &Entity) -> Value {
    json!({
        "entity_id": e.id,
        "display_name": e.display_name,
        "platform": e.platform.to_string(),
        "state": e.state.to_string(),
        "unit": e.unit,
        "device_id": e.device_id,
        "room": e.room,
        "attributes": e.attributes,
        "updated_at": e.updated_at,
        "topic_path": e.topic_path,
    })
}

#[derive(Deserialize)]
struct CommandBody {
    value: String,
}

async fn command_entity(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(body): Json<CommandBody>,
) -> Response {
    let value = body.value.trim().to_string();
    if value.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"empty value"}))).into_response();
    }
    match state.entities.set(&id, &value) {
        Ok(e) => Json(entity_detail_json(&e)).into_response(),
        Err(crate::entities::EntityError::UnknownEntity(_)) => {
            (StatusCode::BAD_REQUEST, Json(json!({"error": format!("unknown entity: {id}")}))).into_response()
        }
    }
}

async fn list_automations(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({"automations": state.automations.list()}))
}

async fn run_automation(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Response {
    let outcome = state.automations.run(&name, "manual:api").await;
    if outcome.outcome == "error" && outcome.detail.contains("unknown automation") {
        return (StatusCode::NOT_FOUND, Json(json!({"error": format!("unknown automation: {name}")}))).into_response();
    }
    let status = match outcome.outcome.as_str() {
        "ok" => StatusCode::OK,
        "conditions-not-met" => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::BAD_REQUEST,
    };
    (status, Json(json!(outcome))).into_response()
}

#[derive(Deserialize)]
struct HistoryQuery {
    from: Option<String>,
    to: Option<String>,
    range: Option<String>,
    granularity: Option<String>,
}

async fn history_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<HistoryQuery>,
) -> Response {
    // `range=6h` is a shorthand for `from = now - 6h`; an explicit `from`
    // always wins so callers can page through history.
    let now = OffsetDateTime::now_utc();
    let from = match (q.from, q.range.as_deref()) {
        (Some(from), _) => from,
        (None, Some(range)) => match crate::history::parse_range(range) {
            Some(seconds) => (now - time::Duration::seconds(seconds))
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into()),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error":"range must look like 15m, 6h, 13d or 1w"})),
                )
                    .into_response()
            }
        },
        (None, None) => "1970-01-01T00:00:00Z".into(),
    };
    let to = q
        .to
        .unwrap_or_else(|| now.format(&time::format_description::well_known::Rfc3339).unwrap_or_else(|_| "2999-12-31T23:59:59Z".into()));
    let granularity = q.granularity.unwrap_or_else(|| "raw".into());
    if granularity != "raw" && granularity != "hour" && granularity != "day" {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"granularity must be raw|hour|day"}))).into_response();
    }
    let rows = {
        let db = state.db.lock().unwrap();
        db.query_history(&id, &from, &to).unwrap_or_default()
    };
    let mut series: Vec<Value> = Vec::new();
    match granularity.as_str() {
        "raw" => {
            for row in rows {
                if let Ok(v) = row.value.parse::<f64>() {
                    series.push(json!({"ts": row.ts, "value": v}));
                } else {
                    series.push(json!({"ts": row.ts, "value": row.value}));
                }
            }
        }
        "hour" | "day" => {
            let mut buckets: std::collections::BTreeMap<String, Vec<f64>> = std::collections::BTreeMap::new();
            for row in rows {
                if let Ok(v) = row.value.parse::<f64>() {
                    let bucket = if granularity == "hour" {
                        let mut parts = row.ts.split('T').collect::<Vec<&str>>();
                        let date = parts.first().unwrap();
                        let time = parts.get(1).map(|t| &t[..2.min(t.len())]).unwrap_or("00");
                        format!("{date}T{time}:00:00Z")
                    } else {
                        let mut parts = row.ts.split('T').collect::<Vec<&str>>();
                        let date = parts.first().unwrap();
                        format!("{date}T00:00:00Z")
                    };
                    buckets.entry(bucket).or_default().push(v);
                }
            }
            for (ts, vals) in buckets {
                let avg = vals.iter().sum::<f64>() / vals.len() as f64;
                series.push(json!({"ts": ts, "value": avg}));
            }
        }
        _ => unreachable!(),
    }
    Json(json!({"entity_id": id, "from": from, "to": to, "granularity": granularity, "series": series})).into_response()
}

#[derive(Deserialize)]
struct MetricsQuery {
    metric: String,
    from: Option<String>,
    to: Option<String>,
}

async fn metrics_handler(State(state): State<Arc<AppState>>, Query(q): Query<MetricsQuery>) -> Response {
    if q.metric.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"metric is required"}))).into_response();
    }
    let from = q.from.unwrap_or_else(|| "1970-01-01T00:00:00Z".into());
    let to = q.to.unwrap_or_else(|| "2999-12-31T23:59:59Z".into());
    let rows = {
        let db = state.db.lock().unwrap();
        db.query_rollups_any_entity(&q.metric, &from, &to).unwrap_or_default()
    };
    let series: Vec<Value> = rows.iter().map(|r| json!({"ts": r.ts, "metric": r.metric, "value": r.value})).collect();
    Json(json!({"metric": q.metric, "from": from, "to": to, "series": series})).into_response()
}

async fn full_health(State(state): State<Arc<AppState>>) -> Json<Value> {
    // Real check: the db answers a count query. The entity registry is
    // in-memory, so `all_entities()` being empty said nothing about health.
    let db_ok = {
        let db = state.db.lock().unwrap();
        db.record_count().is_ok()
    };
    Json(json!({
        "status": "ok",
        "uptime_sec": state.uptime_sec(),
        "entities": state.entities.len(),
        "automations": state.automations.list().len(),
        "mqtt": {"subscribed": "see mqtt log line"},
        "homekit": (state.homekit_status)(),
        "db_ok": db_ok,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

// ---------- router ----------

pub fn router(
    state: Arc<AppState>,
    mcp_service: Option<Router<Arc<AppState>>>,
) -> Router {
    let v1: Router<Arc<AppState>> = Router::new()
        .route("/entities", get(list_entities))
        .route("/entities/{id}", get(get_entity))
        .route("/entities/{id}/command", post(command_entity))
        .route("/automations", get(list_automations))
        .route("/automations/{name}/run", post(run_automation))
        .route("/history/{id}", get(history_handler))
        .route("/metrics", get(metrics_handler))
        .route("/health", get(full_health))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let alexa = crate::alexa::router();

    let mut app: Router<Arc<AppState>> = Router::new()
        .route("/health", get(health_handler))
        .nest("/v1", v1)
        .merge(alexa)
        // Server-rendered web UI (/, /energy, /automations, /login, /static/*).
        .merge(crate::web::router(state.clone()));

    if let Some(mcp) = mcp_service {
        // /mcp is agents-only: a local token must not unlock it.
        app = app.merge(
            mcp.route_layer(middleware::from_fn_with_state(state.clone(), require_agents_auth)),
        );
    }

    let app = app.with_state(state.clone());

    // 405 for GET/OPTIONS on alexa routes: fall back to a catch-all.
    let app = app.fallback(|req: Request<axum::body::Body>| async move {
        if req.uri().path().starts_with("/alexa/") {
            return (StatusCode::METHOD_NOT_ALLOWED, Json(json!({"error":"method not allowed"}))).into_response();
        }
        (StatusCode::NOT_FOUND, Json(json!({"error":"not found"}))).into_response()
    });
    app
}

/// Run the HTTP server until `shutdown` resolves.
pub async fn serve(
    app: Router,
    listen: SocketAddr,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!("api listening on {listen}");
    axum::serve(listener, app).with_graceful_shutdown(shutdown).await
}
