//! Integration tests for the server-rendered web UI (src/web.rs) and the
//! cookie/bearer auth gate. Spins the real axum router (same as main.rs) on
//! an ephemeral port and talks to it with reqwest, with redirects NOT
//! followed so 302/303 behaviour is observable.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use hearthwise::api::{self, AppState};
use hearthwise::automations::{Action, Automations, Trigger};
use hearthwise::config::Config;
use hearthwise::db::Db;
use hearthwise::entities::{Entity, EntityPlatform, EntityState, Entities};

const LOCAL_TOKEN: &str = "web-test-local-token";

fn unique_temp_dir(tag: &str) -> PathBuf {
    let mut dir = std::env::temp_dir();
    dir.push(format!(
        "hearthwise-webtest-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Build a real AppState (config from a temp yaml, sqlite in a temp dir,
/// seeded entities + one automation) and serve the full API+web router on
/// 127.0.0.1:0. Returns the address and a redirect-not-following client.
async fn spawn_app(tag: &str) -> (SocketAddr, reqwest::Client) {
    let dir = unique_temp_dir(tag);
    let cfg_path = dir.join("config.yaml");
    std::fs::write(
        &cfg_path,
        format!(
            "listen_addr: \"127.0.0.1:0\"\ndata_dir: \"{}\"\napi_tokens:\n  local: \"{LOCAL_TOKEN}\"\nmqtt:\n  broker: \"tcp://127.0.0.1:1\"\n",
            dir.display()
        ),
    )
    .unwrap();
    let config = Arc::new(Config::load(&cfg_path).await.unwrap());

    let entities = Arc::new(Entities::new());
    let mut light = Entity::new("light.kitchen", "Kitchen", EntityPlatform::Mqtt);
    light.state = EntityState::On;
    entities.upsert(light);
    let mut sensor = Entity::new("sensor.outside", "Outside", EntityPlatform::Module);
    sensor.attributes = serde_json::json!({ "value": 4.5 });
    sensor.unit = Some("°C".to_string());
    entities.upsert(sensor);

    let db = Arc::new(Mutex::new(Db::open(&dir.join("hearthwise.db")).unwrap()));
    let automations = Arc::new(Automations::new(entities.clone(), Some(db.clone()), None));
    automations.automations.lock().unwrap().push(
        hearthwise::automations::Automation {
            name: "Test automation".to_string(),
            enabled: true,
            trigger: Trigger::StateChange {
                entity_id: "light.kitchen".to_string(),
                to: Some("on".to_string()),
            },
            condition: vec![],
            action: vec![Action::Log {
                message: "hello".to_string(),
            }],
        },
    );

    let state = Arc::new(AppState {
        entities,
        config,
        db,
        automations,
        started_at: Instant::now(),
        homekit_status: Arc::new(|| "disabled".to_string()),
    });

    let app = api::router(state, None);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    (addr, client)
}

fn url(addr: SocketAddr, path: &str) -> String {
    format!("http://{addr}{path}")
}

/// Log in with the local token; return the raw `hw_token=<value>` cookie
/// string ready to send in a `Cookie:` header.
async fn login_cookie(addr: SocketAddr, client: &reqwest::Client) -> String {
    let r = client
        .post(url(addr, "/login"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body(format!("token={LOCAL_TOKEN}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 302, "login must redirect");
    let set_cookie = r
        .headers()
        .get("set-cookie")
        .expect("login must set a session cookie")
        .to_str()
        .unwrap()
        .to_string();
    assert!(set_cookie.starts_with("hw_token="), "got: {set_cookie}");
    set_cookie.split(';').next().unwrap().to_string()
}

#[tokio::test]
async fn v1_api_still_requires_a_token() {
    let (addr, client) = spawn_app("v1auth").await;
    let r = client.get(url(addr, "/v1/entities")).send().await.unwrap();
    assert_eq!(r.status(), 401);
    let body: serde_json::Value = r.json().await.unwrap();
    assert!(body["error"].as_str().is_some());
}

#[tokio::test]
async fn pages_redirect_to_login_without_credentials() {
    let (addr, client) = spawn_app("pageauth").await;
    for path in ["/", "/energy", "/automations"] {
        let r = client.get(url(addr, path)).send().await.unwrap();
        assert_eq!(r.status(), 302, "{path} must redirect to /login");
        assert_eq!(r.headers().get("location").unwrap(), "/login", "{path}");
    }
    // The login page itself is reachable without a session.
    let r = client.get(url(addr, "/login")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let html = r.text().await.unwrap();
    assert!(html.contains("Sign in"));
    assert!(html.contains(r#"action="/login""#));
}

#[tokio::test]
async fn login_rejects_wrong_token() {
    let (addr, client) = spawn_app("badtoken").await;
    let r = client
        .post(url(addr, "/login"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body("token=not-the-token")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    assert!(
        r.headers().get("set-cookie").is_none(),
        "a rejected login must not set a cookie"
    );
    let html = r.text().await.unwrap();
    assert!(html.contains("not accepted"));
}

#[tokio::test]
async fn login_sets_session_cookie_and_unlocks_pages_and_api() {
    let (addr, client) = spawn_app("session").await;
    let cookie = login_cookie(addr, &client).await;

    // Cookie attributes: HttpOnly + SameSite=Strict + short lifetime.
    let r = client
        .post(url(addr, "/login"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body(format!("token={LOCAL_TOKEN}"))
        .send()
        .await
        .unwrap();
    let sc = r.headers().get("set-cookie").unwrap().to_str().unwrap();
    assert!(sc.contains("HttpOnly"), "got: {sc}");
    assert!(sc.contains("SameSite=Strict"), "got: {sc}");
    assert!(sc.contains("Max-Age="), "got: {sc}");

    // Dashboard renders with seeded entities (server-rendered, no JS needed).
    let r = client
        .get(url(addr, "/"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let html = r.text().await.unwrap();
    assert!(html.contains(r#"data-page="dashboard""#));
    assert!(html.contains("Kitchen"));
    assert!(html.contains(r#"data-entity-id="light.kitchen""#));
    // Sensor card shows the numeric value with its unit.
    assert!(html.contains("4.5 °C"));

    // The API accepts the same cookie credential.
    let r = client
        .get(url(addr, "/v1/entities"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    let ents = v["entities"].as_array().unwrap();
    let outside = ents
        .iter()
        .find(|e| e["entity_id"] == "sensor.outside")
        .expect("seeded sensor missing");
    assert_eq!(outside["value"], 4.5, "EntitySummary must carry numeric value");
}

#[tokio::test]
async fn bearer_header_auth_unchanged_for_api_and_pages() {
    let (addr, client) = spawn_app("bearer").await;
    let auth = format!("Bearer {LOCAL_TOKEN}");

    let r = client
        .get(url(addr, "/v1/entities"))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "bearer header must keep working on /v1");

    let r = client
        .get(url(addr, "/"))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "bearer header must also unlock pages");
    assert!(r.text().await.unwrap().contains("Kitchen"));

    // A bogus bearer token is still rejected with 401 JSON on the API.
    let r = client
        .get(url(addr, "/v1/entities"))
        .header("authorization", "Bearer nope")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
}

#[tokio::test]
async fn static_assets_are_served() {
    let (addr, client) = spawn_app("static").await;
    let r = client.get(url(addr, "/static/app.css")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.headers().get("content-type").unwrap().to_str().unwrap().contains("text/css"));
    assert!(r.text().await.unwrap().contains(".card"));

    let r = client.get(url(addr, "/static/app.js")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let js = r.text().await.unwrap();
    assert!(js.contains("/v1/entities"));
    assert!(js.contains("renderChart"));
}

#[tokio::test]
async fn energy_and_automations_pages_render() {
    let (addr, client) = spawn_app("pages").await;
    let cookie = login_cookie(addr, &client).await;

    let r = client
        .get(url(addr, "/energy"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let html = r.text().await.unwrap();
    assert!(html.contains(r#"data-page="energy""#));
    assert!(html.contains("total-energy"));
    assert!(html.contains("sensor.garage_power_meter_50_value_66049"));
    assert!(html.contains("sensor.garage_power_meter_50_value_65537"));
    assert!(html.contains(r#"<option value="30d" selected>"#));
    assert!(html.contains("entity-select"));
    assert!(!html.contains("metrics-chart"));

    let r = client
        .get(url(addr, "/automations"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let html = r.text().await.unwrap();
    assert!(html.contains("Test automation"));
    assert!(html.contains("Run now"));
    // Server-side trigger description.
    assert!(html.contains("when light.kitchen changes to on"));
}

#[tokio::test]
async fn logout_clears_the_cookie() {
    let (addr, client) = spawn_app("logout").await;
    let r = client.post(url(addr, "/logout")).send().await.unwrap();
    assert_eq!(r.status(), 302);
    assert_eq!(r.headers().get("location").unwrap(), "/login");
    let sc = r.headers().get("set-cookie").unwrap().to_str().unwrap();
    assert!(sc.contains("hw_token="));
    assert!(sc.contains("Max-Age=0"), "got: {sc}");
}
