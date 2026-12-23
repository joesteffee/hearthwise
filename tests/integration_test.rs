//! Integration test: sample automations.yaml parsing, Entities::Set through an
//! in-memory MQTT stub, and the HA migration path on a fixture.
//!
//! Runs without a real MQTT broker or vault: the publisher stub is an
//! in-memory recorder, and the HA fixture is written to a unique temp dir.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use hearthwise::automations::{load_automations, migrate_ha_file};
use hearthwise::entities::{
    CommandPublisher, Entity, EntityError, EntityPlatform, EntityState, Entities,
};

// ---------------------------------------------------------------------------
// temp dir helper
// ---------------------------------------------------------------------------

fn unique_temp_dir(tag: &str) -> PathBuf {
    let mut dir = std::env::temp_dir();
    dir.push(format!(
        "hearthwise-itest-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// ---------------------------------------------------------------------------
// Test 1: parse a sample automations.yaml
// ---------------------------------------------------------------------------

#[test]
fn parses_sample_automations_yaml() {
    let dir = unique_temp_dir("parse");
    let path = dir.join("automations.yaml");
    std::fs::write(
        &path,
        r#"
- name: Door monitor
  enabled: true
  trigger:
    type: state_change
    entity_id: binary_sensor.front_door
    to: "on"
  action:
    - type: log
      message: "Front door opened"
- name: Morning light
  enabled: true
  trigger:
    type: time
    at: "08:30"
  action:
    - type: set_entity
      entity_id: light.morning
      value: "on"
"#,
    )
    .unwrap();

    let automations = load_automations(&path).expect("sample yaml must parse");
    assert_eq!(automations.len(), 2);

    let door = &automations[0];
    assert_eq!(door.name, "Door monitor");
    assert!(matches!(
        &door.trigger,
        hearthwise::automations::Trigger::StateChange { entity_id, to: Some(to) }
            if entity_id == "binary_sensor.front_door" && to == "on"
    ));
    assert!(matches!(
        &door.action[0],
        hearthwise::automations::Action::Log { message } if message == "Front door opened"
    ));

    let morning = &automations[1];
    assert!(matches!(
        &morning.trigger,
        hearthwise::automations::Trigger::Time { at } if at == "08:30"
    ));

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 2: Entities::Set through an in-memory MQTT stub (NOT a real broker)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RecordingPublisher {
    calls: Mutex<Vec<(String, String, Option<String>)>>,
}

impl CommandPublisher for RecordingPublisher {
    fn publish_command(
        &self,
        entity_id: &str,
        value: &str,
        topic_path: Option<&str>,
        _attributes: &serde_json::Value,
    ) {
        self.calls.lock().unwrap().push((
            entity_id.to_string(),
            value.to_string(),
            topic_path.map(|t| t.to_string()),
        ));
    }
}

#[test]
fn set_entity_through_in_memory_mqtt_stub() {
    let registry = Entities::new();
    let publisher = Arc::new(RecordingPublisher::default());

    registry.set_publisher(publisher.clone());

    // Subscribe before Set so we can observe the state-change broadcast.
    let mut changes = registry.subscribe();

    let entity = Entity::new(
        "sensor.front_door",
        "Front Door",
        EntityPlatform::Mqtt,
    );
    registry.upsert(entity);

    let updated = registry
        .set("sensor.front_door", "on")
        .expect("set on a known entity must succeed");

    assert_eq!(updated.state, EntityState::On);
    assert_eq!(
        updated.attributes.get("raw").and_then(|v| v.as_str()),
        Some("on")
    );

    // The in-memory "MQTT" publisher was called with the value and topic path.
    let calls = publisher.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "sensor.front_door");
    assert_eq!(calls[0].1, "on");

    // First observation broadcasts a state change too.
    let upsert_change = changes.try_recv().expect("an upsert StateChange must be broadcast");
    assert_eq!(upsert_change.entity_id, "sensor.front_door");

    // A state-change event was broadcast.
    let change = changes.try_recv().expect("a StateChange must be broadcast");
    assert_eq!(change.entity_id, "sensor.front_door");
    assert_eq!(change.old, EntityState::Unknown);
    assert_eq!(change.new, EntityState::On);
    assert_eq!(change.value, "on");
}

#[test]
fn set_unknown_entity_is_an_error_not_a_panic() {
    let registry = Entities::new();
    let err = registry.set("sensor.does_not_exist", "on").unwrap_err();
    assert!(matches!(err, EntityError::UnknownEntity(id) if id == "sensor.does_not_exist"));
}

// ---------------------------------------------------------------------------
// Test 3: HA migration path on a fixture — counts, report, subset YAML
// ---------------------------------------------------------------------------

#[test]
fn migration_produces_report_on_fixture() {
    let dir = unique_temp_dir("migrate");
    let source = dir.join("automations.yaml");
    std::fs::write(
        &source,
        r#"
- alias: "Front door"
  trigger:
    - platform: state
      entity_id: binary_sensor.front_door
      to: "on"
  action:
    - service: switch.turn_on
      target:
        entity_id: switch.front_lamp
- alias: "Delayed"
  trigger:
    - platform: time
      at: "03:00"
  action:
    - service: delay
      delay: 10
- alias: "Unknown"
  trigger:
    - platform: sunrise
      at: "sunrise"
  action:
    - service: delay
      delay: 10
"#,
    )
    .unwrap();

    let report = migrate_ha_file(&source, &dir, "automations.yaml").expect("migration must not fail");

    // Front door migrates cleanly; Delayed migrates but needs manual review
    // (delay action unsupported); Unknown has no supported trigger → dropped.
    assert_eq!(report.migrated.len(), 2);
    assert_eq!(report.dropped.len(), 1);
    assert_eq!(report.manual_review.len(), 1);

    let migrated_names: Vec<&str> = report.migrated.iter().map(|m| m.name.as_str()).collect();
    assert!(migrated_names.contains(&"Front door"));
    assert!(migrated_names.contains(&"Delayed"));

    let dropped = &report.dropped[0];
    assert_eq!(dropped.name, "Unknown");
    assert!(!dropped.reason.is_empty());

    // Both output files were written.
    let migrated_path = dir.join("automations.migrated.yaml");
    let report_path = dir.join("automations.migration-report.md");
    assert!(migrated_path.exists(), "migrated subset YAML must exist");
    assert!(report_path.exists(), "migration report must exist");

    let migrated_text = std::fs::read_to_string(&migrated_path).unwrap();
    assert!(migrated_text.contains("Front door"));
    assert!(migrated_text.contains("Delayed"));

    let report_text = std::fs::read_to_string(&report_path).unwrap();
    assert!(report_text.contains("Front door"));
    assert!(report_text.contains("Unknown"));

    // The migrated subset still parses, with the supported triggers intact.
    let reloaded = load_automations(&migrated_path).expect("migrated YAML must re-parse");
    assert_eq!(reloaded.len(), 2);
    let front = reloaded.iter().find(|a| a.name == "Front door").unwrap();
    assert!(matches!(
        &front.trigger,
        hearthwise::automations::Trigger::StateChange { entity_id, to: Some(to) }
            if entity_id == "binary_sensor.front_door" && to == "on"
    ));

    let _ = std::fs::remove_dir_all(&dir);
}

// -------------------------------------------------------------------------------
// Test 5: zwavejs2mqtt topic parsing (new + old shapes)
// -------------------------------------------------------------------------------

use hearthwise::mqtt::{entity_from_topic, parse_topic};

#[test]
fn parses_new_shape_topic_json_payload_into_sensor_entity() {
    let topic = "homeassistant/Garage/Power_Meter/50/0/value/66049";
    let parsed = parse_topic(topic, "homeassistant").expect("topic must parse");
    assert!(!parsed.is_old);
    let payload = r#"{"time": 1767049277533, "value": 2493.416, "nodeName": "Power Meter", "nodeLocation": "Garage"}"#;
    let entity = entity_from_topic(&parsed, payload, topic);
    assert_eq!(entity.id, "sensor.garage_power_meter_50_value_66049");
    assert_eq!(entity.attributes.get("nodeName").and_then(|v| v.as_str()), Some("Power Meter"));
    assert_eq!(entity.attributes.get("nodeLocation").and_then(|v| v.as_str()), Some("Garage"));
    assert_eq!(entity.unit.as_deref(), Some("W"));
    assert_eq!(entity.attributes.get("device_class").and_then(|v| v.as_str()), Some("power"));
    assert_eq!(entity.numeric_value(), Some(2493.416));
    // The tuple shape used to land in the old "currentValue" switch path.
    assert_eq!(entity.state, EntityState::Unknown);
}

#[test]
fn old_shape_topic_parses_unchanged() {
    // Old shape: homeassistant/<node>/<node>/<channel_id>/<value_id>/currentValue
    let topic = "homeassistant/man_cave/man_cave/38/0/currentValue";
    let parsed = parse_topic(topic, "homeassistant").expect("topic must parse");
    assert!(parsed.is_old);
    assert_eq!(parsed.node_name, "man_cave");
    assert_eq!(parsed.value_id, Some(0));
    assert_eq!(parsed.channel_id, 38);
    let entity = entity_from_topic(&parsed, "1", topic);
    // CC 38 is a multilevel switch, so the old shape now lands in the light
    // lane (a dimmer is controllable brightness, not a plain switch).
    assert_eq!(entity.id, "light.man_cave_38");
    assert_eq!(entity.unit, None);
    assert_eq!(entity.state, EntityState::On);
}

/// The HAP SRP password is the full 10-byte `XXX-XX-XXX` setup code.
///
/// Apple's ADK derives the verifier in `HAPAccessorySetupInfo.c` by passing
/// `setupCode.stringValue` with `sizeof - 1`, and `HAPAccessorySetupIsValidSetupCode`
/// rejects any string without dashes — so the 10-byte form is the only one the
/// spec permits and the only one iOS hashes. A store built from the bare eight
/// digits is self-consistent (our own probes passed) yet rejects every real
/// controller at M3, which iOS surfaces as "the setup code is incorrect".
/// This test pins the wire convention so that regression cannot recur silently.
#[test]
fn homekit_setup_verifier_uses_the_dashed_hap_setup_code() {
    use homecore_hap::{PairingStore, SetupCode};
    let directory = std::env::temp_dir().join(format!(
        "hearthwise-hap-test-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&directory).expect("temp dir");
    let path = directory.join("pairings.json");
    let code = SetupCode::parse("735-28-196").expect("valid HAP setup code");
    let store = PairingStore::create(&path, code, Some("AA:BB:CC:DD:EE:FF".into()))
        .expect("create pairing store");

    assert!(
        store.verifier_matches("735-28-196").expect("verifier check"),
        "the stored verifier must be derived from the dashed HAP setup code"
    );
    assert!(
        !store.verifier_matches("73528196").expect("verifier check"),
        "the bare digits are not the HAP SRP password"
    );

    // A store written by a pre-0.1.0-alpha.1 build must be detectable and
    // repairable without changing the accessory identity.
    let device_id = store.accessory_id().expect("device id");
    store
        .rekey_setup_code(SetupCode::parse("735-28-196").expect("code"))
        .expect("re-key");
    let reopened = PairingStore::open(&path).expect("reopen");
    assert_eq!(reopened.accessory_id().expect("device id"), device_id);
    assert!(reopened
        .verifier_matches("735-28-196")
        .expect("verifier check"));

    let _ = std::fs::remove_dir_all(&directory);
}

// ---------------------------------------------------------------------------
// Router tests: legacy /alexa/* paths are gone (404), auth matrix preserved
// ---------------------------------------------------------------------------

fn build_api_state(dir: &Path) -> Arc<hearthwise::api::AppState> {
    use secrecy::SecretString;
    let entities = Arc::new(hearthwise::entities::Entities::new());
    let db = Arc::new(Mutex::new(hearthwise::db::Db::open(&dir.join("test.db")).expect("open test db")));
    let automations = Arc::new(hearthwise::automations::Automations::new(
        entities.clone(),
        Some(db.clone()),
        None,
    ));
    let config = Arc::new(hearthwise::config::Config {
        listen_addr: "127.0.0.1:0".to_string(),
        data_dir: dir.to_path_buf(),
        api_tokens: hearthwise::config::ApiTokens {
            local: Some(SecretString::from("local-token".to_string())),
            agents: Some(SecretString::from("agents-token".to_string())),
        },
        mqtt: hearthwise::config::MqttConfig {
            broker: "localhost:1883".to_string(),
            username: None,
            password: None,
            prefix: "homeassistant".to_string(),
            prefixes: vec!["homeassistant".to_string()],
            entity_overrides: std::collections::HashMap::new(),
            relay_to_broker: true,
        },
        entities: std::collections::HashMap::new(),
        public_url: None,
        homekit: hearthwise::config::HomekitConfig {
            enabled: false,
            service_name: "t".to_string(),
            host: "0.0.0.0".to_string(),
            port: 51826,
            expose: vec![],
        },
        matter: hearthwise::config::MatterConfig::default(),
        mcp: hearthwise::config::McpConfig { enabled: true, path: "/mcp".to_string() },
        automations: hearthwise::config::AutomationsConfig {
            enabled: false,
            file: PathBuf::from("automations.yaml"),
            auto_migrate: false,
        },
        history: hearthwise::config::HistoryConfig { raw_days: 13, rollup_days: 1825 },
        modules: hearthwise::config::ModulesConfig::default(),
        ramps: hearthwise::config::RampsConfig::default(),
        location: hearthwise::config::LocationConfig::default(),
    });
    Arc::new(hearthwise::api::AppState {
        entities,
        config,
        db,
        automations,
        started_at: std::time::Instant::now(),
        homekit_status: Arc::new(|| "disabled".to_string()),
    })
}

async fn send(app: axum::Router, method: &str, uri: &str, token: Option<&str>) -> u16 {
    use axum::body::Body;
    use tower::ServiceExt;
    let mut builder = axum::http::Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header("authorization", format!("Bearer {t}"));
    }
    let req = builder.body(Body::empty()).unwrap();
    let resp = app.oneshot(req).await.unwrap();
    resp.status().as_u16()
}

#[tokio::test]
async fn legacy_alexa_paths_return_404() {
    // The Alexa Smart Home skill module was removed; the old endpoints must
    // 404 for every method (not 405, not 200) via the catch-all fallback.
    let dir = unique_temp_dir("alexa404");
    let app = hearthwise::api::router(build_api_state(&dir), None);
    for path in ["/alexa/discovery", "/alexa/execute", "/alexa/report"] {
        assert_eq!(send(app.clone(), "POST", path, None).await, 404, "POST {path} must be 404");
        assert_eq!(send(app.clone(), "GET", path, None).await, 404, "GET {path} must be 404");
    }
    // Unknown non-alexa paths still 404 as well.
    assert_eq!(send(app, "GET", "/nope", None).await, 404);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn auth_matrix_preserved() {
    let dir = unique_temp_dir("authmatrix");
    let state = build_api_state(&dir);
    let mcp = Some(hearthwise::mcp::router(state.clone()));
    let app = hearthwise::api::router(state, mcp);

    // /health is public.
    assert_eq!(send(app.clone(), "GET", "/health", None).await, 200);
    // /v1/* needs a token; either the local or the agents token works.
    assert_eq!(send(app.clone(), "GET", "/v1/entities", None).await, 401);
    assert_eq!(send(app.clone(), "GET", "/v1/entities", Some("local-token")).await, 200);
    assert_eq!(send(app.clone(), "GET", "/v1/entities", Some("agents-token")).await, 200);
    assert_eq!(send(app.clone(), "GET", "/v1/entities", Some("wrong-token")).await, 401);
    // /mcp is agents-only: a local token must not unlock it.
    assert_eq!(send(app.clone(), "POST", "/mcp", Some("local-token")).await, 401);
    assert_eq!(send(app.clone(), "POST", "/mcp", None).await, 401);
    assert_ne!(send(app, "POST", "/mcp", Some("agents-token")).await, 401);

    let _ = std::fs::remove_dir_all(&dir);
}
