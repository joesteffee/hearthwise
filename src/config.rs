//! Configuration loading + vault:// secret resolution.
//!
//! Raw config is read as a serde_yml Value so missing/optional keys degrade
//! gracefully; required keys (listen_addr, data_dir, mqtt.broker) fail loudly.
//! Secrets referenced as `vault://<item-id>` are resolved by POSTing to the
//! Vaultwarden API (https://vault.somewhat.me/api/object/<item-id>) with the
//! caller's bearer token (env `VAULT_API_TOKEN`, else file `/secrets/vault_token`).
//! Any vault failure logs a warning and leaves the value `None` (fail-closed);
//! resolved secrets are never logged.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;

const VAULT_ENDPOINT: &str = "https://vault.somewhat.me/api/object";
const VAULT_TOKEN_FILE: &str = "/secrets/vault_token";

#[derive(Debug, Clone, Default)]
pub struct ApiTokens {
    pub local: Option<SecretString>,
    pub agents: Option<SecretString>,
}

#[derive(Debug, Clone)]
pub struct MqttConfig {
    pub broker: String,
    pub username: Option<String>,
    pub password: Option<SecretString>,
    /// Deprecated single discovery prefix (fallback when `prefixes` is unset).
    /// Kept so old configs keep working; prefer `prefixes`.
    pub prefix: String,
    /// Every discovery prefix to ingest from, e.g. ["hearthwise",
    /// "homeassistant"]. zwavejs2mqtt publishes under `homeassistant/...`
    /// while some devices (ratgdo) may publish under another prefix; the
    /// echo guard checks all of them. Never empty after `Config::from_raw`.
    pub prefixes: Vec<String>,
    /// Per-entity name/room overrides from the yaml `entities:` section.
    /// Copied here (from `Config::entities`) so the MQTT worker can apply
    /// them without `main.rs` changes.
    pub entity_overrides: HashMap<String, EntityOverride>,
    pub relay_to_broker: bool,
}

/// Per-entity override from the yaml `entities:` section:
/// `entity_id: {name: "Garage Laundry", room: "Laundry"}`. Both keys are
/// optional; an existing config without the section keeps working.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct EntityOverride {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub room: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HomekitConfig {
    pub enabled: bool,
    pub service_name: String,
    pub host: String,
    pub port: u16,
    /// Expose patterns; "all" or "*" exposes everything, otherwise entity_id
    /// must match any pattern (prefix glob, e.g. "switch.*").
    pub expose: Vec<String>,
}

/// Matter bridge configuration. Exposes a curated subset of hearthwise
/// entities to Apple Home / Alexa over Matter (one bridged endpoint each).
///
/// `max_devices` is enforced against the number of eligible entities and must
/// stay safely under the real bridged-device ceiling (~50 for Alexa), so the
/// default is 40. When the cap is hit, the bridge logs a warning and exposes
/// only the first `max_devices` eligible entities.
#[derive(Debug, Clone)]
pub struct MatterConfig {
    pub enabled: bool,
    /// UDP port the Matter stack listens on (default 5540).
    pub port: u16,
    /// Commissioning discriminator (default 3840).
    pub discriminator: u16,
    /// Setup PIN code (default the Matter test PIN "20202021").
    pub passcode: String,
    /// Expose patterns (same glob semantics as `homekit.expose`).
    pub expose: Vec<String>,
    /// Hard cap on bridged endpoints; enforced + logged when hit.
    pub max_devices: u16,
}

impl Default for MatterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            port: 5540,
            discriminator: 3840,
            passcode: "20202021".to_string(),
            expose: vec!["switch.*".to_string(), "light.*".to_string()],
            max_devices: 40,
        }
    }
}

#[derive(Debug, Clone)]
pub struct McpConfig {
    pub enabled: bool,
    pub path: String,
}

#[derive(Debug, Clone)]
pub struct AutomationsConfig {
    pub enabled: bool,
    pub file: PathBuf,
    pub auto_migrate: bool,
}

#[derive(Debug, Clone)]
pub struct HistoryConfig {
    pub raw_days: u32,
    pub rollup_days: u32,
}

#[derive(Debug, Clone, Default)]
pub struct ModulesConfig {
    pub power: bool,
    pub solar: bool,
    pub envoy: bool,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub listen_addr: String,
    pub data_dir: PathBuf,
    pub api_tokens: ApiTokens,
    pub mqtt: MqttConfig,
    /// Per-entity name/room overrides keyed by entity_id (yaml `entities:`).
    pub entities: HashMap<String, EntityOverride>,
    pub public_url: Option<String>,
    pub homekit: HomekitConfig,
    pub matter: MatterConfig,
    pub mcp: McpConfig,
    pub automations: AutomationsConfig,
    pub history: HistoryConfig,
    pub modules: ModulesConfig,
}

/// Raw config shape (every key optional; resolved in `Config::from_raw`).
#[derive(Debug, Clone, Default, Deserialize)]
struct RawConfig {
    listen_addr: Option<String>,
    data_dir: Option<String>,
    api_tokens: Option<RawApiTokens>,
    mqtt: Option<RawMqtt>,
    entities: Option<HashMap<String, EntityOverride>>,
    public_url: Option<String>,
    homekit: Option<RawHomekit>,
    matter: Option<RawMatter>,
    mcp: Option<RawMcp>,
    automations: Option<RawAutomations>,
    history: Option<RawHistory>,
    modules: Option<RawModules>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawApiTokens {
    local: Option<String>,
    agents: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawMqtt {
    broker: Option<String>,
    username: Option<String>,
    password: Option<String>,
    /// Deprecated: single discovery prefix. Use `prefixes` instead.
    prefix: Option<String>,
    /// Multiple discovery prefixes, e.g. ["hearthwise", "homeassistant"].
    prefixes: Option<Vec<String>>,
    relay_to_broker: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawHomekit {
    enabled: Option<bool>,
    service_name: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    expose: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawMatter {
    enabled: Option<bool>,
    port: Option<u16>,
    discriminator: Option<u16>,
    passcode: Option<String>,
    expose: Option<Vec<String>>,
    max_devices: Option<u16>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawMcp {
    enabled: Option<bool>,
    path: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawAutomations {
    enabled: Option<bool>,
    file: Option<String>,
    auto_migrate: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawHistory {
    raw_days: Option<u32>,
    rollup_days: Option<u32>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct RawModules {
    power: Option<bool>,
    solar: Option<bool>,
    envoy: Option<bool>,
}

fn extract_vault_secret(value: &Value) -> Option<String> {
    // Pull a secret out of whatever envelope the vault returns.
    let Some(obj) = value.as_object() else { return None };

    // Unwrap a common { "data": { ... } } envelope first.
    let inner = obj.get("data").unwrap_or(value);
    let inner_obj = inner.as_object()?;

    // login.password is the classic Bitwarden shape.
    if let Some(login) = inner_obj.get("login").and_then(|l| l.as_object()) {
        if let Some(p) = login.get("password").and_then(|p| p.as_str()).filter(|s| !s.is_empty()) {
            return Some(p.to_string());
        }
        if let Some(p) = login.get("totp").and_then(|p| p.as_str()).filter(|s| !s.is_empty()) {
            return Some(p.to_string());
        }
    }

    // Flat shapes.
    for key in ["password", "notes", "token", "secret", "credential", "api_key", "access_token"] {
        if let Some(p) = inner_obj.get(key).and_then(|p| p.as_str()).filter(|s| !s.is_empty()) {
            return Some(p.to_string());
        }
    }

    // Nested under data.login.password / data.data.login.password etc.
    walk_vault(inner)
}

fn walk_vault(v: &Value) -> Option<String> {
    match v {
        Value::Object(map) => {
            for key in ["password", "totp", "token", "secret", "credential", "api_key"] {
                if let Some(p) = map.get(key).and_then(|p| p.as_str()).filter(|s| !s.is_empty()) {
                    return Some(p.to_string());
                }
            }
            for val in map.values() {
                if let Some(found) = walk_vault(val) {
                    return Some(found);
                }
            }
            None
        }
        _ => None,
    }
}

fn read_vault_token() -> Result<String> {
    if let Ok(token) = std::env::var("VAULT_API_TOKEN") {
        if !token.trim().is_empty() {
            return Ok(token);
        }
    }
    let file_token = std::fs::read_to_string(VAULT_TOKEN_FILE).context("no VAULT_API_TOKEN env var or /secrets/vault_token file")?;
    let token = file_token.trim().to_string();
    if token.is_empty() {
        bail!("vault token file {} is empty", VAULT_TOKEN_FILE);
    }
    Ok(token)
}

/// Resolve a `vault://<item-id>` reference to a secret string.
/// Never logs the resolved value. On any failure (network, auth, parse) logs
/// a warning and returns None (fail-closed).
async fn resolve_vault(reference: &str) -> Option<String> {
    let item_id = reference.trim_start_matches("vault://").trim().to_string();
    if item_id.is_empty() {
        tracing::warn!("vault:// reference is empty; leaving secret unresolved");
        return None;
    }
    let token = match read_vault_token() {
        Ok(t) => t,
        Err(e) => {
            tracing::warn!(item_id, "cannot read vault token: {e}; leaving secret unresolved");
            return None;
        }
    };
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(item_id, "cannot build vault client: {e}; leaving secret unresolved");
            return None;
        }
    };
    let url = format!("{}/{}", VAULT_ENDPOINT, item_id);
    let resp = match client
        .post(&url)
        .bearer_auth(token)
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({}))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(item_id, "vault request failed: {e}; leaving secret unresolved");
            return None;
        }
    };
    if !resp.status().is_success() {
        tracing::warn!(item_id, status = resp.status().as_u16(), "vault returned non-2xx; leaving secret unresolved");
        return None;
    }
    let body: serde_json::Value = match resp.json().await {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(item_id, "vault returned non-JSON body: {e}; leaving secret unresolved");
            return None;
        }
    };
    match extract_vault_secret(&body) {
        Some(secret) => {
            tracing::debug!(item_id, "resolved vault secret (value never logged)");
            Some(secret)
        }
        None => {
            tracing::warn!(item_id, "vault object did not contain a usable secret; leaving unresolved");
            None
        }
    }
}

async fn resolve_optional_secret(value: Option<String>) -> Option<SecretString> {
    match value {
        None => None,
        Some(v) if v.starts_with("vault://") => resolve_vault(&v).await.map(SecretString::from),
        Some(v) => Some(SecretString::from(v)),
    }
}

impl Config {
    pub async fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read config file {}", path.display()))?;
        let raw: RawConfig = serde_yml::from_str(&text)
            .with_context(|| format!("cannot parse config file {}", path.display()))?;
        Self::from_raw(raw).await
    }

    pub async fn from_raw(raw: RawConfig) -> Result<Config> {
        let listen_addr = raw.listen_addr.filter(|s| !s.trim().is_empty())
            .context("config is missing required key `listen_addr` (e.g. \"0.0.0.0:3000\")")?;
        let data_dir = raw.data_dir.filter(|s| !s.trim().is_empty())
            .context("config is missing required key `data_dir`")?;

        let raw_mqtt = raw.mqtt.unwrap_or_default();
        let broker = raw_mqtt.broker.filter(|s| !s.trim().is_empty())
            .context("config is missing required key `mqtt.broker`")?;

        let api_tokens = raw.api_tokens.unwrap_or_default();
        let local = resolve_optional_secret(api_tokens.local).await;
        let agents = resolve_optional_secret(api_tokens.agents).await;
        // Environment overrides win over the file. Lets deployments inject
        // tokens via container env (--env-file) without touching the yaml.
        let local = std::env::var("HEARTHWISE_LOCAL_API_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| SecretString::from(s))
            .or(local);
        let agents = std::env::var("HEARTHWISE_AGENTS_API_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| SecretString::from(s))
            .or(agents);

        let mqtt_password = resolve_optional_secret(raw_mqtt.password).await;
        let (prefix, prefixes) = resolve_mqtt_prefixes(raw_mqtt.prefix.as_deref(), raw_mqtt.prefixes.as_deref());

        let homekit = raw.homekit.unwrap_or_default();
        let homekit_expose = homekit.expose.unwrap_or_else(|| {
            vec![
                "switch.*".to_string(),
                "light.*".to_string(),
                "cover.*".to_string(),
                "sensor.*".to_string(),
                "binary_sensor.*".to_string(),
                "lock.*".to_string(),
            ]
        });

        let matter_raw = raw.matter.unwrap_or_default();
        let matter = MatterConfig {
            enabled: matter_raw.enabled.unwrap_or(false),
            port: matter_raw.port.unwrap_or(5540),
            discriminator: matter_raw.discriminator.unwrap_or(3840),
            passcode: matter_raw
                .passcode
                .clone()
                .unwrap_or_else(|| "20202021".to_string()),
            expose: matter_raw.expose.clone().unwrap_or_else(|| {
                vec!["switch.*".to_string(), "light.*".to_string()]
            }),
            max_devices: matter_raw.max_devices.unwrap_or(40),
        };

        let automations = raw.automations.unwrap_or_default();
        let automations_file = automations.file.clone()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("automations.yaml"));

        let history = raw.history.unwrap_or_default();

        let modules = raw.modules.unwrap_or_default();

        let path = PathBuf::from(&data_dir);
        std::fs::create_dir_all(&path).with_context(|| format!("cannot create data_dir {}", path.display()))?;

        Ok(Config {
            listen_addr,
            data_dir: path,
            api_tokens: ApiTokens { local, agents },
            mqtt: MqttConfig {
                broker,
                username: raw_mqtt.username.filter(|s| !s.trim().is_empty()),
                password: mqtt_password,
                prefix: prefix.clone(),
                prefixes,
                entity_overrides: raw.entities.clone().unwrap_or_default(),
                relay_to_broker: raw_mqtt.relay_to_broker.unwrap_or(true),
            },
            entities: raw.entities.unwrap_or_default(),
            public_url: raw.public_url.filter(|s| !s.trim().is_empty()),
            homekit: HomekitConfig {
                enabled: homekit.enabled.unwrap_or(false),
                service_name: homekit.service_name.unwrap_or_else(|| "Hearthwise".to_string()),
                host: homekit.host.unwrap_or_else(|| "0.0.0.0".to_string()),
                port: homekit.port.unwrap_or(51826),
                expose: homekit_expose,
            },
            matter,
            mcp: McpConfig {
                enabled: raw.mcp.as_ref().and_then(|m| m.enabled).unwrap_or(false),
                path: raw.mcp.as_ref().and_then(|m| m.path.clone()).unwrap_or_else(|| "/mcp".to_string()),
            },
            automations: AutomationsConfig {
                enabled: automations.enabled.unwrap_or(true),
                file: automations_file,
                auto_migrate: automations.auto_migrate.unwrap_or(false),
            },
            history: HistoryConfig {
                raw_days: history.raw_days.unwrap_or(13),
                rollup_days: history.rollup_days.unwrap_or(1825),
            },
            modules: ModulesConfig {
                power: modules.power.unwrap_or(true),
                solar: modules.solar.unwrap_or(true),
                envoy: modules.envoy.unwrap_or(true),
            },
        })
    }

    /// Whether a given entity_id should be exposed to HomeKit per the expose globs.
    pub fn homekit_exposes(&self, entity_id: &str) -> bool {
        self.homekit.expose.iter().any(|pattern| glob_match(pattern, entity_id))
    }

    /// Whether a given entity_id should be exposed to the Matter bridge per the
    /// `matter.expose` globs (same matcher as HomeKit).
    pub fn matter_exposes(&self, entity_id: &str) -> bool {
        self.matter.expose.iter().any(|pattern| glob_match(pattern, entity_id))
    }

    pub fn local_tokens(&self) -> Vec<&str> {
        self.api_tokens.local.as_ref().map(|t| t.expose_secret().as_str()).into_iter().collect()
    }

    pub fn agent_tokens(&self) -> Vec<&str> {
        self.api_tokens.agents.as_ref().map(|t| t.expose_secret().as_str()).into_iter().collect()
    }

    pub fn any_token_configured(&self) -> bool {
        self.api_tokens.local.is_some() || self.api_tokens.agents.is_some()
    }

    pub fn data_dir_path(&self) -> &Path {
        &self.data_dir
    }
}

/// Resolve the effective discovery prefix list.
///
/// `mqtt.prefixes` (list) wins when it holds at least one non-empty entry;
/// otherwise the deprecated single `mqtt.prefix` is used, defaulting to
/// "homeassistant". Entries are trimmed of whitespace/slashes and
/// de-duplicated, preserving order. The returned single `prefix` is the
/// deprecated-value fallback (first of the list) kept for old code paths.
pub fn resolve_mqtt_prefixes(raw_prefix: Option<&str>, raw_prefixes: Option<&[String]>) -> (String, Vec<String>) {
    let mut prefixes: Vec<String> = Vec::new();
    if let Some(list) = raw_prefixes {
        for p in list {
            let p = p.trim().trim_matches('/').trim();
            if !p.is_empty() && !prefixes.iter().any(|e| e == p) {
                prefixes.push(p.to_string());
            }
        }
    }
    let single = raw_prefix.map(str::trim).filter(|s| !s.is_empty());
    if prefixes.is_empty() {
        prefixes.push(single.unwrap_or("homeassistant").to_string());
    }
    if let Some(sp) = single {
        if prefixes.iter().any(|p| p == sp) && prefixes.len() > 1 {
            tracing::warn!("mqtt.prefix is set alongside mqtt.prefixes and ignored; mqtt.prefix is deprecated, use mqtt.prefixes");
        } else if prefixes.len() == 1 {
            tracing::warn!("mqtt.prefix is deprecated; use mqtt.prefixes (a list) instead");
        }
    }
    (prefixes[0].clone(), prefixes)
}

/// Minimal glob matcher: "all"/"*" matches everything; "x.*" matches any
/// "x.<rest>"; otherwise exact match. The prefix may contain '.' segments.
pub fn glob_match(pattern: &str, entity_id: &str) -> bool {
    let pattern = pattern.trim();
    if pattern == "all" || pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix("*") {
        return entity_id.starts_with(prefix);
    }
    pattern == entity_id
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_match_all() {
        assert!(glob_match("all", "switch.any"));
        assert!(glob_match("*", "sensor.garage"));
        assert!(!glob_match("switch.*", "sensor.garage"));
        assert!(glob_match("switch.*", "switch.stairs"));
        assert!(glob_match("switch.stairs", "switch.stairs"));
        assert!(!glob_match("switch.stairs", "switch.hall"));
    }

    #[test]
    fn homekit_exposes_all() {
        let cfg = Config {
            listen_addr: "0.0.0.0:3000".to_string(),
            data_dir: PathBuf::from("/tmp"),
            api_tokens: ApiTokens::default(),
            mqtt: MqttConfig { broker: "b".to_string(), username: None, password: None, prefix: "homeassistant".to_string(), prefixes: vec!["homeassistant".to_string()], entity_overrides: HashMap::new(), relay_to_broker: true },
            entities: HashMap::new(),
            public_url: None,
            homekit: HomekitConfig { enabled: false, service_name: "t".to_string(), host: "0.0.0.0".to_string(), port: 51826, expose: vec!["switch.*".to_string()] },
            matter: MatterConfig::default(),
            mcp: McpConfig { enabled: false, path: "/mcp".to_string() },
            automations: AutomationsConfig { enabled: false, file: PathBuf::from("automations.yaml"), auto_migrate: false },
            history: HistoryConfig { raw_days: 13, rollup_days: 1825 },
            modules: ModulesConfig::default(),
        };
        assert!(cfg.homekit_exposes("switch.stairs"));
        assert!(!cfg.homekit_exposes("sensor.garage"));
    }

    #[test]
    fn matter_config_defaults() {
        let m = MatterConfig::default();
        assert!(!m.enabled, "the bridge must be opt-in");
        assert_eq!(m.port, 5540);
        assert_eq!(m.discriminator, 3840);
        assert_eq!(m.passcode, "20202021");
        assert_eq!(m.expose, vec!["switch.*", "light.*"]);
        assert_eq!(m.max_devices, 40);
        // Alexa's real bridged-device ceiling is ~50, not 100; the default cap
        // must stay safely under it.
        assert!(m.max_devices < 50, "max_devices default must be under ~50");
    }

    #[test]
    fn matter_config_parses_custom_section() {
        let raw: RawConfig = serde_yml::from_str(
            "listen_addr: x:1\ndata_dir: /tmp\nmatter:\n  enabled: true\n  port: 5555\n  discriminator: 1234\n  passcode: \"20202022\"\n  expose:\n    - light.kitchen\n    - switch.*\n  max_devices: 25\n",
        )
        .expect("matter section must parse");
        let m = raw.matter.expect("matter section present");
        assert_eq!(m.enabled, Some(true));
        assert_eq!(m.port, Some(5555));
        assert_eq!(m.discriminator, Some(1234));
        assert_eq!(m.passcode.as_deref(), Some("20202022"));
        assert_eq!(m.expose.unwrap(), vec!["light.kitchen".to_string(), "switch.*".to_string()]);
        assert_eq!(m.max_devices, Some(25));
    }

    #[test]
    fn matter_exposes_uses_the_same_glob_matcher() {
        let cfg = Config {
            listen_addr: "0.0.0.0:3000".to_string(),
            data_dir: PathBuf::from("/tmp"),
            api_tokens: ApiTokens::default(),
            mqtt: MqttConfig { broker: "b".to_string(), username: None, password: None, prefix: "homeassistant".to_string(), prefixes: vec!["homeassistant".to_string()], entity_overrides: HashMap::new(), relay_to_broker: true },
            entities: HashMap::new(),
            public_url: None,
            homekit: HomekitConfig { enabled: false, service_name: "t".to_string(), host: "0.0.0.0".to_string(), port: 51826, expose: vec!["switch.*".to_string()] },
            matter: MatterConfig { enabled: false, port: 5540, discriminator: 3840, passcode: "20202021".to_string(), expose: vec!["switch.*".to_string(), "light.*".to_string()], max_devices: 40 },
            mcp: McpConfig { enabled: false, path: "/mcp".to_string() },
            automations: AutomationsConfig { enabled: false, file: PathBuf::from("automations.yaml"), auto_migrate: false },
            history: HistoryConfig { raw_days: 13, rollup_days: 1825 },
            modules: ModulesConfig::default(),
        };
        assert!(cfg.matter_exposes("switch.stairs"));
        assert!(cfg.matter_exposes("light.kitchen"));
        assert!(!cfg.matter_exposes("sensor.garage"));
        assert!(!cfg.matter_exposes("cover.left_garage"));
    }

    #[test]
    fn mqtt_prefix_resolution() {
        // Old config: single deprecated key.
        let (prefix, prefixes) = resolve_mqtt_prefixes(Some("hearthwise"), None);
        assert_eq!(prefix, "hearthwise");
        assert_eq!(prefixes, vec!["hearthwise".to_string()]);
        // No keys at all: default.
        let (prefix, prefixes) = resolve_mqtt_prefixes(None, None);
        assert_eq!(prefix, "homeassistant");
        assert_eq!(prefixes, vec!["homeassistant".to_string()]);
        // Multi-prefix list wins over the single key.
        let list = vec!["hearthwise".to_string(), "homeassistant".to_string()];
        let (prefix, prefixes) = resolve_mqtt_prefixes(Some("homeassistant"), Some(&list));
        assert_eq!(prefixes, list);
        assert_eq!(prefix, "hearthwise");
        // Empty/blank entries dropped, slashes trimmed, duplicates removed.
        let messy = vec![" hearthwise/ ".to_string(), "".to_string(), "homeassistant".to_string(), "hearthwise".to_string()];
        let (_, prefixes) = resolve_mqtt_prefixes(None, Some(&messy));
        assert_eq!(prefixes, vec!["hearthwise".to_string(), "homeassistant".to_string()]);
        // Blank list falls back to the single key.
        let (_, prefixes) = resolve_mqtt_prefixes(Some("homeassistant"), Some(&[]));
        assert_eq!(prefixes, vec!["homeassistant".to_string()]);
    }

    #[test]
    fn entities_override_section_parses_with_defaults() {
        // Old config without an `entities:` section still parses.
        let raw: RawConfig = serde_yml::from_str("listen_addr: x:1\ndata_dir: /tmp\n").unwrap();
        assert!(raw.entities.is_none());
        // New section: both keys optional.
        let raw: RawConfig = serde_yml::from_str(
            "entities:\n  switch.garage_laundry_37:\n    name: Garage Laundry\n    room: Laundry\n  light.kitchen:\n    name: Kitchen Light\n",
        ).unwrap();
        let entities = raw.entities.unwrap();
        assert_eq!(entities["switch.garage_laundry_37"].name.as_deref(), Some("Garage Laundry"));
        assert_eq!(entities["switch.garage_laundry_37"].room.as_deref(), Some("Laundry"));
        assert_eq!(entities["light.kitchen"].name.as_deref(), Some("Kitchen Light"));
        assert_eq!(entities["light.kitchen"].room, None);
    }

    #[test]
    fn legacy_alexa_block_still_parses() {
        // The Alexa skill module was removed, but RawConfig does not use
        // deny_unknown_fields, so an old config file containing an `alexa:`
        // block (the NAS config has one) must still parse: the block is
        // ignored and the rest of the config resolves normally.
        let yaml = "
listen_addr: 0.0.0.0:3000
data_dir: /tmp/hearthwise-legacy-alexa-test
mqtt:
  broker: broker.local:1883
public_url: https://example.invalid
homekit:
  enabled: false
alexa:
  enabled: true
  host: 0.0.0.0
  port: 3001
mcp:
  enabled: false
";
        let raw: RawConfig = serde_yml::from_str(yaml).expect("config with a legacy alexa: block must parse");
        // The alexa block is simply dropped: no field reads it, and the other
        // keys still resolve.
        assert_eq!(raw.listen_addr.as_deref(), Some("0.0.0.0:3000"));
        assert_eq!(raw.data_dir.as_deref(), Some("/tmp/hearthwise-legacy-alexa-test"));
        assert_eq!(raw.mqtt.as_ref().and_then(|m| m.broker.as_deref()), Some("broker.local:1883"));
        assert_eq!(raw.public_url.as_deref(), Some("https://example.invalid"));
        assert_eq!(raw.homekit.as_ref().and_then(|h| h.enabled), Some(false));
        assert_eq!(raw.mcp.as_ref().and_then(|m| m.enabled), Some(false));
    }

    #[test]
    fn extraction_pulls_password() {
        let v = serde_json::json!({"data": {"login": {"password": "hunter2"}}});
        assert_eq!(extract_vault_secret(&v).as_deref(), Some("hunter2"));
        let flat = serde_json::json!({"password": "hunter2"});
        assert_eq!(extract_vault_secret(&flat).as_deref(), Some("hunter2"));
        let empty: Value = serde_json::json!({});
        assert_eq!(extract_vault_secret(&empty), None);
    }
}
