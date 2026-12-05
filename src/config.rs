//! Configuration loading + vault:// secret resolution.
//!
//! Raw config is read as a serde_yml Value so missing/optional keys degrade
//! gracefully; required keys (listen_addr, data_dir, mqtt.broker) fail loudly.
//! Secrets referenced as `vault://<item-id>` are resolved by POSTing to the
//! Vaultwarden API (https://vault.somewhat.me/api/object/<item-id>) with the
//! caller's bearer token (env `VAULT_API_TOKEN`, else file `/secrets/vault_token`).
//! Any vault failure logs a warning and leaves the value `None` (fail-closed);
//! resolved secrets are never logged.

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
    pub prefix: String,
    pub relay_to_broker: bool,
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

#[derive(Debug, Clone)]
pub struct AlexaConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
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
    pub public_url: Option<String>,
    pub homekit: HomekitConfig,
    pub alexa: AlexaConfig,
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
    public_url: Option<String>,
    homekit: Option<RawHomekit>,
    alexa: Option<RawAlexa>,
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
    prefix: Option<String>,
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
struct RawAlexa {
    enabled: Option<bool>,
    host: Option<String>,
    port: Option<u16>,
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
                prefix: raw_mqtt.prefix.unwrap_or_else(|| "homeassistant".to_string()),
                relay_to_broker: raw_mqtt.relay_to_broker.unwrap_or(true),
            },
            public_url: raw.public_url.filter(|s| !s.trim().is_empty()),
            homekit: HomekitConfig {
                enabled: homekit.enabled.unwrap_or(false),
                service_name: homekit.service_name.unwrap_or_else(|| "Hearthwise".to_string()),
                host: homekit.host.unwrap_or_else(|| "0.0.0.0".to_string()),
                port: homekit.port.unwrap_or(51826),
                expose: homekit_expose,
            },
            alexa: AlexaConfig {
                enabled: raw.alexa.as_ref().and_then(|a| a.enabled).unwrap_or(false),
                host: raw.alexa.as_ref().and_then(|a| a.host.clone()).unwrap_or_else(|| "0.0.0.0".to_string()),
                port: raw.alexa.as_ref().and_then(|a| a.port).unwrap_or(3001),
            },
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
            mqtt: MqttConfig { broker: "b".to_string(), username: None, password: None, prefix: "homeassistant".to_string(), relay_to_broker: true },
            public_url: None,
            homekit: HomekitConfig { enabled: false, service_name: "t".to_string(), host: "0.0.0.0".to_string(), port: 51826, expose: vec!["switch.*".to_string()] },
            alexa: AlexaConfig { enabled: false, host: "0.0.0.0".to_string(), port: 3001 },
            mcp: McpConfig { enabled: false, path: "/mcp".to_string() },
            automations: AutomationsConfig { enabled: false, file: PathBuf::from("automations.yaml"), auto_migrate: false },
            history: HistoryConfig { raw_days: 13, rollup_days: 1825 },
            modules: ModulesConfig::default(),
        };
        assert!(cfg.homekit_exposes("switch.stairs"));
        assert!(!cfg.homekit_exposes("sensor.garage"));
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
