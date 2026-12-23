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

use crate::ramps::{RampDirection, RampSpec, MAX_BRIGHTNESS_PERCENT};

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
            expose: vec![
                "switch.*".to_string(),
                "light.*".to_string(),
                "cover.*".to_string(),
                "sensor.*".to_string(),
                "binary_sensor.*".to_string(),
            ],
            max_devices: 48,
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

/// Location for solar calculations (sunrise/sunset triggers).
#[derive(Debug, Clone, Copy)]
pub struct LocationConfig {
    pub latitude: f64,
    pub longitude: f64,
}

impl Default for LocationConfig {
    fn default() -> Self {
        Self {
            latitude: 37.7749,  // San Francisco, CA
            longitude: -122.4194,
        }
    }
}

/// One virtual "ramp" switch, from the yaml `ramps:` list.
///
/// A ramp is a switch whose `on` edge starts a timed brightness walk on a
/// light entity; the switch then clears itself. This is hearthwise's native
/// replacement for Home Assistant `mode: restart` + `repeat count:` + `delay`
/// automations, which the yaml automation subset cannot express (see
/// `crate::ramps`). The ramp itself is defined in
/// [`hearthwise::ramps::RampSpec`]; this struct is only the yaml view.
///
/// Durations are whole seconds and are stored as `Duration`s. A ramp level is
/// a **percent 0..=100** — the same unit HAP Brightness and HA's
/// `brightness_step_pct` use (see the `ramps` module docs).
#[derive(Debug, Clone, Default)]
pub struct RampsConfig {
    /// Master switch. `false` registers nothing and spawns nothing.
    pub enabled: bool,
    /// The configured ramps.
    pub specs: Vec<RampSpec>,
}

impl RampsConfig {
    /// Nothing to run: the daemon must leave ramps alone.
    pub fn is_empty(&self) -> bool {
        !self.enabled || self.specs.is_empty()
    }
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
    /// Location for solar calculations (yaml `latitude`/`longitude`).
    pub location: LocationConfig,
    /// Virtual ramp switches (yaml `ramps:`). Absent section => the built-in
    /// Kids Room ramps; an empty list => no ramps at all.
    pub ramps: RampsConfig,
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
    latitude: Option<f64>,
    longitude: Option<f64>,
    /// `None` when the whole `ramps:` section is absent (=> built-in ramps);
    /// `Some` with an empty list when it is present but empty (=> no ramps).
    ramps: Option<RawRamps>,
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

/// Raw `ramps:` section. `enabled` defaults to `true` when the section exists
/// (listing ramps means wanting them); `ramps` defaults to the empty list.
#[derive(Debug, Clone, Default, Deserialize)]
struct RawRamps {
    enabled: Option<bool>,
    ramps: Option<Vec<RawRamp>>,
}

/// Raw single ramp entry. Every field is optional so a typo cannot take the
/// daemon down: unresolved entries are dropped with a warning in
/// `Config::from_raw` rather than failing the whole config.
#[derive(Debug, Clone, Default, Deserialize)]
struct RawRamp {
    /// Stable id used in logs; defaults to the switch entity id.
    name: Option<String>,
    /// Entity id of the trigger switch (required).
    switch: Option<String>,
    /// Entity id of the light the ramp drives (required).
    light: Option<String>,
    /// `up` / `down` (aliases `sunrise` / `sunset`). Required.
    direction: Option<String>,
    /// Number of steps (required).
    steps: Option<u16>,
    /// Seconds between steps (default 0).
    step_delay_secs: Option<u64>,
    /// Starting percent. For `up` it is the floor the ramp climbs from
    /// (default 0); for `down` it is the fallback used when the light carries
    /// no brightness yet (default 20).
    start_percent: Option<u8>,
    /// Seconds to wait after the last step, before the light goes off (down
    /// ramps) and before the switch self-clears (default 0).
    end_delay_secs: Option<u64>,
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
                vec![
                    "switch.*".to_string(),
                    "light.*".to_string(),
                    "cover.*".to_string(),
                    "sensor.*".to_string(),
                    "binary_sensor.*".to_string(),
                ]
            }),
            max_devices: matter_raw.max_devices.unwrap_or(48),
        };

        let automations = raw.automations.unwrap_or_default();
        let automations_file = automations.file.clone()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("automations.yaml"));

        let history = raw.history.unwrap_or_default();

        let modules = raw.modules.unwrap_or_default();
        let ramps = resolve_ramps(raw.ramps.as_ref());

        // Location for solar calculations (defaults to San Francisco)
        let location = LocationConfig {
            latitude: raw.latitude.unwrap_or(37.7749),
            longitude: raw.longitude.unwrap_or(-122.4194),
        };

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
            location,
            ramps,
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

/// Default starting level when a ramp omits `start_percent`: an up ramp climbs
/// from darkness; a down ramp needs a non-zero floor to have anything to dim.
const DEFAULT_START_UP: u8 = 0;
const DEFAULT_START_DOWN: u8 = 20;

/// Resolve the yaml `ramps:` section into a [`RampsConfig`].
///
/// Three cases, and the difference matters:
///
/// * **Section absent** (`None`) — ramps are on, with the two built-in Kids
///   Room ramps (`crate::ramps::builtin_specs`). Configs that never mention
///   ramps keep working unchanged, so the ramps are native with no yaml edit on
///   the NAS.
/// * **Section present but empty** (`ramps: []`) — honoured literally: no
///   ramps. Someone who writes the section and leaves it empty has said "none",
///   so the built-ins are not injected behind their back.
/// * **Section present with entries** — exactly those ramps; built-ins are not
///   added, so a non-empty list replaces the defaults.
///
/// Individual entries that cannot be resolved (missing `switch`/`light`, an
/// unknown `direction`, `steps: 0`, an over-range `start_percent`) are dropped
/// with a warning instead of failing the config load: one bad ramp must not stop
/// the daemon. `ramps.enabled` defaults to `true` when the section is present.
fn resolve_ramps(raw: Option<&RawRamps>) -> RampsConfig {
    let Some(raw) = raw else {
        return RampsConfig {
            enabled: true,
            specs: crate::ramps::builtin_specs(),
        };
    };
    let enabled = raw.enabled.unwrap_or(true);
    let mut specs: Vec<RampSpec> = Vec::new();
    for entry in raw.ramps.iter().flatten() {
        match resolve_ramp(entry) {
            Ok(spec) => specs.push(spec),
            Err(reason) => tracing::warn!("ramps: ignoring entry: {reason}"),
        }
    }
    RampsConfig { enabled, specs }
}

/// Turn one yaml ramp entry into a [`RampSpec`], or explain why it cannot be
/// used. Never panics; the caller decides whether to skip the entry.
fn resolve_ramp(entry: &RawRamp) -> Result<RampSpec, String> {
    let switch_entity_id = entry
        .switch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "`switch:` entity id is required")?
        .to_string();
    let light_entity_id = entry
        .light
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!("ramp on {switch_entity_id}: `light:` entity id is required")
        })?
        .to_string();
    let direction_raw = entry
        .direction
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!("ramp on {switch_entity_id}: `direction:` is required (up or down)")
        })?;
    let direction = RampDirection::parse(direction_raw).ok_or_else(|| {
        format!(
            "ramp on {switch_entity_id}: unknown direction {direction_raw:?} (expected up or down)"
        )
    })?;
    let steps = entry
        .steps
        .filter(|n| *n > 0)
        .ok_or_else(|| {
            format!("ramp on {switch_entity_id}: `steps:` must be greater than 0")
        })?;

    // Defaults differ by direction (see DEFAULT_START_*). An explicit value is
    // taken as-is; a value above the percent ceiling is rejected here so the
    // same rule cannot silently become a saturating no-op ramp.
    let start_percent = match direction {
        RampDirection::Up => entry.start_percent.unwrap_or(DEFAULT_START_UP),
        RampDirection::Down => entry.start_percent.unwrap_or(DEFAULT_START_DOWN),
    };
    if start_percent > MAX_BRIGHTNESS_PERCENT {
        return Err(format!(
            "ramp on {switch_entity_id}: start_percent {start_percent} exceeds {MAX_BRIGHTNESS_PERCENT}"
        ));
    }

    let name = entry
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    // No `name:` -> the entity id title-cased, which is what the registry would
    // derive anyway (and what Apple Home shows).
    let display_name = name
        .map(str::to_string)
        .unwrap_or_else(|| crate::entities::derive_name_from_id(&switch_entity_id));
    let id = name
        .map(str::to_string)
        // `name:` doubles as the log identifier; the switch entity id stays the
        // authoritative trigger either way.
        .unwrap_or_else(|| switch_entity_id.clone());

    Ok(RampSpec {
        id,
        switch_entity_id,
        light_entity_id,
        display_name,
        direction,
        steps,
        step_delay: std::time::Duration::from_secs(entry.step_delay_secs.unwrap_or(0)),
        start_percent,
        end_delay: std::time::Duration::from_secs(entry.end_delay_secs.unwrap_or(0)),
    })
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
            ramps: RampsConfig::default(),
            location: LocationConfig::default(),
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
        assert_eq!(
            m.expose,
            vec![
                "switch.*",
                "light.*",
                "cover.*",
                "sensor.*",
                "binary_sensor.*"
            ]
        );
        assert_eq!(m.max_devices, 48);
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
            ramps: RampsConfig::default(),
            location: LocationConfig::default(),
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

    // -- ramps ---------------------------------------------------------------

    /// A config that mentions ramps, parsed straight into `RawConfig` and
    /// resolved. Mirrors the yaml shape the NAS would use.
    const RAMPS_YAML: &str = "
listen_addr: 0.0.0.0:3000
data_dir: /tmp/hearthwise-ramps-test
mqtt:
  broker: broker.local:1883
ramps:
  enabled: true
  ramps:
    - name: kids_room_sunrise
      switch: switch.virtual_kids_room_sunrise
      light: light.kids_room_38
      direction: up
      steps: 20
      step_delay_secs: 45
      start_percent: 0
    - name: kids_room_sunset
      switch: switch.virtual_kids_room_sunset
      light: light.kids_room_38
      direction: down
      steps: 6
      step_delay_secs: 225
      start_percent: 20
      end_delay_secs: 120
";

    #[tokio::test]
    async fn ramps_section_round_trips() {
        use std::time::Duration;
        let raw: RawConfig = serde_yml::from_str(RAMPS_YAML).expect("ramps section must parse");
        let cfg = Config::from_raw(raw).await.expect("config must resolve");
        assert!(cfg.ramps.enabled);
        assert_eq!(cfg.ramps.specs.len(), 2);

        let sunrise = &cfg.ramps.specs[0];
        assert_eq!(sunrise.id, "kids_room_sunrise");
        assert_eq!(sunrise.switch_entity_id, "switch.virtual_kids_room_sunrise");
        assert_eq!(sunrise.light_entity_id, "light.kids_room_38");
        assert_eq!(sunrise.display_name, "kids_room_sunrise");
        assert_eq!(sunrise.direction, RampDirection::Up);
        assert_eq!(sunrise.steps, 20);
        assert_eq!(sunrise.step_delay, Duration::from_secs(45));
        assert_eq!(sunrise.start_percent, 0);
        assert_eq!(sunrise.end_delay, Duration::ZERO);

        let sunset = &cfg.ramps.specs[1];
        assert_eq!(sunset.switch_entity_id, "switch.virtual_kids_room_sunset");
        assert_eq!(sunset.direction, RampDirection::Down);
        assert_eq!(sunset.steps, 6);
        assert_eq!(sunset.step_delay, Duration::from_secs(225));
        assert_eq!(sunset.start_percent, 20);
        assert_eq!(sunset.end_delay, Duration::from_secs(120));

        // Both resolved specs must survive the runtime validator too, so the
        // yaml shape and the runner can never drift apart.
        for spec in &cfg.ramps.specs {
            assert!(
                crate::ramps::validate_spec(spec).is_ok(),
                "resolved ramp {:?} must be valid", spec.id
            );
        }

    }

    #[tokio::test]
    async fn config_without_a_ramps_key_still_parses() {
        // The pre-ramps config shape: no `ramps:` section at all. It must parse
        // (existing configs are unaffected) and must resolve to the built-in
        // Kids Room ramps.
        let raw: RawConfig = serde_yml::from_str(
            "listen_addr: 0.0.0.0:3000\ndata_dir: /tmp/hearthwise-no-ramps-test\nmqtt:\n  broker: broker.local:1883\nhomekit:\n  enabled: false\n",
        )
        .expect("a config without a ramps: key must parse");
        assert!(raw.ramps.is_none(), "the ramps key must stay absent");
        let cfg = Config::from_raw(raw).await.expect("config must resolve");
        assert!(cfg.ramps.enabled);
        assert_eq!(cfg.ramps.specs.len(), 2);
        assert_eq!(
            cfg.ramps.specs[0].switch_entity_id,
            "switch.virtual_kids_room_sunrise"
        );
        assert_eq!(
            cfg.ramps.specs[1].switch_entity_id,
            "switch.virtual_kids_room_sunset"
        );
    }

    #[tokio::test]
    async fn an_empty_ramps_list_means_no_ramps() {
        // `ramps:` present but empty is a deliberate "none": the built-ins must
        // NOT be injected behind the user's back.
        let raw: RawConfig = serde_yml::from_str(
            "listen_addr: x:1\ndata_dir: /tmp\nmqtt:\n  broker: b\nramps:\n  enabled: true\n  ramps: []\n",
        )
        .expect("an empty ramps list must parse");
        let cfg = Config::from_raw(raw).await.expect("config must resolve");
        assert!(cfg.ramps.enabled);
        assert!(cfg.ramps.specs.is_empty());
        assert!(cfg.ramps.is_empty(), "no specs means nothing to run");
    }

    #[tokio::test]
    async fn ramps_defaults_and_disabled_flag() {
        use std::time::Duration;
        // Section present, only `enabled: false`: no entries, nothing runs.
        let raw: RawConfig = serde_yml::from_str("listen_addr: x:1\ndata_dir: /tmp\nmqtt:\n  broker: b\nramps:\n  enabled: false\n").unwrap();
        let cfg = Config::from_raw(raw).await.unwrap();
        assert!(!cfg.ramps.enabled);
        assert!(cfg.ramps.is_empty());

        // Entries with no `name:` get the switch entity id as id and the
        // title-cased entity id as display name; missing delays default to 0;
        // a down ramp with no start_percent gets the non-zero default.
        let raw: RawConfig = serde_yml::from_str(
            "listen_addr: x:1\ndata_dir: /tmp\nmqtt:\n  broker: b\nramps:\n  ramps:\n    - switch: switch.hall_ramp\n      light: light.hall\n      direction: down\n      steps: 4\n",
        )
        .unwrap();
        let cfg = Config::from_raw(raw).await.unwrap();
        assert_eq!(cfg.ramps.specs.len(), 1);
        let spec = &cfg.ramps.specs[0];
        assert_eq!(spec.id, "switch.hall_ramp");
        assert_eq!(spec.display_name, "Hall Ramp");
        assert_eq!(spec.start_percent, DEFAULT_START_DOWN);
        assert_eq!(spec.step_delay, Duration::ZERO);
        assert_eq!(spec.end_delay, Duration::ZERO);
    }

    #[tokio::test]
    async fn a_bad_ramp_entry_is_dropped_not_fatal() {
        // One unusable entry must not stop the daemon: the good ramp survives,
        // the bad ones are dropped.
        let raw: RawConfig = serde_yml::from_str(
            "listen_addr: x:1\ndata_dir: /tmp\nmqtt:\n  broker: b\nramps:\n  ramps:\n    - switch: switch.no_light\n      direction: up\n      steps: 3\n    - switch: switch.bad_dir\n      light: light.x\n      direction: sideways\n      steps: 3\n    - switch: switch.zero_steps\n      light: light.x\n      direction: up\n      steps: 0\n    - switch: switch.good\n      light: light.x\n      direction: up\n      steps: 3\n",
        )
        .unwrap();
        let cfg = Config::from_raw(raw).await.expect("config must resolve despite bad ramps");
        assert_eq!(cfg.ramps.specs.len(), 1);
        assert_eq!(cfg.ramps.specs[0].switch_entity_id, "switch.good");
        // The bad entries must not have created phantom entities either.
        assert!(crate::ramps::validate_spec(&cfg.ramps.specs[0]).is_ok());
    }
}
