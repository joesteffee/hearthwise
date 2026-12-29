//! In-memory entity registry: identity, state machine, device/room mapping,
//! and a broadcast of state changes for automation triggers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

/// Entity state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntityState {
    Unknown,
    On,
    Off,
    Unavailable,
}

impl std::fmt::Display for EntityState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EntityState::Unknown => write!(f, "unknown"),
            EntityState::On => write!(f, "on"),
            EntityState::Off => write!(f, "off"),
            EntityState::Unavailable => write!(f, "unavailable"),
        }
    }
}

/// Which platform an entity is registered on (mqtt, module, homekit, ...).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntityPlatform {
    Mqtt,
    Module,
    Homekit,
}

impl std::fmt::Display for EntityPlatform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EntityPlatform::Mqtt => write!(f, "mqtt"),
            EntityPlatform::Module => write!(f, "module"),
            EntityPlatform::Homekit => write!(f, "homekit"),
        }
    }
}

/// Capitalize the first character of each whitespace-separated word, leaving
/// the rest of each word untouched so camelCase names ("LeftGarage") survive.
pub fn title_case_words(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for token in s.split_inclusive(char::is_whitespace) {
        let word = token.trim_end_matches(char::is_whitespace);
        let trailing = &token[word.len()..];
        if word.is_empty() {
            out.push_str(token);
            continue;
        }
        // Leave already-styled words alone (e.g. "kWh", "LeftGarage") so unit
        // casing survives name normalization; title-case plain lowercase words.
        if word.chars().any(|c| c.is_uppercase()) {
            out.push_str(word);
        } else {
            let mut chars = word.chars();
            if let Some(first) = chars.next() {
                out.extend(first.to_uppercase());
                out.push_str(chars.as_str());
            }
        }
        out.push_str(trailing);
    }
    out
}

/// Trailing tokens that are channel/instance ids or measurement noise, not
/// part of a friendly name (e.g. the "37" in `switch.garage_laundry_37`,
/// the "50_value_66818" in `sensor.garage_power_meter_50_value_66818`).
fn strip_trailing_noise_words(words: &mut Vec<&str>) {
    const NOISE: &[&str] = &["value", "level", "currentvalue", "target"];
    while let Some(last) = words.last() {
        let w = last.to_ascii_lowercase();
        let noise = last.chars().all(|c| c.is_ascii_digit()) && !w.is_empty()
            || NOISE.contains(&w.as_str());
        if noise {
            words.pop();
        } else {
            break;
        }
    }
}

/// Layer 3 of the naming resolver: derive a friendly name from an entity id
/// by stripping the domain prefix, dropping trailing `_<nodeid>`/`_<number>`
/// and measurement-noise tokens, replacing `_` with spaces and title-casing.
/// `switch.garage_laundry_37` -> "Garage Laundry".
pub fn derive_name_from_id(entity_id: &str) -> String {
    let local = entity_id.split_once('.').map(|(_, rest)| rest).unwrap_or(entity_id);
    let mut words: Vec<&str> = local.split('_').filter(|w| !w.is_empty()).collect();
    strip_trailing_noise_words(&mut words);
    title_case_words(&words.join(" "))
}

/// The layered name resolver:
/// 1. an explicit per-entity override (yaml `entities:` section) wins;
/// 2. otherwise the name discovered from MQTT (discovery config `name` /
///    zwave payload `nodeName`), normalized (`_` -> space, title-cased);
/// 3. otherwise derived from the entity id.
/// Blank override/discovered values fall through to the next layer.
pub fn resolve_display_name(
    entity_id: &str,
    override_name: Option<&str>,
    discovered_name: Option<&str>,
) -> String {
    if let Some(name) = override_name.map(str::trim).filter(|s| !s.is_empty()) {
        return name.to_string();
    }
    if let Some(name) = discovered_name.map(str::trim).filter(|s| !s.is_empty()) {
        return title_case_words(&name.replace('_', " "));
    }
    derive_name_from_id(entity_id)
}

/// Room/location resolution: explicit override wins over the location
/// discovered from MQTT (zwave `nodeLocation`); `None` when neither exists.
pub fn resolve_room(override_room: Option<&str>, discovered_room: Option<&str>) -> Option<String> {
    if let Some(room) = override_room.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(room.to_string());
    }
    discovered_room
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|room| title_case_words(&room.replace('_', " ")))
}

/// Apply a yaml `entities:` override (name and/or room) to an entity in
/// place. Overrides win over everything; blank override values are ignored.
pub fn apply_entity_overrides(
    entity: &mut Entity,
    overrides: &HashMap<String, crate::config::EntityOverride>,
) {
    let Some(o) = overrides.get(&entity.id) else {
        return;
    };
    if let Some(name) = o.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        entity.display_name = name.to_string();
    }
    if let Some(room) = o.room.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        entity.room = Some(room.to_string());
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entity {
    pub id: String,
    pub display_name: String,
    pub platform: EntityPlatform,
    pub state: EntityState,
    pub attributes: serde_json::Value,
    pub device_id: Option<String>,
    pub room: Option<String>,
    pub unit: Option<String>,
    pub updated_at: String,
    /// Full topic path from which state was observed (for targetValue/set).
    pub topic_path: Option<String>,
}

impl Entity {
    pub fn new(id: &str, display_name: &str, platform: EntityPlatform) -> Entity {
        Entity {
            id: id.to_string(),
            display_name: display_name.to_string(),
            platform,
            state: EntityState::Unknown,
            attributes: serde_json::Value::Null,
            device_id: None,
            room: None,
            unit: None,
            updated_at: now_iso(),
            topic_path: None,
        }
    }

    /// The raw value label to use in relays/metrics (e.g. "on", "off", "12.5").
    pub fn value_display(&self) -> String {
        if let Some(raw) = self.attributes.get("raw").and_then(|v| v.as_str()) {
            return raw.to_string();
        }
        if let Some(n) = self.numeric_value() {
            return format!("{n}");
        }
        self.state.to_string()
    }

    /// Last numeric value held, if any (for metrics/history aggregation).
    pub fn numeric_value(&self) -> Option<f64> {
        self.attributes
            .get("value")
            .and_then(|v| match v {
                serde_json::Value::Number(n) => n.as_f64(),
                serde_json::Value::String(s) => s.trim().parse().ok(),
                _ => None,
            })
    }
}

/// A single state-change event, broadcast to automation triggers and module
/// subscribers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateChange {
    pub entity_id: String,
    pub old: EntityState,
    pub new: EntityState,
    /// Raw value as observed/set.
    pub value: String,
    pub unit: Option<String>,
    pub ts: OffsetDateTime,
}

/// Helper to a publisher: when `Entities::set` fires, this is called with the
/// target entity and value so the MQTT publisher can re-publish targetValue/set.
pub trait CommandPublisher: Send + Sync + 'static {
    /// Called by `Entities::set` with the entity's topic path plus its
    /// attributes so implementations can route to a discovery `command_topic`
    /// or a zwavejs2mqtt `targetValue/set` sibling.
    fn publish_command(
        &self,
        entity_id: &str,
        value: &str,
        topic_path: Option<&str>,
        attributes: &serde_json::Value,
    );
}

/// The registry. Cheap to wrap in `Arc`; interior mutability via Mutex.
pub struct Entities {
    inner: Mutex<HashMap<String, Entity>>,
    notify: tokio::sync::broadcast::Sender<StateChange>,
    publisher: Mutex<Option<Arc<dyn CommandPublisher>>>,
}

impl Entities {
    pub fn new() -> Self {
        let (notify, _) = tokio::sync::broadcast::channel(256);
        Entities {
            inner: Mutex::new(HashMap::new()),
            notify,
            publisher: Mutex::new(None),
        }
    }

    /// Install a publisher that will be called by `set`.
    pub fn set_publisher(&self, publisher: Arc<dyn CommandPublisher>) {
        *self.publisher.lock().unwrap() = Some(publisher);
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<StateChange> {
        self.notify.subscribe()
    }

    /// Clone of the broadcast sender used for state-change notifications.
    /// HomeKit mirrors registry state into the bridge via this sender.
    pub fn state_sender(&self) -> tokio::sync::broadcast::Sender<StateChange> {
        self.notify.clone()
    }

    /// Insert or update an entity from an observed MQTT/module state.
    /// `platform` may be inferred; callers decide.
    pub fn upsert(&self, mut entity: Entity) -> StateChange {
        // Every accepted observation refreshes liveness, including numeric
        // sensors whose EntityState stays Unknown (their reading lives in
        // `attributes.value`).
        entity.updated_at = now_iso();
        let mut changed = false;
        let mut old_state = EntityState::Unknown;
        {
            let mut map = self.inner.lock().unwrap();
            match map.get(&entity.id) {
                Some(prev) => {
                    old_state = prev.state;
                    changed = prev.state != entity.state
                        || prev.attributes != entity.attributes
                        || prev.unit != entity.unit;
                }
                // First observation of this entity — always broadcast so
                // subscribers (e.g. the HomeKit mirror) can register it.
                None => changed = true,
            }
            map.insert(entity.id.clone(), entity.clone());
        }
        let change = StateChange {
            entity_id: entity.id.clone(),
            old: old_state,
            new: entity.state,
            value: entity_value_label(&entity),
            unit: entity.unit.clone(),
            ts: OffsetDateTime::now_utc(),
        };
        if changed {
            let _ = self.notify.send(change.clone());
        }
        change
    }

    /// List all known entities (sorted by id).
    pub fn list(&self) -> Vec<Entity> {
        let mut v: Vec<Entity> = self.inner.lock().unwrap().values().cloned().collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }

    /// Get a single entity.
    pub fn get(&self, id: &str) -> Option<Entity> {
        self.inner.lock().unwrap().get(id).cloned()
    }

    /// Number of known entities.
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Set an entity to a command value ("on", "off", or a number).
    /// Returns an error if the entity is unknown.
    pub fn set(&self, id: &str, value: &str) -> Result<Entity, EntityError> {
        let mut entity = self.get(id).ok_or(EntityError::UnknownEntity(id.to_string()))?;
        let old_state = entity.state;
        let numeric = value.trim().parse::<f64>().ok();
        let is_light = id.starts_with("light.");
        let new_state = match value.trim().to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" => EntityState::On,
            "off" | "0" | "false" | "closed" | "lock" => EntityState::Off,
            // A numeric command on a light is a brightness level, not an
            // unknown state: HAP writes Brightness (0-100) on its own, and
            // without this the entity went `Unknown`, so the mapper emitted
            // On=false and the light showed as off at whatever percentage.
            _ if is_light && numeric.is_some() => {
                if numeric.unwrap_or(0.0) > 0.0 { EntityState::On } else { EntityState::Off }
            }
            // Covers/climate take numeric writes too (position, setpoint).
            // Those carry no on/off meaning, so the state must be left alone
            // rather than being reset to Unknown.
            _ if numeric.is_some() => entity.state,
            _ => EntityState::Unknown,
        };
        entity.state = new_state;
        entity.updated_at = now_iso();
        // Merge the new value/raw into the existing attributes instead of
        // replacing the whole object: command_topic/config/brightness/
        // device_class/state_topic/... must survive a set() so the HAP mapper
        // and the MQTT command router keep working.
        if !entity.attributes.is_object() {
            entity.attributes = serde_json::json!({});
        }
        entity.attributes["value"] =
            serde_json::json!(numeric.unwrap_or_else(|| value.trim().parse().unwrap_or(0.0)));
        entity.attributes["raw"] = serde_json::Value::String(value.to_string());
        // Keep `brightness` in step with a level command. The HAP mapper only
        // emits the Brightness characteristic from this attribute, so leaving
        // it stale means the controller reads back the old percentage (and a
        // freshly-registered light has no Brightness characteristic at all).
        if is_light {
            if let Some(level) = numeric {
                entity.attributes["brightness"] =
                    serde_json::json!(level.clamp(0.0, 255.0) as u64);
            }
        }
        // Publish with the merged attributes FIRST, then persist, so the
        // publisher never sees the pre-merge (attribute-destroying) view.
        if let Some(publisher) = self.publisher.lock().unwrap().clone() {
            let topic = entity.topic_path.clone();
            let attributes = entity.attributes.clone();
            publisher.publish_command(&entity.id, value, topic.as_deref(), &attributes);
        }
        let mut map = self.inner.lock().unwrap();
        map.insert(entity.id.clone(), entity.clone());
        let change = StateChange {
            entity_id: entity.id.clone(),
            old: old_state,
            new: new_state,
            value: value.to_string(),
            unit: entity.unit.clone(),
            ts: OffsetDateTime::now_utc(),
        };
        let _ = self.notify.send(change);
        Ok(entity)
    }
}

fn entity_value_label(e: &Entity) -> String {
    e.numeric_value()
        .map(|n| format!("{n}"))
        .unwrap_or_else(|| e.state.to_string())
}

fn now_iso() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EntityError {
    #[error("unknown entity: {0}")]
    UnknownEntity(String),
}

impl Default for Entities {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upsert_and_get() {
        let e = Entities::new();
        let mut entity = Entity::new("switch.stairs", "Stairs", EntityPlatform::Mqtt);
        entity.state = EntityState::On;
        e.upsert(entity);
        let got = e.get("switch.stairs").unwrap();
        assert_eq!(got.state, EntityState::On);
        assert_eq!(e.len(), 1);
    }

    #[test]
    fn set_unknown_is_an_error() {
        let e = Entities::new();
        assert!(matches!(
            e.set("switch.nope", "on"),
            Err(EntityError::UnknownEntity(_))
        ));
    }

    #[test]
    fn set_on_light_publishes() {
        struct StdoutPub;
        impl CommandPublisher for StdoutPub {
            fn publish_command(
                &self,
                _entity_id: &str,
                _value: &str,
                _topic: Option<&str>,
                _attributes: &serde_json::Value,
            ) {
            }
        }
        let e = Entities::new();
        e.set_publisher(Arc::new(StdoutPub));
        let mut entity = Entity::new("light.stairs", "Stairs", EntityPlatform::Mqtt);
        entity.state = EntityState::Off;
        e.upsert(entity);
        let got = e.set("light.stairs", "on").unwrap();
        assert_eq!(got.state, EntityState::On);
    }

    #[test]
    fn set_merges_attributes_instead_of_replacing_them() {
        let e = Entities::new();
        let mut entity = Entity::new("cover.left_garage", "Left Garage", EntityPlatform::Mqtt);
        entity.state = EntityState::Off;
        entity.attributes = serde_json::json!({
            "command_topic": "~/command/door",
            "config": { "~": "LeftGarage", "payload_open": "OPEN", "payload_close": "CLOSE" },
            "brightness": 42,
            "device_class": "garage",
        });
        e.upsert(entity);

        let got = e.set("cover.left_garage", "open").unwrap();

        // value/raw are updated by set() ...
        assert_eq!(got.attributes["raw"].as_str(), Some("open"));
        assert_eq!(got.attributes["value"].as_f64(), Some(0.0));
        // ... while the routing/metadata keys survive untouched.
        assert_eq!(got.attributes["command_topic"].as_str(), Some("~/command/door"));
        assert_eq!(got.attributes["config"]["~"].as_str(), Some("LeftGarage"));
        assert_eq!(got.attributes["brightness"].as_u64(), Some(42));
        assert_eq!(got.attributes["device_class"].as_str(), Some("garage"));
    }

    #[test]
    fn brightness_write_updates_attribute_and_keeps_light_on() {
        // HAP writes Brightness on its own (no separate On write). The entity
        // must stay `on` and the `brightness` attribute the mapper reads must
        // follow, otherwise the Home app shows "off at 60%".
        let e = Entities::new();
        let mut entity = Entity::new("light.kitchen", "Kitchen", EntityPlatform::Mqtt);
        entity.state = EntityState::On;
        entity.attributes = serde_json::json!({"brightness": 10, "topic_path": "x/y"});
        e.upsert(entity);

        let got = e.set("light.kitchen", "60").unwrap();
        assert_eq!(got.state, EntityState::On);
        assert_eq!(got.attributes["brightness"].as_u64(), Some(60));
        assert_eq!(got.attributes["value"].as_f64(), Some(60.0));

        // A level of 0 means off, not "unknown".
        let got = e.set("light.kitchen", "0").unwrap();
        assert_eq!(got.state, EntityState::Off);
        assert_eq!(got.attributes["brightness"].as_u64(), Some(0));
    }

    #[test]
    fn numeric_write_on_a_non_light_keeps_the_state() {
        // Covers/climate write numbers too (position, setpoint); those must not
        // be turned into On/Off by the light rule.
        let e = Entities::new();
        let mut entity = Entity::new("cover.left_garage", "Left Garage", EntityPlatform::Mqtt);
        entity.state = EntityState::On;
        entity.attributes = serde_json::json!({"command_topic": "~/command/door"});
        e.upsert(entity);

        let got = e.set("cover.left_garage", "50").unwrap();
        assert_eq!(got.state, EntityState::On);
        assert!(got.attributes.get("brightness").is_none());
        assert_eq!(got.attributes["command_topic"].as_str(), Some("~/command/door"));
    }

    #[test]
    fn derive_name_from_id_strips_domain_suffix_and_title_cases() {
        // The motivating case: zwave node switch shown as its raw entity id.
        assert_eq!(derive_name_from_id("switch.garage_laundry_37"), "Garage Laundry");
        assert_eq!(derive_name_from_id("light.man_cave_38"), "Man Cave");
        // Noise stripping is trailing-only by design (spec: strip a trailing
        // `_<nodeid>`/`_<number>` suffix): a channel number mid-id stays,
        // which is safer than eating meaningful words.
        assert_eq!(derive_name_from_id("cover.left_garage_39_door"), "Left Garage 39 Door");
        assert_eq!(derive_name_from_id("binary_sensor.garage_garage_inside_door_48_door_window"), "Garage Garage Inside Door 48 Door Window");
        // Multiple trailing noise tokens are stripped.
        assert_eq!(
            derive_name_from_id("sensor.garage_power_meter_50_value_66818"),
            "Garage Power Meter"
        );
        // Ids without a domain or with no numeric suffix still work.
        assert_eq!(derive_name_from_id("garage_laundry_37"), "Garage Laundry");
        assert_eq!(derive_name_from_id("sensor.outside_temperature"), "Outside Temperature");
    }

    #[test]
    fn resolve_display_name_layering() {
        // Layer 1: explicit override wins over a discovered name.
        assert_eq!(
            resolve_display_name("switch.garage_laundry_37", Some("Garage Laundry"), Some("garage laundry")),
            "Garage Laundry"
        );
        // Blank override falls through to layer 2.
        assert_eq!(
            resolve_display_name("switch.garage_laundry_37", Some("  "), Some("garage_laundry")),
            "Garage Laundry"
        );
        // Layer 2: discovered zwave node name, underscores -> spaces, title-cased.
        assert_eq!(resolve_display_name("switch.x_37", None, Some("joe nightstand")), "Joe Nightstand");
        // Layer 2 discovery names keep intentional casing.
        assert_eq!(resolve_display_name("cover.left_garage_39", None, Some("LeftGarage Door")), "LeftGarage Door");
        // Layer 3: no override, no discovered name -> derived from the id.
        assert_eq!(resolve_display_name("switch.garage_laundry_37", None, None), "Garage Laundry");
        // Blank discovered name falls through to derivation.
        assert_eq!(resolve_display_name("switch.garage_laundry_37", None, Some("")), "Garage Laundry");
    }

    #[test]
    fn resolve_room_prefers_override_then_discovered() {
        assert_eq!(resolve_room(Some("Laundry"), Some("master bedroom")).as_deref(), Some("Laundry"));
        assert_eq!(resolve_room(None, Some("master bedroom")).as_deref(), Some("Master Bedroom"));
        assert_eq!(resolve_room(None, Some("master_bedroom")).as_deref(), Some("Master Bedroom"));
        assert_eq!(resolve_room(Some(""), Some("master bedroom")).as_deref(), Some("Master Bedroom"));
        assert_eq!(resolve_room(None, None), None);
        assert_eq!(resolve_room(None, Some("  ")), None);
    }

    #[test]
    fn apply_entity_overrides_sets_name_and_room() {
        let mut overrides = HashMap::new();
        overrides.insert(
            "switch.garage_laundry_37".to_string(),
            crate::config::EntityOverride {
                name: Some("Garage Laundry".to_string()),
                room: Some("Laundry".to_string()),
            },
        );
        let mut entity = Entity::new("switch.garage_laundry_37", "garage laundry", EntityPlatform::Mqtt);
        apply_entity_overrides(&mut entity, &overrides);
        assert_eq!(entity.display_name, "Garage Laundry");
        assert_eq!(entity.room.as_deref(), Some("Laundry"));
        // Entities without an override are untouched.
        let mut other = Entity::new("sensor.other_1", "Other", EntityPlatform::Mqtt);
        apply_entity_overrides(&mut other, &overrides);
        assert_eq!(other.display_name, "Other");
        assert_eq!(other.room, None);
    }

    #[test]
    fn title_case_words_keeps_camel_case() {
        assert_eq!(title_case_words("garage laundry"), "Garage Laundry");
        assert_eq!(title_case_words("LeftGarage Door"), "LeftGarage Door");
        assert_eq!(title_case_words("master bedroom"), "Master Bedroom");
        assert_eq!(title_case_words("Power Meter Consumption kWh"), "Power Meter Consumption kWh");
        assert_eq!(title_case_words(""), "");
    }
}
