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
    pub fn upsert(&self, entity: Entity) -> StateChange {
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
        let new_state = match value.trim().to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" => EntityState::On,
            "off" | "0" | "false" | "closed" | "lock" => EntityState::Off,
            _ => EntityState::Unknown,
        };
        entity.state = new_state;
        entity.updated_at = now_iso();
        entity.attributes = serde_json::json!({
            "value": numeric.unwrap_or_else(|| value.trim().parse().unwrap_or(0.0)),
            "raw": value,
        });
        // Publish through the installed publisher (if any) — targetValue/set or
        // a discovery command_topic.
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
}
