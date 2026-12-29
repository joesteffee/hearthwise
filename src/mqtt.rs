//! MQTT worker: subscribes `<prefix>/#`, updates the entities registry on every
//! message, and re-publishes commands issued via `Entities::set`
//! (targetValue/set under the same prefix path).
//!
//! Two topic shapes are accepted:
//! - Old: `<prefix>/<node>/<node>/<channel_id>/<value_id>/currentValue`
//!   (or a single-part node variant). Parsed as before; payload-driven
//!   switch/sensor classification, `<kind>.<node>` entity ids.
//! - New: `<prefix>/<nodeLocation>/<nodeName>/<channel_id>/<endpoint>/<property>`
//!   or `<prefix>/<nodeLocation>/<nodeName>/<channel_id>/<endpoint>/<property>/<propertyKey>`
//!   (each may omit the location for single-part nodes).
//!
//! Payloads are JSON `{"time": <ms>, "value": <number|bool|string>,
//! "nodeName": "...", "nodeLocation": "..."}`, or plain text for older paths.

use std::sync::Arc;
use std::time::Duration;

use rumqttc::{AsyncClient, Event, MqttOptions, QoS};
use secrecy::ExposeSecret;
use serde_json::Value;
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, info, warn};

use crate::config::MqttConfig;
use crate::entities::{
    apply_entity_overrides, resolve_display_name, resolve_room, CommandPublisher, Entity,
    EntityPlatform, EntityState, Entities, StateChange,
};

/// A single command to publish to the broker (set or relay).
#[derive(Debug, Clone)]
pub struct MqttCommand {
    pub topic: String,
    pub payload: String,
    pub retain: bool,
}

/// Command publisher used by `Entities` so a `set()` sends targetValue/set.
#[derive(Debug, Clone)]
pub struct MqttCommandPublisher {
    tx: mpsc::UnboundedSender<MqttCommand>,
}

impl MqttCommandPublisher {
    pub fn new(tx: mpsc::UnboundedSender<MqttCommand>) -> Self {
        Self { tx }
    }
}

/// Highest level a Z-Wave Multilevel Switch (CC 38) accepts. The command class
/// defines levels as 0..=99, with 99 meaning fully on; 100 is not a valid level
/// and the write is dropped.
const ZWAVE_MAX_LEVEL: f64 = 99.0;

/// True when a zwavejs2mqtt topic path belongs to a CC 38 dimmer:
/// `.../38/<endpoint>/<property>[/<propertyKey>]`.
fn is_zwave_dimmer_path(path: &str) -> bool {
    path.rsplit('/').skip(1).take(3).any(|segment| segment == "38")
}

/// Z-Wave dimmer level -> registry percent. Full on (99) is 100%; every other
/// level is already the percent. Inverse of the clamp in `publish_command`.
fn zwave_level_to_percent(level: f64) -> f64 {
    if level == ZWAVE_MAX_LEVEL { 100.0 } else { level }
}

impl CommandPublisher for MqttCommandPublisher {
    fn publish_command(
        &self,
        entity_id: &str,
        value: &str,
        topic_path: Option<&str>,
        attributes: &serde_json::Value,
    ) {
        let lower = value.to_ascii_lowercase();
        // A light's numeric command is a brightness percentage (what HAP writes,
        // and what the ramp steps write) — never a switch "on". Coercing "1" to
        // ON made a dimmer jump to its previous level (the 22% bug: the first
        // ramp step of 1% published "ON" and the dimmer went to 22).
        let is_light = entity_id.starts_with("light.")
            || attributes.get("device_class").and_then(|v| v.as_str()) == Some("light");
        let numeric = value.trim().parse::<f64>().ok();
        let is_on = matches!(lower.as_str(), "on" | "1" | "true" | "open" | "unlock")
            && !(is_light && numeric.is_some());
        let is_off = matches!(lower.as_str(), "off" | "0" | "false" | "closed" | "lock")
            && !(is_light && numeric.is_some());

        // HA MQTT discovery entity: publish to its announced command_topic,
        // honouring payload_on/payload_off and the `~` base-topic shorthand.
        if let Some(cmd) = attributes.get("command_topic").and_then(|v| v.as_str()) {
            let base = attributes
                .get("config")
                .and_then(|c| c.get("~"))
                .and_then(|v| v.as_str());
            let topic = match (cmd.strip_prefix('~'), base) {
                (Some(rest), Some(base)) => format!("{base}{rest}"),
                _ => cmd.to_string(),
            };
            // A discovery command_topic that still ends in `/config` is the
            // announcement topic itself, not a command endpoint — writing to
            // it would clobber discovery metadata.
            if topic.ends_with("/config") || topic == "config" {
                warn!(
                    entity_id,
                    topic = %topic,
                    "refusing to publish to a discovery config topic"
                );
                return;
            }
            let payload = if is_on || is_off {
                // Covers announce payload_open/payload_close instead of
                // payload_on/payload_off (ratgdo: "open"/"close").
                let (on_key, off_key, on_default, off_default) = if attributes
                    .get("config")
                    .and_then(|c| c.get("payload_open"))
                    .is_some()
                {
                    ("payload_open", "payload_close", "OPEN", "CLOSE")
                } else {
                    ("payload_on", "payload_off", "ON", "OFF")
                };
                let key = if is_on { on_key } else { off_key };
                let default = if is_on { on_default } else { off_default };
                attributes
                    .get("config")
                    .and_then(|c| c.get(key))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| default.to_string())
            } else {
                value.to_string()
            };
            debug!(topic = %topic, payload = %payload, "publishing discovery command");
            let _ = self.tx.send(MqttCommand { topic, payload, retain: false });
            return;
        }

        let Some(path) = topic_path else {
            warn!("command for entity without a topic path; not published");
            return;
        };
        // zwavejs2mqtt shapes. Both end in the observable property, so the
        // controllable sibling is derived from it:
        //   .../currentValue        -> .../targetValue/set   (old shape)
        //   .../<ch>/0/<prop>       -> .../<ch>/0/<prop>/set  (new shape)
        let target = if let Some(parent) = path.strip_suffix("/currentValue") {
            format!("{parent}/targetValue/set")
        } else {
            format!("{path}/set")
        };
        // HA expects ON/OFF for switches; everything else (numbers/values) is
        // sent verbatim, except that 100% on a Z-Wave dimmer is level 99.
        let over_max = is_light
            && is_zwave_dimmer_path(path)
            && numeric.is_some_and(|n| n > ZWAVE_MAX_LEVEL);
        let payload = if is_on {
            "ON".to_string()
        } else if is_off {
            "OFF".to_string()
        } else if over_max {
            ZWAVE_MAX_LEVEL.to_string()
        } else {
            value.to_string()
        };
        debug!(topic = %target, payload = %payload, "publishing zwave command");
        let _ = self.tx.send(MqttCommand { topic: target, payload, retain: false });
    }
}

fn build_options(cfg: &MqttConfig) -> MqttOptions {
    let (host, port) = match cfg.broker.rsplit_once(':') {
        Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) => {
            (h.to_string(), p.parse().unwrap_or(1883))
        }
        _ => (cfg.broker.clone(), 1883u16),
    };
    let mut opts = MqttOptions::new("hearthwise", host, port);
    opts.set_keep_alive(Duration::from_secs(30));
    // HA publishes full-state payloads that exceed the 10 KiB default
    // incoming limit (observed 99657 bytes) — raise both limits.
    opts.set_max_packet_size(2 * 1024 * 1024, 2 * 1024 * 1024);
    opts.set_clean_session(false);
    if let Some(u) = &cfg.username {
        if let Some(p) = &cfg.password {
            opts.set_credentials(u.clone(), p.expose_secret().to_string());
        }
    }
    opts
}

/// Lowercase slug: keep ASCII alphanumerics, replace everything else with `_`.
fn slugify(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars().flat_map(|c| c.to_lowercase()) {
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    out.trim_matches('_').to_string()
}

/// Parsed view of an incoming MQTT topic (both shapes).
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedTopic {
    pub node_location: Option<String>,
    pub node_name: String,
    pub channel_id: u16,
    pub endpoint: Option<u16>,
    pub property: Option<String>,
    pub property_key: Option<String>,
    /// Group segment of a zwave-js notification state topic
    /// (`<...>/113/<endpoint>/<Group>/<Property>`, e.g.
    /// `Access_Control/Opening_state`). `None` for the generic shape.
    pub group: Option<String>,
    pub value_id: Option<u16>,
    pub is_old: bool,
    pub rest: String,
}

/// True when `topic` lies inside our own ingest subscription (`<prefix>/#`).
///
/// Relaying state back onto such a topic would be read by our own worker as a
/// fresh state message, re-triggering the relay — an endless echo. The prefix
/// must match on a topic boundary: prefix `homeassistant` must not match
/// `homeassistantx/foo`.
pub fn is_own_ingest_topic(prefix: &str, topic: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        return false;
    }
    match topic.strip_prefix(prefix) {
        Some(rest) => rest.is_empty() || rest.starts_with('/'),
        None => false,
    }
}

/// The subscribe filter for one discovery prefix (`<prefix>/#`).
pub fn subscribe_filter(prefix: &str) -> String {
    format!("{}/#", prefix.trim_matches('/'))
}

/// All subscribe filters, one per configured discovery prefix.
pub fn subscribe_topics(prefixes: &[String]) -> Vec<String> {
    prefixes.iter().map(|p| subscribe_filter(p)).collect()
}

/// The configured prefix a topic lives under (topic-boundary semantics via
/// [`is_own_ingest_topic`]), or `None` for topics outside every prefix.
pub fn matched_prefix<'a>(prefixes: &'a [String], topic: &str) -> Option<&'a str> {
    prefixes
        .iter()
        .map(|p| p.as_str())
        .find(|p| is_own_ingest_topic(p, topic))
}

/// True when the topic is inside ANY configured discovery prefix — the echo
/// guard for multi-prefix setups.
pub fn is_own_ingest_topics(prefixes: &[String], topic: &str) -> bool {
    prefixes.iter().any(|p| is_own_ingest_topic(p, topic))
}

/// The topic a state change should be echoed to, or `None` when it must not be
/// relayed at all.
///
/// Two topics are never echoed: a discovery `.../config` topic (that would
/// overwrite the announcement with a state value) and any topic inside our own
/// ingest subscription `<prefix>/#` (that message is read back as a fresh state
/// change and re-relayed forever).
pub fn relay_target<'a>(entity: &'a Entity, config: &MqttConfig) -> Option<&'a str> {
    if !config.relay_to_broker {
        return None;
    }
    let is_discovery = entity
        .attributes
        .get("discovery")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if is_discovery {
        return None;
    }
    let path = entity.topic_path.as_deref()?;
    // Check EVERY configured prefix: a topic under any ingest prefix would be
    // read back by our own subscription and re-relayed (the echo storm).
    if is_own_ingest_topics(&config.prefixes, path) {
        return None;
    }
    Some(path)
}

/// Split a topic path `<prefix>/...` into its meaningful parts.
pub fn parse_topic(topic: &str, prefix: &str) -> Option<ParsedTopic> {
    let rest = topic.strip_prefix(prefix)?.trim_start_matches('/').to_string();
    let parts: Vec<&str> = rest.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() < 4 {
        return None;
    }
    if *parts.last()? == "currentValue" {
        // Old shape: <location>/<node>/<channel_id>/<value_id>/currentValue
        // (or a shorter <node>/<channel>/<value_id>/currentValue variant).
        let value_id: u16 = parts[parts.len() - 2].parse().ok()?;
        let channel_id: u16 = parts[parts.len() - 3].parse().ok()?;
        let nodes = &parts[..parts.len() - 3];
        let (node_location, node) = match nodes.len() {
            1 => (None, nodes[0].to_string()),
            n if n >= 2 => (Some(nodes[0].to_string()), nodes[1].to_string()),
            _ => return None,
        };
        return Some(ParsedTopic {
            node_location,
            node_name: node,
            channel_id,
            endpoint: None,
            property: Some("currentValue".to_string()),
            property_key: None,
            group: None,
            value_id: Some(value_id),
            is_old: true,
            rest,
        });
    }
    // New shape: <location>/<node>/<channel>/<endpoint>/<property>[/<key>]
    // or <node>/<channel>/<endpoint>/<property>[/<key>].
    if parts.len() < 4 || parts.len() > 6 {
        return None;
    }
    let last = *parts.last()?;
    let keyed = last.chars().all(|c| c.is_ascii_digit())
        && parts.len() >= 5
        && !parts[parts.len() - 2].chars().all(|c| c.is_ascii_digit());
    let (property, key, nodes_end) = if keyed {
        (
            parts[parts.len() - 2].to_string(),
            Some(parts[parts.len() - 1].to_string()),
            parts.len() - 2, // everything before property/key
        )
    } else {
        (last.to_string(), None, parts.len() - 1) // everything before property
    };
    let property_idx = nodes_end;
    // Grouped notification shape (zwave-js CC 113 semantic values):
    // <location>/<node>/113/<endpoint>/<Group>/<Property> — one extra
    // non-numeric segment between the endpoint and the property.
    if !keyed
        && parts.len() >= 5
        && !parts[parts.len() - 2].chars().all(|c| c.is_ascii_digit())
        && parts[parts.len() - 3].chars().all(|c| c.is_ascii_digit())
        && parts[parts.len() - 4].chars().all(|c| c.is_ascii_digit())
    {
        let property = parts[parts.len() - 1].to_string();
        let group = Some(parts[parts.len() - 2].to_string());
        let endpoint: u16 = parts[parts.len() - 3].parse().ok()?;
        let channel_id: u16 = parts[parts.len() - 4].parse().ok()?;
        let nodes = &parts[..parts.len() - 4];
        let (node_location, node_name) = match nodes.len() {
            1 => (None, nodes[0].to_string()),
            2 => (Some(nodes[0].to_string()), nodes[1].to_string()),
            _ => return None,
        };
        return Some(ParsedTopic {
            node_location,
            node_name,
            channel_id,
            endpoint: Some(endpoint),
            property: Some(property),
            property_key: None,
            group,
            value_id: None,
            is_old: false,
            rest,
        });
    }
    let endpoint: u16 = parts[property_idx - 1].parse().ok()?;
    let channel_id: u16 = parts[property_idx - 2].parse().ok()?;
    let nodes = &parts[..property_idx - 2];
    let (node_location, node_name) = match nodes.len() {
        1 => (None, nodes[0].to_string()),
        2 => (Some(nodes[0].to_string()), nodes[1].to_string()),
        _ => return None,
    };
    Some(ParsedTopic {
        node_location,
        node_name,
        channel_id,
        endpoint: Some(endpoint),
        property: Some(property),
        property_key: key,
        group: None,
        value_id: None,
        is_old: false,
        rest,
    })
}

/// A parsed payload: JSON object or plain text. `value` is the JSON `value`
/// field (or the parsed text), `node_name`/`node_location` the JSON-carried
/// names when present.
pub struct ParsedPayload {
    pub value: Value,
    pub text: String,
    pub node_name: Option<String>,
    pub node_location: Option<String>,
}

pub fn parse_payload(payload: &str) -> ParsedPayload {
    let text = payload.trim().to_string();
    if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
        if let Value::Object(obj) = &parsed {
            let value = obj.get("value").cloned().unwrap_or(parsed.clone());
            let node_name = obj
                .get("nodeName")
                .or_else(|| obj.get("node_name"))
                .and_then(|v| v.as_str())
                .map(String::from);
            let node_location = obj
                .get("nodeLocation")
                .or_else(|| obj.get("node_location"))
                .and_then(|v| v.as_str())
                .map(String::from);
            return ParsedPayload { value, text, node_name, node_location };
        }
        return ParsedPayload { value: parsed, text, node_name: None, node_location: None };
    }
    let value = if let Ok(n) = text.parse::<f64>() {
        Value::from(n)
    } else if let Ok(b) = text.parse::<bool>() {
        Value::from(b)
    } else {
        Value::String(text.clone())
    };
    ParsedPayload { value, text, node_name: None, node_location: None }
}

/// Domain + device_class implied by the topic's property/channel/node/location.
/// The property token is the most discriminative element (e.g. "Door-Window",
/// "alarmType"); node/location hints are only consulted when the property says
/// nothing (or the topic reveals no property at all).
fn classify(parsed: &ParsedTopic) -> (&'static str, Option<&'static str>) {
    let property = parsed.property.as_deref().unwrap_or("").to_ascii_lowercase();
    let node_hay = format!(
        "{} {}",
        parsed.node_name,
        parsed.node_location.as_deref().unwrap_or("")
    )
    .to_ascii_lowercase();

    // zwavejs2mqtt command classes are authoritative — a node named
    // "front_door" with CC 98 is a lock, not a contact sensor; a node named
    // "garage_light" with CC 38 is a dimmer, not a generic switch.
    match parsed.channel_id {
        98 => return ("lock", Some("lock")),
        152 => return ("cover", Some("garage")),
        37 => return ("switch", Some("switch")),
        38 => return ("light", Some("light")),
        // 128 is Battery: its `level` is a charge percentage, so a door
        // sensor's battery must not be read as a contact sensor.
        128 => return ("sensor", Some("battery")),
        // 49 Multilevel Sensor readings: the property names the measurement
        // (Air_temperature / Illuminance / Relative_humidity).
        49 => {
            if property.contains("temperature") {
                return ("sensor", Some("temperature"));
            }
            if property.contains("illuminance") || property.contains("luminance") {
                return ("sensor", Some("illuminance"));
            }
            if property.contains("humidity") {
                return ("sensor", Some("humidity"));
            }
            return ("sensor", None);
        }
        // 50 Meter: a reading; anchored so name heuristics don't re-label it.
        50 => return ("sensor", None),
        // 113 Notification: the semantic state variables (group + property)
        // carry the actual sensor states — door contact, motion, smoke/CO.
        // Anchored before the property heuristics so a "door" notification
        // never becomes a contact sensor. Event buckets (`unknown`,
        // `alarmType`, `alarmLevel`) stay plain sensors.
        113 => {
            let group = parsed.group.as_deref().unwrap_or("").to_ascii_lowercase();
            match group.as_str() {
                "access_control" if property == "opening_state" => {
                    let dc = if node_hay.contains("window") && !node_hay.contains("door") {
                        Some("window")
                    } else {
                        Some("door")
                    };
                    return ("binary_sensor", dc);
                }
                "home_security" if property == "motion_sensor_status" => {
                    return ("binary_sensor", Some("motion"));
                }
                "smoke_alarm" if property == "sensor_status" => {
                    return ("sensor", Some("smoke"));
                }
                "co_alarm" if property == "sensor_status" => {
                    return ("sensor", Some("carbon_monoxide"));
                }
                _ => return ("sensor", None),
            }
        }
        // 48 Binary Sensor is left to the property heuristics: "Door-Window"
        // carries the device class.
        _ => {}
    }

    // Property-specific first (most specific).
    if !property.is_empty() {
        if property.contains("door") || property.contains("window") || property.contains("contact") {
            let dc = if property.contains("window") && !property.contains("door") {
                Some("window")
            } else {
                Some("door")
            };
            return ("binary_sensor", dc);
        }
        if property.contains("occupant") || property.contains("occupancy") || property.contains("presence") {
            return ("binary_sensor", Some("occupancy"));
        }
        if property.contains("motion") || property.contains("movement") {
            return ("binary_sensor", Some("motion"));
        }
        if property.contains("alarm") || property.contains("notification") || property.contains("notifier") {
            return ("sensor", None);
        }
        if property.contains("lock") || property.contains("unlock") {
            return ("lock", Some("lock"));
        }
        if property.contains("switch") || property.contains("toggle") || property.contains("on_off") {
            return ("switch", Some("switch"));
        }
        if property.contains("light") || property.contains("dimmer") || property.contains("brightness") {
            return ("light", Some("light"));
        }
        if property.contains("cover") || property.contains("blind") || property.contains("shade")
            || property.contains("shutter") || property.contains("awning")
        {
            return ("cover", Some("cover"));
        }
    }

    // Node/location-based classification when the property is uninformative.
    if node_hay.contains("door") || node_hay.contains("window") || node_hay.contains("contact") {
        return ("binary_sensor", Some("door"));
    }
    if node_hay.contains("occupant") || node_hay.contains("occupancy") || node_hay.contains("presence") {
        return ("binary_sensor", Some("occupancy"));
    }
    if node_hay.contains("motion") || node_hay.contains("movement") {
        return ("binary_sensor", Some("motion"));
    }
    if node_hay.contains("lock") || node_hay.contains("unlock") {
        return ("lock", Some("lock"));
    }
    if node_hay.contains("switch") || node_hay.contains("toggle") || node_hay.contains("on_off") {
        return ("switch", Some("switch"));
    }
    if node_hay.contains("light") || node_hay.contains("dimmer") || node_hay.contains("brightness") {
        return ("light", Some("light"));
    }
    if node_hay.contains("cover") || node_hay.contains("blind") || node_hay.contains("shade")
        || node_hay.contains("shutter") || node_hay.contains("awning")
    {
        return ("cover", Some("cover"));
    }
    if parsed.channel_id == 50 {
        return ("sensor", None);
    }
    ("sensor", None)
}

/// Payload-driven fallback for topics classified above (old-shape keeps this
/// exactly as before).
fn classify_fallback(value: &Value) -> &'static str {
    match value {
        Value::Bool(_) => "switch",
        Value::Number(n) => match n.as_f64() {
            Some(1.0) | Some(0.0) => "switch",
            _ => "sensor",
        },
        Value::String(s) => match s.to_ascii_lowercase().as_str() {
            "on" | "off" | "1" | "0" | "true" | "false" | "open" | "closed" | "unlock" | "lock" => "switch",
            _ => "sensor",
        },
        _ => "sensor",
    }
}

/// Decoded zwave-js CC 50 (Meter) metadata from the property key.
///
/// zwave-js encodes the meter scale in bits 8..15 and the rate type in the low
/// byte: `0x010001` is Electric Consumption [kWh] (scale 0, rate 1), `0x010201`
/// is Electric Consumption [W] (scale 2, rate 1), and so on. The topic payload
/// itself carries no unit, so relying on the node name ("Power Meter") used to
/// label every channel — voltage, current, kVar, kWh, and production — as W.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MeterInfo {
    unit: &'static str,
    device_class: &'static str,
    rate: &'static str,
}

fn zwave_meter_info(parsed: &ParsedTopic) -> Option<MeterInfo> {
    if parsed.channel_id != 50 {
        return None;
    }
    let key: u32 = parsed.property_key.as_deref()?.parse().ok()?;
    let scale = (key >> 8) & 0xff;
    let rate_type = key & 0xff;
    let (unit, device_class) = match scale {
        0 => ("kWh", "energy"),
        2 => ("W", "power"),
        4 => ("V", "voltage"),
        5 => ("A", "current"),
        7 => ("kVar", "reactive_power"),
        8 => ("kVarh", "reactive_energy"),
        _ => return None,
    };
    let rate = match rate_type {
        1 => "Electric Consumption",
        2 => "Electric Production",
        _ => "Electric Consumption",
    };
    Some(MeterInfo { unit, device_class, rate })
}

/// Detect a unit from the topic's property/node/location haystack.
fn detect_unit(hay: &str) -> Option<&'static str> {
    let h = hay.to_ascii_lowercase();
    if h.contains("fahrenheit") || h.contains("°f") {
        return Some("°F");
    }
    // zwave-js CC 49 "Air temperature": the MQTT payload carries no scale, and
    // the device reports in the unit its Temperature Scale parameter selects.
    // The PST02A in this deployment is configured Fahrenheit (parameter
    // 5[0x08] = 0, the default).
    if h.contains("air_temperature") || h.contains("air temperature") {
        return Some("°F");
    }
    if h.contains("temperature") || h.contains("temp") || h.contains("°c") {
        return Some("°C");
    }
    if h.contains("humidity")
        || h.contains("humid")
        || h.contains(" rh")
        || h.ends_with("_rh")
        || h.contains('%')
    {
        return Some("%");
    }
    if h.contains("kwh") || h.contains("kilowatt") {
        return Some("kWh");
    }
    if h.contains("watt") || h.contains("power") || h.contains("consumption") || h.contains("meter") {
        return Some("W");
    }
    if h.contains("mbar") || h.contains("hpa") || h.contains("pressure") {
        return Some("hPa");
    }
    if h.contains("liter") || h.contains("litre") || h.contains("volume") || h.contains("flow") {
        return Some("l");
    }
    if h.contains("length") || h.contains("distance") || h.contains("position") || h.contains("height") {
        return Some("m");
    }
    None
}

fn device_class_for_sensor(unit: Option<&str>, hay: &str) -> Option<&'static str> {
    if let Some(u) = unit {
        match u {
            "°C" | "°F" | "C" | "F" => return Some("temperature"),
            "%" => {
                if hay.contains("humid") || hay.contains(" rh") || hay.contains("_rh") || hay.contains("humidity") {
                    return Some("humidity");
                }
                return None;
            }
            "W" => return Some("power"),
            "kWh" => return Some("meter"),
            _ => {}
        }
    }
    if hay.contains("temp") || hay.contains("temperature") {
        return Some("temperature");
    }
    if hay.contains("humid") || hay.contains(" rh") {
        return Some("humidity");
    }
    None
}

/// A parsed Home Assistant MQTT discovery announcement
/// (`<prefix>/<domain>/<object_id>/config`).
#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    pub domain: String,
    pub object_id: String,
    pub name: Option<String>,
    pub unique_id: Option<String>,
    pub device_class: Option<String>,
    pub unit: Option<String>,
    pub state_topic: Option<String>,
    pub command_topic: Option<String>,
    pub raw: Value,
}

/// Parse a discovery `.../config` topic. Returns None when the topic is not a
/// discovery announcement (fewer than 4 segments, or no `config` suffix).
pub fn parse_discovery(topic: &str, prefix: &str) -> Option<DiscoveryConfig> {
    let rest = topic.strip_prefix(prefix)?.trim_start_matches('/');
    let parts: Vec<&str> = rest.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() != 3 || *parts.last()? != "config" {
        return None;
    }
    let domain = parts[0].to_string();
    let object_id = parts[1].to_string();
    Some(DiscoveryConfig {
        domain,
        object_id,
        name: None,
        unique_id: None,
        device_class: None,
        unit: None,
        state_topic: None,
        command_topic: None,
        raw: Value::Null,
    })
}

/// Build an entity from an HA discovery announcement + its payload.
/// Discovery is authoritative: the announced domain decides the entity kind, so
/// garage covers / lights / sensors appear without guessing at topic tokens.
pub fn entity_from_discovery(
    discovery: &DiscoveryConfig,
    payload_text: &str,
    topic_full: &str,
) -> Option<Entity> {
    let raw: Value = serde_json::from_str(payload_text).ok()?;
    if raw.is_null() {
        return None;
    }
    let domain = discovery.domain.as_str();
    const SUPPORTED: [&str; 7] = [
        "switch", "light", "cover", "lock", "binary_sensor", "sensor", "fan",
    ];
    if !SUPPORTED.contains(&domain) {
        return None;
    }
    let name = raw
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or(&discovery.object_id)
        .to_string();
    let device_name = raw
        .get("device")
        .and_then(|d| d.get("name"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let device_id = raw
        .get("device")
        .and_then(|d| d.get("identifiers"))
        .and_then(|v| match v {
            Value::String(s) => Some(s.clone()),
            Value::Array(items) => items.first().and_then(|i| i.as_str()).map(String::from),
            _ => None,
        });
    let device_class = raw.get("device_class").and_then(|v| v.as_str()).map(String::from);
    // HA allows `unit_of_measurement` / `unit`.
    let unit = raw
        .get("unit_of_measurement")
        .or_else(|| raw.get("unit"))
        .and_then(|v| v.as_str())
        .map(String::from);

    let slug = slugify(&discovery.object_id);
    let id = format!("{domain}.{slug}");
    // Discovery carries `name` (+ optional `device.name`); normalize it via the
    // layered resolver (falls back to id derivation when the payload has no
    // usable name).
    let discovered_name = match (&device_name, name.as_str()) {
        (Some(dev), n) if !n.is_empty() => format!("{dev} {n}"),
        (_, n) => n.to_string(),
    };
    let display_name = resolve_display_name(&id, None, Some(&discovered_name));

    let mut attributes = serde_json::json!({
        "discovery": true,
        "raw": payload_text,
        "config": raw,
        "topic_path": topic_full,
    });
    if let Some(dc) = device_class.as_deref() {
        attributes["device_class"] = Value::String(dc.to_string());
    }
    if let Some(u) = unit.as_deref() {
        attributes["unit"] = Value::String(u.to_string());
        attributes["unit_of_measurement"] = Value::String(u.to_string());
    }
    if let Some(st) = raw.get("state_topic").and_then(|v| v.as_str()) {
        attributes["state_topic"] = Value::String(st.to_string());
    }
    if let Some(ct) = raw.get("command_topic").and_then(|v| v.as_str()) {
        attributes["command_topic"] = Value::String(ct.to_string());
    }

    // Cover/lock/switch/light start Unknown until their state topic reports.
    let state = match domain {
        "cover" => EntityState::Unknown,
        _ => EntityState::Unknown,
    };

    Some(Entity {
        id,
        display_name,
        platform: EntityPlatform::Mqtt,
        state,
        attributes,
        device_id: device_id.or(device_name),
        room: None,
        unit,
        updated_at: String::new(),
        topic_path: Some(topic_full.to_string()),
    })
}

fn state_from_value(value: &Value) -> EntityState {    match value {
        Value::Bool(true) => EntityState::On,
        Value::Bool(false) => EntityState::Off,
        Value::Number(n) => match n.as_f64() {
            Some(1.0) => EntityState::On,
            Some(0.0) => EntityState::Off,
            _ => EntityState::Unknown,
        },
        Value::String(s) => match s.to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" | "unlocked" => EntityState::On,
            "off" | "0" | "false" | "closed" | "lock" | "locked" => EntityState::Off,
            _ => EntityState::Unknown,
        },
        _ => EntityState::Unknown,
    }
}

/// Property names that carry no information beyond "this is the value of the
/// channel" — omitted from entity ids so ids stay readable and stable.
fn is_generic_property(property: &str) -> bool {
    matches!(
        property.to_ascii_lowercase().as_str(),
        "currentvalue"
    )
}

/// zwavejs2mqtt publishes several topics per value: the observable state
/// (`currentValue`, `level`) plus command mirrors (`targetValue`, `Up`,
/// `Down`, `restorePrevious`) and write-only parameters (`duration`,
/// `dimmingDuration`, `sceneId`). Only the observable ones describe a device;
/// the rest would create duplicate accessories that flap between pending and
/// actual state.
fn is_observable_property(parsed: &ParsedTopic) -> bool {
    if is_sensor_state_topic(parsed) {
        return true;
    }
    let property = parsed.property.as_deref();
    let key = parsed.property_key.as_deref();
    // A channel-level "status" is node liveness (`{"value":true,"status":
    // "Alive"}`), not a controllable device state.
    if property.map(|p| p.eq_ignore_ascii_case("status")).unwrap_or(false) && key.is_none() {
        return false;
    }
    // `<ch>/44/0/level/<n>` is a configuration-parameter sweep (one topic per
    // parameter index), not device state.
    if property.map(|p| p.eq_ignore_ascii_case("level")).unwrap_or(false) && key.is_some() {
        return false;
    }
    match property.map(|p| p.to_ascii_lowercase()) {
        None => true,
        Some(p) => matches!(
            p.as_str(),
            "currentvalue" | "level" | "value" | "scene" | "state" | "status"
        ),
    }
}

/// Sensor-state topics that carry real device state under non-generic property
/// names: CC 49 readings (`Air_temperature`, `Illuminance`) and the CC 113
/// semantic notification variables (`Access_Control/Opening_state`,
/// `Home_Security/Motion_sensor_status`, `Smoke_Alarm/Sensor_status`, ...).
/// Everything else under those channels is metadata or event buckets.
fn is_sensor_state_topic(parsed: &ParsedTopic) -> bool {
    let prop = parsed.property.as_deref().unwrap_or("").to_ascii_lowercase();
    let group = parsed.group.as_deref().unwrap_or("").to_ascii_lowercase();
    match parsed.channel_id {
        49 => matches!(
            prop.as_str(),
            "air_temperature" | "illuminance" | "relative_humidity"
        ),
        113 => match group.as_str() {
            "access_control" => prop == "opening_state",
            "home_security" => prop == "motion_sensor_status",
            "smoke_alarm" | "co_alarm" => prop == "sensor_status",
            _ => false,
        },
        _ => false,
    }
}

/// The zwavejs2mqtt controller publishes broadcast/metadata placeholders under
/// a pseudo-node literally named `Broadcast`; they are not devices.
fn is_pseudo_node(node_name: &str, node_location: Option<&str>) -> bool {
    let n = node_name.to_ascii_lowercase();
    let l = node_location.unwrap_or("").to_ascii_lowercase();
    n == "broadcast" || l == "broadcast" || n == "_clients" || n == "driver"
}

/// Domain-aware state mapping. A numeric payload is only "on"/"off" for
/// actors: a dimmer at level 10 is on, not unknown (HAP would otherwise show
/// the accessory as unresponsive).
fn state_from_value_for_domain(value: &Value, domain: &str) -> EntityState {
    if matches!(domain, "light" | "switch" | "fan") {
        if let Some(n) = value.as_f64() {
            return if n > 0.0 { EntityState::On } else { EntityState::Off };
        }
    }
    state_from_value(value)
}

/// Interpret a discovery state payload through the config's own vocabulary
/// (`payload_on`/`payload_off`, `payload_open`/`payload_close`). A ratgdo
/// obstruction sensor reports "clear"/"obstructed", which generic on/off
/// parsing would call unknown.
fn state_from_discovery_payload(value: &Value, config: &Value) -> EntityState {
    let text = match value {
        Value::String(s) => s.to_ascii_lowercase(),
        Value::Number(_) => return state_from_value(value),
        Value::Bool(b) => return if *b { EntityState::On } else { EntityState::Off },
        _ => String::new(),
    };
    let matches = |key: &str, default: &str| {
        config
            .get(key)
            .and_then(|v| v.as_str())
            .unwrap_or(default)
            .eq_ignore_ascii_case(&text)
    };
    if matches("payload_on", "on")
        || matches("payload_open", "open")
        || matches("payload_off", "")
        || matches("payload_close", "")
    {
        if matches("payload_off", "off") || matches("payload_close", "close") {
            return EntityState::Off;
        }
        return EntityState::On;
    }
    state_from_value(value)
}

/// Deterministic entity id for a parsed topic:
/// `<domain>.<location>_<node>_<channel>[_<group>][_<property>][_<key>]`.
/// The location segment is dropped when it merely repeats the node name
/// (zwavejs2mqtt's old shape publishes `<loc>/<node>` with both equal), and
/// generic property names (currentValue) are omitted so ids stay readable.
fn entity_id_for(domain: &str, parsed: &ParsedTopic) -> String {
    let mut parts = Vec::new();
    if let Some(loc) = parsed.node_location.as_deref() {
        if slugify(loc) != slugify(&parsed.node_name) {
            parts.push(slugify(loc));
        }
    }
    parts.push(slugify(&parsed.node_name));
    parts.push(parsed.channel_id.to_string());
    // CC 50 Meter is multi-endpoint (the ZW095 exposes root endpoint 0 plus one
    // endpoint per clamp). Endpoint 0 keeps the historical id shape so existing
    // pairings/automations stay stable; non-root endpoints get an explicit
    // segment so clamp readings no longer overwrite the whole-house channels.
    if parsed.channel_id == 50 {
        if let Some(endpoint) = parsed.endpoint.filter(|endpoint| *endpoint != 0) {
            parts.push(endpoint.to_string());
        }
    }
    if let Some(group) = parsed.group.as_deref() {
        parts.push(slugify(group));
    }
    if let Some(prop) = parsed.property.as_deref() {
        if !is_generic_property(prop) {
            parts.push(slugify(prop));
        }
    }
    if let Some(key) = parsed.property_key.as_deref() {
        parts.push(slugify(key));
    }
    format!("{domain}.{}", parts.join("_"))
}

/// The zwave payload's `time` (epoch ms), when the payload is the zwave JSON
/// shape.
fn payload_time(payload: &str) -> Option<i64> {
    serde_json::from_str::<Value>(payload)
        .ok()
        .and_then(|v| v.get("time").and_then(|t| t.as_i64()))
}

/// The motion entity id to clear when a "motion ended" report arrives.
///
/// The Philio PST02A sends Home Security event 254 for motion end; zwave-js has
/// no semantic mapping for that event and publishes it under
/// `Home_Security/unknown`, while `Motion_sensor_status` keeps its last value
/// (8). Returns the node's motion entity id so the caller can fold the clear
/// event into it.
fn motion_clear_target(parsed: &ParsedTopic, payload: &str) -> Option<String> {
    if parsed.channel_id != 113 {
        return None;
    }
    if !parsed.group.as_deref().is_some_and(|g| g.eq_ignore_ascii_case("Home_Security")) {
        return None;
    }
    if !parsed.property.as_deref().is_some_and(|p| p.eq_ignore_ascii_case("unknown")) {
        return None;
    }
    if parse_payload(payload).value.as_f64() != Some(254.0) {
        return None;
    }
    let mut motion = parsed.clone();
    motion.property = Some("Motion_sensor_status".to_string());
    Some(entity_id_for("binary_sensor", &motion))
}

/// Build the entity that corresponds to an incoming message (both shapes).
pub fn entity_from_topic(parsed: &ParsedTopic, payload: &str, topic_full: &str) -> Entity {
    let payload = parse_payload(payload);
    let hay = format!(
        "{} {} {}",
        parsed.property.as_deref().unwrap_or(""),
        parsed.node_name,
        parsed.node_location.as_deref().unwrap_or("")
    )
    .to_ascii_lowercase();

    // Domain: property/channel-driven for new-shape topics; payload-driven
    // (old behavior) for old-shape and for anything the hints miss.
    let (domain, mut device_class) = if parsed.is_old {
        // Old-shape topics still carry the command class, so apply it before
        // falling back to the payload heuristic (a dimmer's currentValue is a
        // number, which the heuristic would call a "sensor").
        match parsed.channel_id {
            98 => ("lock", Some("lock")),
            152 => ("cover", Some("garage")),
            37 | 38 => {
                if parsed.channel_id == 38 {
                    ("light", Some("light"))
                } else {
                    ("switch", Some("switch"))
                }
            }
            _ => (classify_fallback(&payload.value), None),
        }
    } else {
        let (d, dc) = classify(parsed);
        if d == "sensor" && dc.is_none() {
            // Sensor lane — but a boolean or explicit on/off-ish payload is
            // still a switch-like signal (e.g. a switch channel whose property
            // name is uninformative). Numerics stay sensor-domain regardless
            // (a 0/1 "state" is just as likely to be an alarm type as a switch).
            match &payload.value {
                Value::Bool(_) => ("switch", Some("switch")),
                Value::String(s) => match s.to_ascii_lowercase().as_str() {
                    "on" | "off" | "true" | "false" | "open" | "closed" | "unlock" | "lock" => {
                        ("switch", Some("switch"))
                    }
                    _ => ("sensor", None),
                },
                _ => ("sensor", None),
            }
        } else {
            (d, dc)
        }
    };

    // Unit + device_class for sensor-ish domains. CC 50 Meter property keys
    // carry the authoritative scale; other topics fall back to name hints.
    let meter_info = zwave_meter_info(parsed);
    let unit = meter_info
        .map(|info| info.unit)
        .or_else(|| detect_unit(&hay));
    let unit_str = unit.map(|u| u.to_string());

    if domain == "sensor" {
        // An explicit command-class classification (e.g. 128 -> battery)
        // outranks the unit/name heuristic.
        if device_class.is_none() {
            device_class = meter_info
                .map(|info| info.device_class)
                .or_else(|| device_class_for_sensor(unit, &hay));
        }
    }

    // Old shape keeps its exact classification semantics (payload-driven).
    let node_name = parsed.node_name.clone();
    let attr_node_name = payload.node_name.clone().unwrap_or_else(|| node_name.clone());
    let attr_location = payload
        .node_location
        .clone()
        .or_else(|| parsed.node_location.clone());

    let state = if parsed.is_old {
        // Old-shape payload heuristic — but a dimmer reports its level as a
        // bare number ("10"), which the string list does not match, so actors
        // fall back to the domain-aware numeric reading.
        match payload.text.to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" => EntityState::On,
            "off" | "0" | "false" | "closed" | "lock" => EntityState::Off,
            _ => state_from_value_for_domain(&payload.value, domain),
        }
    } else {
        state_from_value_for_domain(&payload.value, domain)
    };
    // CC 113 Home_Security/Motion_sensor_status: the Z-Wave event codes 7/8
    // mean motion detected and 0 is idle. The generic 1/0 mapping would leave
    // 8 Unknown.
    let state = if domain == "binary_sensor" && device_class == Some("motion") {
        match payload.value.as_f64() {
            Some(7.0) | Some(8.0) => EntityState::On,
            Some(0.0) => EntityState::Off,
            _ => state,
        }
    } else {
        state
    };

    // Entity id: <domain>.<location>_<node>_<channel>[_<group>][_<property>][_<key>].
    let id_slug = entity_id_for(domain, parsed);

    // Layer 2: the zwave payload's `nodeName` is the friendly name; normalize
    // it (`_` -> space, title-case). Layer 3 (id derivation) applies when the
    // payload carries no name. Meter channels append rate/unit (and clamp
    // endpoint) so the twelve channels are distinguishable in pickers/charts.
    let display_name = if let Some(info) = meter_info {
        let clamp = match parsed.endpoint {
            Some(endpoint) if endpoint > 0 => format!(" Clamp {endpoint}"),
            _ => String::new(),
        };
        let discovered = format!("{attr_node_name}{clamp} {} {}", info.rate, info.unit);
        resolve_display_name(&id_slug, None, Some(&discovered))
    } else {
        resolve_display_name(&id_slug, None, Some(&attr_node_name))
    };

    let mut attributes = serde_json::json!({
        "raw": payload.text.clone(),
        "value": payload.value.clone(),
        "nodeName": attr_node_name,
        "topic_path": topic_full,
    });
    if let Some(loc) = attr_location.as_deref() {
        attributes["nodeLocation"] = serde_json::Value::String(loc.to_string());
    }
    if let Some(u) = &unit_str {
        attributes["unit"] = serde_json::Value::String(u.clone());
        attributes["unit_of_measurement"] = serde_json::Value::String(u.clone());
    }
    if let Some(dc) = device_class {
        attributes["device_class"] = serde_json::Value::String(dc.to_string());
    }
    if domain == "light" {
        if let Some(n) = payload.value.as_f64() {
            let level = if parsed.channel_id == 38 {
                zwave_level_to_percent(n)
            } else {
                n
            };
            attributes["brightness"] = serde_json::json!(level.clamp(0.0, 255.0) as u64);
            // Keep `value` on the same percent scale (`raw` keeps the payload).
            if level != n {
                attributes["value"] = serde_json::json!(level);
            }
        }
    }
    Entity {
        id: id_slug.clone(),
        display_name,
        platform: EntityPlatform::Mqtt,
        state,
        attributes,
        device_id: Some(node_name.clone()),
        // Layer 2 room: the zwave payload's `nodeLocation` (e.g. "master
        // bedroom"). The yaml `entities:` override (layer 1) is applied on top
        // of this by the run() loop.
        room: resolve_room(None, attr_location.as_deref()),
        unit: unit_str,
        updated_at: String::new(), // filled in by upsert
        topic_path: Some(topic_full.to_string()),
    }
}

/// Publish helper used for both command re-publish and state relay.
async fn do_publish(
    client: &AsyncClient,
    topic: &str,
    payload: &str,
    retain: bool,
) -> Result<(), rumqttc::ClientError> {
    client
        .publish(topic.to_string(), QoS::AtLeastOnce, retain, payload.to_string().into_bytes())
        .await
}

/// Run the MQTT worker. Never returns until the task is cancelled; network
/// errors are logged and the loop keeps going.
pub async fn run(
    config: MqttConfig,
    entities: Arc<Entities>,
    mut event_tx: mpsc::UnboundedReceiver<MqttCommand>,
) -> anyhow::Result<()> {
    let opts = build_options(&config);
    // A larger in-flight window keeps a retained-topic burst from backing up.
    let (client, mut eventloop) = AsyncClient::new(opts, 100);
    // One `<prefix>/#` filter per configured discovery prefix (zwavjs2mqtt
    // publishes `homeassistant/...`; other devices may use a second prefix).
    let sub_topics = subscribe_topics(&config.prefixes);
    // QoS 0 on purpose: a QoS 1 subscription makes mosquitto queue the whole
    // retained backlog (13k topics here) and silently drop it when the
    // client's in-flight window (10) fills. State is re-published on every
    // zwave value change, so at-most-once is the right trade.
    for sub_topic in &sub_topics {
        if let Err(e) = client.subscribe(sub_topic.clone(), QoS::AtMostOnce).await {
            warn!("initial subscribe to {sub_topic} failed: {e}");
        }
    }

    let mut relay_rx: Option<broadcast::Receiver<StateChange>> = Some(entities.subscribe());
    // Discovery `state_topic` -> entity id. These topics usually live OUTSIDE
    // the `homeassistant/` prefix (e.g. `LeftGarage/status/door`), so they are
    // matched before the prefix filter.
    let mut state_topics: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    // Last accepted zwave `time` (epoch ms) per entity id. A stale retained
    // message must not overwrite a fresher live value.
    let mut last_seen_time: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();

    loop {
        tokio::select! {
            event = eventloop.poll() => {
                match event {
                    Ok(Event::Incoming(rumqttc::Packet::Publish(p))) => {
                        let topic = p.topic.clone();
                        let payload = String::from_utf8_lossy(&p.payload).trim().to_string();
                        debug!(topic, payload, "mqtt publish received");
                        // 1. A state topic announced by an earlier discovery
                        //    message — update that entity in place.
                        if let Some(entity_id) = state_topics.get(&topic).cloned() {
                            if let Some(mut entity) = entities.get(&entity_id) {
                                let parsed = parse_payload(&payload);
                                // Discovery state topics use the config's own
                                // vocabulary (payload_on/off, payload_open/close),
                                // so "clear"/"obstructed" map correctly.
                                let config = entity
                                    .attributes
                                    .get("config")
                                    .cloned()
                                    .unwrap_or(Value::Null);
                                entity.state = state_from_discovery_payload(&parsed.value, &config);
                                entity.attributes["raw"] = Value::String(payload.clone());
                                entity.attributes["value"] = parsed.value.clone();
                                let change = entities.upsert(entity);
                                debug!(
                                    entity_id = %change.entity_id,
                                    state = %change.new,
                                    "entity state from discovery state_topic"
                                );
                            }
                            continue;
                        }
                        let Some(prefix) = matched_prefix(&config.prefixes, &topic) else {
                            continue;
                        };
                        if let Some(discovery) = parse_discovery(&topic, prefix) {
                            // HA MQTT discovery announcement: the payload carries
                            // the domain/topics, so build the entity from it.
                            match entity_from_discovery(&discovery, &payload, &topic) {
                                Some(mut entity) => {
                                    // Layer 1: explicit yaml overrides win.
                                    apply_entity_overrides(&mut entity, &config.entity_overrides);
                                    // Remember the state topic (with `~`
                                    // expanded against the config's base topic)
                                    // so later state messages reach this entity.
                                    let base = entity
                                        .attributes
                                        .get("config")
                                        .and_then(|c| c.get("~"))
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string());
                                    if let Some(st) =
                                        entity.attributes.get("state_topic").and_then(|v| v.as_str())
                                    {
                                        let full = match (st.strip_prefix('~'), base) {
                                            (Some(rest), Some(base)) => format!("{base}{rest}"),
                                            _ => st.to_string(),
                                        };
                                        state_topics.insert(full.clone(), entity.id.clone());
                                        let _ = client
                                            .subscribe(full.clone(), QoS::AtMostOnce)
                                            .await;
                                    }
                                    let change = entities.upsert(entity);
                                    info!(
                                        entity_id = %change.entity_id,
                                        domain = %discovery.domain,
                                        "upserted entity from mqtt discovery"
                                    );
                                }
                                None => debug!(topic, "discovery config ignored (unsupported domain or empty payload)"),
                            }
                        } else if let Some(parsed) = parse_topic(&topic, &config.prefix) {
                            if is_pseudo_node(&parsed.node_name, parsed.node_location.as_deref()) {
                                debug!(topic = %topic, "skipping non-device zwave topic");
                                continue;
                            }
                            // The PST02A reports "motion ended" as a Home
                            // Security event 254, which zwave-js files under the
                            // `Home_Security/unknown` bucket instead of updating
                            // `Motion_sensor_status`. Fold it into the node's
                            // motion entity so the state returns to Off.
                            if let Some(motion_id) = motion_clear_target(&parsed, &payload) {
                                if let Some(mut entity) = entities.get(&motion_id) {
                                    if let Some(ts) = payload_time(&payload) {
                                        if last_seen_time
                                            .get(&motion_id)
                                            .is_some_and(|prev| ts < *prev)
                                        {
                                            continue;
                                        }
                                        last_seen_time.insert(motion_id.clone(), ts);
                                    }
                                    entity.state = EntityState::Off;
                                    entity.attributes["value"] = serde_json::json!(0);
                                    entity.attributes["raw"] = Value::String(payload.clone());
                                    entities.upsert(entity);
                                    debug!(entity_id = %motion_id, "mqtt motion cleared (Home Security event 254)");
                                }
                                continue;
                            }
                            if !is_observable_property(&parsed) {
                                debug!(topic = %topic, "skipping non-device zwave topic");
                                continue;
                            }
                            let mut entity = entity_from_topic(&parsed, &payload, &topic);
                            // Layer 1: explicit yaml overrides win.
                            apply_entity_overrides(&mut entity, &config.entity_overrides);
                            // Staleness guard: zwave payloads carry `time`
                            // (epoch ms). Drop an update whose `time` is
                            // strictly older than the last one accepted, so a
                            // late retained message cannot clobber fresh state.
                            if let Some(ts) = serde_json::from_str::<Value>(&payload)
                                .ok()
                                .and_then(|v| v.get("time").and_then(|t| t.as_i64()))
                            {
                                if last_seen_time
                                    .get(&entity.id)
                                    .is_some_and(|prev| ts < *prev)
                                {
                                    debug!(
                                        entity_id = %entity.id,
                                        time = ts,
                                        previous = last_seen_time[&entity.id],
                                        "dropping stale zwave update (older than last accepted)"
                                    );
                                    continue;
                                }
                                last_seen_time.insert(entity.id.clone(), ts);
                            }
                            // Meters publish several times a second; only a
                            // real transition of a non-numeric entity is worth
                            // an info line (numeric chatter stays at debug).
                            let is_numeric = entity.numeric_value().is_some();
                            let change = entities.upsert(entity);
                            if change.old != change.new && !is_numeric {
                                info!(
                                    entity_id = %change.entity_id,
                                    from = %change.old,
                                    to = %change.new,
                                    "mqtt state change"
                                );
                            } else {
                                debug!(entity_id = %change.entity_id, "mqtt state unchanged");
                            }
                        }
                    }
                    Ok(_) => { /* other events ignored */ }
                    Err(e) => {
                        // The eventloop reconnects and re-subscribes on its own
                        // (clean_session(false) keeps the broker side alive).
                        warn!("mqtt eventloop error: {e}; reconnecting");
                    }
                }
            }
            Some(cmd) = event_tx.recv() => {
                if let Err(e) = do_publish(&client, &cmd.topic, &cmd.payload, cmd.retain).await {
                    warn!(topic = %cmd.topic, "publish failed: {e}");
                }
            }
            maybe_change = async {
                match relay_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match maybe_change {
                    Ok(change) => {
                        if !config.relay_to_broker {
                            continue;
                        }
                        if let Some(entity) = entities.get(&change.entity_id) {
                            match relay_target(&entity, &config) {
                                // Echo the current state back to the broker so
                                // HA and other subscribers see a fresh mirror.
                                Some(path) => {
                                    let echo_payload = entity.value_display();
                                    let _ = do_publish(&client, path, &echo_payload, true).await;
                                }
                                // Discovery config topic, or a topic inside our
                                // own ingest prefix (the garage power-meter
                                // `off`/`unknown` storm) — never echo those.
                                None => debug!(
                                    entity_id = %change.entity_id,
                                    topic = entity.topic_path.as_deref().unwrap_or(""),
                                    "relay skipped"
                                ),
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        debug!(n, "missed state changes (lagged)");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        relay_rx = None;
                    }
                }
            }
        }

        // NOTE: there is deliberately no periodic or reconnect re-subscribe
        // here. A fresh SUBSCRIBE re-delivers every retained message under the
        // subscribe filter; with the old two-prefix setup that replayed a
        // ~13k-topic `homeassistant/` backlog every 30 s and raced live
        // `hearthwise/` state (visible Home-app flicker). `clean_session(false)`
        // plus the fixed client id `hearthwise` makes the broker keep the
        // subscriptions across reconnects, so nothing needs re-subscribing.
    }
}

/// Outbound-only helper: construct the Entities publisher for this worker.
pub fn command_publisher(
    tx: mpsc::UnboundedSender<MqttCommand>,
) -> Arc<dyn CommandPublisher> {
    Arc::new(MqttCommandPublisher::new(tx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_command_refuses_discovery_config_topic() {
        // A command_topic that resolved to the discovery config announcement
        // itself must never be written — that would clobber discovery metadata.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pub_ = MqttCommandPublisher::new(tx);
        let attributes = serde_json::json!({
            "command_topic": "~/config",
            "config": { "~": "LeftGarage" },
        });
        pub_.publish_command("cover.leftgarage", "open", None, &attributes);
        assert!(
            rx.try_recv().is_err(),
            "no command must be enqueued for a discovery config topic"
        );
    }

    #[test]
    fn publish_command_uses_command_topic_branch() {
        // command_topic present -> discovery command branch wins over
        // topic_path, honouring the cargo-style payload vocabulary.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pub_ = MqttCommandPublisher::new(tx);
        let attributes = serde_json::json!({
            "command_topic": "~/command/door",
            "config": { "~": "LeftGarage", "payload_open": "OPEN", "payload_close": "CLOSE" },
        });
        pub_.publish_command("cover.leftgarage", "open", Some("ignored/topic"), &attributes);
        let cmd = rx.try_recv().unwrap();
        assert_eq!(cmd.topic, "LeftGarage/command/door");
        assert_eq!(cmd.payload, "OPEN");
    }

    #[test]
    fn numeric_light_commands_publish_verbatim_not_on_off() {
        // Regression for the "jumps to 22%" bug: a numeric command on a light
        // is a brightness percentage, so "1" must be published as "1", never
        // coerced to the switch payload ON (which made the dimmer jump back to
        // its previous level).
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pub_ = MqttCommandPublisher::new(tx);
        let attributes = serde_json::json!({
            "device_class": "light",
            "topic_path": "hearthwise/kids_room/38/0/currentValue",
        });
        pub_.publish_command(
            "light.kids_room_38",
            "1",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        let cmd = rx.try_recv().unwrap();
        assert_eq!(cmd.topic, "hearthwise/kids_room/38/0/targetValue/set");
        assert_eq!(cmd.payload, "1");

        // A non-numeric value on a light still publishes verbatim.
        let (tx2, mut rx2) = mpsc::unbounded_channel();
        let pub2 = MqttCommandPublisher::new(tx2);
        pub2.publish_command(
            "light.kids_room_38",
            "73",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        let cmd2 = rx2.try_recv().unwrap();
        assert_eq!(cmd2.payload, "73");

        // "on"/"off" on a light remain switch vocabulary.
        let (tx3, mut rx3) = mpsc::unbounded_channel();
        let pub3 = MqttCommandPublisher::new(tx3);
        pub3.publish_command(
            "light.kids_room_38",
            "on",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        let cmd3 = rx3.try_recv().unwrap();
        assert_eq!(cmd3.payload, "ON");
    }

    #[test]
    fn zwave_dimmer_accepts_every_percent_from_1_to_100() {
        // Regression: 100% was published as level 100, which is not a valid
        // Z-Wave Multilevel Switch level (0..=99), so the light ignored it.
        let attributes = serde_json::json!({ "device_class": "light" });
        for (path, topic) in [
            (
                "homeassistant/man_cave/man_cave/38/0/currentValue",
                "homeassistant/man_cave/man_cave/38/0/targetValue/set",
            ),
            (
                "homeassistant/man_cave/man_cave/38/0/level",
                "homeassistant/man_cave/man_cave/38/0/level/set",
            ),
        ] {
            for percent in 1..=100u32 {
                let (tx, mut rx) = mpsc::unbounded_channel();
                MqttCommandPublisher::new(tx).publish_command(
                    "light.man_cave_38",
                    &percent.to_string(),
                    Some(path),
                    &attributes,
                );
                let cmd = rx.try_recv().unwrap();
                assert_eq!(cmd.topic, topic);
                assert_eq!(cmd.payload, percent.min(99).to_string());
            }
        }
    }

    #[test]
    fn non_zwave_light_keeps_100_verbatim() {
        // The 99 ceiling is a Z-Wave rule, not a general one.
        let (tx, mut rx) = mpsc::unbounded_channel();
        MqttCommandPublisher::new(tx).publish_command(
            "light.lamp",
            "100",
            None,
            &serde_json::json!({ "command_topic": "lamp/set" }),
        );
        assert_eq!(rx.try_recv().unwrap().payload, "100");
    }

    #[test]
    fn zwave_dimmer_full_on_reports_100_percent() {
        // The dimmer reports full on as 99; without the reverse mapping a
        // light set to 100% would read back as 99%.
        let topic = "homeassistant/man_cave/man_cave/38/0/currentValue";
        let p = parse_topic(topic, "homeassistant").unwrap();
        for (level, percent) in [(0u64, 0u64), (1, 1), (50, 50), (98, 98), (99, 100)] {
            let e = entity_from_topic(&p, &format!(r#"{{"time":1,"value":{level}}}"#), topic);
            assert_eq!(e.attributes["brightness"].as_u64(), Some(percent));
            assert_eq!(e.attributes["value"].as_f64(), Some(percent as f64));
        }
    }

    #[test]
    fn switch_numeric_values_still_publish_on_off() {
        // The fix must NOT change switch behaviour: a numeric "1" on a switch
        // is still a switch-on. Covers are unaffected ("open" -> OPEN).
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pub_ = MqttCommandPublisher::new(tx);
        let attributes = serde_json::json!({
            "topic_path": "hearthwise/garage/37/0/currentValue",
        });
        pub_.publish_command(
            "switch.garage_37",
            "1",
            Some("hearthwise/garage/37/0/currentValue"),
            &attributes,
        );
        let cmd = rx.try_recv().unwrap();
        assert_eq!(cmd.payload, "ON");
    }

    #[test]
    fn publish_command_numeric_light_level_is_verbatim_not_on_off() {
        // The 22% bug: a ramp step of 1 on a dimmer used to coerce to "ON",
        // so the zwavejs2mqtt targetValue/set jumped the light to its
        // previous level instead of 1%. A numeric level on a light must be
        // published verbatim (the percentage), while "on"/"off" still map.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pub_ = MqttCommandPublisher::new(tx);
        let attributes = serde_json::json!({
            "device_class": "light",
            "brightness": 1,
        });

        // "1" on a light: verbatim percent, not "ON".
        pub_.publish_command(
            "light.kids_room_38",
            "1",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        let cmd = rx.try_recv().unwrap();
        assert_eq!(cmd.topic, "hearthwise/kids_room/38/0/targetValue/set");
        assert_eq!(cmd.payload, "1", "a numeric light level must not be coerced to ON");

        // "on"/"off" on a light still map to ON/OFF.
        pub_.publish_command(
            "light.kids_room_38",
            "on",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        assert_eq!(rx.try_recv().unwrap().payload, "ON");
        pub_.publish_command(
            "light.kids_room_38",
            "off",
            Some("hearthwise/kids_room/38/0/currentValue"),
            &attributes,
        );
        assert_eq!(rx.try_recv().unwrap().payload, "OFF");

        // A numeric on a switch keeps the old ON/OFF behaviour (1 == on).
        let switch_attrs = serde_json::json!({"device_class": "switch"});
        pub_.publish_command(
            "switch.something",
            "1",
            Some("hearthwise/switch/37/0/currentValue"),
            &switch_attrs,
        );
        assert_eq!(rx.try_recv().unwrap().payload, "ON");
    }

    #[test]
    fn parses_old_shape_topic() {
        let p = parse_topic("homeassistant/node_a/node_a/37/0/currentValue", "homeassistant").unwrap();
        assert!(p.is_old);
        assert_eq!(p.node_name, "node_a");
        assert_eq!(p.channel_id, 37);
        assert_eq!(p.value_id, Some(0));
        assert_eq!(p.rest, "node_a/node_a/37/0/currentValue");
    }

    #[test]
    fn parses_new_shape_topic() {
        let p = parse_topic("homeassistant/Garage/Power_Meter/50/0/value/66049", "homeassistant").unwrap();
        assert!(!p.is_old);
        assert_eq!(p.node_location.as_deref(), Some("Garage"));
        assert_eq!(p.node_name, "Power_Meter");
        assert_eq!(p.channel_id, 50);
        assert_eq!(p.endpoint, Some(0));
        assert_eq!(p.property.as_deref(), Some("value"));
        assert_eq!(p.property_key.as_deref(), Some("66049"));
    }

    #[test]
    fn parses_unkeyed_new_shape_topic() {
        let p = parse_topic("homeassistant/garage/garage_inside_door/48/0/Door-Window", "homeassistant").unwrap();
        assert!(!p.is_old);
        assert_eq!(p.channel_id, 48);
        assert_eq!(p.endpoint, Some(0));
        assert_eq!(p.property.as_deref(), Some("Door-Window"));
        assert_eq!(p.property_key, None);
        assert_eq!(p.node_name, "garage_inside_door");
        assert_eq!(p.node_location.as_deref(), Some("garage"));
    }

    #[test]
    fn classifies_switch_payloads() {
        let e = entity_from_topic(
            &parse_topic("homeassistant/node_a/node_a/37/0/value", "homeassistant").unwrap(),
            "ON",
            "homeassistant/node_a/node_a/37/0/value",
        );
        assert_eq!(e.id, "switch.node_a_37_value");
        assert!(matches!(e.state, EntityState::On));

        let e2 = entity_from_topic(
            &parse_topic("homeassistant/node_b/node_b/1/0/value", "homeassistant").unwrap(),
            "12.5",
            "homeassistant/node_b/node_b/1/0/value",
        );
        assert_eq!(e2.id, "sensor.node_b_1_value");
        assert!((e2.attributes["value"].as_f64().unwrap() - 12.5).abs() < 1e-9);
    }

    #[test]
    fn parses_new_shape_json_payload_as_sensor() {
        let p = parse_topic("homeassistant/Garage/Power_Meter/50/0/value/66049", "homeassistant").unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1718000000000,"value":2493.416,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            "homeassistant/Garage/Power_Meter/50/0/value/66049",
        );
        assert_eq!(e.id, "sensor.garage_power_meter_50_value_66049");
        assert!(matches!(e.state, EntityState::Unknown));
        assert_eq!(e.unit.as_deref(), Some("W"));
        assert_eq!(e.attributes["device_class"].as_str(), Some("power"));
        assert_eq!(e.attributes["value"].as_f64().unwrap(), 2493.416);
        assert_eq!(e.attributes["nodeName"].as_str(), Some("Power Meter"));
        assert_eq!(e.attributes["nodeLocation"].as_str(), Some("Garage"));
        assert_eq!(e.attributes["topic_path"].as_str(), Some("homeassistant/Garage/Power_Meter/50/0/value/66049"));
    }

    #[test]
    fn meter_root_kwh_keeps_id_and_uses_kwh_unit() {
        let topic = "homeassistant/Garage/Power_Meter/50/0/value/65537";
        let p = parse_topic(topic, "homeassistant").unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1798576416317,"value":3868.509,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            topic,
        );
        assert_eq!(e.id, "sensor.garage_power_meter_50_value_65537");
        assert_eq!(e.unit.as_deref(), Some("kWh"));
        assert_eq!(e.attributes["device_class"].as_str(), Some("energy"));
        assert_eq!(e.display_name, "Power Meter Electric Consumption kWh");
    }

    #[test]
    fn meter_endpoint_gets_distinct_id_and_clamp_name() {
        let topic = "homeassistant/Garage/Power_Meter/50/2/value/66049";
        let p = parse_topic(topic, "homeassistant").unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1798563820484,"value":316.049,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            topic,
        );
        assert_eq!(e.id, "sensor.garage_power_meter_50_2_value_66049");
        assert_eq!(e.unit.as_deref(), Some("W"));
        assert_eq!(e.attributes["device_class"].as_str(), Some("power"));
        assert_eq!(e.display_name, "Power Meter Clamp 2 Electric Consumption W");
    }

    #[test]
    fn meter_scales_distinguish_voltage_current_and_production() {
        let voltage = "homeassistant/Garage/Power_Meter/50/0/value/66561";
        let p = parse_topic(voltage, "homeassistant").unwrap();
        let v = entity_from_topic(
            &p,
            r#"{"value":119.46,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            voltage,
        );
        assert_eq!(v.id, "sensor.garage_power_meter_50_value_66561");
        assert_eq!(v.unit.as_deref(), Some("V"));
        assert_eq!(v.attributes["device_class"].as_str(), Some("voltage"));

        let production = "homeassistant/Garage/Power_Meter/50/0/value/65538";
        let p = parse_topic(production, "homeassistant").unwrap();
        let prod = entity_from_topic(
            &p,
            r#"{"value":8167.729,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            production,
        );
        assert_eq!(prod.id, "sensor.garage_power_meter_50_value_65538");
        assert_eq!(prod.unit.as_deref(), Some("kWh"));
        assert_eq!(prod.attributes["device_class"].as_str(), Some("energy"));
        assert_eq!(prod.display_name, "Power Meter Electric Production kWh");
    }

    #[test]
    fn parses_door_topic_as_binary_sensor() {
        let p = parse_topic("homeassistant/garage/garage_inside_door/48/0/Door-Window", "homeassistant").unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1718000000000,"value":"open","nodeName":"garage_inside_door","nodeLocation":"garage"}"#,
            "homeassistant/garage/garage_inside_door/48/0/Door-Window",
        );
        assert_eq!(e.id, "binary_sensor.garage_garage_inside_door_48_door_window");
        assert_eq!(e.unit, None);
        assert_eq!(e.attributes["device_class"].as_str(), Some("door"));
        assert!(matches!(e.state, EntityState::On));
    }

    #[test]
    fn battery_level_is_a_sensor_even_on_a_door_node() {
        // CC 128 is Battery; "closet door" is the node name, not a contact.
        let p = parse_topic("homeassistant/hall/closet_door/128/0/level", "homeassistant")
            .unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":100,"nodeName":"closet door","nodeLocation":"hall"}"#,
            "homeassistant/hall/closet_door/128/0/level",
        );
        assert_eq!(e.id, "sensor.hall_closet_door_128_level");
        assert_eq!(e.attributes["device_class"].as_str(), Some("battery"));
    }

    #[test]
    fn zwave_command_class_37_is_a_switch() {
        let p = parse_topic("homeassistant/garage/garage_light/37/0/value", "homeassistant")
            .unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1718000000000,"value":true,"nodeName":"garage_light","nodeLocation":"garage"}"#,
            "homeassistant/garage/garage_light/37/0/value",
        );
        assert_eq!(e.id, "switch.garage_garage_light_37_value");
        assert!(matches!(e.state, EntityState::On));
    }

    #[test]
    fn zwave_command_class_38_is_a_dimmable_light() {
        let p = parse_topic("homeassistant/man_cave/man_cave/38/0/currentValue", "homeassistant")
            .unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1718000000000,"value":10,"nodeName":"man cave"}"#,
            "homeassistant/man_cave/man_cave/38/0/currentValue",
        );
        assert_eq!(e.id, "light.man_cave_38");
        assert_eq!(e.attributes["brightness"].as_u64(), Some(10));
    }

    #[test]
    fn zwave_command_class_98_is_a_lock() {
        let p = parse_topic("homeassistant/front_door/front_door/98/0/currentValue", "homeassistant")
            .unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":"locked","nodeName":"front_door"}"#,
            "homeassistant/front_door/front_door/98/0/currentValue",
        );
        assert_eq!(e.id, "lock.front_door_98");
    }

    #[test]
    fn dimmer_level_above_zero_reads_as_on() {
        let p = parse_topic("homeassistant/man_cave/man_cave/38/0/currentValue", "homeassistant")
            .unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":10,"nodeName":"man cave"}"#,
            "homeassistant/man_cave/man_cave/38/0/currentValue",
        );
        assert_eq!(e.id, "light.man_cave_38");
        assert!(matches!(e.state, EntityState::On), "level 10 must be on");
    }

    #[test]
    fn discovery_state_uses_payload_vocabulary() {
        let config = serde_json::json!({"payload_on": "obstructed", "payload_off": "clear"});
        assert!(matches!(
            state_from_discovery_payload(&Value::String("obstructed".into()), &config),
            EntityState::On
        ));
        assert!(matches!(
            state_from_discovery_payload(&Value::String("clear".into()), &config),
            EntityState::Off
        ));
        let door = serde_json::json!({"payload_open": "open", "payload_close": "close"});
        assert!(matches!(
            state_from_discovery_payload(&Value::String("closed".into()), &door),
            EntityState::Off
        ));
    }

    #[test]
    fn parses_ha_discovery_config_topic() {
        let d = parse_discovery("homeassistant/cover/LeftGarage/config", "homeassistant").unwrap();
        assert_eq!(d.domain, "cover");
        assert_eq!(d.object_id, "LeftGarage");
        assert!(parse_discovery("homeassistant/cover/LeftGarage/state", "homeassistant").is_none());
        assert!(parse_discovery("homeassistant/LeftGarage/status/door", "homeassistant").is_none());
    }

    #[test]
    fn discovery_config_yields_a_cover_entity() {
        let d = parse_discovery("homeassistant/cover/LeftGarage/config", "homeassistant").unwrap();
        let payload = r#"{"~":"LeftGarage","name":"Door","unique_id":"LeftGarage_BC:FF","device_class":"garage","command_topic":"~/command/door","state_topic":"~/status/door","device":{"name":"LeftGarage","identifiers":"LeftGarage_BC:FF"}}"#;
        let e = entity_from_discovery(&d, payload, "homeassistant/cover/LeftGarage/config").unwrap();
        assert_eq!(e.id, "cover.leftgarage");
        assert_eq!(e.display_name, "LeftGarage Door");
        assert_eq!(e.attributes["device_class"].as_str(), Some("garage"));
        assert_eq!(e.attributes["state_topic"].as_str(), Some("~/status/door"));
        assert!(e.attributes["discovery"].as_bool().unwrap());
        assert_eq!(e.device_id.as_deref(), Some("LeftGarage_BC:FF"));
    }

    #[test]
    fn discovery_config_rejects_unsupported_domain() {
        let d = parse_discovery("homeassistant/update/foo/config", "homeassistant").unwrap();
        assert!(entity_from_discovery(&d, r#"{"name":"x"}"#, "homeassistant/update/foo/config").is_none());
    }

    fn test_mqtt_config(prefix: &str, relay_to_broker: bool) -> MqttConfig {
        MqttConfig {
            broker: "127.0.0.1:1883".to_string(),
            username: None,
            password: None,
            prefix: prefix.to_string(),
            prefixes: vec![prefix.to_string()],
            entity_overrides: std::collections::HashMap::new(),
            relay_to_broker,
        }
    }

    #[test]
    fn own_ingest_topic_detection() {
        // Inside our `homeassistant/#` subscription: must be treated as ours.
        assert!(is_own_ingest_topic(
            "homeassistant",
            "homeassistant/Garage/Power_Meter/50/0/value/66049"
        ));
        // A discovery state topic outside the prefix is legitimately relayable.
        assert!(!is_own_ingest_topic("homeassistant", "LeftGarage/status/door"));
        // Prefix must match on a topic boundary, not as a raw string prefix.
        assert!(!is_own_ingest_topic("homeassistant", "homeassistantx/foo"));
        assert!(is_own_ingest_topic("homeassistant", "homeassistant/"));
        assert!(is_own_ingest_topic("homeassistant/", "homeassistant/foo/bar"));
        assert!(!is_own_ingest_topic("homeassistant", "other/homeassistant/foo"));
        assert!(!is_own_ingest_topic("", "homeassistant/foo"));
    }

    /// Regression: a zwave value topic (inside our own ingest prefix) must never
    /// be relayed back. Relaying it re-triggers ingest and oscillates forever
    /// (`sensor.garage_power_meter_50_value_66818` from=unknown to=off / back).
    #[test]
    fn no_relay_onto_own_ingest_topic_after_state_change() {
        let config = test_mqtt_config("homeassistant", true);
        let topic = "homeassistant/Garage/Power_Meter/50/0/value/66049";
        let parsed = parse_topic(topic, "homeassistant").unwrap();
        let entity = entity_from_topic(
            &parsed,
            r#"{"time":1718000000000,"value":2493.416,"nodeName":"Power Meter","nodeLocation":"Garage"}"#,
            topic,
        );
        assert_eq!(entity.id, "sensor.garage_power_meter_50_value_66049");
        assert_eq!(entity.topic_path.as_deref(), Some(topic));
        assert_eq!(
            relay_target(&entity, &config),
            None,
            "must not publish state onto the topic it was ingested from"
        );

        // The same entity flipped to an unknown/off state still refuses to relay.
        let mut oscillated = entity.clone();
        oscillated.state = EntityState::Off;
        oscillated.attributes["raw"] = Value::String("off".to_string());
        assert_eq!(relay_target(&oscillated, &config), None);
    }

    #[test]
    fn relay_target_allows_outside_topics_and_respects_switches() {
        let config = test_mqtt_config("homeassistant", true);
        let mut entity = Entity::new("cover.leftgarage", "LeftGarage Door", EntityPlatform::Mqtt);
        entity.topic_path = Some("LeftGarage/status/door".to_string());
        assert_eq!(relay_target(&entity, &config), Some("LeftGarage/status/door"));

        let off = test_mqtt_config("homeassistant", false);
        assert_eq!(relay_target(&entity, &off), None);

        // Discovery config topics stay un-relayed regardless of topic shape.
        entity.attributes["discovery"] = Value::Bool(true);
        assert_eq!(relay_target(&entity, &config), None);
    }

    #[test]
    fn multi_prefix_subscribe_list_and_echo_guard() {
        let prefixes = vec!["hearthwise".to_string(), "homeassistant".to_string()];
        // One `<prefix>/#` filter per configured prefix.
        assert_eq!(
            subscribe_topics(&prefixes),
            vec!["hearthwise/#".to_string(), "homeassistant/#".to_string()]
        );
        // The guard matches topics under ANY prefix ...
        assert!(is_own_ingest_topics(&prefixes, "hearthwise/node_a/37/0/value"));
        assert!(is_own_ingest_topics(&prefixes, "homeassistant/node_a/37/0/value"));
        // ... and matched_prefix reports which one a topic lives under.
        assert_eq!(matched_prefix(&prefixes, "hearthwise/foo/bar"), Some("hearthwise"));
        assert_eq!(matched_prefix(&prefixes, "homeassistant/foo/bar"), Some("homeassistant"));
        assert_eq!(matched_prefix(&prefixes, "other/foo/bar"), None);
        // Near-miss prefixes must NOT match (topic-boundary semantics).
        assert!(!is_own_ingest_topics(&prefixes, "hearthwisefoo/bar"));
        assert!(!is_own_ingest_topics(&prefixes, "homeassistantx/foo"));
        assert!(!is_own_ingest_topics(&prefixes, "hearthwisex/node_a/37"));
        assert_eq!(matched_prefix(&prefixes, "hearthwisefoo/bar"), None);
        // The relay guard refuses topics under any configured prefix.
        let config = MqttConfig {
            broker: "127.0.0.1:1883".to_string(),
            username: None,
            password: None,
            prefix: "hearthwise".to_string(),
            prefixes: prefixes.clone(),
            entity_overrides: std::collections::HashMap::new(),
            relay_to_broker: true,
        };
        let mut entity = Entity::new("switch.x_37", "X", EntityPlatform::Mqtt);
        entity.topic_path = Some("hearthwise/node_a/37/0/value".to_string());
        assert_eq!(relay_target(&entity, &config), None);
        entity.topic_path = Some("homeassistant/node_a/37/0/value".to_string());
        assert_eq!(relay_target(&entity, &config), None);
        // A discovery state topic outside every prefix stays relayable.
        entity.topic_path = Some("LeftGarage/status/door".to_string());
        assert_eq!(relay_target(&entity, &config), Some("LeftGarage/status/door"));
    }

    #[test]
    fn topic_entities_get_normalized_names_and_room_from_payload() {
        // Layer 2: `nodeName` -> title-cased display name, `nodeLocation` -> room.
        let p = parse_topic(
            "homeassistant/master_bedroom/joe_nightstand/38/0/targetValue",
            "homeassistant",
        ).unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":true,"nodeName":"joe nightstand","nodeLocation":"master bedroom"}"#,
            "homeassistant/master_bedroom/joe_nightstand/38/0/targetValue",
        );
        assert_eq!(e.display_name, "Joe Nightstand");
        assert_eq!(e.room.as_deref(), Some("Master Bedroom"));
    }

    #[test]
    fn discovery_entity_with_empty_name_falls_back_to_id_derivation() {
        // A discovery payload whose `name` is empty must not yield an empty
        // display name: layer 3 derives one from the entity id.
        let topic = "homeassistant/cover/left_garage/config";
        let payload = r#"{"name":"","~":"leftgarage","state_topic":"leftgarage/status/door"}"#;
        let discovery = parse_discovery(topic, "homeassistant").unwrap();
        let e = entity_from_discovery(&discovery, payload, topic).unwrap();
        assert_eq!(e.id, "cover.left_garage");
        assert_eq!(e.display_name, "Left Garage");
    }

    #[test]
    fn alarm_topic_falls_back_to_sensor_lane() {
        let p = parse_topic("homeassistant/garage/garage_inside_door/113/0/alarmType", "homeassistant").unwrap();
        let e = entity_from_topic(
            &p,
            r#"{"time":1718000000000,"value":0,"nodeName":"garage_inside_door","nodeLocation":"garage"}"#,
            "homeassistant/garage/garage_inside_door/113/0/alarmType",
        );
        assert_eq!(e.id, "sensor.garage_garage_inside_door_113_alarmtype");
        assert_eq!(e.device_id.as_deref(), Some("garage_inside_door"));
    }

    #[test]
    fn grouped_notification_door_contact_ingests_as_binary_sensor() {
        let topic = "hearthwise/living_room/front_door/113/0/Access_Control/Opening_state";
        let p = parse_topic(topic, "hearthwise").unwrap();
        assert_eq!(p.channel_id, 113);
        assert_eq!(p.endpoint, Some(0));
        assert_eq!(p.group.as_deref(), Some("Access_Control"));
        assert_eq!(p.property.as_deref(), Some("Opening_state"));
        assert!(is_observable_property(&p));

        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":1,"nodeName":"front door","nodeLocation":"living room"}"#,
            topic,
        );
        assert_eq!(
            e.id,
            "binary_sensor.living_room_front_door_113_access_control_opening_state"
        );
        assert_eq!(e.state, EntityState::On);
        assert_eq!(
            e.attributes.get("device_class").and_then(Value::as_str),
            Some("door")
        );
    }

    #[test]
    fn motion_status_maps_event_codes_and_clear_event_finds_entity() {
        let topic = "hearthwise/Kids_Room_Door/113/0/Home_Security/Motion_sensor_status";
        let p = parse_topic(topic, "hearthwise").unwrap();
        assert!(is_observable_property(&p));

        let on = entity_from_topic(
            &p,
            r#"{"time":1,"value":8,"nodeName":"Kids Room Door"}"#,
            topic,
        );
        assert_eq!(
            on.id,
            "binary_sensor.kids_room_door_113_home_security_motion_sensor_status"
        );
        assert_eq!(on.state, EntityState::On);
        assert_eq!(
            on.attributes.get("device_class").and_then(Value::as_str),
            Some("motion")
        );

        let off = entity_from_topic(
            &p,
            r#"{"time":2,"value":0,"nodeName":"Kids Room Door"}"#,
            topic,
        );
        assert_eq!(off.state, EntityState::Off);

        // The PST02A sends motion-end as Home_Security event 254, which
        // zwave-js publishes under the `unknown` bucket; it must resolve to
        // the same motion entity so the state returns to Off.
        let clear_topic = "hearthwise/Kids_Room_Door/113/0/Home_Security/unknown";
        let clear = parse_topic(clear_topic, "hearthwise").unwrap();
        assert_eq!(
            motion_clear_target(&clear, r#"{"time":3,"value":254}"#).as_deref(),
            Some("binary_sensor.kids_room_door_113_home_security_motion_sensor_status")
        );
        // Other Home Security events are not motion clears.
        assert_eq!(motion_clear_target(&clear, r#"{"time":3,"value":4}"#), None);
    }

    #[test]
    fn smoke_co_and_temperature_topics_ingest_with_device_classes() {
        let t = "hearthwise/hall/smoke_alarm/113/0/Smoke_Alarm/Sensor_status";
        let p = parse_topic(t, "hearthwise").unwrap();
        assert!(is_observable_property(&p));
        let e = entity_from_topic(
            &p,
            r#"{"time":1,"value":0,"nodeName":"smoke_alarm","nodeLocation":"hall"}"#,
            t,
        );
        assert_eq!(e.id, "sensor.hall_smoke_alarm_113_smoke_alarm_sensor_status");
        assert_eq!(
            e.attributes.get("device_class").and_then(Value::as_str),
            Some("smoke")
        );

        let t2 = "hearthwise/hall/smoke_alarm/113/0/CO_Alarm/Sensor_status";
        let p2 = parse_topic(t2, "hearthwise").unwrap();
        let e2 = entity_from_topic(&p2, r#"{"time":1,"value":0}"#, t2);
        assert_eq!(
            e2.attributes.get("device_class").and_then(Value::as_str),
            Some("carbon_monoxide")
        );

        let t3 = "hearthwise/Kids_Room_Door/49/0/Air_temperature";
        let p3 = parse_topic(t3, "hearthwise").unwrap();
        assert!(is_observable_property(&p3));
        let e3 = entity_from_topic(
            &p3,
            r#"{"time":1,"value":73,"nodeName":"Kids Room Door"}"#,
            t3,
        );
        assert_eq!(e3.id, "sensor.kids_room_door_49_air_temperature");
        assert_eq!(e3.unit.as_deref(), Some("°F"));
        assert_eq!(
            e3.attributes.get("device_class").and_then(Value::as_str),
            Some("temperature")
        );
    }

    #[test]
    fn notification_metadata_topics_stay_hidden() {
        for t in [
            "hearthwise/hall/smoke_alarm/113/0/Smoke_Alarm/Alarm_status",
            "hearthwise/Kids_Room_Door/113/0/Home_Security/Cover_status",
            "hearthwise/living_room/front_door/113/0/Access_Control/Door_state",
            "hearthwise/living_room/front_door/113/0/Access_Control/Door_state_simple",
            "hearthwise/living_room/front_door/113/0/alarmType",
        ] {
            let p = parse_topic(t, "hearthwise").unwrap();
            assert!(!is_observable_property(&p), "{t} must not be ingested");
        }
    }
}
