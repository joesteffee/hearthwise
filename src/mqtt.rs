//! MQTT worker: subscribes `<prefix>/#`, updates the entities registry on every
//! currentValue message, and re-publishes commands issued via `Entities::set`
//! (targetValue/set under the same prefix path).
//!
//! State is also relayed back to the broker (same prefix) so the HA side and
//! other subscribers keep seeing a fresh mirror. We never crash the process on
//! network errors: every event loop error is logged and the loop continues.
//!
//! Honest gap: the topic structure `homeassistant/<node>/<node>/<channel_id>/<value_id>/<value>/currentValue`
//! does not encode the entity type, so switch vs sensor classification is a
//! documented heuristic: payloads "on"/"off" (case-insensitive) or "1"/"0"
//! classify as switches, everything else is a sensor.

use std::sync::Arc;
use std::time::Duration;

use rumqttc::{AsyncClient, Event, MqttOptions, QoS};
use secrecy::ExposeSecret;
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, info, warn};

use crate::entities::{CommandPublisher, Entity, EntityPlatform, EntityState, Entities, StateChange};
use crate::config::MqttConfig;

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

impl CommandPublisher for MqttCommandPublisher {
    fn publish_command(&self, _entity_id: &str, value: &str, topic_path: Option<&str>) {
        let Some(path) = topic_path else {
            warn!("command for entity without a currentValue topic path; not published");
            return;
        };
        let Some(parent) = path.strip_suffix("/currentValue") else {
            warn!("entity topic {} is not a currentValue topic; not published", path);
            return;
        };
        let target = format!("{}/targetValue/set", parent);
        // HA expects ON/OFF for switches; everything else (numbers/values) is
        // sent verbatim.
        let payload = match value.to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" => "ON".to_string(),
            "off" | "0" | "false" | "closed" | "lock" => "OFF".to_string(),
            _ => value.to_string(),
        };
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

/// Split a topic path `<prefix>/<node>/<node>/<channel_id>/<value_id>/currentValue`.
fn parse_topic(topic: &str, prefix: &str) -> Option<(String, String, u16, u16)> {
    let rest = topic.strip_prefix(prefix)?.trim_start_matches('/').to_string();
    let parts: Vec<&str> = rest.split('/').collect();
    if parts.len() < 5 {
        return None;
    }
    if parts[parts.len() - 1] != "currentValue" {
        return None;
    }
    let value_id: u16 = parts[parts.len() - 2].parse().ok()?;
    let channel_id: u16 = parts[parts.len() - 3].parse().ok()?;
    let node = parts[0].to_string();
    Some((node, rest, channel_id, value_id))
}

/// Build the entity that corresponds to an incoming currentValue message.
fn entity_from_topic(node: &str, payload: &str, topic_full: &str) -> Entity {
    let payload_lc = payload.trim().to_ascii_lowercase();
    let (kind, numeric) = match payload_lc.as_str() {
        "on" | "off" | "1" | "0" | "true" | "false" | "open" | "closed" | "unlock" | "lock" => {
            ("switch", None)
        }
        _ => ("sensor", payload.trim().parse::<f64>().ok()),
    };
    let entity_id = format!("{}.{}", kind, node);
    let mut attributes = serde_json::json!({ "raw": payload.trim() });
    let unit = match numeric {
        Some(n) => {
            attributes["value"] = serde_json::json!(n);
            None
        }
        None => None,
    };
    let state = match payload_lc.as_str() {
        "on" | "1" | "true" | "open" | "unlock" => EntityState::On,
        "off" | "0" | "false" | "closed" | "lock" => EntityState::Off,
        _ => EntityState::Unknown,
    };
    Entity {
        id: entity_id,
        display_name: node.replace('_', " "),
        platform: EntityPlatform::Mqtt,
        state,
        attributes,
        device_id: Some(node.to_string()),
        room: None,
        unit,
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
    let (client, mut eventloop) = AsyncClient::new(opts, 10);
    let sub_topic = format!("{}/#", config.prefix);
    let sub_result = client.subscribe(sub_topic.clone(), QoS::AtLeastOnce).await;
    if let Err(e) = sub_result {
        warn!("initial subscribe to {} failed: {e}", sub_topic);
    }

    let mut last_resubscribe = std::time::Instant::now();
    let mut relay_rx: Option<broadcast::Receiver<StateChange>> = Some(entities.subscribe());

    loop {
        tokio::select! {
            event = eventloop.poll() => {
                match event {
                    Ok(Event::Incoming(rumqttc::Packet::Publish(p))) => {
                        let topic = p.topic.clone();
                        let payload = String::from_utf8_lossy(&p.payload).trim().to_string();
                        debug!(topic, payload, "mqtt publish received");
                        if !topic.starts_with(&config.prefix) {
                            continue;
                        }
                        if let Some((node, _rest, channel_id, value_id)) = parse_topic(&topic, &config.prefix) {
                            let entity = entity_from_topic(&node, &payload, &topic);
                            let change = entities.upsert(entity);
                            info!(
                                entity_id = %change.entity_id,
                                channel_id, value_id,
                                "upserted entity from mqtt"
                            );
                        }
                    }
                    Ok(_) => { /* other events ignored */ }
                    Err(e) => {
                        warn!("mqtt eventloop error: {e}; resubscribing");
                        last_resubscribe = std::time::Instant::now();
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
                            if let Some(path) = entity.topic_path.as_deref() {
                                // Echo the current state back to the broker so
                                // HA and other subscribers see a fresh mirror.
                                // The echo's own incoming message finds no state
                                // change and does not re-echo.
                                let echo_payload = entity.value_display();
                                let _ = do_publish(&client, path, &echo_payload, true).await;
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

        if last_resubscribe.elapsed() >= Duration::from_secs(30) {
            if let Err(e) = client.subscribe(sub_topic.clone(), QoS::AtLeastOnce).await {
                debug!("re-subscribe failed: {e}");
            }
            last_resubscribe = std::time::Instant::now();
        }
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
    fn parses_topic() {
        let (node, rest, channel_id, value_id) =
            parse_topic("homeassistant/node_a/node_a/37/0/currentValue", "homeassistant").unwrap();
        assert_eq!(node, "node_a");
        assert_eq!(rest, "node_a/node_a/37/0/currentValue");
        assert_eq!(channel_id, 37);
        assert_eq!(value_id, 0);
    }

    #[test]
    fn classifies_switch_payloads() {
        let e = entity_from_topic("node_a", "ON", "homeassistant/node_a/node_a/37/0/currentValue");
        assert_eq!(e.id, "switch.node_a");
        assert!(matches!(e.state, EntityState::On));
        let e2 = entity_from_topic("node_b", "12.5", "homeassistant/node_b/node_b/1/0/currentValue");
        assert_eq!(e2.id, "sensor.node_b");
        assert!((e2.attributes["value"].as_f64().unwrap() - 12.5).abs() < 1e-9);
    }
}
