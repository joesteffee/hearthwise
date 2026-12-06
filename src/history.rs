//! State-history recorder.
//!
//! The registry is in-memory by design; durable history is written here from
//! the entity broadcast channel. Every accepted `StateChange` that carries a
//! real value becomes one `state_history` row, and rows older than
//! `history.raw_days` are pruned once full precision stops mattering.
//!
//! Units and every non-redundant transition are recorded, so `/v1/history`
//! answers "what was this entity doing at time T" without the registry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, info, warn};

use crate::db::Db;
use crate::entities::{Entities, EntityState, StateChange};

/// How long a burst of identical readings is collapsed. zwavejs2mqtt republishes
/// meters several times a second, which would otherwise dwarf every other
/// entity in the table.
const SAME_VALUE_WINDOW: Duration = Duration::from_secs(60);

pub struct HistoryRecorder {
    db: Arc<Mutex<Db>>,
    entities: Arc<Entities>,
    raw_days: u32,
    /// Last value kept per entity, so a meter republishing the same reading
    /// several times a second costs one row, not thousands.
    last_kept: Mutex<HashMap<String, (String, OffsetDateTime)>>,
}

impl HistoryRecorder {
    pub fn new(db: Arc<Mutex<Db>>, entities: Arc<Entities>, raw_days: u32) -> Self {
        Self {
            db,
            entities,
            raw_days,
            last_kept: Mutex::new(HashMap::new()),
        }
    }

    /// Record one change. Returns false when the value was skipped as a
    /// duplicate within [`SAME_VALUE_WINDOW`].
    pub fn record(&self, change: &StateChange) -> bool {
        // Unavailable/unknown transitions are noise: the entity simply has no
        // reading, and recording the absence would drown the real series.
        if matches!(change.new, EntityState::Unknown | EntityState::Unavailable) {
            return false;
        }
        if change.value.is_empty() || change.value == "unknown" || change.value == "unavailable" {
            return false;
        }

        let unit = change
            .unit
            .clone()
            .or_else(|| self.entities.get(&change.entity_id).and_then(|e| e.unit));
        let ts = change
            .ts
            .format(&Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());

        {
            let mut seen = self.last_kept.lock().unwrap();
            if let Some((value, at)) = seen.get(&change.entity_id) {
                let delta = change.ts - *at;
                if value == &change.value
                    && delta >= time::Duration::ZERO
                    && delta < time::Duration::seconds(SAME_VALUE_WINDOW.as_secs() as i64)
                {
                    return false;
                }
            }
            seen.insert(change.entity_id.clone(), (change.value.clone(), change.ts));
        }

        let db = self.db.lock().unwrap();
        if let Err(e) = db.insert_state(&ts, &change.entity_id, &change.value, unit.as_deref()) {
            warn!(entity_id = %change.entity_id, "history insert failed: {e}");
            return false;
        }
        true
    }

    /// Drop raw rows older than `history.raw_days`.
    pub fn prune(&self) -> usize {
        let cutoff = OffsetDateTime::now_utc() - time::Duration::days(self.raw_days as i64);
        let cutoff = cutoff
            .format(&Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());
        let db = self.db.lock().unwrap();
        match db.delete_history_before(&cutoff) {
            Ok(n) => n,
            Err(e) => {
                warn!("history prune failed: {e}");
                0
            }
        }
    }

    /// Consume the entity broadcast stream forever.
    pub async fn spawn(self: Arc<Self>) {
        let mut rx = self.entities.subscribe();
        let mut written: u64 = 0;
        let mut ticker = tokio::time::interval(Duration::from_secs(3600));
        ticker.tick().await; // the first tick fires immediately
        loop {
            tokio::select! {
                received = rx.recv() => match received {
                    Ok(change) => {
                        if self.record(&change) {
                            written += 1;
                            debug!(entity_id = %change.entity_id, value = %change.value, "history row written");
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        warn!(skipped, "history recorder lagged; some transitions were dropped");
                    }
                    Err(RecvError::Closed) => break,
                },
                _ = ticker.tick() => {
                    let pruned = self.prune();
                    info!(rows_written = written, pruned, raw_days = self.raw_days, "history maintenance");
                }
            }
        }
    }
}

/// `range=` values accepted by `/v1/history`: `15m`, `6h`, `13d`, `1w`.
pub fn parse_range(raw: &str) -> Option<i64> {
    let raw = raw.trim();
    let (number, unit) = raw.split_at(raw.find(|c: char| c.is_ascii_alphabetic())?);
    let value: i64 = number.parse().ok()?;
    if value <= 0 {
        return None;
    }
    let seconds = match unit.to_ascii_lowercase().as_str() {
        "s" => value,
        "m" => value * 60,
        "h" => value * 3600,
        "d" => value * 86_400,
        "w" => value * 604_800,
        _ => return None,
    };
    Some(seconds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::{Entity, EntityPlatform};
    use serde_json::json;

    fn tempdir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hearthwise-history-{}-{}",
            std::process::id(),
            OffsetDateTime::now_utc().unix_timestamp_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn harness() -> (HistoryRecorder, Arc<Entities>) {
        let dir = tempdir();
        let db = Arc::new(Mutex::new(Db::open(&dir.join("test.db")).unwrap()));
        let entities = Arc::new(Entities::new());
        let mut entity = Entity::new("sensor.garage_power", "Garage Power", EntityPlatform::Mqtt);
        entity.unit = Some("W".into());
        entity.attributes = json!({"value": 12.5});
        entities.upsert(entity);
        let recorder = HistoryRecorder::new(db, entities.clone(), 13);
        (recorder, entities)
    }

    fn change(value: f64, ts: OffsetDateTime) -> StateChange {
        StateChange {
            entity_id: "sensor.garage_power".into(),
            old: EntityState::On,
            new: EntityState::On,
            value: format!("{value}"),
            unit: Some("W".into()),
            ts,
        }
    }

    #[test]
    fn records_a_value_and_prunes_by_window() {
        let (recorder, _entities) = harness();
        let now = OffsetDateTime::now_utc();
        assert!(recorder.record(&change(12.5, now)));
        assert_eq!(recorder.db.lock().unwrap().query_history("sensor.garage_power", "1970-01-01T00:00:00Z", "2999-12-31T23:59:59Z").unwrap().len(), 1);
        assert_eq!(recorder.prune(), 0);

        // A row far outside the raw window is pruned, not the fresh one.
        {
            let db = recorder.db.lock().unwrap();
            db.insert_state("2000-01-01T00:00:00Z", "sensor.garage_power", "1", Some("W"))
                .unwrap();
        }
        assert_eq!(recorder.prune(), 1);
    }

    #[test]
    fn collapses_repeated_readings_within_the_window() {
        let (recorder, _entities) = harness();
        let now = OffsetDateTime::now_utc();
        assert!(recorder.record(&change(12.5, now)));
        assert!(!recorder.record(&change(12.5, now + time::Duration::seconds(5))));
        // A different value is always worth keeping.
        assert!(recorder.record(&change(13.0, now + time::Duration::seconds(10))));
        // The same value after the window elapsed is a new sample.
        assert!(recorder.record(&change(13.0, now + time::Duration::seconds(120))));
    }

    #[test]
    fn skips_unknown_and_unavailable_states() {
        let (recorder, _entities) = harness();
        let mut change = change(0.0, OffsetDateTime::now_utc());
        change.new = EntityState::Unknown;
        assert!(!recorder.record(&change));
        change.new = EntityState::Unavailable;
        assert!(!recorder.record(&change));
    }

    #[test]
    fn parses_range_shorthands() {
        assert_eq!(parse_range("15m").unwrap(), 900);
        assert_eq!(parse_range("6h").unwrap(), 21_600);
        assert_eq!(parse_range("13d").unwrap(), 1_123_200);
        assert_eq!(parse_range("1w").unwrap(), 604_800);
        assert!(parse_range("0h").is_none());
        assert!(parse_range("6").is_none());
        assert!(parse_range("6y").is_none());
    }
}
