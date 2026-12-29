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
        let trimmed = change.value.trim();
        let numeric = trimmed
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .is_some();

        // Unavailable is an explicit absence of state. Unknown is also noise
        // for switches/binary sensors, but numeric sensors keep their
        // EntityState::Unknown while carrying the reading in attributes.value
        // (e.g. all Z-Wave power/energy channels). Record those numbers.
        if matches!(change.new, EntityState::Unavailable) {
            return false;
        }
        if matches!(change.new, EntityState::Unknown) && !numeric {
            return false;
        }
        if trimmed.is_empty() || trimmed == "unknown" || trimmed == "unavailable" {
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

    /// Roll the previous hour's raw samples into `metric_rollups` so
    /// `/v1/metrics` has real aggregates instead of an empty series.
    pub fn rollup_previous_hour(&self) -> anyhow::Result<usize> {
        let now = OffsetDateTime::now_utc();
        let end = now
            .replace_minute(0)
            .unwrap_or(now)
            .replace_second(0)
            .unwrap_or(now)
            .replace_nanosecond(0)
            .unwrap_or(now);
        let start = end - time::Duration::hours(1);
        let start_ts = start.format(&Rfc3339)?;
        let end_ts = end.format(&Rfc3339)?;
        let bucket = start.format(&Rfc3339)?;

        let mut written = 0;
        let entities: Vec<String> = {
            let db = self.db.lock().unwrap();
            db.entities_with_samples(&start_ts, &end_ts)?
        };
        for entity_id in entities {
            let stats = {
                let db = self.db.lock().unwrap();
                db.history_stats(&entity_id, &start_ts, &end_ts)?
            };
            if stats.samples == 0 {
                if stats.total_rows > 0 {
                    tracing::debug!(
                        entity_id,
                        total_rows = stats.total_rows,
                        "rollup skipped: entity has rows but no numeric values in window (non-numeric state?)"
                    );
                }
                continue;
            }
            let db = self.db.lock().unwrap();
            db.insert_rollup(&bucket, &entity_id, "mean", stats.mean)?;
            db.insert_rollup(&bucket, &entity_id, "min", stats.min)?;
            db.insert_rollup(&bucket, &entity_id, "max", stats.max)?;
            written += 3;
        }
        Ok(written)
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
                    let rolled = match self.rollup_previous_hour() {
                        Ok(n) => n,
                        Err(e) => {
                            warn!("history rollup failed: {e:#}");
                            0
                        }
                    };
                    info!(
                        rows_written = written,
                        pruned,
                        rollups = rolled,
                        raw_days = self.raw_days,
                        "history maintenance"
                    );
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
    fn records_numeric_unknown_but_skips_unavailable_and_text_unknown() {
        let (recorder, _entities) = harness();
        let now = OffsetDateTime::now_utc();

        // Numeric sensor readings stay EntityState::Unknown by design; they
        // must still enter history (the whole-house meter channels depend on it).
        let mut numeric_unknown = change(1159.158, now);
        numeric_unknown.new = EntityState::Unknown;
        assert!(recorder.record(&numeric_unknown));

        let mut unavailable = change(2.0, now + time::Duration::seconds(5));
        unavailable.new = EntityState::Unavailable;
        assert!(!recorder.record(&unavailable));

        let mut text_unknown = change(3.0, now + time::Duration::seconds(10));
        text_unknown.new = EntityState::Unknown;
        text_unknown.value = "unknown".into();
        assert!(!recorder.record(&text_unknown));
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

#[cfg(test)]
mod rollup_tests {
    use super::*;
    use crate::entities::{Entity, EntityPlatform};
    use serde_json::json;

    fn harness() -> HistoryRecorder {
        let dir = std::env::temp_dir().join(format!(
            "hearthwise-rollup-{}-{}",
            std::process::id(),
            OffsetDateTime::now_utc().unix_timestamp_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Arc::new(Mutex::new(Db::open(&dir.join("test.db")).unwrap()));
        let entities = Arc::new(Entities::new());
        let mut entity = Entity::new("sensor.kitchen_power", "Kitchen Power", EntityPlatform::Mqtt);
        entity.unit = Some("W".into());
        entity.attributes = json!({"value": 1.0});
        entities.upsert(entity);
        HistoryRecorder::new(db, entities, 13)
    }

    #[test]
    fn previous_hour_is_averaged_into_rollups() {
        let recorder = harness();
        let now = OffsetDateTime::now_utc();
        // Two samples inside the hour that just ended.
        let end = now.replace_minute(0).unwrap().replace_second(0).unwrap();
        for (offset, value) in [(30 * 60, "10.0"), (45 * 60, "20.0")] {
            let ts = (end - time::Duration::seconds(offset))
                .format(&Rfc3339)
                .unwrap();
            recorder
                .db
                .lock()
                .unwrap()
                .insert_state(&ts, "sensor.kitchen_power", value, Some("W"))
                .unwrap();
        }

        let written = recorder.rollup_previous_hour().unwrap();
        assert_eq!(written, 3, "mean/min/max per entity");

        let rows = recorder
            .db
            .lock()
            .unwrap()
            .query_rollups("sensor.kitchen_power", "mean", "1970-01-01T00:00:00Z", "2999-12-31T23:59:59Z")
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!((rows[0].value - 15.0).abs() < 1e-9);
    }
}
