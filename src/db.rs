//! SQLite storage (rusqlite bundled, WAL mode).
//!
//! Schema (single migration, version 1):
//!   entities(entity_id TEXT PK, display_name, platform, device_id, attributes_json, updated_at)
//!   state_history(ts, entity_id, value, unit,   PRIMARY KEY(ts, entity_id))
//!   metric_rollups(ts, entity_id, metric, value, PRIMARY KEY(ts, entity_id, metric))
//!   automation_runs(ts, automation_name, trigger, outcome, detail)
//!   schema_version(version INTEGER)

use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{params, Connection};

use crate::entities::EntityPlatform;

pub const SCHEMA_VERSION: i64 = 1;

pub struct Db {
    conn: std::sync::Mutex<Connection>,
}

#[derive(Debug, Clone)]
pub struct EntityRow {
    pub entity_id: String,
    pub display_name: String,
    pub platform: String,
    pub device_id: Option<String>,
    pub attributes_json: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct HistoryStats {
    pub samples: u64,
    pub mean: f64,
    pub min: f64,
    pub max: f64,
    /// Total rows in the window (including non-numeric values that
    /// `filter_map` silently drops). `samples > 0` means at least one
    /// value parsed as f64; `total_rows > 0 && samples == 0` means
    /// every value was non-numeric (e.g. "on", "off", "closed").
    pub total_rows: u64,
}

#[derive(Debug, Clone)]
pub struct HistoryRow {
    pub ts: String,
    pub value: String,
    pub unit: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RollupRow {
    pub ts: String,
    pub metric: String,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct AutomationRunRow {
    pub ts: String,
    pub automation_name: String,
    pub trigger: String,
    pub outcome: String,
    pub detail: String,
}

impl Db {
    pub fn open(path: &Path) -> Result<Db> {
        let (conn, _created) = Self::connect_with_retry(path)?;
        let db = Db { conn: std::sync::Mutex::new(conn) };
        db.migrate()?;
        Ok(db)
    }

    fn connect_with_retry(path: &Path) -> Result<(Connection, bool)> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("cannot create db dir {}", parent.display()))?;
        }
        let existed = path.exists();
        let conn = Connection::open(path)
            .with_context(|| format!("cannot open db at {}", path.display()))?;
        Ok((conn, existed))
    }

    fn migrate(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA foreign_keys=ON;
             PRAGMA synchronous=NORMAL;",
        )?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_version(version INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS entities(
                entity_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                platform TEXT NOT NULL,
                device_id TEXT,
                attributes_json TEXT,
                updated_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS state_history(
                ts TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                value TEXT NOT NULL,
                unit TEXT,
                PRIMARY KEY(ts, entity_id)
             );
             CREATE TABLE IF NOT EXISTS metric_rollups(
                ts TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                metric TEXT NOT NULL,
                value REAL NOT NULL,
                PRIMARY KEY(ts, entity_id, metric)
             );
             CREATE TABLE IF NOT EXISTS automation_runs(
                ts TEXT NOT NULL,
                automation_name TEXT NOT NULL,
                trigger TEXT NOT NULL,
                outcome TEXT NOT NULL,
                detail TEXT NOT NULL
             );",
        )?;
        let current: Option<i64> = conn
            .query_row("SELECT version FROM schema_version LIMIT 1", [], |r| r.get(0))
            .ok();
        match current {
            Some(v) if v >= SCHEMA_VERSION => {}
            Some(_) => {
                conn.execute("UPDATE schema_version SET version = ?1", params![SCHEMA_VERSION])?;
            }
            None => {
                conn.execute("INSERT INTO schema_version(version) VALUES (?1)", params![SCHEMA_VERSION])?;
            }
        }
        Ok(())
    }

    pub fn insert_state(&self, ts: &str, entity_id: &str, value: &str, unit: Option<&str>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO state_history(ts, entity_id, value, unit) VALUES (?1, ?2, ?3, ?4)",
            params![ts, entity_id, value, unit],
        )?;
        Ok(())
    }

    /// Most recent row for an entity, used to collapse repeated readings.
    pub fn latest_history(&self, entity_id: &str) -> Result<Option<HistoryRow>> {
        self.latest_state(entity_id)
    }

    /// Delete raw rows older than `cutoff` (RFC3339). Returns rows removed.
    pub fn delete_history_before(&self, cutoff: &str) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let removed = conn.execute(
            "DELETE FROM state_history WHERE ts < ?1",
            params![cutoff],
        )?;
        Ok(removed)
    }

    pub fn insert_rollup(&self, ts: &str, entity_id: &str, metric: &str, value: f64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO metric_rollups(ts, entity_id, metric, value) VALUES (?1, ?2, ?3, ?4)",
            params![ts, entity_id, metric, value],
        )?;
        Ok(())
    }

    pub fn query_history(&self, entity_id: &str, from: &str, to: &str) -> Result<Vec<HistoryRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts, value, unit FROM state_history WHERE entity_id = ?1 AND ts >= ?2 AND ts <= ?3 ORDER BY ts ASC",
        )?;
        let rows = stmt
            .query_map(params![entity_id, from, to], |r| {
                Ok(HistoryRow {
                    ts: r.get(0)?,
                    value: r.get(1)?,
                    unit: r.get(2)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Total state rows — used by /v1/health to prove the db really answers.
    pub fn record_count(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let count = conn.query_row("SELECT COUNT(*) FROM state_history", [], |r| r.get(0))?;
        Ok(count)
    }

    /// Distinct entity ids that recorded a numeric sample inside a window.
    pub fn entities_with_samples(&self, from: &str, to: &str) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT DISTINCT entity_id FROM state_history WHERE ts >= ?1 AND ts < ?2 ORDER BY entity_id",
        )?;
        let rows = stmt
            .query_map(params![from, to], |r| r.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// (bucket_ts, mean, min, max, sample_count) for one entity over a window.
    pub fn history_stats(&self, entity_id: &str, from: &str, to: &str) -> Result<HistoryStats> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT value FROM state_history WHERE entity_id = ?1 AND ts >= ?2 AND ts < ?3",
        )?;
        let values = stmt
            .query_map(params![entity_id, from, to], |r| r.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let total_rows = values.len() as u64;
        let numbers: Vec<f64> = values.iter().filter_map(|v| v.parse::<f64>().ok()).collect();
        if numbers.is_empty() {
            return Ok(HistoryStats { total_rows, ..Default::default() });
        }
        let sum: f64 = numbers.iter().sum();
        let mean = sum / numbers.len() as f64;
        let min = numbers.iter().cloned().fold(f64::INFINITY, f64::min);
        let max = numbers.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
        Ok(HistoryStats {
            samples: numbers.len() as u64,
            total_rows,
            mean,
            min,
            max,
        })
    }

    pub fn query_rollups(&self, entity_id: &str, metric: &str, from: &str, to: &str) -> Result<Vec<RollupRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts, metric, value FROM metric_rollups WHERE entity_id = ?1 AND metric = ?2 AND ts >= ?3 AND ts <= ?4 ORDER BY ts ASC",
        )?;
        let rows = stmt
            .query_map(params![entity_id, metric, from, to], |r| {
                Ok(RollupRow {
                    ts: r.get(0)?,
                    metric: r.get(1)?,
                    value: r.get(2)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_rollups_any_entity(&self, metric: &str, from: &str, to: &str) -> Result<Vec<RollupRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts, metric, value FROM metric_rollups WHERE metric = ?1 AND ts >= ?2 AND ts <= ?3 ORDER BY ts ASC",
        )?;
        let rows = stmt
            .query_map(params![metric, from, to], |r| {
                Ok(RollupRow {
                    ts: r.get(0)?,
                    metric: r.get(1)?,
                    value: r.get(2)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn insert_automation_run(
        &self,
        ts: &str,
        automation_name: &str,
        trigger: &str,
        outcome: &str,
        detail: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO automation_runs(ts, automation_name, trigger, outcome, detail) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![ts, automation_name, trigger, outcome, detail],
        )?;
        Ok(())
    }

    pub fn latest_state(&self, entity_id: &str) -> Result<Option<HistoryRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts, value, unit FROM state_history WHERE entity_id = ?1 ORDER BY ts DESC LIMIT 1",
        )?;
        let row = stmt
            .query_row(params![entity_id], |r| {
                Ok(HistoryRow {
                    ts: r.get(0)?,
                    value: r.get(1)?,
                    unit: r.get(2)?,
                })
            })
            .optional()?;
        Ok(row)
    }

    pub fn all_entities(&self) -> Result<Vec<EntityRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT entity_id, display_name, platform, device_id, attributes_json, updated_at FROM entities ORDER BY entity_id ASC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(EntityRow {
                    entity_id: r.get(0)?,
                    display_name: r.get(1)?,
                    platform: r.get(2)?,
                    device_id: r.get(3)?,
                    attributes_json: r.get(4)?,
                    updated_at: r.get(5)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn upsert_entity(&self, id: &str, display_name: &str, platform: EntityPlatform, device_id: Option<&str>, attributes_json: &str, updated_at: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let platform_str = match platform {
            EntityPlatform::Mqtt => "mqtt",
            EntityPlatform::Module => "module",
            EntityPlatform::Homekit => "homekit",
        };
        conn.execute(
            "INSERT INTO entities(entity_id, display_name, platform, device_id, attributes_json, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(entity_id) DO UPDATE SET
                display_name=excluded.display_name,
                platform=excluded.platform,
                device_id=excluded.device_id,
                attributes_json=excluded.attributes_json,
                updated_at=excluded.updated_at",
            params![id, display_name, platform_str, device_id, attributes_json, updated_at],
        )?;
        Ok(())
    }

    pub fn query_automation_runs(&self, automation_name: &str, limit: usize) -> Result<Vec<AutomationRunRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ts, automation_name, trigger, outcome, detail FROM automation_runs WHERE automation_name = ?1 ORDER BY ts DESC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![automation_name, limit as i64], |r| {
                Ok(AutomationRunRow {
                    ts: r.get(0)?,
                    automation_name: r.get(1)?,
                    trigger: r.get(2)?,
                    outcome: r.get(3)?,
                    detail: r.get(4)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

use rusqlite::OptionalExtension;

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db_path(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join("hearthwise-test");
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(format!("{}-{}.db", name, std::process::id()));
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn open_migrate_and_write() {
        let path = temp_db_path("open");
        let db = Db::open(&path).expect("open");
        db.insert_state("2026-12-03T00:00:00Z", "switch.stairs", "on", Some("bool")).unwrap();
        db.insert_rollup("2026-12-03T00:00:00Z", "sensor.power", "power_w", 1.5).unwrap();
        db.insert_automation_run("2026-12-03T00:00:00Z", "test", "time", "ok", "done").unwrap();
        let hist = db.query_history("switch.stairs", "2026-01-01T00:00:00Z", "2026-12-31T00:00:00Z").unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].value, "on");
        assert_eq!(db.latest_state("switch.stairs").unwrap().unwrap().value, "on");
        let rollups = db.query_rollups("sensor.power", "power_w", "2026-01-01T00:00:00Z", "2026-12-31T00:00:00Z").unwrap();
        assert_eq!(rollups.len(), 1);
        assert!((rollups[0].value - 1.5).abs() < 1e-9);
        let runs = db.query_automation_runs("test", 10).unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].outcome, "ok");
        db.upsert_entity("switch.stairs", "Stairs", EntityPlatform::Mqtt, Some("dev-1"), "{}", "2026-12-03T00:00:00Z").unwrap();
        let ents = db.all_entities().unwrap();
        assert_eq!(ents.len(), 1);
        assert_eq!(ents[0].entity_id, "switch.stairs");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn same_state_insert_is_idempotent_by_pk() {
        let path = temp_db_path("idempotent");
        let db = Db::open(&path).unwrap();
        db.insert_state("2026-12-03T00:00:00Z", "switch.s", "on", None).unwrap();
        db.insert_state("2026-12-03T00:00:00Z", "switch.s", "off", None).unwrap();
        let hist = db.query_history("switch.s", "2026-01-01T00:00:00Z", "2026-12-31T00:00:00Z").unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].value, "off");
        let _ = std::fs::remove_file(&path);
    }
}
