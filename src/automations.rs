//! Automations: parse, evaluate, schedule, and migrate from Home Assistant.
//!
//! A hearthwise automation (subset of HA YAML) looks like:
//!
//! ```yaml
//! - name: Door opens announces on Alexa
//!   trigger: { type: state_change, entity_id: binary_sensor.front_door, to: "on" }
//!   condition:
//!     - { type: present, entity_id_pattern: "binary_sensor.*" }
//!   action:
//!     - { type: notify, channel: alexa, message: "Front door opened" }
//! ```
//!
//! Triggers: state_change | time | solar | command.
//! Conditions: state_eq | state_neq | present | enabled.
//! Actions: notify | set_entity | log.
//!
//! The scheduler ticks every 5 seconds (time and solar triggers) and subscribes to the
//! entity state broadcast (state_change triggers). Command triggers fire via
//! `fire_command` (API / CLI). Nothing in the scheduler panics — failures
//! are logged and recorded, never fatal.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::macros::format_description;
use chrono::Timelike;

use crate::config::glob_match;
use crate::db::Db;
use crate::entities::{Entities, EntityState, StateChange};

// ---------- solar event calculator ----------

/// Solar event times for the current day, computed from lat/lon.
/// Cached and recomputed daily.
#[derive(Debug, Clone)]
struct SolarDay {
    /// Date this cache is for (year, month, day).
    date_key: (i32, u8, u8),
    sunrise: time::Time,
    sunset: time::Time,
}

/// Tracks solar events for a fixed location. Computes sunrise/sunset
/// from the `sunrise` crate, caches the day's values, recomputes daily.
struct SolarCalculator {
    lat: f64,
    lon: f64,
    cache: Mutex<Option<SolarDay>>,
}

impl SolarCalculator {
    fn new(lat: f64, lon: f64) -> Self {
        SolarCalculator { lat, lon, cache: Mutex::new(None) }
    }

    /// Get today's sunrise/sunset, computing if not cached.
    fn today_events(&self) -> Result<(time::Time, time::Time), String> {
        let now = time::OffsetDateTime::now_utc();
        let date_key = (now.year(), now.month(), now.day());

        // Check cache
        {
            let cache = self.cache.lock().unwrap();
            if let Some(ref day) = *cache {
                if day.date_key == date_key {
                    return Ok((day.sunrise, day.sunset));
                }
            }
        }

        // Compute via sunrise crate
        let (rise, set) = compute_sunrise_sunset(self.lat, self.lon, &now)
            .ok_or_else(|| "could not compute sunrise/sunset (polar day/night?)".to_string())?;

        let day = SolarDay { date_key, sunrise: rise, sunset: set };
        *self.cache.lock().unwrap() = Some(day);
        Ok((day.sunrise, day.sunset))
    }
}

/// Compute sunrise and sunset using the `sunrise` crate.
/// Returns (sunrise, sunset) as local time::Time values, or None on failure.
fn compute_sunrise_sunset(
    lat: f64,
    lon: f64,
    date: &time::OffsetDateTime,
) -> Option<(time::Time, time::Time)> {
    use sunrise::{Coordinates, SolarDay as SunriseDay, SolarEvent};

    // Convert to chrono NaiveDate (the sunrise crate uses chrono)
    let chrono_date = chrono::NaiveDate::from_ymd_opt(
        date.year(),
        date.month() as u32,
        date.day() as u32,
    )?;

    let coords = Coordinates::new(lat, lon)?;
    let solar_day = SunriseDay::new(coords, chrono_date);

    // Get sunrise and sunset times (these return DateTime<Utc> directly, not Option)
    let sunrise_utc = solar_day.event_time(SolarEvent::Sunrise);
    let sunset_utc = solar_day.event_time(SolarEvent::Sunset);

    // Convert chrono DateTime<Utc> to local time::Time
    let sunrise_time = chrono_to_time(sunrise_utc.with_timezone(&chrono::Local))?;
    let sunset_time = chrono_to_time(sunset_utc.with_timezone(&chrono::Local))?;

    Some((sunrise_time, sunset_time))
}

/// Convert a chrono DateTime to time::Time (extracting hour, minute, second).
fn chrono_to_time(dt: chrono::DateTime<chrono::Local>) -> Option<time::Time> {
    time::Time::from_hms(
        dt.hour() as u8,
        dt.minute() as u8,
        dt.second() as u8,
    ).ok()
}

/// Convert time::Time to minutes since midnight.
fn time_to_minutes(t: time::Time) -> f64 {
    (t.hour() as f64 * 60.0) + (t.minute() as f64) + (t.second() as f64 / 60.0)
}

/// Convert minutes since midnight to time::Time, handling wraparound.
fn minutes_to_time_local(minutes: f64) -> time::Time {
    let normalized = minutes.rem_euclid(1440.0);
    let hours = (normalized / 60.0) as u8;
    let mins = (normalized % 60.0) as u8;
    time::Time::from_hms(hours, mins, 0).unwrap_or(time::Time::MIDNIGHT)
}

// ---------- data model ----------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Automation {
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    pub trigger: Trigger,
    #[serde(default)]
    pub condition: Vec<Condition>,
    #[serde(default)]
    pub action: Vec<Action>,
}

fn default_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Trigger {
    #[serde(rename = "state_change")]
    StateChange {
        #[serde(alias = "entity")]
        entity_id: String,
        /// Match only when the entity transitions to this value; None = any transition.
        to: Option<String>,
    },
    #[serde(rename = "time")]
    Time { at: String },
    #[serde(rename = "solar")]
    Solar {
        /// "sunrise" or "sunset" — the solar event to trigger on.
        event: String,
        /// Minutes before/after the solar event (negative = before, positive = after).
        /// Default: 0 (exact event).
        #[serde(default)]
        offset_minutes: Option<i32>,
    },
    #[serde(rename = "command")]
    Command { name: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Condition {
    #[serde(rename = "state_eq")]
    StateEq { entity_id: String, value: String },
    #[serde(rename = "state_neq")]
    StateNeq { entity_id: String, value: String },
    #[serde(rename = "present")]
    Present {
        #[serde(default, alias = "entity_pattern", alias = "entity_id")]
        entity_id_pattern: Option<String>,
    },
    #[serde(rename = "enabled")]
    Enabled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Action {
    #[serde(rename = "notify")]
    Notify {
        #[serde(default)]
        channel: Option<String>,
        message: String,
    },
    #[serde(rename = "set_entity")]
    SetEntity { entity_id: String, value: String },
    #[serde(rename = "log")]
    Log { message: String },
}

/// Raw serde view — accepts single-or-list for `condition`/`action`.
#[derive(Debug, Clone, Deserialize)]
struct AutomationRaw {
    name: String,
    #[serde(default = "default_enabled")]
    enabled: bool,
    trigger: Trigger,
    #[serde(default)]
    condition: Option<ConditionList>,
    #[serde(default)]
    action: Option<ActionList>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum ConditionList {
    One(Condition),
    Many(Vec<Condition>),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum ActionList {
    One(Action),
    Many(Vec<Action>),
}

impl TryFrom<AutomationRaw> for Automation {
    type Error = String;

    fn try_from(raw: AutomationRaw) -> Result<Self, Self::Error> {
        if raw.name.trim().is_empty() {
            return Err("automation is missing a name".to_string());
        }
        let condition = match raw.condition {
            Some(ConditionList::One(c)) => vec![c],
            Some(ConditionList::Many(v)) => v,
            None => Vec::new(),
        };
        let action = match raw.action {
            Some(ActionList::One(a)) => vec![a],
            Some(ActionList::Many(v)) => v,
            None => Vec::new(),
        };
        Ok(Automation {
            name: raw.name,
            enabled: raw.enabled,
            trigger: raw.trigger,
            condition,
            action,
        })
    }
}

/// Load the hearthwise automations.yaml. Malformed entries are skipped with
/// a warning, never fatal.
pub fn load_automations(path: &Path) -> Result<Vec<Automation>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let raw: Vec<AutomationRaw> = serde_yml::from_str(&text)
        .map_err(|e| format!("cannot parse {}: {e}", path.display()))?;
    let mut out = Vec::new();
    for r in raw {
        match Automation::try_from(r) {
            Ok(a) => out.push(a),
            Err(e) => tracing::warn!("skipping invalid automation: {e}"),
        }
    }
    Ok(out)
}

// ---------- runtime ----------

#[derive(Debug, Clone, Default, Serialize)]
pub struct RunOutcome {
    pub name: String,
    pub trigger: String,
    pub outcome: String, // "ok" | "conditions-not-met" | "error"
    pub detail: String,
    pub actions_run: Vec<String>,
}

#[derive(Default)]
pub struct Automations {
    pub automations: Mutex<Vec<Automation>>,
    pub entities: Arc<Entities>,
    pub db: Option<Arc<Mutex<Db>>>,
    /// Optional webhook for notify actions.
    pub notify_url: Option<String>,
    /// Last fired HH:MM per automation name (time trigger one-shot).
    last_time_fired: Mutex<HashMap<String, String>>,
    /// Solar event calculator (lat/lon from config). If None, solar triggers are disabled.
    solar_calc: Option<SolarCalculator>,
}

impl Automations {
    pub fn new(entities: Arc<Entities>, db: Option<Arc<Mutex<Db>>>, notify_url: Option<String>) -> Self {
        Automations {
            automations: Mutex::new(Vec::new()),
            entities,
            db,
            notify_url,
            last_time_fired: Mutex::new(HashMap::new()),
            solar_calc: None,
        }
    }

    /// Set the solar calculator for sunrise/sunset triggers.
    pub fn with_solar(self, lat: f64, lon: f64) -> Self {
        Automations {
            solar_calc: Some(SolarCalculator::new(lat, lon)),
            ..self
        }
    }

    pub fn load_from(&self, path: &Path) -> Result<Vec<Automation>, String> {
        let automations = load_automations(path)?;
        *self.automations.lock().unwrap() = automations.clone();
        Ok(automations)
    }

    pub fn list(&self) -> Vec<Automation> {
        self.automations.lock().unwrap().clone()
    }

    /// Trigger a `command`-type automation by name (explicit call).
    pub async fn fire_command(&self, name: &str) -> Vec<RunOutcome> {
        let automations = self.automations.lock().unwrap().clone();
        let mut out = Vec::new();
        for a in &automations {
            if let Trigger::Command { name: n } = &a.trigger {
                if a.enabled && n == name {
                    out.push(self.run(a.name.as_str(), "command:{name}").await);
                }
            }
        }
        out
    }

    /// Execute an automation's actions (after conditions). Safe to call from
    /// anywhere; returns a RunOutcome that is always produced.
    pub async fn run(&self, name: &str, trigger_label: &str) -> RunOutcome {
        let automation = match self.automations.lock().unwrap().iter().find(|a| a.name == name).cloned() {
            Some(a) => a,
            None => {
                return RunOutcome {
                    name: name.to_string(),
                    trigger: trigger_label.to_string(),
                    outcome: "error".to_string(),
                    detail: format!("unknown automation: {name}"),
                    actions_run: Vec::new(),
                };
            }
        };
        if !automation.enabled {
            return RunOutcome {
                name: automation.name.clone(),
                trigger: trigger_label.to_string(),
                outcome: "error".to_string(),
                detail: "automation is disabled".to_string(),
                actions_run: Vec::new(),
            };
        }
        // Conditions
        let mut condition_detail = Vec::new();
        let mut conditions_met = true;
        for c in &automation.condition {
            match self.check_condition(c) {
                Ok(()) => {}
                Err(reason) => {
                    conditions_met = false;
                    condition_detail.push(reason);
                }
            }
        }
        if !conditions_met {
            let detail = format!("conditions not met: {}", condition_detail.join("; "));
            self.record(&automation, trigger_label, "conditions-not-met", &detail);
            return RunOutcome {
                name: automation.name.clone(),
                trigger: trigger_label.to_string(),
                outcome: "conditions-not-met".to_string(),
                detail,
                actions_run: Vec::new(),
            };
        }

        // Actions
        let mut actions_run = Vec::new();
        for action in &automation.action {
            let label = action_label(action);
            self.execute_action(action).await;
            actions_run.push(label);
        }
        let result_detail = format!("ran {} action(s)", actions_run.len());
        self.record(&automation, trigger_label, "ok", &result_detail);
        RunOutcome {
            name: automation.name.clone(),
            trigger: trigger_label.to_string(),
            outcome: "ok".to_string(),
            detail: result_detail,
            actions_run,
        }
    }

    fn check_condition(&self, c: &Condition) -> Result<(), String> {
        match c {
            Condition::StateEq { entity_id, value } => {
                let entity = self
                    .entities
                    .get(entity_id)
                    .ok_or_else(|| format!("{entity_id}: unknown entity"))?;
                if state_matches_value(&entity.state, value, entity.attributes.get("value").and_then(|v| v.as_f64())) {
                    Ok(())
                } else {
                    Err(format!("{entity_id} is not {value}"))
                }
            }
            Condition::StateNeq { entity_id, value } => {
                let entity = self
                    .entities
                    .get(entity_id)
                    .ok_or_else(|| format!("{entity_id}: unknown entity"))?;
                if !state_matches_value(&entity.state, value, entity.attributes.get("value").and_then(|v| v.as_f64())) {
                    Ok(())
                } else {
                    Err(format!("{entity_id} is {value}"))
                }
            }
            Condition::Present { entity_id_pattern } => {
                let pattern = entity_id_pattern.as_deref();
                let any = self
                    .entities
                    .list()
                    .into_iter()
                    .any(|e| pattern.map(|p| glob_match(p, &e.id)).unwrap_or(true));
                if any {
                    Ok(())
                } else {
                    Err("no entity present".to_string())
                }
            }
            Condition::Enabled => Ok(()),
        }
    }

    async fn execute_action(&self, action: &Action) {
        match action {
            Action::Notify { channel, message } => {
                tracing::info!(channel = channel.as_deref().unwrap_or("log"), "notify: {}", message);
                if let Some(url) = &self.notify_url {
                    let url = url.clone();
                    let payload = serde_json::json!({
                        "type": "notify",
                        "channel": channel,
                        "message": message,
                    });
                    let client = reqwest::Client::new();
                    tokio::spawn(async move {
                        let _ = client.post(&url).json(&payload).send().await;
                    });
                }
            }
            Action::SetEntity { entity_id, value } => {
                if self.already_in_state(entity_id, value) {
                    tracing::debug!(
                        entity_id,
                        value,
                        "set_entity: already in that state; skipping"
                    );
                    return;
                }
                if let Err(e) = self.entities.set(entity_id, value) {
                    tracing::warn!("set_entity {entity_id} -> {value}: {e}");
                }
            }
            Action::Log { message } => {
                tracing::info!("log: {message}");
            }
        }
    }

    /// True when `value` is an on/off-style target the entity already satisfies.
    ///
    /// `Entities::set` broadcasts a `StateChange` even when nothing changed, so
    /// two symmetric "turn X on when Y turns on" automations otherwise ping-pong
    /// forever at full speed (which floods history and can wedge the process).
    fn already_in_state(&self, entity_id: &str, value: &str) -> bool {
        let Some(entity) = self.entities.get(entity_id) else {
            return false;
        };
        match value.trim().to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "open" | "unlock" => entity.state == EntityState::On,
            "off" | "0" | "false" | "closed" | "lock" => entity.state == EntityState::Off,
            _ => false,
        }
    }

    fn record(&self, automation: &Automation, trigger_label: &str, outcome: &str, detail: &str) {
        if let Some(db) = &self.db {
            if let Ok(mut db) = db.lock() {
                let ts = time::OffsetDateTime::now_utc()
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default();
                if let Err(e) = db.insert_automation_run(
                    &ts,
                    &automation.name,
                    trigger_label,
                    outcome,
                    detail,
                ) {
                    tracing::warn!("failed to record automation run: {e}");
                }
            }
        }
    }

    fn on_state_change(&self, change: &StateChange) {
        let automations = self.automations.lock().unwrap().clone();
        for a in &automations {
            if !a.enabled {
                continue;
            }
            if let Trigger::StateChange { entity_id, to } = &a.trigger {
                if &change.entity_id != entity_id {
                    continue;
                }
                if let Some(want) = to {
                    // Match only if the entity matches the `to` value.
                    let entity = match self.entities.get(entity_id) {
                        Some(e) => e,
                        None => continue,
                    };
                    let numeric = entity.attributes.get("value").and_then(|v| v.as_f64());
                    if !state_matches_value(&entity.state, want, numeric) {
                        continue;
                    }
                }
                let this = self.clone_for_spawn();
                let name = a.name.clone();
                tokio::spawn(async move {
                    let _ = this.run(&name, "state_change").await;
                });
            }
        }
    }

    fn on_time_tick(&self) {
        let now = time::OffsetDateTime::now_utc();
        let now_hhmm = format!("{:02}:{:02}", now.hour(), now.minute());
        let now_time = time::Time::from_hms(now.hour(), now.minute(), 0).unwrap_or(time::Time::MIDNIGHT);
        let automations = self.automations.lock().unwrap().clone();
        for a in &automations {
            if !a.enabled {
                continue;
            }
            // Check time triggers
            if let Trigger::Time { at } = &a.trigger {
                let at = at.trim();
                let at_hhmm = at.get(..5).unwrap_or(at);
                if at_hhmm != now_hhmm {
                    continue;
                }
                let last = self.last_time_fired.lock().unwrap().get(&a.name).cloned();
                if last.as_deref() == Some(now_hhmm.as_str()) {
                    continue;
                }
                self.last_time_fired.lock().unwrap().insert(a.name.clone(), now_hhmm.clone());
                let this = self.clone_for_spawn();
                let name = a.name.clone();
                let trigger_label = format!("time:{at}");
                tokio::spawn(async move {
                    let _ = this.run(&name, &trigger_label).await;
                });
            }
            // Check solar triggers
            else if let Trigger::Solar { event, offset_minutes } = &a.trigger {
                if let Some(ref calc) = self.solar_calc {
                    let (sunrise, sunset) = match calc.today_events() {
                        Ok(times) => times,
                        Err(e) => {
                            tracing::warn!("solar calc failed for automation {}: {}", a.name, e);
                            continue;
                        }
                    };

                    // Determine which event to check and apply offset
                    let target_time = match event.to_lowercase().as_str() {
                        "sunrise" => {
                            let base = time_to_minutes(sunrise);
                            let offset = offset_minutes.unwrap_or(0) as f64;
                            minutes_to_time_local(base + offset)
                        }
                        "sunset" => {
                            let base = time_to_minutes(sunset);
                            let offset = offset_minutes.unwrap_or(0) as f64;
                            minutes_to_time_local(base + offset)
                        }
                        _ => {
                            tracing::warn!("unknown solar event '{}' for automation {}", event, a.name);
                            continue;
                        }
                    };

                    // Fire when we're within 1 minute of the target time
                    let diff_minutes = (time_to_minutes(now_time) - time_to_minutes(target_time)).abs();
                    if diff_minutes > 1.0 {
                        continue;
                    }

                    // One-shot: only fire once per day
                    let day_key = format!("{}-{:02}-{:02}", now.year(), now.month(), now.day());
                    let fire_key = format!("{}:{}", a.name, day_key);
                    let last = self.last_time_fired.lock().unwrap().get(&fire_key).cloned();
                    if last.is_some() {
                        continue;
                    }
                    self.last_time_fired.lock().unwrap().insert(fire_key, "fired".to_string());

                    let this = self.clone_for_spawn();
                    let name = a.name.clone();
                    let trigger_label = format!("solar:{}{}", event, 
                        offset_minutes.map(|o| format!("{:+}m", o)).unwrap_or_default());
                    tokio::spawn(async move {
                        let _ = this.run(&name, &trigger_label).await;
                    });
                }
            }
        }
    }

    fn clone_for_spawn(&self) -> Arc<Self> {
        // self is Arc-held by spawn callers; use a shallow-clone of the
        // interior so we can move it into the spawned task.
        Arc::new(Automations {
            automations: Mutex::new(self.automations.lock().unwrap().clone()),
            entities: self.entities.clone(),
            db: self.db.clone(),
            notify_url: self.notify_url.clone(),
            last_time_fired: Mutex::new(self.last_time_fired.lock().unwrap().clone()),
            solar_calc: self.solar_calc.as_ref().map(|sc| SolarCalculator::new(sc.lat, sc.lon)),
        })
    }

    /// Subscribe to entity changes and tick once per 5 seconds. Runs forever.
    pub async fn spawn_scheduler(self: Arc<Self>) {
        let mut events = self.entities.subscribe();
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
        tracing::info!("automations scheduler started");
        loop {
            tokio::select! {
                result = events.recv() => {
                    if let Ok(change) = result {
                        self.on_state_change(&change);
                    }
                }
                _ = interval.tick() => {
                    self.on_time_tick();
                }
            }
        }
    }
}

fn action_label(action: &Action) -> String {
    match action {
        Action::Notify { message, .. } => format!("notify:{message}"),
        Action::SetEntity { entity_id, value } => format!("set_entity:{entity_id}={value}"),
        Action::Log { message } => format!("log:{message}"),
    }
}

/// Is `value` a match for the entity's current state? Accepts on/off/1/0/
/// numeric values (numeric match on the `value` attribute).
fn state_matches_value(state: &EntityState, value: &str, numeric: Option<f64>) -> bool {
    let v = value.trim().to_ascii_lowercase();
    match state {
        EntityState::On => matches!(v.as_str(), "on" | "1" | "true" | "open" | "unlock"),
        EntityState::Off => matches!(v.as_str(), "off" | "0" | "false" | "closed" | "lock"),
        _ => {
            if v == "on" || v == "off" {
                return false;
            }
            match numeric {
                Some(n) => v.parse::<f64>().map(|want| (n - want).abs() < 1e-6).unwrap_or(false),
                None => false,
            }
        }
    }
}

// ---------- HA migration ----------

/// Result of the HA automations.yaml migration.
#[derive(Debug, Clone, Serialize)]
pub struct MigrationReport {
    pub migrated: Vec<MigratedEntry>,
    pub dropped: Vec<DroppedEntry>,
    pub manual_review: Vec<ManualReviewEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MigratedEntry {
    pub name: String,
    pub triggers: Vec<String>,
    pub actions: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DroppedEntry {
    pub name: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ManualReviewEntry {
    pub name: String,
    pub reason: String,
}

/// HA automation (tolerant).
#[derive(Debug, Clone, Deserialize)]
struct HaAutomation {
    #[serde(alias = "alias", alias = "name")]
    name: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    trigger: Option<Value>,
    #[serde(default)]
    condition: Option<Value>,
    #[serde(default)]
    action: Option<Value>,
}

fn as_list(v: Value) -> Vec<Value> {
    match v {
        Value::Array(items) => items,
        other => vec![other],
    }
}

/// Parse an HA trigger item into a hearthwise trigger.
fn ha_trigger(item: &Value) -> Result<Trigger, String> {
    let obj = item.as_object().ok_or_else(|| "trigger is not an object".to_string())?;
    let platform = obj
        .get("platform")
        .or_else(|| obj.get("trigger"))
        .and_then(|p| p.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match platform.as_str() {
        "state" => {
            let entity_id = extract_first_str(obj, &["entity_id", "entity"])
                .ok_or_else(|| "state trigger missing entity_id".to_string())?;
            // HA uses `type:` (turned_on/turned_off) or `to:` (string state).
            let type_val = obj.get("type").or_else(|| obj.get("trigger")).and_then(|t| t.as_str()).map(String::from);
            let to = obj
                .get("to")
                .or_else(|| obj.get("state"))
                .and_then(|t| t.as_str())
                .map(String::from)
                .or_else(|| match type_val.as_deref() {
                    Some("turned_on") | Some("opened") | Some("on") => Some("on".to_string()),
                    Some("turned_off") | Some("closed") | Some("off") => Some("off".to_string()),
                    _ => None,
                });
            // state triggers with `from` are not mappable
            if obj.get("from").is_some() {
                return Err("state trigger with `from` is not supported".to_string());
            }
            Ok(Trigger::StateChange { entity_id, to })
        }
        "device" => {
            // HA device trigger: has `entity_id` + `type` (turned_on/turned_off/opened/closed).
            // Map to a state_change trigger; entity_id is required.
            let entity_id = extract_first_str(obj, &["entity_id", "entity"])
                .ok_or_else(|| "device trigger missing entity_id".to_string())?;
            let type_val = obj.get("type").or_else(|| obj.get("trigger")).and_then(|t| t.as_str()).map(String::from);
            let to = match type_val.as_deref() {
                Some("turned_on") | Some("opened") | Some("on") => Some("on".to_string()),
                Some("turned_off") | Some("closed") | Some("off") => Some("off".to_string()),
                _ => None,
            };
            Ok(Trigger::StateChange { entity_id, to })
        }
        "time" => {
            let at = obj
                .get("at")
                .or_else(|| obj.get("time"))
                .and_then(|t| t.as_str())
                .ok_or_else(|| "time trigger missing `at`".to_string())?;
            let at = at.get(..5).map(String::from).unwrap_or_else(|| at.to_string());
            Ok(Trigger::Time { at })
        }
        "webhook" => {
            let name = obj
                .get("webhook_name")
                .or_else(|| obj.get("name"))
                .and_then(|t| t.as_str())
                .map(String::from)
                .unwrap_or_else(|| "webhook".to_string());
            Ok(Trigger::Command { name })
        }
        other => Err(format!("unsupported trigger platform: {other}")),
    }
}

fn extract_first_str(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = obj.get(*k) {
            if let Some(s) = v.as_str() {
                return Some(s.to_string());
            }
            // HA's state/device triggers allow entity_id as a list.
            // Best-effort: take the first string entry (caller may note the collapse).
            if let Some(arr) = v.as_array() {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        return Some(s.to_string());
                    }
                }
            }
        }
    }
    None
}

/// Parse an HA condition item into a hearthwise condition.
fn ha_condition(item: &Value) -> Result<Condition, String> {
    let obj = item.as_object().ok_or_else(|| "condition is not an object".to_string())?;
    let kind = obj
        .get("condition")
        .or_else(|| obj.get("type"))
        .and_then(|k| k.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match kind.as_str() {
        "state" => {
            let entity_id = extract_first_str(obj, &["entity_id", "entity"])
                .ok_or_else(|| "state condition missing entity_id".to_string())?;
            let value = obj
                .get("state")
                .or_else(|| obj.get("to"))
                .or_else(|| obj.get("value"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| "state condition missing state".to_string())?;
            Ok(Condition::StateEq { entity_id, value: value.to_string() })
        }
        "template" => Err("template conditions are not supported".to_string()),
        other => Err(format!("unsupported condition type: {other}")),
    }
}

/// Parse an HA action item into a hearthwise action.
fn ha_action(item: &Value) -> Result<Action, String> {
    let obj = item.as_object().ok_or_else(|| "action is not an object".to_string())?;
    let service = obj
        .get("service")
        .or_else(|| obj.get("action"))
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    // target/data templates
    let entity_id = {
        let target = obj.get("target").and_then(|t| t.as_object());
        let data = obj.get("data").or_else(|| obj.get("data")).and_then(|d| d.as_object());
        let from_target = target
            .and_then(|t| extract_first_str(t, &["entity_id", "entity"]))
            .or_else(|| data.and_then(|d| extract_first_str(d, &["entity_id", "entity"])));
        let target_str = target
            .and_then(|t| t.get("entity_id"))
            .and_then(|v| v.as_str())
            .map(String::from);
        target_str.or(from_target).or(None)
    };
    // ha also allows data.entity_id or service data
    let entity_id = entity_id.or_else(|| {
        obj.get("data")
            .and_then(|d| d.as_object())
            .and_then(|d| extract_first_str(d, &["entity_id", "entity"]))
    });
    let entity_id = entity_id.or_else(|| {
        obj.get("target")
            .and_then(|t| t.as_object())
            .and_then(|t| extract_first_str(t, &["entity_id", "entity"]))
    });

    match service.as_str() {
        "light.turn_on" | "light.turn_off" | "switch.turn_on" | "switch.turn_off" => {
            let on = service.ends_with("turn_on");
            let entity_id = entity_id.ok_or_else(|| "service action missing entity_id".to_string())?;
            let value = if on { "on" } else { "off" };
            Ok(Action::SetEntity { entity_id, value: value.to_string() })
        }
        "notify.mobile_app" | "notify.mobile" | "notify.persistent_notification" => {
            let message = obj
                .get("data")
                .and_then(|d| d.as_object())
                .and_then(|d| {
                    extract_first_str(d, &["message", "title", "message_to"])
                })
                .unwrap_or_else(|| "notification".to_string());
            Ok(Action::Notify { channel: Some(service.replace('.', "_")), message })
        }
        other if other.starts_with("notify.") => {
            let message = obj
                .get("data")
                .and_then(|d| d.as_object())
                .and_then(|d| extract_first_str(d, &["message", "title"]))
                .unwrap_or_else(|| "notification".to_string());
            Ok(Action::Notify { channel: Some(service.replace('.', "_")), message })
        }
        "cover.open" => {
            let entity_id = entity_id.ok_or_else(|| "service action missing entity_id".to_string())?;
            Ok(Action::SetEntity { entity_id, value: "on".to_string() })
        }
        "cover.close" => {
            let entity_id = entity_id.ok_or_else(|| "service action missing entity_id".to_string())?;
            Ok(Action::SetEntity { entity_id, value: "off".to_string() })
        }
        "cover.toggle" => {
            let entity_id = entity_id.ok_or_else(|| "service action missing entity_id".to_string())?;
            Ok(Action::SetEntity { entity_id, value: "toggle".to_string() })
        }
        other => Err(format!("unsupported action service: {other}")),
    }
}

/// Migrate an HA automations.yaml file into a hearthwise subset YAML.
///
/// Returns the report and writes `<out_dir>/automations.migrated.yaml` and
/// `<out_dir>/automations.migration-report.md`.
pub fn migrate_ha_file(
    source: &Path,
    out_dir: &Path,
    source_name: &str,
) -> Result<MigrationReport, String> {
    let text = std::fs::read_to_string(source)
        .map_err(|e| format!("cannot read {}: {e}", source.display()))?;
    let source_automations: Vec<HaAutomation> = serde_yml::from_str(&text)
        .map_err(|e| format!("cannot parse {}: {e}", source.display()))?;

    let mut migrated: Vec<Automation> = Vec::new();
    let mut report = MigrationReport {
        migrated: Vec::new(),
        dropped: Vec::new(),
        manual_review: Vec::new(),
    };

    for ha in &source_automations {
        let name = ha.name.clone().unwrap_or_else(|| "unnamed-automation".to_string());

        // Triggers
        let trigger_raw = ha.trigger.clone().unwrap_or(Value::Null);
        let mut triggers: Vec<Trigger> = Vec::new();
        let mut trigger_notes: Vec<String> = Vec::new();
        if let Value::Null = trigger_raw {
            trigger_notes.push("no triggers".to_string());
        } else {
            for item in as_list(trigger_raw) {
                match ha_trigger(&item) {
                    Ok(t) => triggers.push(t),
                    Err(reason) => trigger_notes.push(reason),
                }
            }
        }

        // Conditions
        let mut conditions: Vec<Condition> = Vec::new();
        let mut condition_notes: Vec<String> = Vec::new();
        if let Some(c) = &ha.condition {
            if !matches!(c, Value::Null) {
                for item in as_list(c.clone()) {
                    match ha_condition(&item) {
                        Ok(cond) => conditions.push(cond),
                        Err(reason) => condition_notes.push(reason),
                    }
                }
            }
        }

        // Actions
        let mut actions: Vec<Action> = Vec::new();
        let mut action_notes: Vec<String> = Vec::new();
        if let Some(a) = &ha.action {
            if !matches!(a, Value::Null) {
                for item in as_list(a.clone()) {
                    match ha_action(&item) {
                        Ok(act) => actions.push(act),
                        Err(reason) => action_notes.push(reason),
                    }
                }
            }
        }

        // Verdict
        let name_safe = name.clone();
        // An automation with no supported trigger can never fire — drop it
        // outright (with a reason) rather than emit an inert entry.
        if triggers.is_empty() {
            let mut reason = "no supported triggers:".to_string();
            if !trigger_notes.is_empty() {
                reason.push_str(&format!(" {}", trigger_notes.join("; ")));
            } else if trigger_notes.is_empty() {
                reason.push_str(" no triggers found in source");
            }
            if !action_notes.is_empty() {
                reason.push_str(&format!("; actions dropped: {}", action_notes.join("; ")));
            }
            report.dropped.push(DroppedEntry { name: name_safe, reason });
            continue;
        }
        if !trigger_notes.is_empty() || !condition_notes.is_empty() || !action_notes.is_empty() {
            let mut reasons = Vec::new();
            if !trigger_notes.is_empty() {
                reasons.push(format!("unsupported trigger(s): {}", trigger_notes.join("; ")));
            }
            if !condition_notes.is_empty() {
                reasons.push(format!("unsupported condition(s): {}", condition_notes.join("; ")));
            }
            if !action_notes.is_empty() {
                reasons.push(format!("unsupported action(s): {}", action_notes.join("; ")));
            }
            report.manual_review.push(ManualReviewEntry {
                name: name_safe.clone(),
                reason: reasons.join(" · "),
            });
        }
        report.migrated.push(MigratedEntry {
            name: name_safe,
            triggers: triggers.iter().map(|t| format!("{:?}", t)).collect(),
            actions: actions.len(),
        });
        migrated.push(Automation {
            name,
            enabled: ha.enabled.unwrap_or(true),
            trigger: triggers[0].clone(),
            condition: conditions,
            action: actions,
        });
    }

    // Write subset YAML
    let yaml_path = out_dir.join("automations.migrated.yaml");
    let yaml_text = serde_yml::to_string(&migrated)
        .map_err(|e| format!("cannot serialize migrated automations: {e}"))?;
    std::fs::write(&yaml_path, yaml_text)
        .map_err(|e| format!("cannot write {}: {e}", yaml_path.display()))?;

    // Write report.md
    let report_path = out_dir.join("automations.migration-report.md");
    let md = render_report_md(&report, source_name, &source.display().to_string());
    std::fs::write(&report_path, md)
        .map_err(|e| format!("cannot write {}: {e}", report_path.display()))?;

    Ok(report)
}

pub fn render_report_md(report: &MigrationReport, source_name: &str, source_path: &str) -> String {
    let mut md = String::new();
    md.push_str(&format!("# Hearthwise automations migration report\n\n"));
    md.push_str(&format!("Source: `{source_path}` ({source_name})\n\n"));
    md.push_str(&format!("- Migrated: {}\n", report.migrated.len()));
    md.push_str(&format!("- Dropped: {}\n", report.dropped.len()));
    md.push_str(&format!("- Manual review: {}\n\n", report.manual_review.len()));

    md.push_str("## Migrated\n\n");
    if report.migrated.is_empty() {
        md.push_str("_None._\n\n");
    } else {
        for m in &report.migrated {
            md.push_str(&format!("- **{}** — triggers: {}; actions: {}\n", m.name, m.triggers.join(", "), m.actions));
        }
        md.push('\n');
    }

    md.push_str("## Dropped\n\n");
    if report.dropped.is_empty() {
        md.push_str("_None._\n\n");
    } else {
        for d in &report.dropped {
            md.push_str(&format!("- **{}** — {}\n", d.name, d.reason));
        }
        md.push('\n');
    }

    md.push_str("## Manual review\n\n");
    if report.manual_review.is_empty() {
        md.push_str("_None._\n\n");
    } else {
        for m in &report.manual_review {
            md.push_str(&format!("- **{}** — {}\n", m.name, m.reason));
        }
        md.push('\n');
    }

    md.push_str("## Subset file\n\n");
    md.push_str("See `automations.migrated.yaml` next to this report.\n");

    md
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::EntityPlatform;

    fn unique_temp_dir(tag: &str) -> std::path::PathBuf {
        let mut dir = std::env::temp_dir();
        dir.push(format!("hearthwise-test-{tag}-{}-{}", std::process::id(), std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parses_single_and_list_actions() {
        let dir = unique_temp_dir("parse");
        let one = r#"
- name: a
  trigger: { type: time, at: "03:00" }
  action: { type: log, message: "hello" }
"#;
        let many = r#"
- name: b
  trigger: { type: time, at: "03:00" }
  action:
    - { type: log, message: "x" }
    - { type: log, message: "y" }
"#;
        let one_path = dir.join("one.yaml");
        let many_path = dir.join("many.yaml");
        std::fs::write(&one_path, one).unwrap();
        std::fs::write(&many_path, many).unwrap();
        let a = load_automations(&one_path).unwrap();
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].action.len(), 1);
        let b = load_automations(&many_path).unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].action.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn disabled_automation_is_kept_but_fires_nothing() {
        let registry = Arc::new(Entities::new());
        let a = Automations::new(registry.clone(), None, None);
        a.automations.lock().unwrap().push(Automation {
            name: "disabled-one".to_string(),
            enabled: false,
            trigger: Trigger::Command { name: "go".to_string() },
            condition: Vec::new(),
            action: vec![Action::Log { message: "x".to_string() }],
        });
        let out = a.run("disabled-one", "test").await;
        assert_eq!(out.outcome, "error");
    }

    #[tokio::test]
    async fn set_entity_action_sets_state() {
        let registry = Arc::new(Entities::new());
        let _ = registry.upsert(crate::entities::Entity::new("light.stairs", "Stairs", EntityPlatform::Mqtt));
        let a = Automations::new(registry.clone(), None, None);
        a.automations.lock().unwrap().push(Automation {
            name: "stairs".to_string(),
            enabled: true,
            trigger: Trigger::Command { name: "stairs".to_string() },
            condition: Vec::new(),
            action: vec![Action::SetEntity { entity_id: "light.stairs".to_string(), value: "on".to_string() }],
        });
        a.run("stairs", "test").await;
        let e = registry.get("light.stairs").unwrap();
        assert_eq!(e.state, EntityState::On);
    }

    #[tokio::test]
    async fn set_entity_to_the_current_state_is_not_rebroadcast() {
        let registry = Arc::new(Entities::new());
        let _ = registry.upsert(crate::entities::Entity::new(
            "light.stairs",
            "Stairs",
            EntityPlatform::Mqtt,
        ));
        registry.set("light.stairs", "on").unwrap();
        let mut rx = registry.subscribe();

        let a = Automations::new(registry.clone(), None, None);
        a.automations.lock().unwrap().push(Automation {
            name: "noop".to_string(),
            enabled: true,
            trigger: Trigger::Command { name: "noop".to_string() },
            condition: Vec::new(),
            action: vec![Action::SetEntity {
                entity_id: "light.stairs".to_string(),
                value: "on".to_string(),
            }],
        });
        a.run("noop", "test").await;

        // The action was skipped, so no StateChange was emitted: this is what
        // stops symmetric on/off automations from looping forever.
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn migrate_drops_unsupported_actions() {
        let dir = unique_temp_dir("migrate");
        let source = dir.join("sample-ha.yaml");
        std::fs::write(
            &source,
            r#"
- alias: Sunset on
  trigger:
    - platform: state
      entity_id: binary_sensor.door
      to: "on"
  action:
    - service: light.turn_on
      target:
        entity_id: light.porch
- alias: Unsupported
  trigger:
    - platform: time
      at: "03:00"
  action:
    - service: delay
      delay: 10
"#,
        )
        .unwrap();
        let report = migrate_ha_file(&source, &dir, "sample").unwrap();
        // 2 automations: first migrates, second migrates (time trigger is
        // supported); second action dropped → manual review.
        assert_eq!(report.migrated.len(), 2);
        assert_eq!(report.manual_review.len(), 1);
        assert!(dir.join("automations.migrated.yaml").exists());
        assert!(dir.join("automations.migration-report.md").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
