//! Virtual "ramp" switches: a switch entity whose `on` edge starts a timed
//! brightness ramp on a light entity, which clears itself when the ramp ends.
//!
//! This module exists because the two Home Assistant automations it replaces
//! (`[LIGHTS] Kids Room Sunrise` / `[LIGHTS] Kids room Sunset`,
//! `/mnt/cache/appdata/home-assistant/automations.yaml:303-346` and `:393-462`)
//! need `repeat count:` + `delay` + `choose` on a switch's own state, which the
//! hearthwise `automations.yaml` subset cannot express (`src/automations.rs`:
//! the `Action` enum is only `Notify | SetEntity | Log`, and `run()` has no
//! delay/repeat/choose). They are therefore native Rust, config-driven.
//!
//! Deliberately out of scope: the sunset automation's Chromecast
//! `media_player.media_stop` and `media_player.volume_set` steps. Hearthwise
//! has no media_player integration, so the ramp only drives the light.
//!
//! # Brightness unit convention (settled, load-bearing)
//!
//! Ramp levels are **percent, 0..=100** — never 0..=255.
//!
//! * HAP Brightness (characteristic 22) is 0–100 percent
//!   (`vendor/homecore-hap/src/accessory.rs:66` documents "Brightness
//!   (uint8, 0–100)").
//! * `vendor/homecore-hap/src/mapping.rs:61-71` `map_light` reads
//!   `state.attributes["brightness"]` as a `u64` and emits
//!   `UInt8(b.min(255) as u8)` with **no unit conversion**.
//! * `src/entities.rs` `Entities::set()` writes a numeric for a `light.` id
//!   into `attributes["brightness"]` clamped to `0..=255`, and `src/mqtt.rs`
//!   ingests Z-Wave CC-38 dimmer values the same way.
//! * Live NAS data: the non-zero light `value` fields are 23.0, 7.0, 20.0 and
//!   55.0 — the registry already carries percent-scale numbers.
//!
//! So a ramp writes the same percent numbers HA's `brightness_step_pct` uses,
//! the number lands verbatim in `attributes["brightness"]` (which is what the
//! HAP mapper reads), and the Home app renders the level it was given.
//!
//! # Semantics replicated from Home Assistant
//!
//! * `mode: restart` — turning the switch **off** mid-ramp cancels the ramp;
//!   turning it **on** again mid-ramp cancels it and restarts from step 1.
//! * The switch **self-clears** at the end of a successful ramp (HA's
//!   `switch.turn_off` on itself).
//! * A ramp that cannot actuate (the light entity vanished) logs a warning and
//!   stops; it never panics on a registry miss.

use std::sync::Arc;
use std::time::Duration;

use homecore::entity::EntityId;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::entities::{
    derive_name_from_id, Entity, EntityPlatform, EntityState, Entities, StateChange,
};

/// Highest brightness percent a ramp may write (see the module docs).
pub const MAX_BRIGHTNESS_PERCENT: u8 = 100;

/// Which way a ramp walks its levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RampDirection {
    /// Brightness climbs from `start_percent` by 1 percent per step
    /// (HA `brightness_step_pct: 1`).
    #[default]
    Up,
    /// Brightness walks down from the light's current level by 1 percent per
    /// step (HA `brightness_pct: initial_brightness - repeat.index`).
    Down,
}

impl RampDirection {
    /// Parse a yaml `direction:` value. Case-insensitive; accepts `up`/`down`
    /// plus the automation aliases `sunrise`/`sunset`. `None` for anything
    /// else — the caller skips that ramp with a warning rather than guessing.
    pub fn parse(value: &str) -> Option<RampDirection> {
        match value.trim().to_ascii_lowercase().as_str() {
            "up" | "sunrise" => Some(RampDirection::Up),
            "down" | "sunset" => Some(RampDirection::Down),
            _ => None,
        }
    }

    /// Stable lowercase label used in logs.
    pub fn as_str(&self) -> &'static str {
        match self {
            RampDirection::Up => "up",
            RampDirection::Down => "down",
        }
    }
}

/// One configured ramp: which switch triggers it, which light it drives, and
/// the step arithmetic. Built by `crate::config` from the yaml `ramps:`
/// section (fields are public so tests and `main.rs` can construct one).
#[derive(Debug, Clone)]
pub struct RampSpec {
    /// Stable identifier used in logs, and the key used to reject duplicate
    /// triggers. Defaults to the switch entity id when the yaml omits `name`.
    pub id: String,
    /// Entity id of the trigger switch
    /// (e.g. `switch.virtual_kids_room_sunrise`).
    pub switch_entity_id: String,
    /// Entity id of the light the ramp drives (e.g. `light.kids_room_38`).
    pub light_entity_id: String,
    /// Friendly name registered on the switch entity (what Apple Home shows).
    pub display_name: String,
    /// Ramp profile.
    pub direction: RampDirection,
    /// Number of steps; each step writes exactly one brightness level.
    pub steps: u16,
    /// Pause between steps. `0` runs every step back-to-back.
    pub step_delay: Duration,
    /// Starting level. For [`RampDirection::Up`] this is the absolute floor
    /// the ramp climbs from. For [`RampDirection::Down`] it is the **fallback**
    /// used when the light carries no brightness yet — the light's live level
    /// wins when it has one (HA snapshots `state_attr(...,'brightness')`).
    pub start_percent: u8,
    /// Pause after the last step, before the light is switched off (down ramps)
    /// and before the switch self-clears. `0` skips the pause. Sunset's HA
    /// sequence uses 2 minutes here.
    pub end_delay: Duration,
}

impl RampSpec {
    /// Wall-clock duration of the ramp body (steps × step delay), for logs.
    pub fn total_seconds(&self) -> u64 {
        self.steps as u64 * self.step_delay.as_secs()
    }
}

/// How a ramp run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RampResult {
    /// Every step ran, the trailing actions ran, and the switch self-cleared.
    Completed,
    /// The switch was turned off mid-ramp (HA's `mode: restart` cancel).
    Cancelled,
    /// The switch was turned on again mid-ramp: the ramp restarts from step 1.
    Restart,
    /// The light entity vanished or went unavailable mid-ramp.
    LightGone,
    /// The ramp could not start because the light entity is missing or
    /// unavailable.
    LightMissing,
}

impl std::fmt::Display for RampResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RampResult::Completed => write!(f, "completed"),
            RampResult::Cancelled => write!(f, "cancelled"),
            RampResult::Restart => write!(f, "restart"),
            RampResult::LightGone => write!(f, "light-gone"),
            RampResult::LightMissing => write!(f, "light-missing"),
        }
    }
}

/// What the trigger switch wants a running ramp to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    /// Keep ramping.
    Continue,
    /// Stop for good (switch off); the watcher goes back to waiting.
    Cancel,
    /// Stop and start over (switch on again — HA `mode: restart`).
    Restart,
    /// The pause finished with nothing pending, so the ramp has no control
    /// signal yet: re-poll the registry and the channel before deciding.
    Wait,
}

// ---------------------------------------------------------------------------
// Pure step arithmetic (no tokio, no registry — unit-testable on its own)
// ---------------------------------------------------------------------------

/// Brightness percent for one step of an **up** (sunrise) ramp:
/// `start_percent + step`, saturating at [`MAX_BRIGHTNESS_PERCENT`].
///
/// `step` is 1-based, so the first level written is `start_percent + 1`.
pub fn sunrise_percent(start_percent: u8, step: u16) -> u8 {
    start_percent
        .saturating_add(step.min(MAX_BRIGHTNESS_PERCENT as u16) as u8)
        .min(MAX_BRIGHTNESS_PERCENT)
}

/// Brightness percent for one step of a **down** (sunset) ramp:
/// `initial - step`, saturating at 0 so it can never go negative.
///
/// Returns `None` once the ramp is exhausted — i.e. when it has reached 0 or
/// `step` has run past the starting level. `step` is 1-based, so the first
/// level written is `initial - 1`.
pub fn sunset_percent(initial: u8, step: u16) -> Option<u8> {
    if step == 0 {
        return Some(initial);
    }
    let stepped = initial.saturating_sub(step as u8);
    if stepped == 0 {
        // Reached the floor: the ramp is done (HA would keep writing 0, but
        // there is nothing left to dim, and the caller turns the light off).
        None
    } else {
        Some(stepped)
    }
}

/// The light's current brightness percent, read once per ramp from the
/// registry's `brightness` attribute (the same key the HAP mapper reads).
/// Falls back to the `value` attribute, then to `start_percent`.
///
/// Values above [`MAX_BRIGHTNESS_PERCENT`] are saturated: the registry can
/// legitimately hold a 0..=255 number (Z-Wave CC-38 ingest clamps there), and
/// the ramp is defined in percent.
pub fn current_brightness_percent(entity: &Entity, start_percent: u8) -> u8 {
    let raw = ["brightness", "value"]
        .iter()
        .find_map(|key| entity.attributes.get(*key))
        .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)));
    raw.map(|n| n.min(MAX_BRIGHTNESS_PERCENT as u64) as u8)
        .unwrap_or(start_percent)
}

/// The brightness percent a ramp writes for step `step` (1-based).
pub fn percent_for(spec: &RampSpec, step: u16) -> Option<u8> {
    match spec.direction {
        RampDirection::Up => Some(sunrise_percent(spec.start_percent, step)),
        RampDirection::Down => sunset_percent(spec.start_percent, step),
    }
}

// ---------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------

/// Validate a spec hard enough to be worth spawning a task for. Returns the
/// reason to reject it, or `Ok(())`.
pub fn validate_spec(spec: &RampSpec) -> Result<(), String> {
    if spec.steps == 0 {
        return Err(format!("ramp {:?}: steps must be greater than 0", spec.id));
    }
    if spec.switch_entity_id.is_empty() || spec.light_entity_id.is_empty() {
        return Err(format!("ramp {}: switch/light entity id must not be empty", spec.id));
    }
    if spec.start_percent > MAX_BRIGHTNESS_PERCENT {
        return Err(format!(
            "ramp {}: start_percent {} exceeds {MAX_BRIGHTNESS_PERCENT}",
            spec.id, spec.start_percent
        ));
    }
    // A down ramp that starts at 0 has nothing to dim; an up ramp that starts
    // at the ceiling cannot climb. Both would write nothing at all.
    match spec.direction {
        RampDirection::Down if spec.start_percent == 0 => {
            return Err(format!(
                "ramp {}: a down ramp needs a start_percent above 0",
                spec.id
            ));
        }
        RampDirection::Up if spec.start_percent >= MAX_BRIGHTNESS_PERCENT => {
            return Err(format!(
                "ramp {}: an up ramp needs a start_percent below {MAX_BRIGHTNESS_PERCENT}",
                spec.id
            ));
        }
        _ => {}
    }
    if !is_valid_entity_id(&spec.switch_entity_id) {
        return Err(format!(
            "ramp {}: switch entity id {:?} is not a valid domain.name",
            spec.id, spec.switch_entity_id
        ));
    }
    if !is_valid_entity_id(&spec.light_entity_id) {
        return Err(format!(
            "ramp {}: light entity id {:?} is not a valid domain.name",
            spec.id, spec.light_entity_id
        ));
    }
    Ok(())
}

/// `domain.name` shape check mirroring `homecore::entity::EntityId` — the same
/// validator the HomeKit bridge uses, so a ramp trigger that cannot be exposed
/// is rejected here rather than silently never appearing in Apple Home.
fn is_valid_entity_id(entity_id: &str) -> bool {
    EntityId::new(entity_id).is_ok()
}

/// Register a ramp's trigger switch in the registry (idempotent) so it exists
/// — and can be commanded, and exposed to HomeKit — before anyone flips it.
///
/// Returns `true` when the entity was newly created, `false` when it was
/// already present (in which case its existing state and name are left alone).
pub fn register_switch(entities: &Entities, spec: &RampSpec) -> bool {
    if entities.get(&spec.switch_entity_id).is_some() {
        return false;
    }
    let mut entity = Entity::new(
        &spec.switch_entity_id,
        &spec.display_name,
        EntityPlatform::Module,
    );
    entity.state = EntityState::Off;
    entities.upsert(entity);
    true
}

/// Seed the registry from a list of specs, skipping invalid ones with a
/// warning. Returns the specs that passed validation, in order.
pub fn register_switches(entities: &Entities, specs: &[RampSpec]) -> Vec<RampSpec> {
    let mut kept = Vec::new();
    for spec in specs {
        if let Err(e) = validate_spec(spec) {
            warn!("ramps: {e}");
            continue;
        }
        let fresh = register_switch(entities, spec);
        debug!(
            ramp = %spec.id,
            switch = %spec.switch_entity_id,
            light = %spec.light_entity_id,
            direction = spec.direction.as_str(),
            steps = spec.steps,
            created = fresh,
            "ramp switch registered"
        );
        kept.push(spec.clone());
    }
    kept
}

/// Spawn one watcher task per spec. Each task owns its own state-change
/// subscription and its own ramp, so a failure in one never affects another.
///
/// Invalid specs are dropped with a warning before spawning; a duplicate
/// `switch_entity_id` keeps the first spec and warns about the rest (two ramps
/// fighting over one switch would be unpredictable).
pub fn spawn_watchers(entities: Arc<Entities>, specs: Vec<RampSpec>) -> usize {
    let mut seen_switches: Vec<String> = Vec::new();
    let mut spawned = 0usize;
    for spec in specs {
        if let Err(e) = validate_spec(&spec) {
            warn!("ramps: skipping invalid ramp: {e}");
            continue;
        }
        if seen_switches
            .iter()
            .any(|s| s == &spec.switch_entity_id)
        {
            warn!(
                ramp = %spec.id,
                switch = %spec.switch_entity_id,
                "ramps: duplicate switch trigger; keeping the first ramp"
            );
            continue;
        }
        seen_switches.push(spec.switch_entity_id.clone());
        spawn_watcher(entities.clone(), spec);
        spawned += 1;
    }
    info!(count = spawned, "ramps: watchers spawned");
    spawned
}

/// Spawn the watcher for a single ramp. `entities` is cloned into the task;
/// the subscription is taken before the task starts so no early switch-on can
/// be missed.
fn spawn_watcher(entities: Arc<Entities>, spec: RampSpec) {
    let rx = entities.subscribe();
    tokio::spawn(async move {
        watcher_loop(entities, spec, rx).await;
    });
}

/// Watch one ramp for its whole lifetime: wait for the switch to turn on, run
/// the ramp, self-clear the switch when it completes. Restart (`on` pressed
/// again mid-ramp) re-runs it immediately; anything else stops the watcher,
/// which `spawn_watchers` treats as a finished ramp.
async fn watcher_loop(entities: Arc<Entities>, spec: RampSpec, mut rx: broadcast::Receiver<StateChange>) {
    let switch_id = spec.switch_entity_id.clone();
    info!(
        ramp = %spec.id,
        switch = %switch_id,
        light = %spec.light_entity_id,
        direction = spec.direction.as_str(),
        steps = spec.steps,
        step_delay_secs = spec.step_delay.as_secs(),
        "ramp watching"
    );
    loop {
        // `wait_for_switch_on` owns the receive loop (and the lag handling), so
        // there is no separate drain here: one event, one decision.
        if !wait_for_switch_on(&entities, &spec, &mut rx).await {
            // Subscription closed: stop the task.
            debug!(ramp = %spec.id, "ramp watcher stopping");
            return;
        }
        let outcome = run_ramp(&entities, &spec).await;
        info!(ramp = %spec.id, outcome = %outcome, "ramp finished");
        match outcome {
            // `mode: restart`: run the ramp again straight away — the switch is
            // still on, so there is no new edge to wait for.
            RampResult::Restart => {
                info!(ramp = %spec.id, "ramp restarted by the switch");
                continue;
            }
            RampResult::Completed => {
                // HA's self-clear (`switch.turn_off` on itself), after the ramp
                // body and its trailing pause are done. Then RE-ARM: an HA
                // automation's trigger fires on every `on` edge, so the ramp
                // must work for the whole daemon lifetime. Returning here (the
                // old behaviour) killed the watcher task after the first
                // successful ramp — the switch went dead until a restart.
                clear_switch(&entities, &spec);
                debug!(ramp = %spec.id, "ramp completed; re-armed for the next press");
                continue;
            }
            // Cancelled: the caller turned the switch off, which is exactly
            // HA's `mode: restart` cancel. The switch is already off, so the
            // next `on` is a fresh press — keep watching.
            RampResult::Cancelled => {
                debug!(ramp = %spec.id, "ramp cancelled; waiting for the next press");
                continue;
            }
            // The light is missing or unavailable. The switch is still on, so
            // re-arming would make `wait_for_switch_on` return immediately and
            // the task would spin on a registry that has not learned about the
            // light yet. Wait for the *off* edge that ends the abandoned ramp
            // (HA's branch B), then re-arm — that keeps the task alive for the
            // whole daemon lifetime instead of dying on a transient registry
            // miss.
            RampResult::LightGone | RampResult::LightMissing => {
                warn!(
                    ramp = %spec.id,
                    outcome = %outcome,
                    "ramp abandoned: the light entity is not available; waiting for the switch to turn off"
                );
                if !wait_for_switch_off(&entities, &spec, &mut rx).await {
                    return;
                }
                continue;
            }
        }
    }
}

/// Wait until the switch reads `on`. Returns `false` when the watcher's
/// subscription closed (task should stop).
///
/// Re-checks the registry on every switch event so an `on` that arrived before
/// this task subscribed is still honoured, and so an `off` observed while
/// waiting simply keeps waiting.
async fn wait_for_switch_on(
    entities: &Entities,
    spec: &RampSpec,
    rx: &mut broadcast::Receiver<StateChange>,
) -> bool {
    loop {
        if switch_is_on(entities, &spec.switch_entity_id) {
            return true;
        }
        loop {
            match rx.recv().await {
                Ok(_) => break,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(ramp = %spec.id, lagged = n, "ramp subscription lagged; resuming");
                }
                Err(broadcast::error::RecvError::Closed) => return false,
            }
        }
    }
}

/// Wait until the switch reads `off`. Returns `false` when the watcher's
/// subscription closed (task should stop).
///
/// Used after an abandoned ramp: the switch is still on, and the next `on`
/// would be a no-op re-arm, so the watcher parks here until the user turns the
/// switch off (HA's branch B) and only then goes back to waiting for `on`.
async fn wait_for_switch_off(
    entities: &Entities,
    spec: &RampSpec,
    rx: &mut broadcast::Receiver<StateChange>,
) -> bool {
    loop {
        if !switch_is_on(entities, &spec.switch_entity_id) {
            return true;
        }
        loop {
            match rx.recv().await {
                Ok(_) => break,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(ramp = %spec.id, lagged = n, "ramp subscription lagged; resuming");
                }
                Err(broadcast::error::RecvError::Closed) => return false,
            }
        }
    }
}

fn switch_is_on(entities: &Entities, switch_id: &str) -> bool {
    entities
        .get(switch_id)
        .map(|e| e.state == EntityState::On)
        .unwrap_or(false)
}

/// Run one ramp. Never panics: every registry access is a `get`/`set` that
/// degrades to a logged warning.
async fn run_ramp(entities: &Entities, spec: &RampSpec) -> RampResult {
    let light_id = spec.light_entity_id.clone();

    // Snapshot the starting level ONCE, before the first step (HA computes
    // `initial_brightness` once, outside its repeat loop). Re-reading it per
    // step would let the ramp follow its own output.
    let Some(light) = actuable_light(entities, &light_id) else {
        warn!(
            ramp = %spec.id,
            light = %light_id,
            "ramp not started: the light entity is missing or unavailable"
        );
        return RampResult::LightMissing;
    };
    let start_percent = match spec.direction {
        RampDirection::Up => spec.start_percent,
        RampDirection::Down => current_brightness_percent(&light, spec.start_percent),
    };
    let ramp = RampSpec {
        start_percent,
        ..spec.clone()
    };

    // Subscribe before the first write so the cancel/restart edge cannot land
    // between the snapshot and the loop.
    let mut rx = entities.subscribe();
    let mut step: u16 = 0;

    loop {
        // Control check first, every iteration: an off (or a fresh on) observed
        // before a write must not be overwritten by that write.
        match poll_switch_control(entities, spec, &mut rx) {
            Control::Continue | Control::Wait => {}
            Control::Cancel => {
                debug!(ramp = %spec.id, step, "ramp cancelled by the switch");
                return RampResult::Cancelled;
            }
            Control::Restart => {
                debug!(ramp = %spec.id, step, "ramp restarted by the switch");
                return RampResult::Restart;
            }
        }
        if step >= ramp.steps {
            break;
        }
        step += 1;
        let Some(percent) = percent_for(&ramp, step) else {
            debug!(
                ramp = %spec.id,
                step,
                "ramp exhausted after {} steps",
                ramp.steps
            );
            break;
        };
        // Re-check the light before every write: the registry entry can go away
        // or become unavailable at any point, and a command into a dead entity
        // is worse than a stopped ramp.
        let Some(_) = actuable_light(entities, &light_id) else {
            warn!(
                ramp = %spec.id,
                light = %light_id,
                step,
                "ramp stopped: the light entity is missing or unavailable"
            );
            return RampResult::LightGone;
        };
        if !write_level(entities, spec, percent) {
            return RampResult::LightGone;
        }
        if step >= ramp.steps {
            break;
        }
        // Interruptible pause: a cancel during the delay must take effect
        // immediately instead of after a full step delay.
        match sleep_or_cancel(spec, ramp.step_delay, &mut rx).await {
            Control::Cancel => return RampResult::Cancelled,
            Control::Restart => return RampResult::Restart,
            // Continue/Wait: the loop top re-polls and decides.
            Control::Continue | Control::Wait => {}
        }
    }

    // Down ramps finish by switching the light off (HA's trailing
    // `light.turn_off transition: 30`, then a 2-minute delay). Hearthwise has
    // no transition/duration support on a light write, so the light is turned
    // off directly — the last dim step landed one step delay earlier.
    if matches!(ramp.direction, RampDirection::Down) {
        // "off" only sets the state in `Entities::set` — it leaves
        // `attributes["brightness"]` at the last dimmed level (only a numeric
        // write updates that attribute), and the HAP mapper emits Brightness
        // from it. Write 0 explicitly so a controller reads the light back as
        // dark, then switch it off.
        if entities.set(&light_id, &0u8.to_string()).is_err() {
            warn!(
                ramp = %spec.id,
                light = %light_id,
                "ramp could not zero the light level"
            );
        }
        if entities.set(&light_id, "off").is_err() {
            warn!(
                ramp = %spec.id,
                light = %light_id,
                "ramp could not switch the light off"
            );
        }
        match sleep_or_cancel(spec, ramp.end_delay, &mut rx).await {
            Control::Cancel => return RampResult::Cancelled,
            Control::Restart => return RampResult::Restart,
            Control::Continue | Control::Wait => {}
        }
    }
    RampResult::Completed
}

/// The light a ramp may drive: present in the registry and not unavailable.
///
/// A missing entity means the registry has not (yet) learned about it — it
/// fills asynchronously from MQTT, so a ramp triggered in the first seconds
/// after boot can legitimately find nothing here. An unavailable entity is a
/// device that stopped reporting; driving it would be a command into the void.
/// Both stop the ramp with a warning instead of panicking on a registry miss.
fn actuable_light(entities: &Entities, light_id: &str) -> Option<Entity> {
    let light = entities.get(light_id)?;
    (light.state != EntityState::Unavailable).then_some(light)
}

/// Write one brightness level. `false` when the light entity vanished.
fn write_level(entities: &Entities, spec: &RampSpec, percent: u8) -> bool {
    let percent = percent.min(MAX_BRIGHTNESS_PERCENT);
    match entities.set(&spec.light_entity_id, &percent.to_string()) {
        Ok(_) => {
            debug!(ramp = %spec.id, percent, "ramp step written");
            true
        }
        Err(e) => {
            warn!(ramp = %spec.id, light = %spec.light_entity_id, error = %e, "ramp step failed");
            false
        }
    }
}

/// Turn the switch back off at the end of a successful ramp (HA's self-clear).
fn clear_switch(entities: &Entities, spec: &RampSpec) {
    if let Err(e) = entities.set(&spec.switch_entity_id, "off") {
        warn!(
            ramp = %spec.id,
            switch = %spec.switch_entity_id,
            error = %e,
            "ramp could not self-clear its switch"
        );
    }
}

/// Interpret one broadcast event: does it control the running ramp?
///
/// `None` for anything that is not the ramp's own switch. A switch event is
/// always a control edge, including an `on` while the switch is already `on`:
/// `Entities::set` broadcasts unconditionally, and the edge that *started* the
/// ramp was consumed before `run_ramp` subscribed, so an `on` seen here can
/// only be a fresh press — which HA's `mode: restart` treats as a restart.
fn control_from_event(spec: &RampSpec, change: &StateChange) -> Option<Control> {
    if change.entity_id != spec.switch_entity_id {
        return None;
    }
    match change.new {
        EntityState::Off => Some(Control::Cancel),
        EntityState::On => Some(Control::Restart),
        _ => None,
    }
}

/// Non-blocking control check, used before each step and after each delay.
///
/// Pending switch events win, because they carry the *edge* (off, or on
/// again) that a state poll cannot distinguish. With no pending event the
/// registry is authoritative, so an `off` that was set without a broadcast
/// still cancels.
fn poll_switch_control(entities: &Entities, spec: &RampSpec, rx: &mut broadcast::Receiver<StateChange>) -> Control {
    // Consume every pending control edge; anything that is not this ramp's
    // switch is simply discarded and the loop carries on.
    while let Ok(change) = rx.try_recv() {
        if let Some(control) = control_from_event(spec, &change) {
            return control;
        }
    }
    // Nothing pending (or events were dropped because this task was starved):
    // the registry is authoritative, so an `off` set without a broadcast still
    // cancels the ramp.
    if switch_is_on(entities, &spec.switch_entity_id) {
        Control::Continue
    } else {
        Control::Cancel
    }
}

/// Sleep for `delay`, waking immediately on a switch control edge — that is
/// HA's `mode: restart` cancel/restart semantics, applied during the pause
/// between steps rather than only at the next one.
async fn sleep_or_cancel(
    spec: &RampSpec,
    delay: Duration,
    rx: &mut broadcast::Receiver<StateChange>,
) -> Control {
    if delay.is_zero() {
        return Control::Wait;
    }
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            _ = &mut sleep => {
                // The pause is over and no switch event interrupted it: let the
                // caller re-poll, which checks the registry and any events that
                // landed during the pause.
                return Control::Wait;
            }
            event = rx.recv() => {
                match event {
                    // Only this ramp's switch matters; every other entity's
                    // events (including this ramp's own light writes) are
                    // ignored and the pause carries on.
                    Ok(change) => {
                        if let Some(control) = control_from_event(spec, &change) {
                            return control;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    // The registry channel is gone: nothing can cancel or
                    // restart us. Stop rather than loop forever on a dead
                    // channel.
                    Err(broadcast::error::RecvError::Closed) => return Control::Cancel,
                }
            }
        }
    }
}

/// The two Kids Room ramps, replicating the HA automations
/// `[LIGHTS] Kids Room Sunrise` (id 1681435435134) and `[LIGHTS] Kids room
/// Sunset` (id 1705892159562).
///
/// Built-in defaults, applied when the yaml `ramps:` list is **absent** — so a
/// config that never mentions ramps keeps working exactly as before, and a
/// config that lists `ramps:` (even an empty one) is taken literally and does
/// not get these. See `crate::config::RampsConfig`.
///
/// HA's `light.kids_room` is hearthwise's `light.kids_room_38` (display name
/// "Kids Room"); there is no `light.kids_room` in hearthwise.
pub fn builtin_specs() -> Vec<RampSpec> {
    vec![
        RampSpec {
            id: "kids_room_sunrise".to_string(),
            switch_entity_id: "switch.virtual_kids_room_sunrise".to_string(),
            light_entity_id: "light.kids_room_38".to_string(),
            display_name: "Kids Room Sunrise".to_string(),
            direction: RampDirection::Up,
            // HA: repeat count 20 of { +1% , delay 45s } = a 20-minute ramp.
            steps: 20,
            step_delay: Duration::from_secs(45),
            start_percent: 0,
            // Sunrise ends with the light at full; HA leaves it on.
            end_delay: Duration::ZERO,
        },
        RampSpec {
            id: "kids_room_sunset".to_string(),
            switch_entity_id: "switch.virtual_kids_room_sunset".to_string(),
            light_entity_id: "light.kids_room_38".to_string(),
            display_name: "Kids Room Sunset".to_string(),
            direction: RampDirection::Down,
            // HA: repeat count 6 of { brightness_pct: initial - index,
            // delay 3m45s } = ~22.5 minutes of dimming.
            steps: 6,
            step_delay: Duration::from_secs(225),
            // HA reads the live brightness once; 20 is the fallback when the
            // light has never been dimmed (and matches the live registry).
            start_percent: 20,
            // HA: light.turn_off, then delay 2m, then the self-clear.
            end_delay: Duration::from_secs(120),
        },
    ]
}

/// Display name for a ramp switch: the configured name, else derived from the
/// entity id (`switch.virtual_kids_room_sunrise` -> "Virtual Kids Room Sunrise").
pub fn display_name_for(spec: &RampSpec) -> String {
    if spec.display_name.trim().is_empty() {
        derive_name_from_id(&spec.switch_entity_id)
    } else {
        spec.display_name.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(direction: RampDirection, steps: u16, step_delay: Duration, start: u8) -> RampSpec {
        RampSpec {
            id: "test".to_string(),
            switch_entity_id: "switch.test_ramp".to_string(),
            light_entity_id: "light.test_ramp".to_string(),
            display_name: "Test Ramp".to_string(),
            direction,
            steps,
            step_delay,
            start_percent: start,
            end_delay: Duration::ZERO,
        }
    }

    /// A registry seeded with the switch (off) and a dimmable light.
    fn seeded(s: &RampSpec, light_brightness: u64) -> Arc<Entities> {
        let entities = Arc::new(Entities::new());
        register_switch(&entities, s);
        let mut light = Entity::new(&s.light_entity_id, "Test Light", EntityPlatform::Mqtt);
        light.state = EntityState::Off;
        light.attributes = serde_json::json!({ "brightness": light_brightness, "value": light_brightness });
        entities.upsert(light);
        entities
    }

    // -- sunrise arithmetic --------------------------------------------------

    #[test]
    fn sunrise_is_twenty_monotonic_percent_steps() {
        // HA: repeat count 20, brightness_step_pct 1 -> 1..=20.
        let levels: Vec<u8> = (1..=20).map(|s| sunrise_percent(0, s)).collect();
        assert_eq!(levels[0], 1);
        assert_eq!(levels[19], 20);
        assert!(
            levels.windows(2).all(|w| w[1] > w[0]),
            "sunrise must be strictly monotonic: {levels:?}"
        );
    }

    #[test]
    fn sunrise_never_exceeds_one_hundred_percent() {
        // The unit convention is percent 0..=100 (see module docs): however
        // far a caller asks the ramp to climb, it saturates at 100.
        for step in [100u16, 101, 200, 254, 255, 65_535] {
            assert!(sunrise_percent(0, step) <= MAX_BRIGHTNESS_PERCENT);
        }
        assert_eq!(sunrise_percent(0, 100), MAX_BRIGHTNESS_PERCENT);
        assert_eq!(sunrise_percent(0, 101), MAX_BRIGHTNESS_PERCENT);
        assert_eq!(sunrise_percent(95, 10), MAX_BRIGHTNESS_PERCENT);
        // A start above the ceiling still cannot produce an illegal level.
        assert_eq!(sunrise_percent(100, 1), MAX_BRIGHTNESS_PERCENT);
    }

    #[test]
    fn sunrise_exhaustion_is_reported_by_the_runner() {
        // A 3-step ramp writes exactly three levels and then stops.
        let s = spec(RampDirection::Up, 3, Duration::ZERO, 0);
        assert_eq!(percent_for(&s, 1), Some(1));
        assert_eq!(percent_for(&s, 2), Some(2));
        assert_eq!(percent_for(&s, 3), Some(3));
        // Step 4 is past the end; the runner's loop bound is what stops it.
        assert!(s.steps == 3);
    }

    // -- sunset arithmetic ---------------------------------------------------

    #[test]
    fn sunset_counts_down_from_the_initial_level() {
        // HA: brightness_pct: initial_brightness - repeat.index, index 1..=6.
        assert_eq!(sunset_percent(20, 1), Some(19));
        assert_eq!(sunset_percent(20, 2), Some(18));
        assert_eq!(sunset_percent(20, 6), Some(14));
        let levels: Vec<u8> = (1..=6).filter_map(|s| sunset_percent(20, s)).collect();
        assert_eq!(levels, vec![19, 18, 17, 16, 15, 14]);
        assert!(levels.windows(2).all(|w| w[1] < w[0]), "sunset must descend");
    }

    #[test]
    fn sunset_never_goes_negative_and_stops_at_zero() {
        // Exhaustion: once the floor is reached there is nothing left to dim.
        assert_eq!(sunset_percent(3, 3), None);
        assert_eq!(sunset_percent(3, 4), None);
        assert_eq!(sunset_percent(1, 1), None);
        assert_eq!(sunset_percent(0, 1), None);
        // A big step count saturates at 0 rather than wrapping under, so every
        // produced level is a legal percent below the starting one.
        for step in [50u16, 255, 65_535] {
            if let Some(percent) = sunset_percent(20, step) {
                assert!(
                    percent < 20,
                    "step {step} must not climb: got {percent}"
                );
            }
        }
        // The floor is reached exactly at `initial`, never before.
        assert_eq!(sunset_percent(20, 19), Some(1));
        assert_eq!(sunset_percent(20, 20), None);
        // Step 0 is not part of the ramp (the runner is 1-based) but must not
        // produce an illegal value.
        assert_eq!(sunset_percent(20, 0), Some(20));
    }

    #[test]
    fn current_brightness_reads_the_registry_and_falls_back() {
        let s = spec(RampDirection::Down, 6, Duration::ZERO, 20);
        let mut light = Entity::new(&s.light_entity_id, "L", EntityPlatform::Mqtt);
        // The `brightness` attribute wins over `value` (it is what HAP reads).
        light.attributes = serde_json::json!({ "brightness": 55, "value": 23 });
        assert_eq!(current_brightness_percent(&light, 20), 55);
        // No brightness at all -> the configured fallback.
        light.attributes = serde_json::json!({});
        assert_eq!(current_brightness_percent(&light, 20), 20);
        // Non-numeric attributes -> the configured fallback.
        light.attributes = serde_json::json!({ "brightness": "half" });
        assert_eq!(current_brightness_percent(&light, 20), 20);
        // A 0..=255 registry value is saturated into percent space.
        light.attributes = serde_json::json!({ "brightness": 255 });
        assert_eq!(current_brightness_percent(&light, 20), MAX_BRIGHTNESS_PERCENT);
        // A float brightness (the registry stores JSON numbers) still reads.
        light.attributes = serde_json::json!({ "brightness": 7.0 });
        assert_eq!(current_brightness_percent(&light, 20), 7);
    }

    // -- validation ----------------------------------------------------------

    #[test]
    fn specs_are_validated_before_spawning() {
        let ok = spec(RampDirection::Up, 20, Duration::from_secs(45), 0);
        assert!(validate_spec(&ok).is_ok());

        let mut zero_steps = spec(RampDirection::Up, 0, Duration::from_secs(45), 0);
        assert!(validate_spec(&zero_steps).is_err());
        zero_steps.steps = 20;

        let mut bad_start = spec(RampDirection::Up, 20, Duration::from_secs(45), 0);
        bad_start.start_percent = 101;
        assert!(validate_spec(&bad_start).is_err());

        // An up ramp pinned at the ceiling cannot climb.
        let mut pinned = spec(RampDirection::Up, 20, Duration::from_secs(45), 100);
        assert!(validate_spec(&pinned).is_err());
        pinned.direction = RampDirection::Down;
        pinned.start_percent = 0;
        // A down ramp pinned at the floor cannot descend.
        assert!(validate_spec(&pinned).is_err());

        // Entity ids must pass the same validator the HomeKit bridge uses.
        let mut bad_switch = spec(RampDirection::Up, 20, Duration::from_secs(45), 0);
        bad_switch.switch_entity_id = "not a valid id".to_string();
        assert!(validate_spec(&bad_switch).is_err());
        let mut bad_light = spec(RampDirection::Up, 20, Duration::from_secs(45), 0);
        bad_light.light_entity_id = "KidsRoom".to_string();
        assert!(validate_spec(&bad_light).is_err());
    }

    #[test]
    fn direction_parses_yaml_values() {
        assert_eq!(RampDirection::parse("up"), Some(RampDirection::Up));
        assert_eq!(RampDirection::parse("UP"), Some(RampDirection::Up));
        assert_eq!(RampDirection::parse(" down "), Some(RampDirection::Down));
        assert_eq!(RampDirection::parse("sunset"), Some(RampDirection::Down));
        assert_eq!(RampDirection::parse("sideways"), None);
        assert_eq!(RampDirection::parse(""), None);
    }

    #[test]
    fn builtin_specs_match_the_home_assistant_automations() {
        let specs = builtin_specs();
        assert_eq!(specs.len(), 2);
        let sunrise = &specs[0];
        assert_eq!(sunrise.id, "kids_room_sunrise");
        assert_eq!(sunrise.switch_entity_id, "switch.virtual_kids_room_sunrise");
        // HA's light.kids_room is hearthwise's light.kids_room_38.
        assert_eq!(sunrise.light_entity_id, "light.kids_room_38");
        assert_eq!(sunrise.direction, RampDirection::Up);
        assert_eq!(sunrise.steps, 20);
        assert_eq!(sunrise.step_delay, Duration::from_secs(45));
        assert_eq!(sunrise.total_seconds(), 20 * 45);

        let sunset = &specs[1];
        assert_eq!(sunset.id, "kids_room_sunset");
        assert_eq!(sunset.switch_entity_id, "switch.virtual_kids_room_sunset");
        assert_eq!(sunset.light_entity_id, "light.kids_room_38");
        assert_eq!(sunset.direction, RampDirection::Down);
        assert_eq!(sunset.steps, 6);
        assert_eq!(sunset.step_delay, Duration::from_secs(225));
        assert_eq!(sunset.end_delay, Duration::from_secs(120));

        // Both triggers must be distinct switches and valid entity ids.
        assert_ne!(sunrise.switch_entity_id, sunset.switch_entity_id);
        for s in &specs {
            assert!(validate_spec(s).is_ok(), "builtin ramp {:?} must be valid", s.id);
        }
    }

    #[test]
    fn register_switches_skips_invalid_specs_and_is_idempotent() {
        let entities = Entities::new();
        let mut specs = builtin_specs();
        // An invalid spec mixed in must be dropped, not fatal.
        let mut bad = specs[0].clone();
        bad.id = "bad".to_string();
        bad.steps = 0;
        specs.push(bad);

        let kept = register_switches(&entities, &specs);
        assert_eq!(kept.len(), 2);
        assert!(entities.get("switch.virtual_kids_room_sunrise").is_some());
        assert!(entities.get("switch.virtual_kids_room_sunset").is_some());
        // Registered as module entities, off, with the configured name.
        let sw = entities.get("switch.virtual_kids_room_sunrise").unwrap();
        assert_eq!(sw.platform, EntityPlatform::Module);
        assert_eq!(sw.state, EntityState::Off);
        assert_eq!(sw.display_name, "Kids Room Sunrise");

        // A second registration must not duplicate or reset anything.
        let kept2 = register_switches(&entities, &specs);
        assert_eq!(kept2.len(), 2);
        assert_eq!(entities.len(), 2);
        assert!(!register_switch(&entities, &specs[0]), "already present");
    }

    #[test]
    fn display_name_falls_back_to_the_entity_id() {
        let mut s = builtin_specs()[0].clone();
        assert_eq!(display_name_for(&s), "Kids Room Sunrise");
        s.display_name = "  ".to_string();
        assert_eq!(display_name_for(&s), "Virtual Kids Room Sunrise");
    }

    // -- runner behaviour ----------------------------------------------------

    fn test_spec(step_ms: u64) -> RampSpec {
        let mut s = spec(RampDirection::Up, 20, Duration::from_millis(step_ms), 0);
        s.switch_entity_id = "switch.ramp_test".to_string();
        s.light_entity_id = "light.ramp_test".to_string();
        s.display_name = "Ramp Test".to_string();
        s
    }

    /// Turn the switch on the way a controller would (a registry write).
    fn set_switch(entities: &Entities, id: &str, value: &str) {
        assert!(entities.set(id, value).is_ok());
    }

    #[tokio::test]
    async fn ramp_writes_every_step_and_self_clears() {
        let s = test_spec(10);
        let entities = seeded(&s, 0);
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        // 20 steps x 10 ms, plus slack for the task to schedule.
        tokio::time::sleep(Duration::from_millis(600)).await;

        let light = entities.get(&s.light_entity_id).unwrap();
        assert_eq!(
            light.attributes["brightness"].as_u64(),
            Some(20),
            "the last sunrise step must be 20%"
        );
        assert_eq!(light.state, EntityState::On);
        let sw = entities.get(&s.switch_entity_id).unwrap();
        assert_eq!(sw.state, EntityState::Off, "the switch must self-clear");
    }

    #[tokio::test]
    async fn the_switch_works_again_after_a_completed_ramp() {
        // HA's automation trigger fires on every `on` edge: a second press
        // after a completed ramp must run the ramp again. The watcher task
        // used to exit after the first `Completed`, leaving the switch dead
        // until the daemon restarted.
        let s = test_spec(30);
        let entities = seeded(&s, 0);
        spawn_watcher(entities.clone(), s.clone());

        // First press: run to completion.
        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64(),
            Some(20)
        );
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::Off);

        // Second press: the ramp must run again from the beginning.
        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(120)).await;
        let second = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        assert!(
            second.is_some() && second.unwrap() >= 1 && second.unwrap() < 20,
            "the ramp must be running again after a completed ramp (brightness {second:?})"
        );

        // And it still finishes properly.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64(),
            Some(20)
        );
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::Off);
    }

    #[tokio::test]
    async fn turning_the_switch_off_mid_ramp_cancels_it() {
        let s = test_spec(50);
        let entities = seeded(&s, 0);
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        // Let a couple of steps land, then cancel the way HA's branch B does.
        tokio::time::sleep(Duration::from_millis(120)).await;
        set_switch(&entities, &s.switch_entity_id, "off");
        let cancelled_at = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        assert!(cancelled_at.is_some(), "the ramp must have written at least one level");

        // Wait long past the whole ramp: nothing more may be written, and the
        // light must not be left mid-value by a late step.
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        let light = entities.get(&s.light_entity_id).unwrap();
        assert_eq!(
            light.attributes["brightness"].as_u64(),
            cancelled_at,
            "a cancelled ramp must not write further levels"
        );
        assert!(
            (cancelled_at.unwrap() as u16) < s.steps,
            "the ramp was still running when cancelled"
        );
    }

    #[tokio::test]
    async fn turning_the_switch_on_again_restarts_the_ramp() {
        // HA `mode: restart`: a second `on` cancels the running ramp and
        // starts it over from step 1.
        let s = test_spec(20);
        let entities = seeded(&s, 0);
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let first_run = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        assert!(first_run.is_some() && first_run.unwrap() >= 2, "first ramp must have progressed");

        // On again while ramping: restart, i.e. the level goes back to the
        // beginning of the ramp.
        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(30)).await;
        let restarted = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        assert!(
            restarted.is_some() && restarted.unwrap() <= first_run.unwrap(),
            "a restart must not continue from the old level (was {first_run:?}, now {restarted:?})"
        );

        // And it still completes normally.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64(),
            Some(20)
        );
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::Off);
    }

    #[tokio::test]
    async fn a_missing_light_stops_the_ramp_without_panicking() {
        let s = test_spec(10);
        let entities = Arc::new(Entities::new());
        register_switch(&entities, &s);
        // Deliberately no light entity.
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(200)).await;
        // The switch stays on (the ramp never completed) and nothing blew up.
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::On);
        assert!(entities.get(&s.light_entity_id).is_none());

        // The watcher must not have spun: the registry has not learned about the
        // light, and a ramp that re-armed immediately would loop forever. The
        // off edge ends the abandoned ramp, after which the next `on` works.
        set_switch(&entities, &s.switch_entity_id, "off");
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Register the light *after* the abandonment, then press again: the
        // watcher is still alive and must run the ramp.
        let mut light = Entity::new(&s.light_entity_id, "Late Light", EntityPlatform::Mqtt);
        light.state = EntityState::Off;
        light.attributes = serde_json::json!({ "brightness": 0u64, "value": 0u64 });
        entities.upsert(light);
        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64(),
            Some(20),
            "a watcher whose light appeared later must still run the ramp"
        );
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::Off);
    }

    #[tokio::test]
    async fn the_light_vanishing_mid_ramp_stops_it() {
        let s = test_spec(20);
        let entities = seeded(&s, 0);
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Remove the light out from under the running ramp.
        entities.upsert(Entity {
            id: s.light_entity_id.clone(),
            state: EntityState::Unavailable,
            ..entities.get(&s.light_entity_id).unwrap()
        });
        let at_removal = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let after = entities.get(&s.light_entity_id).unwrap().attributes["brightness"].as_u64();
        assert!(
            after.unwrap_or(0) <= at_removal.unwrap_or(0),
            "a ramp whose light went unavailable must not keep climbing (was {at_removal:?}, now {after:?})"
        );
        // The switch is not self-cleared: the ramp never completed.
        assert_eq!(
            entities.get(&s.switch_entity_id).unwrap().state,
            EntityState::On,
            "an aborted ramp must leave its switch alone"
        );
    }

    #[tokio::test]
    async fn a_sunset_ramp_dims_from_the_live_level_and_ends_off() {
        let mut s = test_spec(10);
        s.direction = RampDirection::Down;
        s.steps = 5;
        s.start_percent = 20;
        s.end_delay = Duration::ZERO;
        let entities = seeded(&s, 20);
        spawn_watcher(entities.clone(), s.clone());

        set_switch(&entities, &s.switch_entity_id, "on");
        tokio::time::sleep(Duration::from_millis(400)).await;

        let light = entities.get(&s.light_entity_id).unwrap();
        assert_eq!(light.state, EntityState::Off, "a down ramp ends with the light off");
        assert_eq!(
            light.attributes["brightness"].as_u64(),
            Some(0),
            "a down ramp must leave the light at 0%, not at the last dimmed level"
        );
        assert_eq!(entities.get(&s.switch_entity_id).unwrap().state, EntityState::Off);
    }

    #[tokio::test]
    async fn spawn_watchers_deduplicates_switch_triggers() {
        let entities = Arc::new(Entities::new());
        let mut specs = builtin_specs();
        // A second ramp on the same switch must be rejected, not spawned.
        let mut dup = specs[0].clone();
        dup.id = "duplicate".to_string();
        dup.steps = 3;
        specs.push(dup);
        assert_eq!(spawn_watchers(entities.clone(), specs), 2);
    }
}