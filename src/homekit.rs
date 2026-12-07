//! Apple HomeKit accessory server (via homecore-hap).
//!
//! This wires the entities registry into a real HAP TCP listener. We expose
//! each entity config.homekit.expose allows ("all" or prefix glob) as a
//! HomeKit accessory. Pairing is via the persisted pairing store; on first
//! start a setup code is generated and logged once so you can pair with the
//! Home app.
//!
//! Home-app writes are routed back into the registry via [`RegistryWriteSink`],
//! which the MQTT publisher turns into a device command.
//!
//! Honest limitations:
//! - mDNS advertising requires a LAN IP. If homekit.host is not an explicit
//!   LAN address (e.g. the default 0.0.0.0), mDNS is skipped with a warning
//!   and the service is only reachable at the bind address.
//! - Pairing crypto is delegated to homecore-hap's PairingStore (SECPairing
//!   flow) — it is not hand-rolled here.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use homecore::entity::{EntityId, State};
use homecore::event::Context as HomeCoreContext;
use homecore_hap::{
    start_server, CharacteristicWrite, CharacteristicWriteSink, EntityToAccessoryMapper,
    HapAccessoryType, HapBridge,
    HapCharacteristic, HapServerConfig, HapServerHandle, HapServiceRecord, MdnsSdAdvertiser,
    MdnsAdvertiser, NullAdvertiser, PairingStore, PairingStoreProvisioning, SetupCode,
};
use homecore_hap::HapError;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::entities::{Entity, EntityState, Entities, StateChange};

/// Default HAP setup-id carried in the QR payload. Must be the same value used
/// when generating the QR code (scripts/gen-homekit-qr.js).
pub const DEFAULT_SETUP_ID: &str = "HOME";

pub struct HomeKitHandle {
    pub server: HapServerHandle,
    pub setup_code: Option<String>,
    /// Registration count at startup. Late registrations (entities that arrive
    /// over MQTT after the server starts) are reflected by `live_count`.
    pub registered: usize,
    /// Live accessory count, for status reporting that must not go stale.
    pub live_count: Arc<dyn Fn() -> usize + Send + Sync>,
}

/// Detect this host's primary outbound IPv4 without sending any packets:
/// connect a UDP socket to a public address and read the local address the
/// kernel picked for that route. None when there is no route at all.
fn detect_lan_ip() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    match socket.local_addr().ok()? {
        SocketAddr::V4(v4) => Some(IpAddr::V4(*v4.ip())),
        SocketAddr::V6(_) => None,
    }
}

/// Persisted accessory-id (`aid`) allocation table.
///
/// `aid` is the identity a HAP controller caches: Apple Home stores room and
/// name assignments against it. Allocating aids positionally (index within the
/// sorted exposed set) renumbers every later accessory whenever an entity is
/// added or removed — the controller then polls aids that no longer exist,
/// receives `{"status": -70409}`, and renders "No Response". This file pins
/// each entity id to one aid for the life of the installation.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct AidFile {
    version: u32,
    aids: std::collections::HashMap<String, u64>,
}

/// Bumped only if the on-disk shape changes incompatibly.
const AID_FILE_VERSION: u32 = 1;

/// Quiet period before a layout change is announced on mDNS, measured from the
/// LAST change rather than the first (trailing edge).
///
/// Two failures shaped this. One re-registration per entity let the advertiser
/// storm itself — observed 33 cycles followed by Hearthwise missing from an
/// active `_hap._tcp` browse entirely. And a *leading*-edge debounce silently
/// DROPPED the announcements in between: during a 32-accessory boot only the
/// first `c#` reached mDNS, so a controller re-reading /accessories mid-burst
/// could cache a partial table and show accessories as missing until the next
/// restart published the final number.
const ADVERTISE_DEBOUNCE: Duration = Duration::from_secs(20);

/// Load the saved allocation table.
///
/// Returns `Ok(None)` for "no table yet" — a first run, or an operator who
/// deleted it to force a fresh numbering. A corrupt file is reported but never
/// fatal: falling back to fresh allocation keeps the accessory service up.
fn load_aids(
    path: &std::path::Path,
) -> std::io::Result<Option<std::collections::HashMap<String, u64>>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let Ok(file) = serde_json::from_str::<AidFile>(&text) else {
        // Corrupt or hand-edited: treat as absent rather than refusing to start.
        return Ok(None);
    };
    if file.version != AID_FILE_VERSION {
        return Ok(None);
    }
    Ok(Some(file.aids))
}

/// Persist the allocation table atomically (write + rename), so a crash or a
/// concurrently-reading controller never sees a half-written file.
fn save_aids(
    path: &std::path::Path,
    aids: &std::collections::HashMap<String, u64>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating aid dir {}", parent.display()))?;
    }
    let file = AidFile { version: AID_FILE_VERSION, aids: aids.clone() };
    let text = serde_json::to_string_pretty(&file).context("serializing aid table")?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, text).with_context(|| format!("writing {}", tmp.display()))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("renaming {} into place", tmp.display()))?;
    Ok(())
}

/// Resolve the address to advertise for mDNS. An explicit non-loopback host
/// wins; a wildcard/empty (or unparseable) host falls back to auto-detecting
/// the container's LAN IP — the bind stays 0.0.0.0 while the advertisement
/// carries a concrete address, so pairing works even though the container IP
/// is not static. Loopback binds are never advertised.
fn advertise_ip(host: &str) -> Option<IpAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        if ip.is_loopback() {
            return None;
        }
        if !ip.is_unspecified() {
            return Some(ip);
        }
    }
    detect_lan_ip()
}

fn hostname_for(service_name: &str) -> String {
    let mut s = String::new();
    for c in service_name.chars().flat_map(|c| c.to_lowercase()) {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            s.push(c);
        } else {
            s.push('-');
        }
    }
    let s = s.trim_matches('-').to_string();
    if s.is_empty() { "hearthwise".to_string() } else { s }
}

fn state_for_entity(
    e: &Entity,
    overrides: &std::collections::HashMap<String, crate::config::EntityOverride>,
) -> State {
    let mut attrs = if e.attributes.is_object() {
        e.attributes.clone()
    } else {
        serde_json::json!({})
    };
    // Layered name for the HAP AccessoryInformation Name characteristic
    // (homecore-hap picks it up from the `display_name` attribute): explicit
    // yaml override > registry display name (resolved from MQTT discovery
    // config / zwave nodeName at ingest) > derived from the entity id.
    let name = overrides
        .get(&e.id)
        .and_then(|o| o.name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| {
            if e.display_name.trim().is_empty() {
                crate::entities::derive_name_from_id(&e.id)
            } else {
                e.display_name.clone()
            }
        });
    attrs["display_name"] = serde_json::Value::String(name);
    // Room/location: HAP has NO standard accessory-level room characteristic
    // (rooms are a Home-app grouping concept the controller assigns), so the
    // resolved room is exposed as a plain attribute for the API/web UI and
    // diagnostics only — the Home app will not display it. Deliberately not
    // hacked in via a private characteristic: that risks breaking pairing or
    // accessory validation on a live, already-paired controller.
    let room = crate::entities::resolve_room(
        overrides.get(&e.id).and_then(|o| o.room.as_deref()),
        e.room.as_deref(),
    );
    if let Some(room) = room {
        attrs["room"] = serde_json::Value::String(room);
    }
    // homecore-hap's mapper reads `unit_of_measurement` (not `unit`).
    let has_uom = attrs
        .get("unit_of_measurement")
        .and_then(|v| v.as_str())
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    if !has_uom {
        if let Some(u) = e.unit.as_deref() {
            if let Some(obj) = attrs.as_object_mut() {
                obj.insert("unit_of_measurement".into(), serde_json::Value::String(u.to_string()));
            }
        }
    }
    let domain = e.id.split('.').next().unwrap_or("sensor");
    let state_str = match domain {
        // Sensors: the mapper parses the state string as f64 (temperature /
        // humidity sensor values), so emit the numeric value, not the state.
        "sensor" => e
            .numeric_value()
            .map(|n| {
                let s = format!("{n:.6}")
                    .trim_end_matches('0')
                    .trim_end_matches('.')
                    .to_string();
                if s.is_empty() { "0".to_string() } else { s }
            })
            .unwrap_or_else(|| e.state.to_string()),
        // Covers map to HAP Door via "open"/"closed" strings.
        "cover" => {
            if e.state == EntityState::On { "open" } else { "closed" }.to_string()
        }
        // Locks map to HAP Lock via "unlocked"/"locked" strings.
        "lock" => {
            if e.state == EntityState::On { "unlocked" } else { "locked" }.to_string()
        }
        // On/off domains: the mapper switches on state == "on".
        _ => e.state.to_string(),
    };
    State::new(
        EntityId::new(e.id.as_str()).unwrap_or_else(|_| {
            EntityId::new("sensor.unknown").expect("fallback id is valid")
        }),
        state_str,
        attrs,
        HomeCoreContext::new(),
    )
}

/// Build and start the HomeKit accessory server.
///
/// Returns a handle owning the server task. Dropping the handle aborts it.
/// Translates Home-app writes into registry updates (and therefore MQTT
/// commands). HAP sends booleans for `On`, percentages for `Brightness`, and
/// 0/1 for target door/lock state.
struct RegistryWriteSink {
    entities: Arc<Entities>,
}

impl CharacteristicWriteSink for RegistryWriteSink {
    fn write(&self, write: &CharacteristicWrite) -> Result<(), HapError> {
        let value = match (write.characteristic, &write.value) {
            (HapCharacteristic::Brightness, _) => {
                let level = write
                    .value
                    .as_u64()
                    .or_else(|| write.value.as_f64().map(|f| f.round().max(0.0) as u64));
                match level {
                    Some(level) => level.to_string(),
                    None => return Err(HapError::Protocol("invalid brightness value".into())),
                }
            }
            (HapCharacteristic::TargetDoorState, _) => match write.value.as_u64() {
                Some(0) => "open".to_string(),
                Some(1) => "closed".to_string(),
                _ => return Err(HapError::Protocol("invalid target door state".into())),
            },
            (HapCharacteristic::LockTargetState, _) => match write.value.as_u64() {
                Some(0) => "unlock".to_string(),
                Some(1) => "lock".to_string(),
                _ => return Err(HapError::Protocol("invalid target lock state".into())),
            },
            _ => match &write.value {
                serde_json::Value::Bool(true) => "on".to_string(),
                serde_json::Value::Bool(false) => "off".to_string(),
                serde_json::Value::Number(number) => number.to_string(),
                serde_json::Value::String(text) => text.clone(),
                _ => return Err(HapError::Protocol("unsupported characteristic value".into())),
            },
        };
        self.entities
            .set(&write.entity_id, &value)
            .map(|_| ())
            .map_err(|error| HapError::Protocol(format!("entity write failed: {error}")))
    }
}

pub async fn start_homekit(
    config: &Config,
    entities: Arc<Entities>,
    state_tx: broadcast::Sender<StateChange>,
) -> Result<HomeKitHandle> {
    let bind_host = if config.homekit.host.is_empty() { "0.0.0.0" } else { &config.homekit.host };
    let port = config.homekit.port;
    let bind_addr: SocketAddr = format!("{bind_host}:{port}")
        .parse()
        .with_context(|| format!("invalid homekit bind address {bind_host}:{port}"))?;

    let pairing_path: PathBuf = config.data_dir.join("homekit/pairings.json");
    if let Some(parent) = pairing_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating homekit pairing dir {}", parent.display()))?;
    }

    // Deterministic provisioning: an operator-supplied code from the
    // environment (HEARTHWISE_HOMEKIT_SETUP_CODE) is what makes pairing
    // reproducible. The store holds only the SRP verifier, so a lost code
    // cannot be recovered from disk.
    let provisioning = match std::env::var("HEARTHWISE_HOMEKIT_SETUP_CODE")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(raw) => {
            let code = SetupCode::parse(raw.trim())
                .with_context(|| format!("invalid HEARTHWISE_HOMEKIT_SETUP_CODE {raw:?}"))?;
            if !pairing_path.exists() {
                info!(
                    "homekit: provisioning from HEARTHWISE_HOMEKIT_SETUP_CODE (code {} not logged again)",
                    code.expose()
                );
                let store = PairingStore::create(&pairing_path, code, None)
                    .with_context(|| format!("creating pairing store at {}", pairing_path.display()))?;
                PairingStoreProvisioning { store, setup_code: None }
            } else {
                let existing = PairingStore::open(&pairing_path)
                    .with_context(|| format!("opening pairing store at {}", pairing_path.display()))?;
                // Self-heal: builds before 0.1.0-alpha.1 derived the SRP
                // verifier from the bare 8 digits. HAP hashes the full
                // `XXX-XX-XXX` string, so such a store rejects every real
                // controller at M3 (iOS: "the setup code is incorrect").
                // Re-keying preserves the device id and signing seed, so the
                // accessory keeps its identity. It refuses once a controller
                // is paired, which is the right behaviour: those pairings are
                // already valid.
                match existing.verifier_matches(code.expose()) {
                    Ok(true) => info!(
                        "homekit: pairing store already exists and its verifier matches the configured code; HEARTHWISE_HOMEKIT_SETUP_CODE not re-applied"
                    ),
                    Ok(false) => {
                        existing
                            .rekey_setup_code(SetupCode::parse(code.expose())?)
                            .with_context(|| {
                                format!(
                                    "re-keying stale pairing store at {} to the dashed HAP setup code",
                                    pairing_path.display()
                                )
                            })?;
                        warn!(
                            "homekit: pairing store held a verifier derived from the bare digits (pre-0.1.0-alpha.1); re-keyed to the HAP dashed form so Apple Home can pair. Device id unchanged."
                        );
                    }
                    Err(error) => warn!(
                        "homekit: could not check the stored verifier ({error}); leaving the pairing store untouched"
                    ),
                }
                PairingStoreProvisioning { store: existing, setup_code: None }
            }
        }
        None => PairingStore::load_or_create(&pairing_path)
            .with_context(|| format!("loading/creating pairing store at {}", pairing_path.display()))?,
    };

    // First-run provisioning: the setup code is printed ONCE and never
    // persisted in the store.
    let setup_code = provisioning.setup_code.as_ref().map(|c| c.expose().to_string());
    if let Some(code) = &setup_code {
        info!(
            "homekit: first-time provisioning. Setup code (printed ONCE; never stored): {}",
            code
        );
        if let Ok(id) = provisioning.store.accessory_id() {
            info!("homekit: device id {id}");
        }
        warn!(
            "homekit: the setup code above cannot be recovered from the pairing store; set HEARTHWISE_HOMEKIT_SETUP_CODE to make provisioning reproducible"
        );
    }

    let accessory_id = provisioning
        .store
        .accessory_id()
        .context("accessory_id from pairing store")?;

    // Compute the setup-hash for the mDNS "sh" TXT field.  HAP defines it as
    // Base64(SHA-256(SetupID || DeviceID))[0..4].  The setup-id is the 4-char
    // string carried in the QR payload, so without a deterministic one the QR
    // cannot bind to this accessory.
    let setup_id = std::env::var("HEARTHWISE_HOMEKIT_SETUP_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SETUP_ID.to_string());
    if setup_id.len() != 4 || !setup_id.chars().all(|c| c.is_ascii_alphanumeric()) {
        anyhow::bail!(
            "HEARTHWISE_HOMEKIT_SETUP_ID must be 4 alphanumeric characters, got {setup_id:?}"
        );
    }
    let setup_hash = provisioning
        .store
        .setup_hash(&setup_id)
        .context("computing homekit setup-hash for mDNS advertisement")?;
    info!("homekit: setup-id {setup_id} setup-hash (sh) = {setup_hash}");

    let record = HapServiceRecord::bridge_with_setup_hash(
        &config.homekit.service_name,
        port,
        &accessory_id,
        setup_hash,
    );

    // mDNS advertiser: only when host is an explicit LAN address.
    let advertise_ip = advertise_ip(&config.homekit.host);
    let advertiser_dyn: Arc<dyn MdnsAdvertiser> = match advertise_ip {
        Some(ip) => {
            let hostname = hostname_for(&config.homekit.service_name);
            match MdnsSdAdvertiser::new(&hostname, ip) {
                Ok(advertiser) => {
                    info!("homekit: mDNS advertise {hostname} at {ip}:{port}");
                    Arc::new(advertiser) as Arc<dyn MdnsAdvertiser>
                }
                Err(e) => {
                    warn!("homekit: mDNS advertiser failed ({e:?}); continuing without mDNS");
                    Arc::new(NullAdvertiser) as Arc<dyn MdnsAdvertiser>
                }
            }
        }
        None => {
            info!("homekit: mDNS skipped (no LAN address to advertise; set homekit.host to a LAN IP or give the container a routable interface)");
            Arc::new(NullAdvertiser) as Arc<dyn MdnsAdvertiser>
        }
    };

    let bridge = HapBridge::with_advertiser(record.clone(), advertiser_dyn.clone());

    let aids_path: PathBuf = config.data_dir.join("homekit/aids.json");

    // On a first run (no saved table) pre-allocate aids for every currently
    // known entity in *sorted* order. Registering as MQTT happens to deliver
    // them would number them by arrival, which is neither reproducible nor what
    // an already-paired controller has cached — the previous positional scheme
    // was exactly "sorted index + 2".
    if !aids_path.exists() {
        let seeded: std::collections::HashMap<String, u64> = {
            // Only entities that actually become accessories count. Seeding
            // every exposed id would leave gaps wherever a sensor is
            // unmappable (W/kWh/hPa), so the numbering would drift from the
            // accessories a controller can see.
            let mut mappable: Vec<String> = Vec::new();
            for e in entities.list() {
                if !config.homekit_exposes(&e.id) { continue; }
                let Ok(id) = EntityId::new(e.id.as_str()) else { continue; };
                let state = state_for_entity(&e, &config.entities);
                if EntityToAccessoryMapper::map(&id, &state).is_ok() {
                    mappable.push(e.id);
                }
            }
            mappable.sort();
            mappable
                .into_iter()
                .enumerate()
                .map(|(index, id)| (id, index as u64 + 2))
                .collect()
        };
        if !seeded.is_empty() {
            info!("homekit: seeding {} accessory ids in sorted order", seeded.len());
            bridge.set_aids(seeded);
        }
    }

    // Restore the persisted entity -> aid allocation *before* registering
    // anything, so every accessory keeps the aid the paired controller already
    // knows it by. Without this the aid is positional and any change to the
    // exposed set renumbers every later accessory; the controller then polls
    // aids that no longer exist, gets -70409, and shows "No Response".
    match load_aids(&aids_path) {
        Ok(Some(aids)) => {
            let restored = aids.len();
            bridge.set_aids(aids);
            info!("homekit: restored {restored} stable accessory ids from {}", aids_path.display());
        }
        Ok(None) => info!("homekit: no aid table yet ({} will be created)", aids_path.display()),
        Err(e) => warn!("homekit: ignoring unreadable {}: {e}", aids_path.display()),
    }

    // Register exposed entities that validate + map. Unmappable entities
    // are skipped honestly.
    let mut registered = 0usize;
    let mut skipped = 0usize;
    let mut registered_ids = std::collections::HashSet::new();
    for e in entities.list() {
        if !config.homekit_exposes(&e.id) { continue; }
        let Some(homecore_id) = EntityId::new(e.id.as_str()).ok() else {
            debug!("homekit: skipping {:?}: EntityId validator rejected", e.id);
            skipped += 1;
            continue;
        };
        let state = state_for_entity(&e, &config.entities);
        match bridge.add_accessory(&homecore_id, &state) {
            Ok(()) => {
                registered += 1;
                registered_ids.insert(e.id.clone());
            }
            Err(e2) => {
                // Expected for unmappable domains (e.g. W/kWh/hPa sensors,
                // alarm/notification channels) — debug-level, as these are
                // normal skips, not errors.
                debug!("homekit: skipping entity {} ({:?})", e.id, e2);
                skipped += 1;
            }
        }
    }
    info!("homekit: registered {registered} accessories ({skipped} skipped)");

    // Persist the allocation table now that the startup set is known.
    if let Err(e) = save_aids(&aids_path, &bridge.aids()) {
        warn!("homekit: could not persist aid table to {}: {e}", aids_path.display());
    }

    let server = start_server(
        HapServerConfig {
            bind_addr,
            max_connections: 32,
            max_header_bytes: 16384,
            max_body_bytes: 65536,
            // The M2→M3 gap is NOT bounded by network latency: the controller
            // computes a 3072-bit modular exponentiation before sending M3,
            // which takes a real iPhone ~9–10 s. A 10 s timeout therefore
            // aborts a correct pairing attempt at the last moment — the Home
            // app sits on "connecting…", the server never receives M3, and
            // nothing is logged (the timeout path writes 408 and closes
            // silently). Keep this generous: it only bounds a stuck peer.
            request_timeout: Duration::from_secs(120),
            shutdown_timeout: Duration::from_secs(5),
            write_sink: Some(Arc::new(RegistryWriteSink {
                entities: entities.clone(),
            })),
        },
        bridge.clone(),
        Arc::new(provisioning.store),
        advertiser_dyn.clone(),
    )
    .await
    .context("start_server")?;

    // Announce a configuration number derived from the persisted layout, so a
    // controller that already knows this accessory service re-reads
    // /accessories only when something actually changed — not on every
    // restart, and not never (which is what a hardcoded 1 did).
    let c_number = bridge.configuration_number();
    if let Err(e) = server.update_configuration_number(c_number).await {
        warn!("homekit: could not advertise c#={c_number}: {e}");
    }
    info!("homekit: accessory layout c#={c_number}");

    // Mirror registry state changes into the bridge. Only entities we could
    // actually register at startup are worth mirroring — logging every skip
    // would flood logs on every state update.
    let task_entities = entities.clone();
    let task_config = config.clone();
    let task_bridge = bridge.clone();
    let task_aids_path = aids_path.clone();
    let mdns = server.mdns_control();
    let mut changed_rx = state_tx.subscribe();
    tokio::spawn(async move {
        let mut registered_ids = registered_ids;
        // `c#` value most recently published. `update_accessory` can change an
        // accessory's characteristic set (a light gains Brightness the moment
        // its level arrives), which changes /accessories without adding or
        // removing anything — so a mirror must trigger a re-advertise too, not
        // just a late registration.
        let mut advertised_number = task_bridge.configuration_number();
        // Trailing-edge flush deadline. The old code used a leading-edge
        // debounce that *dropped* announcements: during a burst of 32
        // registrations only the first `c#` ever reached mDNS, so a controller
        // that re-read /accessories mid-burst could come up with a partial
        // table and show accessories missing until the next restart published
        // the final value. Now the first change announces immediately and a
        // timer flushes the final value once the burst settles.
        let mut pending_advertise: Option<tokio::time::Instant> = None;
        macro_rules! flush_layout {
            () => {{
                let number = task_bridge.configuration_number();
                if number != advertised_number {
                    advertised_number = number;
                    if let Err(e) = mdns.update_configuration_number(number).await {
                        warn!("homekit: could not re-advertise c#={number}: {e}");
                    }
                    info!("homekit: layout published (c#={number})");
                }
            }};
        }
        loop {
            let deadline = pending_advertise.unwrap_or_else(|| {
                tokio::time::Instant::now() + Duration::from_secs(86_400)
            });
            tokio::select! {
            _ = tokio::time::sleep_until(deadline), if pending_advertise.is_some() => {
                pending_advertise = None;
                flush_layout!();
            }
            event = changed_rx.recv() => {
            match event {
                Ok(change) => {
                    let Some(entity) = task_entities.get(&change.entity_id) else { continue; };
                    if !task_config.homekit_exposes(&entity.id) { continue; }
                    let Some(homecore_id) = EntityId::new(entity.id.as_str()).ok() else { continue; };
                    let state = state_for_entity(&entity, &task_config.entities);
                    if registered_ids.contains(&entity.id) {
                        // Already registered at startup or earlier — mirror.
                        if task_bridge.update_accessory(&homecore_id, &state).is_err() {
                            debug!("homekit: update_accessory skipped for {}", change.entity_id);
                            continue;
                        }
                        // Mirroring can extend the characteristic set (a light
                        // registered before its first brightness report had
                        // only On; it now also has Brightness). Publish the new
                        // `c#` or the controller keeps the old, dimmer-less
                        // service definition and renders the light as a switch.
                        if task_bridge.configuration_number() != advertised_number {
                            // Same trailing-edge rule: the flush publishes the
                            // settled layout, not the intermediate one.
                            pending_advertise =
                                Some(tokio::time::Instant::now() + ADVERTISE_DEBOUNCE);
                        }
                        continue;
                    }
                    // New entity arrived (e.g. MQTT upsert) — try to register it.
                    match task_bridge.add_accessory(&homecore_id, &state) {
                        Ok(()) => {
                            registered_ids.insert(entity.id.clone());
                            // A new accessory changes the layout: persist its
                            // aid and bump `c#` so the controller re-reads
                            // /accessories instead of polling a stale table.
                            if let Err(e) = save_aids(&task_aids_path, &task_bridge.aids()) {
                                warn!("homekit: could not persist aid table: {e}");
                            }
                            // MQTT delivers entities in bursts, and one
                            // mDNS re-register per entity both storms the
                            // advertiser and can leave the service
                            // unregistered. Announce once the burst goes quiet:
                            // arming on every registration pushes the deadline
                            // out, so a 32-accessory boot publishes a single
                            // final `c#` instead of a partial one mid-burst.
                            debug!("homekit: registered {:?} (announcement pending)", entity.id);
                            pending_advertise =
                                Some(tokio::time::Instant::now() + ADVERTISE_DEBOUNCE);
                        }
                        Err(_) => {
                            debug!("homekit: late-registration skipped for {}", entity.id);
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    warn!("homekit: state-change receiver lagged ({n} events dropped)");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    info!("homekit: state-change subscriber ended");
                    break;
                }
            }
            }
            }
        }
    });

    info!("homekit: accessory server listening on {bind_addr} (registered {registered} accessories)");

    let counted_bridge = bridge.clone();
    let live_count: Arc<dyn Fn() -> usize + Send + Sync> =
        Arc::new(move || counted_bridge.len());

    Ok(HomeKitHandle {
        server,
        setup_code,
        registered,
        live_count,
    })
}

/// Minimal honest signal for the caller — a placeholder dropped handle.
pub struct HomeKitHandleGuard(pub HomeKitHandle);

impl std::fmt::Debug for HomeKitHandleGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HomeKitHandleGuard(registered={})", self.0.registered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::{Entity, EntityPlatform};
    use serde_json::json;

    fn write(kind: HapCharacteristic, value: serde_json::Value) -> CharacteristicWrite {
        CharacteristicWrite {
            aid: 2,
            iid: 8,
            entity_id: "switch.garage".into(),
            accessory_type: HapAccessoryType::Switch,
            characteristic: kind,
            value,
        }
    }

    fn entities_with(state: EntityState) -> Arc<Entities> {
        let entities = Arc::new(Entities::new());
        let mut entity = Entity::new("switch.garage", "Garage", EntityPlatform::Mqtt);
        entity.state = state;
        entities.upsert(entity);
        entities
    }

    #[test]
    fn hap_on_write_round_trips_into_registry() {
        let entities = entities_with(EntityState::Off);
        let sink = RegistryWriteSink {
            entities: entities.clone(),
        };
        sink.write(&write(HapCharacteristic::On, json!(true))).unwrap();
        assert_eq!(entities.get("switch.garage").unwrap().state, EntityState::On);
        sink.write(&write(HapCharacteristic::On, json!(false))).unwrap();
        assert_eq!(entities.get("switch.garage").unwrap().state, EntityState::Off);
    }

    #[test]
    fn hap_door_write_maps_to_open_close_vocabulary() {
        let entities = entities_with(EntityState::Off);
        let sink = RegistryWriteSink {
            entities: entities.clone(),
        };
        let mut door = write(HapCharacteristic::TargetDoorState, json!(0));
        door.accessory_type = HapAccessoryType::Door;
        sink.write(&door).unwrap();
        // "open" is an On-ish state in the registry vocabulary.
        assert_eq!(entities.get("switch.garage").unwrap().state, EntityState::On);
    }

    #[test]
    fn hap_write_for_unknown_entity_is_rejected() {
        let entities = Arc::new(Entities::new());
        let sink = RegistryWriteSink { entities };
        assert!(sink.write(&write(HapCharacteristic::On, json!(true))).is_err());
    }
}

#[cfg(test)]
mod hap_document_tests {
    use super::*;
    use homecore_hap::bridge::HapBridge;
    use homecore_hap::mdns::HapServiceRecord;

    /// A light whose registry attributes carry an integer `brightness` must
    /// reach `/accessories` with TWO characteristics. If only `On` survives,
    /// Apple Home renders the dimmer as a plain switch and never sends a level.
    #[test]
    fn a_dimmer_reaches_the_accessory_document_with_brightness() {
        let entity = Entity {
            id: "light.hall".into(),
            display_name: "Hall".into(),
            platform: crate::entities::EntityPlatform::Mqtt,
            state: crate::entities::EntityState::On,
            attributes: serde_json::json!({"brightness": 60, "device_class": "light"}),
            device_id: None,
            room: Some("Hall".into()),
            unit: None,
            updated_at: String::new(),
            topic_path: None,
        };
        let overrides = std::collections::HashMap::new();
        let state = state_for_entity(&entity, &overrides);
        assert_eq!(
            state.attributes.get("brightness").and_then(|v| v.as_u64()),
            Some(60),
            "brightness must survive state_for_entity"
        );

        let mapping = homecore_hap::mapping::EntityToAccessoryMapper::map(
            &homecore::entity::EntityId::new("light.hall").unwrap(),
            &state,
        )
        .unwrap();
        let kinds: Vec<_> = mapping.characteristics.iter().map(|(k, _)| *k).collect();
        assert!(
            kinds.contains(&homecore_hap::accessory::HapCharacteristic::Brightness),
            "dimmer mapped without Brightness: {kinds:?}"
        );

        let bridge = HapBridge::new(HapServiceRecord::bridge(
            "Test",
            51826,
            "AA:BB:CC:DD:EE:FF",
        ));
        bridge
            .add_accessory(&homecore::entity::EntityId::new("light.hall").unwrap(), &state)
            .unwrap();
        assert_eq!(bridge.len(), 1);
    }
}
