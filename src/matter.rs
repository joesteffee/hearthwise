//! Matter bridge — a single OnOff light node on endpoint 1, running live on
//! Linux Ethernet (Matter-over-UDP) via rs-matter 0.5.1 `MatterStack::run_eth`.
//!
//! Every `rs_matter::*` path below was grep-verified against the vendored
//! registry source (`~/.cargo/registry/src/index.crates.io-*/rs-matter-*-0.5.1/`)
//! and modelled on `rs-matter-stack-0.5.1/tests/drivers.rs`, which is the only
//! complete, real `run_eth` bring-up in the crate (the `commissioning.rs` test
//! in `rs-matter-0.5.1/tests/` uses the in-process `NoNetwork` transport and so
//! never shows the real driver wiring).
//!
//! Scope: one `DEV_TYPE_ON_OFF_LIGHT` node, one real entity on endpoint 1,
//! real `DirKvBlobStore` persistence, `BuiltinMdns` responder. Out of scope:
//! bridging, LevelControl, real (non-test) crypto, QR/commissioning UX.
//!
//! # Threading
//!
//! The stack futures do not fit the default 2 MiB stack (`drivers.rs:765`
//! carries the same comment and uses 16 MiB), and they are driven by
//! `async-io`, not tokio. So the bridge owns a dedicated OS thread with a
//! 16 MiB stack running `futures_lite::future::block_on`; tokio only learns
//! about it through a oneshot that reports startup or a fatal error.

use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use rs_matter::crypto::{test_only_crypto, Crypto as _, Rng};
use rs_matter::dm::clusters::app::on_off::{self, NoLevelControl, OnOffHooks};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _};
use rs_matter::dm::devices::test::{TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::DEV_TYPE_ON_OFF_LIGHT;
use rs_matter::dm::networks::eth::EthNetwork;
use rs_matter::dm::networks::SysNetifs;
use rs_matter::dm::persist::DirKvBlobStore;
use rs_matter::dm::{endpoints, Async, DataModel, Dataver, Endpoint, Node};
use rs_matter::error::Error;
use rs_matter::stack::eth::PreexistingEthernet;
use rs_matter::stack::net::std::StdNetStack;
use rs_matter::stack::tcp::NoTcp;
use rs_matter::transport::network::mdns::builtin::BuiltinMdns;
use rs_matter::utils::init::InitMaybeUninit;
use rs_matter::utils::timers::{Duration, Timer};
use rs_matter::{clusters, devices, root_endpoint, stack::MatterStack};
use static_cell::StaticCell;

use crate::config::{glob_match, Config, MatterConfig};
use crate::entities::{Entities, EntityState};

/// Bump-allocator size handed to `MatterStack<'_, B, ..>`. `drivers.rs:71`
/// uses the same value for its Ethernet stack.
const BUMP_SIZE: usize = 64 * 1024;

/// KV-store key of the OnOff cluster's non-volatile attributes (`OnOff`,
/// `StartUpOnOff`). `VENDOR_KEYS_START` is `0x1000`
/// (`rs-matter-dm-core-0.5.1/src/persist.rs:70`); the skeleton used `+0x10`.
const ON_OFF_KV_KEY: u16 = rs_matter::persist::VENDOR_KEYS_START + 0x10;

type EthMatterStack<'a> = MatterStack<'a, BUMP_SIZE, EthNetwork<'static>>;

static DEVICE_STACK: StaticCell<EthMatterStack<'static>> = StaticCell::new();

const NODE: Node<'static> = Node {
    endpoints: &[
        root_endpoint!(eth),
        Endpoint::new(
            1,
            devices!(DEV_TYPE_ON_OFF_LIGHT),
            clusters!(desc::DescHandler::CLUSTER, LightHooks::CLUSTER),
        ),
    ],
};

// ---------------------------------------------------------------------------
// The device logic behind the OnOff cluster
// ---------------------------------------------------------------------------

/// Real `OnOffHooks` for one light, backed by the hearthwise entity registry.
///
/// Mirrors `on_off::test::TestOnOffDeviceLogic` (`on_off.rs:1343`, which is a
/// plain `pub mod test`, not `#[cfg(test)]`-gated) but drives `Entities`
/// instead of an internal `bool`.
pub struct LightHooks {
    entities: Arc<Entities>,
    entity_id: String,
    on_off: Mutex<bool>,
}

impl LightHooks {
    pub fn new(entities: Arc<Entities>, entity_id: &str) -> Self {
        Self {
            entities,
            entity_id: entity_id.to_string(),
            on_off: Mutex::new(false),
        }
    }

    /// Current logical state, read by the outbound mirror task.
    pub fn is_on(&self) -> bool {
        *self.on_off.lock().unwrap()
    }
}

impl OnOffHooks for LightHooks {
    // Same cluster shape as the reference test logic: the `LT` (Lighting)
    // feature, which gates GlobalSceneControl/OnTime/OffWaitTime/StartUpOnOff
    // and the OffWithEffect/OnWithRecallGlobalScene/OnWithTimedOff commands.
    const CLUSTER: rs_matter::dm::Cluster<'static> = on_off::FULL_CLUSTER
        .with_revision(6)
        .with_features(on_off::Feature::LIGHTING.bits())
        .with_attrs(rs_matter::with!(
            required;
            on_off::AttributeId::OnOff
                | on_off::AttributeId::GlobalSceneControl
                | on_off::AttributeId::OnTime
                | on_off::AttributeId::OffWaitTime
                | on_off::AttributeId::StartUpOnOff
        ))
        .with_cmds(rs_matter::with!(
            on_off::CommandId::Off
                | on_off::CommandId::On
                | on_off::CommandId::Toggle
                | on_off::CommandId::OffWithEffect
                | on_off::CommandId::OnWithRecallGlobalScene
                | on_off::CommandId::OnWithTimedOff
        ));

    const PERSIST_DELAY_MS: u32 = 0;

    fn set_on_off(&self, on: bool) {
        *self.on_off.lock().unwrap() = on;
        let value = if on { "on" } else { "off" };
        if let Err(e) = self.entities.set(&self.entity_id, value) {
            tracing::warn!(entity = %self.entity_id, "matter: failed to set entity state: {e}");
        }
    }

    async fn handle_off_with_effect(&self, _effect: on_off::EffectVariantEnum) {
        // no effect
    }
}

// ---------------------------------------------------------------------------
// Data model
// ---------------------------------------------------------------------------

fn data_model<'a, H: OnOffHooks>(
    matter: &'a rs_matter::Matter<'a>,
    mut rand: impl Rng + Copy,
    on_off: &'a on_off::OnOffHandler<'a, H, NoLevelControl>,
) -> impl DataModel + 'a {    (
        NODE,
        endpoints::EthSysHandlerBuilder::new()
            .netif_diag(&SysNetifs)
            .build(matter, rand)
            .chain(
                |e, c| e == 1 && c == desc::DescHandler::CLUSTER.id,
                Async(desc::DescHandler::new(Dataver::new_rand(&mut rand)).adapt()),
            )
            .chain(
                |e, c| e == 1 && c == H::CLUSTER.id,
                Async(on_off::HandlerAdaptor(on_off)),
            ),
    )
}

// ---------------------------------------------------------------------------
// Outbound mirror: registry -> Matter
// ---------------------------------------------------------------------------

/// Poll the registry and push changes into the Matter `OnOff` attribute.
///
/// This is the `UserTask` of `run_eth`: the stack starts it once the
/// operational interface is up and stops it when the interface goes down.
struct MirrorTask {
    entities: Arc<Entities>,
    entity_id: String,
    hooks: Arc<LightHooks>,
}

impl rs_matter::stack::UserTask for MirrorTask {
    fn run<S, N>(
        &mut self,
        _net_stack: S,
        _netif: N,
    ) -> impl Future<Output = Result<(), Error>> + rs_matter::utils::sync::MaybeSend
    where
        S: rs_matter::stack::net::NetStack,
        N: rs_matter::dm::clusters::gen_diag::NetifDiag
            + rs_matter::dm::networks::NetChangeNotif,
    {
        async move {
            let mut last: Option<bool> = None;
            loop {
                Timer::after(Duration::from_millis(500)).await;
                let on = match self.entities.get(&self.entity_id) {
                    Some(e) => matches!(e.state, EntityState::On),
                    None => false,
                };
                if last != Some(on) {
                    last = Some(on);
                    // The handler owns and persists the attribute; pushing the
                    // value through the hooks keeps the device state in sync
                    // with whatever the rest of hearthwise did to the entity.
                    self.hooks.set_on_off(on);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Live run of the Matter stack. Blocks; meant to be called from the bridge
/// thread, never from the tokio runtime.
fn run_bridge(
    config: &MatterConfig,
    data_dir: PathBuf,
    entities: Arc<Entities>,
    entity_id: String,
) -> Result<(), String> {
    let kv_dir = data_dir.join("matter");
    if let Err(e) = std::fs::create_dir_all(&kv_dir) {
        return Err(format!("creating matter kv dir {}: {e}", kv_dir.display()));
    }

    let hooks = Arc::new(LightHooks::new(entities.clone(), &entity_id));

    // --- crypto + randomness -------------------------------------------------
    // `test_only_crypto()` is what `drivers.rs` and `commissioning.rs` use for
    // bring-up. It is NOT secure: real crypto is an explicit follow-up.
    let crypto = test_only_crypto();
    let mut rand = crypto.rand().map_err(|e: Error| e.to_string())?;

    // --- the stack, statically allocated ------------------------------------
    let stack = DEVICE_STACK
        .uninit()
        .init_with(EthMatterStack::init_with_port(
            &TEST_DEV_DET,
            TEST_DEV_COMM,
            &TEST_DEV_ATT,
            config.port,
        ));

    let on_off_handler = on_off::OnOffHandler::new_standalone(
        Dataver::new_rand(&mut rand),
        1,
        ON_OFF_KV_KEY,
        &*hooks,
    );

    // --- KV: real on-disk store so fabric creds survive a container recreate -
    let mut kv_store = DirKvBlobStore::new(kv_dir.clone());

    // `KvBlobStore::load`/`store` take `&mut self`, and the only blanket impls
    // are for `&mut T` and `&mut dyn KvBlobStore` — not `&T` — so hand the
    // store over by mutable reference.
    futures_lite::future::block_on(stack.startup(&crypto, &mut kv_store))
        .map_err(|e| format!("stack startup: {e}"))?;

    let kv = stack.kv(kv_store);

    let handler = data_model(stack.matter(), rand, &on_off_handler);

    let net_stack = StdNetStack::<NoTcp>::new();
    let driver = PreexistingEthernet::new(net_stack, SysNetifs, &(), BuiltinMdns::new());

    let mirror = MirrorTask {
        entities,
        entity_id,
        hooks: Arc::clone(&hooks),
    };

    tracing::info!(
        port = config.port,
        kv_dir = %kv_dir.display(),
        discriminator = config.discriminator,
        "matter: running stack on Ethernet (BuiltinMdns, test_only_crypto)"
    );

    futures_lite::future::block_on(stack.run_eth(driver, &crypto, handler, kv, mirror))
        .map_err(|e| format!("run_eth: {e}"))?;

    Ok(())
}

/// Handle to the running bridge thread.
pub struct MatterBridge {
    pub entity_id: String,
    pub port: u16,
    /// Kept so the handle owns the thread; `serve` never joins it (a Matter
    /// stack that exits is fatal for the bridge, not for the process).
    #[allow(dead_code)]
    joiner: Option<std::thread::JoinHandle<()>>,
}

/// Block until an entity matching the expose list shows up in the registry.
///
/// The entity registry is in-memory only and is filled asynchronously (MQTT
/// discovery arrives after startup), so a one-shot check in `main` would find
/// nothing and never start the bridge. Waiting here — on the bridge thread, not
/// on tokio — keeps `serve` non-blocking and gives the first entity to expose.
fn wait_for_entity(entities: &Entities, expose: &[String], max_devices: u16) -> Option<String> {
    let started = std::time::Instant::now();
    loop {
        let matches: Vec<String> = entities
            .list()
            .into_iter()
            .filter(|e| expose.iter().any(|p| glob_match(p, &e.id)))
            .map(|e| e.id)
            .collect();
        if !matches.is_empty() {
            if matches.len() > max_devices as usize {
                tracing::warn!(
                    total = matches.len(),
                    max_devices,
                    "matter: more exposed entities than the cap; exposing the first only"
                );
            }
            return matches.into_iter().next();
        }
        if started.elapsed() > WAIT_FOR_ENTITY {
            return None;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}

/// How long to wait for an exposed entity to appear before giving up.
/// The bridge thread blocks here; the tokio runtime is untouched.
const WAIT_FOR_ENTITY: std::time::Duration = std::time::Duration::from_secs(120);

/// Start the Matter bridge on its own OS thread with a 16 MiB stack.
///
/// Returns immediately. The thread waits for the first exposed entity, then
/// runs the stack to completion. A fatal error is logged by the thread; the
/// process keeps running with the rest of hearthwise.
pub fn start_matter_bridge(
    config: &Config,
    entities: Arc<Entities>,
) -> Result<MatterBridge, String> {
    if !config.matter.enabled {
        return Err("matter bridge is disabled".to_string());
    }

    let cfg = config.matter.clone();
    let expose = config.matter.expose.clone();
    let max_devices = config.matter.max_devices;
    let data_dir = config.data_dir.clone();
    let port = config.matter.port;

    let joiner = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let Some(entity_id) = wait_for_entity(&entities, &expose, max_devices) else {
                tracing::warn!(
                    ?expose,
                    timeout_secs = WAIT_FOR_ENTITY.as_secs(),
                    "matter: no exposed entity appeared in time; bridge not started"
                );
                return;
            };
            tracing::info!(%entity_id, "matter: exposed entity found");
            match run_bridge(&cfg, data_dir, entities, entity_id.clone()) {
                Ok(()) => tracing::info!("matter: bridge exited cleanly"),
                Err(e) => tracing::error!("matter: bridge failed: {e}"),
            }
        })
        .map_err(|e| format!("spawning matter bridge thread: {e}"))?;

    Ok(MatterBridge {
        entity_id: String::new(),
        port,
        joiner: Some(joiner),
    })
}