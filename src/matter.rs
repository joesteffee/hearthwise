//! Matter bridge — a multi-endpoint Aggregator exposing hearthwise entities over
//! Ethernet/UDP 5540 to Matter controllers (Alexa, Apple Home, Google, …).
//!
//! Endpoint layout:
//!   0      root (system handlers)
//!   1      Aggregator (0x000E) — the bridge itself
//!   2..    one Bridged Node (0x0013) per exposed entity:
//!            light.*  -> Dimmable Light (0x0101)  + OnOff + LevelControl
//!            switch.* -> On/Off Plug-in Unit (0x010A) + OnOff
//!            cover.*  -> Window Covering (0x0202) + WindowCovering
//!
//! Every bridged endpoint carries Bridged Device Basic Information (0x0039),
//! which Alexa's bridge support requires.
//!
//! Dispatch: rs-matter's chain is statically typed, so each cluster kind gets a
//! `HandlerBank` — one Vec of same-typed per-endpoint handlers that implements
//! `Handler` and selects by endpoint id. Non-capturing matchers route by the
//! endpoint ranges recorded in statics when the node is built.
//!
//! Threading: the stack futures need ~16 MiB and run on `async-io`, not tokio,
//! so the bridge owns a dedicated OS thread running `block_on`.

use std::future::Future;
use std::sync::atomic::{AtomicU16, AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use rs_matter::crypto::{test_only_crypto, Crypto as _, Rng};
use rs_matter::dm::clusters::app::level_control::{
    self as lc, LevelControlHandler, LevelControlHooks,
};
use rs_matter::dm::clusters::app::on_off::{self, NoLevelControl, OnOffHooks};
use rs_matter::dm::clusters::decl::{
    boolean_state, bridged_device_basic_information as bdbih, illuminance_measurement,
    occupancy_sensing, smoke_co_alarm, temperature_measurement, window_covering as wc,
};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _, DescHandler, PartsMatcher};
use rs_matter::dm::devices::test::{TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::{
    DEV_TYPE_AGGREGATOR, DEV_TYPE_BRIDGED_NODE, DEV_TYPE_CONTACT_SENSOR, DEV_TYPE_DIMMABLE_LIGHT,
    DEV_TYPE_LIGHT_SENSOR, DEV_TYPE_OCCUPANCY_SENSOR, DEV_TYPE_ON_OFF_PLUG_IN_UNIT,
    DEV_TYPE_SMOKE_CO_ALARM, DEV_TYPE_TEMPERATURE_SENSOR, DEV_TYPE_WINDOW_COVERING,
};
use rs_matter::dm::networks::eth::EthNetwork;
use rs_matter::dm::networks::SysNetifs;
use rs_matter::dm::persist::DirKvBlobStore;
use rs_matter::dm::{
    endpoints, Async, AttrChangeNotifier, AttrId, Cluster, ClusterId, Dataver, DeviceType,
    Endpoint, EndptId, Handler, HandlerContext, InvokeContext, InvokeReply, LifecycleOp,
    MatchContext, Node, NonBlockingHandler, ReadContext, ReadReply, WriteContext,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::stack::eth::PreexistingEthernet;
use rs_matter::stack::net::std::StdNetStack;
use rs_matter::stack::tcp::NoTcp;
use rs_matter::transport::network::mdns::builtin::BuiltinMdns;
use rs_matter::utils::init::InitMaybeUninit;
use rs_matter::utils::sync::MaybeSend;
use rs_matter::utils::timers::{Duration, Timer};
use rs_matter::{root_endpoint, stack::MatterStack};
use serde_json::Value;
use static_cell::StaticCell;

use crate::config::{glob_match, Config, MatterConfig};
use crate::entities::{Entities, Entity, EntityState};

const BUMP_SIZE: usize = 96 * 1024;
const KV_BASE: u16 = rs_matter::persist::VENDOR_KEYS_START;

type EthMatterStack<'a> = MatterStack<'a, BUMP_SIZE, EthNetwork<'static>>;
static DEVICE_STACK: StaticCell<EthMatterStack<'static>> = StaticCell::new();
static ROOT_ENDPOINT: Endpoint<'static> = root_endpoint!(eth);

// ---------------------------------------------------------------------------
// Endpoint ranges (set once before the node is built, read by the matchers)
// ---------------------------------------------------------------------------

static LIGHT_LO: AtomicU16 = AtomicU16::new(0);
static LIGHT_HI: AtomicU16 = AtomicU16::new(0);
static SWITCH_LO: AtomicU16 = AtomicU16::new(0);
static SWITCH_HI: AtomicU16 = AtomicU16::new(0);
static COVER_LO: AtomicU16 = AtomicU16::new(0);
static COVER_HI: AtomicU16 = AtomicU16::new(0);
static CONTACT_LO: AtomicU16 = AtomicU16::new(0);
static CONTACT_HI: AtomicU16 = AtomicU16::new(0);
static MOTION_LO: AtomicU16 = AtomicU16::new(0);
static MOTION_HI: AtomicU16 = AtomicU16::new(0);
static TEMPERATURE_LO: AtomicU16 = AtomicU16::new(0);
static TEMPERATURE_HI: AtomicU16 = AtomicU16::new(0);
static ILLUMINANCE_LO: AtomicU16 = AtomicU16::new(0);
static ILLUMINANCE_HI: AtomicU16 = AtomicU16::new(0);
static SMOKE_LO: AtomicU16 = AtomicU16::new(0);
static SMOKE_HI: AtomicU16 = AtomicU16::new(0);

fn in_range(e: EndptId, lo: &AtomicU16, hi: &AtomicU16) -> bool {
    let (lo, hi) = (lo.load(Ordering::Relaxed), hi.load(Ordering::Relaxed));
    hi > lo && e >= lo && e < hi
}

fn is_light(e: EndptId) -> bool {
    in_range(e, &LIGHT_LO, &LIGHT_HI)
}
fn is_switch(e: EndptId) -> bool {
    in_range(e, &SWITCH_LO, &SWITCH_HI)
}
fn is_cover(e: EndptId) -> bool {
    in_range(e, &COVER_LO, &COVER_HI)
}
fn is_contact(e: EndptId) -> bool {
    in_range(e, &CONTACT_LO, &CONTACT_HI)
}
fn is_motion(e: EndptId) -> bool {
    in_range(e, &MOTION_LO, &MOTION_HI)
}
fn is_temperature(e: EndptId) -> bool {
    in_range(e, &TEMPERATURE_LO, &TEMPERATURE_HI)
}
fn is_illuminance(e: EndptId) -> bool {
    in_range(e, &ILLUMINANCE_LO, &ILLUMINANCE_HI)
}
fn is_smokeco(e: EndptId) -> bool {
    in_range(e, &SMOKE_LO, &SMOKE_HI)
}
fn is_bridged(e: EndptId) -> bool {
    is_light(e)
        || is_switch(e)
        || is_cover(e)
        || is_contact(e)
        || is_motion(e)
        || is_temperature(e)
        || is_illuminance(e)
        || is_smokeco(e)
}

// ---------------------------------------------------------------------------
// Entity -> Matter device
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Light,
    Switch,
    Cover,
    Contact,
    Motion,
    Temperature,
    Illuminance,
    SmokeCo,
}

struct Spec {
    endpoint: EndptId,
    /// The entity driving this endpoint. For `Kind::SmokeCo` this is the smoke
    /// entity when the device reports one, else the CO entity (see `smoke_co`).
    entity_id: String,
    /// `Kind::SmokeCo` only: `(smoke entity, CO entity)` of the physical
    /// device; either side may be absent.
    smoke_co: Option<(Option<String>, Option<String>)>,
    name: String,
    kind: Kind,
}

fn device_class_of(entity: &Entity) -> String {
    entity
        .attributes
        .get("device_class")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn kind_of(entity: &Entity) -> Option<Kind> {
    let domain = entity.id.split('.').next().unwrap_or("");
    match domain {
        "light" => Some(Kind::Light),
        "switch" => Some(Kind::Switch),
        "cover" => Some(Kind::Cover),
        "binary_sensor" => {
            // Only the z-wave entities (published by zwavejs2mqtt) map to
            // Matter sensor endpoints. MQTT-discovery entities — the ratgdo
            // garage-door obstruction sensors — are not part of the z-wave
            // network and stay out of the bridge.
            if entity
                .attributes
                .get("discovery")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return None;
            }
            match device_class_of(entity).as_str() {
                "door" | "window" | "garage_door" | "opening" => Some(Kind::Contact),
                "motion" | "occupancy" | "presence" => Some(Kind::Motion),
                _ => None,
            }
        }
        "sensor" => match device_class_of(entity).as_str() {
            "temperature" => Some(Kind::Temperature),
            "illuminance" => Some(Kind::Illuminance),
            "smoke" | "carbon_monoxide" => Some(Kind::SmokeCo),
            _ => None,
        },
        _ => None,
    }
}

fn brightness_pct(entity: &Entity) -> u8 {
    entity
        .attributes
        .get("brightness")
        .and_then(Value::as_f64)
        .map(|b| b.clamp(0.0, 100.0) as u8)
        .unwrap_or(100)
}

fn pct_to_level(pct: u8) -> u8 {
    ((pct as u16 * 254 + 50) / 100).clamp(1, 254) as u8
}

/// The Matter level to report for a hearthwise brightness percentage.
/// `None` when the entity reports 0%, which is "off" rather than a dim level.
fn reported_level(pct: u8) -> Option<u8> {
    (pct > 0).then(|| pct_to_level(pct))
}

fn level_to_pct(level: u8) -> u8 {
    ((level as u16 * 100 + 127) / 254).clamp(1, 100) as u8
}

fn cover_closed(entity: &Entity) -> bool {
    !matches!(entity.state, EntityState::On)
}

// ---------------------------------------------------------------------------
// Hooks: per light/switch endpoint, driving the entity registry
// ---------------------------------------------------------------------------

pub struct DeviceHooks {
    entities: Arc<Entities>,
    entity_id: String,
    /// The first `set_on_off`/`set_device_level` is the handler restoring
    /// persisted state at startup; it must not command the hardware.
    initialized: AtomicBool,
    last_on: Mutex<Option<bool>>,
    last_level: Mutex<Option<u8>>,
}

impl DeviceHooks {
    fn new(entities: Arc<Entities>, entity_id: &str) -> Self {
        Self {
            entities,
            entity_id: entity_id.to_string(),
            initialized: AtomicBool::new(false),
            last_on: Mutex::new(None),
            last_level: Mutex::new(None),
        }
    }

    fn command(&self, value: &str) {
        if !self.initialized.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Err(e) = self.entities.set(&self.entity_id, value) {
            tracing::warn!(entity = %self.entity_id, "matter: command failed: {e}");
        }
    }

    fn sample(&self) -> Option<(bool, u8)> {
        let e = self.entities.get(&self.entity_id)?;
        Some((matches!(e.state, EntityState::On), brightness_pct(&e)))
    }
}

impl OnOffHooks for DeviceHooks {
    const CLUSTER: Cluster<'static> = on_off::FULL_CLUSTER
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
        *self.last_on.lock().unwrap() = Some(on);
        self.command(if on { "on" } else { "off" });
    }

    async fn handle_off_with_effect(&self, _effect: on_off::EffectVariantEnum) {}

    fn run<F: Fn(on_off::OutOfBandMessage) + MaybeSend>(
        &self,
        notify: F,
    ) -> impl Future<Output = ()> + MaybeSend {
        async move {
            let mut last: Option<bool> = None;
            loop {
                Timer::after(Duration::from_millis(500)).await;
                let Some((on, _)) = self.sample() else {
                    continue;
                };
                if last != Some(on) {
                    last = Some(on);
                    *self.last_on.lock().unwrap() = Some(on);
                    notify(on_off::OutOfBandMessage::Update(on));
                }
            }
        }
    }
}

impl LevelControlHooks for DeviceHooks {
    const MIN_LEVEL: u8 = 1;
    const MAX_LEVEL: u8 = 254;
    const FASTEST_RATE: u8 = 50;
    // Mirrors the crate's own passed-validate test logic (ON_OFF feature only;
    // LIGHTING would additionally mandate RemainingTime/StartUpCurrentLevel).
    const CLUSTER: Cluster<'static> = lc::FULL_CLUSTER
        .with_revision(6)
        .with_features(lc::Feature::ON_OFF.bits())
        .with_attrs(rs_matter::with!(
            required;
            lc::AttributeId::CurrentLevel
                | lc::AttributeId::MinLevel
                | lc::AttributeId::MaxLevel
                | lc::AttributeId::OnLevel
                | lc::AttributeId::Options
        ))
        .with_cmds(rs_matter::with!(
            lc::CommandId::MoveToLevel
                | lc::CommandId::Move
                | lc::CommandId::Step
                | lc::CommandId::Stop
                | lc::CommandId::MoveToLevelWithOnOff
                | lc::CommandId::MoveWithOnOff
                | lc::CommandId::StepWithOnOff
                | lc::CommandId::StopWithOnOff
        ));

    const CURRENT_LEVEL: Option<u8> = Some(254);
    const PERSIST_DELAY_MS: u32 = 0;

    fn set_device_level(&self, level: u8) -> Result<Option<u8>, ()> {
        *self.last_level.lock().unwrap() = Some(level);
        self.command(&level_to_pct(level).to_string());
        Ok(Some(level))
    }

    fn run<F: Fn(lc::OutOfBandMessage) + MaybeSend>(
        &self,
        notify: F,
    ) -> impl Future<Output = ()> + MaybeSend {
        async move {
            let mut last: Option<u8> = None;
            loop {
                Timer::after(Duration::from_millis(500)).await;
                let Some((_, pct)) = self.sample() else {
                    continue;
                };
                // 0% means "off", not a level: keep the last real level so an
                // On command restores it instead of the 1/254 floor.
                let Some(level) = reported_level(pct) else {
                    continue;
                };
                if last != Some(level) {
                    last = Some(level);
                    *self.last_level.lock().unwrap() = Some(level);
                    notify(lc::OutOfBandMessage::Update(level));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Handler bank
// ---------------------------------------------------------------------------

struct HandlerBank<H> {
    slots: Vec<(EndptId, H)>,
}

impl<H> HandlerBank<H> {
    fn new(slots: Vec<(EndptId, H)>) -> Self {
        Self { slots }
    }

    fn find(&self, endpoint: Option<EndptId>) -> Option<&H> {
        let e = endpoint?;
        self.slots.iter().find(|(id, _)| *id == e).map(|(_, h)| h)
    }
}

impl<H: Handler> Handler for HandlerBank<H> {
    fn read(&self, ctx: impl ReadContext, reply: impl ReadReply) -> Result<(), Error> {
        match self.find(ctx.endpt()) {
            Some(h) => h.read(ctx, reply),
            None => Err(ErrorCode::EndpointNotFound.into()),
        }
    }

    fn write(&self, ctx: impl WriteContext) -> Result<(), Error> {
        match self.find(ctx.endpt()) {
            Some(h) => h.write(ctx),
            None => Err(ErrorCode::EndpointNotFound.into()),
        }
    }

    fn invoke(&self, ctx: impl InvokeContext, reply: impl InvokeReply) -> Result<(), Error> {
        match self.find(ctx.endpt()) {
            Some(h) => h.invoke(ctx, reply),
            None => Err(ErrorCode::EndpointNotFound.into()),
        }
    }

    fn bump_dataver(&self, ctx: impl MatchContext) {
        for (_, h) in &self.slots {
            h.bump_dataver(&ctx);
        }
    }

    fn lifecycle(&self, ctx: impl HandlerContext, op: LifecycleOp) -> Result<(), Error> {
        for (_, h) in &self.slots {
            h.lifecycle(&ctx, op)?;
        }
        Ok(())
    }

    fn run(&self, ctx: impl HandlerContext) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        async move {
            // All slots produce the same opaque future type, so no trait objects.
            let mut futs = Vec::with_capacity(self.slots.len());
            for (_, h) in &self.slots {
                futs.push(Some(Box::pin(h.run(&ctx))));
            }
            if futs.is_empty() {
                return core::future::pending::<Result<(), Error>>().await;
            }
            core::future::poll_fn(move |cx| {
                let mut all_done = true;
                for slot in futs.iter_mut() {
                    let Some(f) = slot.as_mut() else { continue };
                    match f.as_mut().poll(cx) {
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Ready(Ok(())) => *slot = None,
                        Poll::Pending => all_done = false,
                    }
                }
                if all_done {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await
        }
    }
}

impl<H: Handler> NonBlockingHandler for HandlerBank<H> {}

// ---------------------------------------------------------------------------
// Bridged Device Basic Information (0x0039) — one handler for all endpoints
// ---------------------------------------------------------------------------

struct BasicInfoHandler {
    dataver: Dataver,
    entries: Vec<(EndptId, String)>,
}

impl BasicInfoHandler {
    fn name(&self, endpoint: Option<EndptId>) -> &str {
        self.entries
            .iter()
            .find(|(id, _)| Some(*id) == endpoint)
            .map(|(_, n)| n.as_str())
            .unwrap_or("Hearthwise")
    }
}

impl bdbih::ClusterHandler for BasicInfoHandler {
    const CLUSTER: Cluster<'static> = bdbih::FULL_CLUSTER
        .with_attrs(rs_matter::with!(
            required;
            bdbih::AttributeId::Reachable
                | bdbih::AttributeId::NodeLabel
                | bdbih::AttributeId::VendorName
                | bdbih::AttributeId::ProductName
                | bdbih::AttributeId::SerialNumber
                | bdbih::AttributeId::UniqueID
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }

    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn reachable(&self, _ctx: impl ReadContext) -> Result<bool, Error> {
        Ok(true)
    }

    fn vendor_name<P: rs_matter::tlv::TLVBuilderParent>(
        &self,
        _ctx: impl ReadContext,
        out: rs_matter::tlv::Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set("Hearthwise")?)
    }

    fn product_name<P: rs_matter::tlv::TLVBuilderParent>(
        &self,
        _ctx: impl ReadContext,
        out: rs_matter::tlv::Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set("Hearthwise Bridge")?)
    }

    fn node_label<P: rs_matter::tlv::TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: rs_matter::tlv::Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set(self.name(ctx.endpt()))?)
    }

    fn serial_number<P: rs_matter::tlv::TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: rs_matter::tlv::Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set(self.name(ctx.endpt()))?)
    }

    fn unique_id<P: rs_matter::tlv::TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: rs_matter::tlv::Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        // Stable per-endpoint identity. Endpoint numbers are persisted in
        // `matter/endpoints.json`, so this survives restarts and renumbering of
        // other entities. Controllers (notably Apple Home) key bridged
        // accessories by this value; omitting it makes them unresolvable.
        Ok(out.set(&format!("hearthwise-{}", ctx.endpt().unwrap_or(0)))?)
    }

    fn handle_keep_active(
        &self,
        _ctx: impl InvokeContext,
        _request: bdbih::KeepActiveRequest<'_>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Window Covering (0x0202) — Pattern A handler per cover endpoint
// ---------------------------------------------------------------------------

struct CoverHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    entity_id: String,
}

impl CoverHandler {
    fn closed(&self) -> bool {
        self.entities
            .get(&self.entity_id)
            .map(|e| cover_closed(&e))
            .unwrap_or(true)
    }
}

impl wc::ClusterHandler for CoverHandler {
    const CLUSTER: Cluster<'static> = wc::FULL_CLUSTER
        .with_revision(8)
        .with_features(
            wc::Feature::LIFT.bits()
                | wc::Feature::POSITION_AWARE_LIFT.bits()
                | wc::Feature::ABSOLUTE_POSITION.bits(),
        )
        .with_attrs(rs_matter::with!(
            required;
            wc::AttributeId::Type
                | wc::AttributeId::ConfigStatus
                | wc::AttributeId::OperationalStatus
                | wc::AttributeId::EndProductType
                | wc::AttributeId::CurrentPositionLiftPercentage
                | wc::AttributeId::CurrentPositionLiftPercent100ths
                | wc::AttributeId::CurrentPositionLift
                | wc::AttributeId::TargetPositionLiftPercent100ths
                | wc::AttributeId::Mode
        ))
        .with_cmds(rs_matter::with!(
            wc::CommandId::UpOrOpen
                | wc::CommandId::DownOrClose
                | wc::CommandId::StopMotion
                | wc::CommandId::GoToLiftPercentage
        ));

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }

    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn r#type(&self, _ctx: impl ReadContext) -> Result<wc::Type, Error> {
        Ok(wc::Type::RollerShade)
    }

    fn config_status(&self, _ctx: impl ReadContext) -> Result<wc::ConfigStatus, Error> {
        Ok(wc::ConfigStatus::OPERATIONAL | wc::ConfigStatus::LIFT_POSITION_AWARE)
    }

    fn operational_status(&self, _ctx: impl ReadContext) -> Result<wc::OperationalStatus, Error> {
        Ok(wc::OperationalStatus::empty())
    }

    fn end_product_type(&self, _ctx: impl ReadContext) -> Result<wc::EndProductType, Error> {
        Ok(wc::EndProductType::RollerShutter)
    }

    fn mode(&self, _ctx: impl ReadContext) -> Result<wc::Mode, Error> {
        Ok(wc::Mode::empty())
    }

    fn set_mode(&self, _ctx: impl WriteContext, _value: wc::Mode) -> Result<(), Error> {
        Ok(())
    }

    fn current_position_lift_percentage(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<rs_matter::im::Percent>, Error> {
        Ok(rs_matter::tlv::Nullable::some(if self.closed() { 100 } else { 0 }))
    }

    fn current_position_lift(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<u16>, Error> {
        Ok(rs_matter::tlv::Nullable::some(if self.closed() {
            u16::MAX
        } else {
            0
        }))
    }

    fn current_position_lift_percent_100_ths(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<rs_matter::im::Percent100ths>, Error> {
        Ok(rs_matter::tlv::Nullable::some(if self.closed() {
            10_000
        } else {
            0
        }))
    }

    fn target_position_lift_percent_100_ths(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<rs_matter::im::Percent100ths>, Error> {
        Ok(rs_matter::tlv::Nullable::some(if self.closed() { 10_000 } else { 0 }))
    }

    fn handle_up_or_open(&self, _ctx: impl InvokeContext) -> Result<(), Error> {
        self.entities
            .set(&self.entity_id, "open")
            .map_err(|_| ErrorCode::Failure)?;
        self.dataver.changed();
        Ok(())
    }

    fn handle_down_or_close(&self, _ctx: impl InvokeContext) -> Result<(), Error> {
        self.entities
            .set(&self.entity_id, "closed")
            .map_err(|_| ErrorCode::Failure)?;
        self.dataver.changed();
        Ok(())
    }

    fn handle_stop_motion(&self, _ctx: impl InvokeContext) -> Result<(), Error> {
        let _ = self.entities.set(&self.entity_id, "stop");
        Ok(())
    }

    fn handle_go_to_lift_value(
        &self,
        _ctx: impl InvokeContext,
        request: wc::GoToLiftValueRequest<'_>,
    ) -> Result<(), Error> {
        let pct = if request.lift_value().unwrap_or(0) >= 5000 { 100 } else { 0 };
        self.entities
            .set(&self.entity_id, if pct >= 50 { "closed" } else { "open" })
            .map_err(|_| ErrorCode::Failure)?;
        Ok(())
    }

    fn handle_go_to_tilt_value(
        &self,
        _ctx: impl InvokeContext,
        _request: wc::GoToTiltValueRequest<'_>,
    ) -> Result<(), Error> {
        Err(ErrorCode::InvalidCommand.into())
    }

    fn handle_go_to_tilt_percentage(
        &self,
        _ctx: impl InvokeContext,
        _request: wc::GoToTiltPercentageRequest<'_>,
    ) -> Result<(), Error> {
        Err(ErrorCode::InvalidCommand.into())
    }

    fn handle_go_to_lift_percentage(
        &self,
        _ctx: impl InvokeContext,
        request: wc::GoToLiftPercentageRequest<'_>,
    ) -> Result<(), Error> {
        let pct = request
            .lift_percent_100_ths_value()
            .map(|v| v / 100)
            .unwrap_or(100);
        let value = if pct >= 50 { "closed" } else { "open" };
        self.entities
            .set(&self.entity_id, value)
            .map_err(|_| ErrorCode::Failure)?;
        Ok(())
    }

    fn run(&self, ctx: impl HandlerContext) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        async move {
            let mut last = self.closed();
            loop {
                Timer::after(Duration::from_millis(500)).await;
                let now = self.closed();
                if now != last {
                    last = now;
                    self.dataver.changed();
                    ctx.notify_cluster_changed(
                        self.endpoint,
                        <Self as wc::ClusterHandler>::CLUSTER.id,
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Sensor handlers — one per sensor endpoint
// ---------------------------------------------------------------------------

fn entity_on(entities: &Entities, entity_id: &str) -> bool {
    entities
        .get(entity_id)
        .map(|e| matches!(e.state, EntityState::On))
        .unwrap_or(false)
}

fn entity_value(entities: &Entities, entity_id: &str) -> Option<f64> {
    entities
        .get(entity_id)
        .and_then(|e| e.attributes.get("value").and_then(Value::as_f64))
}

/// Any sensor state change bumps the dataver and tells subscribers (Alexa)
/// the cluster changed. Shared by the sensor handler run loops.
macro_rules! sensor_run {
    ($self:ident, $ctx:ident, $read:expr, $handler:path) => {
        async move {
            let mut last = $read;
            loop {
                Timer::after(Duration::from_millis(500)).await;
                let now = $read;
                if now != last {
                    last = now;
                    $self.dataver.changed();
                    $ctx.notify_cluster_changed(
                        $self.endpoint,
                        <Self as $handler>::CLUSTER.id,
                    );
                }
            }
        }
    };
}

/// OccupancySensing feature bit PIR (Passive Infrared).
const FEATURE_OCCUPANCY_PIR: u32 = 0x2;
/// SmokeCOAlarm feature bits.
const FEATURE_SMOKE_ALARM: u32 = 0x1;
const FEATURE_CO_ALARM: u32 = 0x2;

/// Contact Sensor (BooleanState 0x0045): StateValue true = closed (contact
/// made), false = open, per the Matter Device Library.
struct ContactHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    entity_id: String,
}

impl ContactHandler {
    fn open(&self) -> bool {
        entity_on(&self.entities, &self.entity_id)
    }

    /// Matter `StateValue`: true while the contact is closed.
    fn contact(&self) -> bool {
        !self.open()
    }
}

impl boolean_state::ClusterHandler for ContactHandler {
    const CLUSTER: Cluster<'static> = boolean_state::FULL_CLUSTER
        .with_revision(3)
        .with_attrs(rs_matter::with!(
            required;
            boolean_state::AttributeId::StateValue
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }
    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn state_value(&self, _ctx: impl ReadContext) -> Result<bool, Error> {
        Ok(self.contact())
    }

    fn run(
        &self,
        ctx: impl HandlerContext,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        sensor_run!(self, ctx, self.open(), boolean_state::ClusterHandler)
    }
}

/// Motion (OccupancySensing 0x0406, PIR): Occupancy bit = motion detected.
struct MotionHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    entity_id: String,
}

impl MotionHandler {
    fn occupied(&self) -> bool {
        entity_on(&self.entities, &self.entity_id)
    }
}

impl occupancy_sensing::ClusterHandler for MotionHandler {
    const CLUSTER: Cluster<'static> = occupancy_sensing::FULL_CLUSTER
        .with_revision(7)
        // At least one sensing-technology feature is mandatory.
        .with_features(FEATURE_OCCUPANCY_PIR)
        .with_attrs(rs_matter::with!(
            required;
            occupancy_sensing::AttributeId::Occupancy
                | occupancy_sensing::AttributeId::OccupancySensorType
                | occupancy_sensing::AttributeId::OccupancySensorTypeBitmap
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }
    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn occupancy(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<occupancy_sensing::OccupancyBitmap, Error> {
        Ok(if self.occupied() {
            occupancy_sensing::OccupancyBitmap::OCCUPIED
        } else {
            occupancy_sensing::OccupancyBitmap::empty()
        })
    }

    fn occupancy_sensor_type(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<occupancy_sensing::OccupancySensorTypeEnum, Error> {
        Ok(occupancy_sensing::OccupancySensorTypeEnum::PIR)
    }

    fn occupancy_sensor_type_bitmap(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<occupancy_sensing::OccupancySensorTypeBitmap, Error> {
        Ok(occupancy_sensing::OccupancySensorTypeBitmap::PIR)
    }

    fn run(
        &self,
        ctx: impl HandlerContext,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        sensor_run!(self, ctx, self.occupied(), occupancy_sensing::ClusterHandler)
    }
}

/// Temperature Sensor (TemperatureMeasurement 0x0402): MeasuredValue in
/// 0.01 °C.
struct TemperatureHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    entity_id: String,
}

impl TemperatureHandler {
    /// Entity value converted to 0.01 °C.
    fn measured(&self) -> Option<i16> {
        let e = self.entities.get(&self.entity_id)?;
        let v = e.attributes.get("value").and_then(Value::as_f64)?;
        let c = match e.unit.as_deref() {
            Some("°F") | Some("F") | Some("fahrenheit") => (v - 32.0) * 5.0 / 9.0,
            _ => v,
        };
        Some((c * 100.0).round().clamp(i16::MIN as f64, i16::MAX as f64) as i16)
    }
}

impl temperature_measurement::ClusterHandler for TemperatureHandler {
    const CLUSTER: Cluster<'static> = temperature_measurement::FULL_CLUSTER
        .with_revision(4)
        .with_attrs(rs_matter::with!(
            required;
            temperature_measurement::AttributeId::MeasuredValue
                | temperature_measurement::AttributeId::MinMeasuredValue
                | temperature_measurement::AttributeId::MaxMeasuredValue
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }
    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<i16>, Error> {
        Ok(match self.measured() {
            Some(v) => rs_matter::tlv::Nullable::some(v),
            None => rs_matter::tlv::Nullable::none(),
        })
    }
    fn min_measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<i16>, Error> {
        Ok(rs_matter::tlv::Nullable::some(-4000)) // -40 °C
    }
    fn max_measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<i16>, Error> {
        Ok(rs_matter::tlv::Nullable::some(12500)) // 125 °C
    }

    fn run(
        &self,
        ctx: impl HandlerContext,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        sensor_run!(self, ctx, self.measured(), temperature_measurement::ClusterHandler)
    }
}

/// Light Sensor (IlluminanceMeasurement 0x0400): MeasuredValue = 1 + 10000 *
/// log10(lux). The PST02A reports illuminance as a 0..=100 % scale, mapped
/// linearly onto the Matter log scale across four decades (1 lx .. 10000 lx).
struct IlluminanceHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    entity_id: String,
}

impl IlluminanceHandler {
    /// Entity value (0..=100 %) → Matter MeasuredValue.
    fn measured(&self) -> Option<u16> {
        let pct = entity_value(&self.entities, &self.entity_id)?;
        let pct = pct.clamp(0.0, 100.0);
        Some((1.0 + 400.0 * pct).round() as u16)
    }
}

impl illuminance_measurement::ClusterHandler for IlluminanceHandler {
    const CLUSTER: Cluster<'static> = illuminance_measurement::FULL_CLUSTER
        .with_revision(3)
        .with_attrs(rs_matter::with!(
            required;
            illuminance_measurement::AttributeId::MeasuredValue
                | illuminance_measurement::AttributeId::MinMeasuredValue
                | illuminance_measurement::AttributeId::MaxMeasuredValue
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }
    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<u16>, Error> {
        Ok(match self.measured() {
            Some(v) => rs_matter::tlv::Nullable::some(v),
            None => rs_matter::tlv::Nullable::none(),
        })
    }
    fn min_measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<u16>, Error> {
        Ok(rs_matter::tlv::Nullable::some(1))
    }
    fn max_measured_value(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<rs_matter::tlv::Nullable<u16>, Error> {
        Ok(rs_matter::tlv::Nullable::some(0xFFFE))
    }

    fn run(
        &self,
        ctx: impl HandlerContext,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        sensor_run!(self, ctx, self.measured(), illuminance_measurement::ClusterHandler)
    }
}

/// Smoke CO Alarm (SmokeCOAlarm 0x005C): smoke and CO states from the
/// device's two hearthwise entities.
struct SmokeCoHandler {
    endpoint: EndptId,
    dataver: Dataver,
    entities: Arc<Entities>,
    smoke_entity: Option<String>,
    co_entity: Option<String>,
}

impl SmokeCoHandler {
    fn detected(&self, entity: Option<&String>) -> bool {
        entity
            .and_then(|id| entity_value(&self.entities, id))
            .map(|v| v >= 1.0)
            .unwrap_or(false)
    }

    fn smoke(&self) -> bool {
        self.detected(self.smoke_entity.as_ref())
    }

    fn co(&self) -> bool {
        self.detected(self.co_entity.as_ref())
    }
}

impl smoke_co_alarm::ClusterHandler for SmokeCoHandler {
    const CLUSTER: Cluster<'static> = smoke_co_alarm::FULL_CLUSTER
        .with_revision(2)
        // At least one of SMOKE and CO is mandatory.
        .with_features(FEATURE_SMOKE_ALARM | FEATURE_CO_ALARM)
        .with_attrs(rs_matter::with!(
            required;
            smoke_co_alarm::AttributeId::ExpressedState
                | smoke_co_alarm::AttributeId::SmokeState
                | smoke_co_alarm::AttributeId::COState
                | smoke_co_alarm::AttributeId::BatteryAlert
                | smoke_co_alarm::AttributeId::TestInProgress
                | smoke_co_alarm::AttributeId::HardwareFaultAlert
                | smoke_co_alarm::AttributeId::EndOfServiceAlert
        ))
        .with_cmds(rs_matter::with!());

    fn dataver(&self) -> u32 {
        self.dataver.get()
    }
    fn dataver_changed(&self) {
        self.dataver.changed();
    }

    fn expressed_state(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<smoke_co_alarm::ExpressedStateEnum, Error> {
        Ok(if self.smoke() {
            smoke_co_alarm::ExpressedStateEnum::SmokeAlarm
        } else if self.co() {
            smoke_co_alarm::ExpressedStateEnum::COAlarm
        } else {
            smoke_co_alarm::ExpressedStateEnum::Normal
        })
    }

    fn smoke_state(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<smoke_co_alarm::AlarmStateEnum, Error> {
        Ok(if self.smoke() {
            smoke_co_alarm::AlarmStateEnum::Critical
        } else {
            smoke_co_alarm::AlarmStateEnum::Normal
        })
    }

    fn co_state(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<smoke_co_alarm::AlarmStateEnum, Error> {
        Ok(if self.co() {
            smoke_co_alarm::AlarmStateEnum::Critical
        } else {
            smoke_co_alarm::AlarmStateEnum::Normal
        })
    }

    fn battery_alert(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<smoke_co_alarm::AlarmStateEnum, Error> {
        Ok(smoke_co_alarm::AlarmStateEnum::Normal)
    }

    fn test_in_progress(&self, _ctx: impl ReadContext) -> Result<bool, Error> {
        Ok(false)
    }

    fn hardware_fault_alert(&self, _ctx: impl ReadContext) -> Result<bool, Error> {
        Ok(false)
    }

    fn end_of_service_alert(
        &self,
        _ctx: impl ReadContext,
    ) -> Result<smoke_co_alarm::EndOfServiceEnum, Error> {
        Ok(smoke_co_alarm::EndOfServiceEnum::Normal)
    }

    fn handle_self_test_request(&self, _ctx: impl InvokeContext) -> Result<(), Error> {
        Ok(())
    }

    fn run(
        &self,
        ctx: impl HandlerContext,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend {
        sensor_run!(self, ctx, (self.smoke(), self.co()), smoke_co_alarm::ClusterHandler)
    }
}

// ---------------------------------------------------------------------------
// Node construction
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct NoParts;
impl PartsMatcher for NoParts {
    fn matches(&self, _our_endpoint: EndptId, _endpoint: EndptId) -> bool {
        false
    }
}
static NO_PARTS: NoParts = NoParts;

static AGG_TYPES: [DeviceType; 1] = [DEV_TYPE_AGGREGATOR];
static LIGHT_TYPES: [DeviceType; 2] = [DEV_TYPE_DIMMABLE_LIGHT, DEV_TYPE_BRIDGED_NODE];
static SWITCH_TYPES: [DeviceType; 2] = [DEV_TYPE_ON_OFF_PLUG_IN_UNIT, DEV_TYPE_BRIDGED_NODE];
static COVER_TYPES: [DeviceType; 2] = [DEV_TYPE_WINDOW_COVERING, DEV_TYPE_BRIDGED_NODE];
static CONTACT_TYPES: [DeviceType; 2] = [DEV_TYPE_CONTACT_SENSOR, DEV_TYPE_BRIDGED_NODE];
static MOTION_TYPES: [DeviceType; 2] = [DEV_TYPE_OCCUPANCY_SENSOR, DEV_TYPE_BRIDGED_NODE];
static TEMPERATURE_TYPES: [DeviceType; 2] = [DEV_TYPE_TEMPERATURE_SENSOR, DEV_TYPE_BRIDGED_NODE];
static ILLUMINANCE_TYPES: [DeviceType; 2] = [DEV_TYPE_LIGHT_SENSOR, DEV_TYPE_BRIDGED_NODE];
static SMOKE_TYPES: [DeviceType; 2] = [DEV_TYPE_SMOKE_CO_ALARM, DEV_TYPE_BRIDGED_NODE];

fn device_types(kind: Kind) -> &'static [DeviceType] {
    match kind {
        Kind::Light => &LIGHT_TYPES,
        Kind::Switch => &SWITCH_TYPES,
        Kind::Cover => &COVER_TYPES,
        Kind::Contact => &CONTACT_TYPES,
        Kind::Motion => &MOTION_TYPES,
        Kind::Temperature => &TEMPERATURE_TYPES,
        Kind::Illuminance => &ILLUMINANCE_TYPES,
        Kind::SmokeCo => &SMOKE_TYPES,
    }
}

fn endpoint_clusters(kind: Kind) -> Vec<Cluster<'static>> {
    // Advertise each handler's *actual* cluster shape, so Descriptor::AttributeList
    // matches what reads can answer.
    let mut v = vec![
        DescHandler::CLUSTER,
        <BasicInfoHandler as bdbih::ClusterHandler>::CLUSTER,
    ];
    match kind {
        Kind::Light => {
            v.push(<DeviceHooks as OnOffHooks>::CLUSTER);
            v.push(<DeviceHooks as LevelControlHooks>::CLUSTER);
        }
        Kind::Switch => v.push(<DeviceHooks as OnOffHooks>::CLUSTER),
        Kind::Cover => v.push(<CoverHandler as wc::ClusterHandler>::CLUSTER),
        Kind::Contact => v.push(<ContactHandler as boolean_state::ClusterHandler>::CLUSTER),
        Kind::Motion => v.push(<MotionHandler as occupancy_sensing::ClusterHandler>::CLUSTER),
        Kind::Temperature => {
            v.push(<TemperatureHandler as temperature_measurement::ClusterHandler>::CLUSTER)
        }
        Kind::Illuminance => {
            v.push(<IlluminanceHandler as illuminance_measurement::ClusterHandler>::CLUSTER)
        }
        Kind::SmokeCo => v.push(<SmokeCoHandler as smoke_co_alarm::ClusterHandler>::CLUSTER),
    }
    v
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// No-op attribute-change notifier for out-of-band commissioning-window changes.
struct NoopNotify;

impl AttrChangeNotifier for NoopNotify {
    fn notify_attr_changed(&self, _endpoint_id: EndptId, _cluster_id: ClusterId, _attr_id: AttrId) {}
    fn notify_cluster_changed(&self, _endpoint_id: EndptId, _cluster_id: ClusterId) {}
    fn notify_endpoint_changed(&self, _endpoint_id: EndptId) {}
    fn notify_all_changed(&self) {}
}

static NOOP_NOTIFY: NoopNotify = NoopNotify;

/// Watch `<data_dir>/matter/open-window` and, when it appears, open a basic
/// commissioning window using the original setup passcode. Runs on the Matter
/// thread alongside the stack so it can borrow it without Send gymnastics.
async fn watch_window_requests(
    stack: &'static EthMatterStack<'static>,
    dir: std::path::PathBuf,
) -> Result<(), Error> {
    loop {
        Timer::after(Duration::from_secs(1)).await;
        let req = dir.join("matter").join("open-window");
        if req.exists() {
            let _ = std::fs::remove_file(&req);
            tracing::info!("matter: commissioning window requested; opening (basic, original passcode)");
            match stack.open_basic_comm_window(test_only_crypto(), &NOOP_NOTIFY) {
                Ok(()) => tracing::info!("matter: commissioning window is open"),
                Err(e) => tracing::warn!("matter: opening commissioning window failed: {e}"),
            }
        }
    }
}

fn run_bridge(
    config: &MatterConfig,
    data_dir: std::path::PathBuf,
    entities: Arc<Entities>,
    specs: Vec<Spec>,
) -> Result<(), String> {
    let kv_dir = data_dir.join("matter");
    std::fs::create_dir_all(&kv_dir).map_err(|e| format!("creating {}: {e}", kv_dir.display()))?;

    let crypto = test_only_crypto();
    let mut rand = crypto.rand().map_err(|e: Error| e.to_string())?;

    let stack = DEVICE_STACK
        .uninit()
        .init_with(EthMatterStack::init_with_port(
            &TEST_DEV_DET,
            TEST_DEV_COMM,
            &TEST_DEV_ATT,
            config.port,
        ));

    let mut endpoints_vec: Vec<Endpoint<'static>> = vec![ROOT_ENDPOINT.clone()];
    let mut info_entries: Vec<(EndptId, String)> = Vec::new();

    let mut lights: Vec<(EndptId, on_off::HandlerAdaptor<&'static on_off::OnOffHandler<'static, DeviceHooks, DeviceHooks>>)> = Vec::new();
    let mut levels: Vec<(EndptId, lc::HandlerAdaptor<&'static LevelControlHandler<'static, DeviceHooks, DeviceHooks>>)> = Vec::new();
    let mut switches: Vec<(EndptId, on_off::HandlerAdaptor<&'static on_off::OnOffHandler<'static, DeviceHooks, NoLevelControl>>)> = Vec::new();
    let mut covers: Vec<(EndptId, wc::HandlerAdaptor<CoverHandler>)> = Vec::new();
    let mut contacts: Vec<(EndptId, boolean_state::HandlerAdaptor<ContactHandler>)> = Vec::new();
    let mut motions: Vec<(EndptId, occupancy_sensing::HandlerAdaptor<MotionHandler>)> =
        Vec::new();
    let mut temperatures: Vec<(
        EndptId,
        temperature_measurement::HandlerAdaptor<TemperatureHandler>,
    )> = Vec::new();
    let mut illuminances: Vec<(
        EndptId,
        illuminance_measurement::HandlerAdaptor<IlluminanceHandler>,
    )> = Vec::new();
    let mut smokecos: Vec<(EndptId, smoke_co_alarm::HandlerAdaptor<SmokeCoHandler>)> = Vec::new();

    // Aggregator endpoint.
    {
        let clusters: &'static [Cluster<'static>] =
            Box::leak(vec![DescHandler::CLUSTER].into_boxed_slice());
        endpoints_vec.push(Endpoint::new(1, &AGG_TYPES, clusters));
    }

    let (mut l_lo, mut l_hi) = (u16::MAX, 0u16);
    let (mut s_lo, mut s_hi) = (u16::MAX, 0u16);
    let (mut c_lo, mut c_hi) = (u16::MAX, 0u16);
    let (mut ct_lo, mut ct_hi) = (u16::MAX, 0u16);
    let (mut mo_lo, mut mo_hi) = (u16::MAX, 0u16);
    let (mut te_lo, mut te_hi) = (u16::MAX, 0u16);
    let (mut il_lo, mut il_hi) = (u16::MAX, 0u16);
    let (mut sm_lo, mut sm_hi) = (u16::MAX, 0u16);
    for s in &specs {
        let (lo, hi) = match s.kind {
            Kind::Light => (&mut l_lo, &mut l_hi),
            Kind::Switch => (&mut s_lo, &mut s_hi),
            Kind::Cover => (&mut c_lo, &mut c_hi),
            Kind::Contact => (&mut ct_lo, &mut ct_hi),
            Kind::Motion => (&mut mo_lo, &mut mo_hi),
            Kind::Temperature => (&mut te_lo, &mut te_hi),
            Kind::Illuminance => (&mut il_lo, &mut il_hi),
            Kind::SmokeCo => (&mut sm_lo, &mut sm_hi),
        };
        *lo = (*lo).min(s.endpoint);
        *hi = (*hi).max(s.endpoint + 1);
    }
    let clean = |v: u16| if v == u16::MAX { 0 } else { v };
    LIGHT_LO.store(clean(l_lo), Ordering::SeqCst);
    LIGHT_HI.store(l_hi, Ordering::SeqCst);
    SWITCH_LO.store(clean(s_lo), Ordering::SeqCst);
    SWITCH_HI.store(s_hi, Ordering::SeqCst);
    COVER_LO.store(clean(c_lo), Ordering::SeqCst);
    COVER_HI.store(c_hi, Ordering::SeqCst);
    CONTACT_LO.store(clean(ct_lo), Ordering::SeqCst);
    CONTACT_HI.store(ct_hi, Ordering::SeqCst);
    MOTION_LO.store(clean(mo_lo), Ordering::SeqCst);
    MOTION_HI.store(mo_hi, Ordering::SeqCst);
    TEMPERATURE_LO.store(clean(te_lo), Ordering::SeqCst);
    TEMPERATURE_HI.store(te_hi, Ordering::SeqCst);
    ILLUMINANCE_LO.store(clean(il_lo), Ordering::SeqCst);
    ILLUMINANCE_HI.store(il_hi, Ordering::SeqCst);
    SMOKE_LO.store(clean(sm_lo), Ordering::SeqCst);
    SMOKE_HI.store(sm_hi, Ordering::SeqCst);

    for spec in &specs {
        let ep = spec.endpoint;
        let clusters = endpoint_clusters(spec.kind);
        let clusters: &'static [Cluster<'static>] = Box::leak(clusters.into_boxed_slice());
        endpoints_vec.push(Endpoint::new(ep, device_types(spec.kind), clusters));
        info_entries.push((ep, spec.name.clone()));

        match spec.kind {
            Kind::Light => {
                let on_off: &'static on_off::OnOffHandler<'static, DeviceHooks, DeviceHooks> =
                    Box::leak(Box::new(on_off::OnOffHandler::new(
                        Dataver::new_rand(&mut rand),
                        ep,
                        KV_BASE + ep * 4,
                        DeviceHooks::new(entities.clone(), &spec.entity_id),
                    )));
                let level: &'static LevelControlHandler<'static, DeviceHooks, DeviceHooks> =
                    Box::leak(Box::new(LevelControlHandler::new(
                        Dataver::new_rand(&mut rand),
                        ep,
                        KV_BASE + ep * 4 + 3,
                        DeviceHooks::new(entities.clone(), &spec.entity_id),
                    )));
                on_off.init(Some(level));
                level.init(Some(on_off));
                lights.push((ep, on_off::HandlerAdaptor(on_off)));
                levels.push((ep, lc::HandlerAdaptor(level)));
            }
            Kind::Switch => {
                let on_off: &'static on_off::OnOffHandler<'static, DeviceHooks, NoLevelControl> =
                    Box::leak(Box::new(on_off::OnOffHandler::new_standalone(
                        Dataver::new_rand(&mut rand),
                        ep,
                        KV_BASE + ep * 4 + 2,
                        DeviceHooks::new(entities.clone(), &spec.entity_id),
                    )));
                switches.push((ep, on_off::HandlerAdaptor(on_off)));
            }
            Kind::Cover => {
                covers.push((
                    ep,
                    wc::HandlerAdaptor(CoverHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        entity_id: spec.entity_id.clone(),
                    }),
                ));
            }
            Kind::Contact => {
                contacts.push((
                    ep,
                    boolean_state::HandlerAdaptor(ContactHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        entity_id: spec.entity_id.clone(),
                    }),
                ));
            }
            Kind::Motion => {
                motions.push((
                    ep,
                    occupancy_sensing::HandlerAdaptor(MotionHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        entity_id: spec.entity_id.clone(),
                    }),
                ));
            }
            Kind::Temperature => {
                temperatures.push((
                    ep,
                    temperature_measurement::HandlerAdaptor(TemperatureHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        entity_id: spec.entity_id.clone(),
                    }),
                ));
            }
            Kind::Illuminance => {
                illuminances.push((
                    ep,
                    illuminance_measurement::HandlerAdaptor(IlluminanceHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        entity_id: spec.entity_id.clone(),
                    }),
                ));
            }
            Kind::SmokeCo => {
                let (smoke_entity, co_entity) = spec
                    .smoke_co
                    .clone()
                    .unwrap_or_else(|| (Some(spec.entity_id.clone()), None));
                smokecos.push((
                    ep,
                    smoke_co_alarm::HandlerAdaptor(SmokeCoHandler {
                        endpoint: ep,
                        dataver: Dataver::new_rand(&mut rand),
                        entities: entities.clone(),
                        smoke_entity,
                        co_entity,
                    }),
                ));
            }
        }
    }

    let endpoints: &'static [Endpoint<'static>] = Box::leak(endpoints_vec.into_boxed_slice());
    let node = Node::new(endpoints);

    let light_bank = HandlerBank::new(lights);
    let level_bank = HandlerBank::new(levels);
    let switch_bank = HandlerBank::new(switches);
    let cover_bank = HandlerBank::new(covers);
    let contact_bank = HandlerBank::new(contacts);
    let motion_bank = HandlerBank::new(motions);
    let temperature_bank = HandlerBank::new(temperatures);
    let illuminance_bank = HandlerBank::new(illuminances);
    let smokeco_bank = HandlerBank::new(smokecos);
    let basic_info = bdbih::HandlerAdaptor(BasicInfoHandler {
        dataver: Dataver::new_rand(&mut rand),
        entries: info_entries,
    });

    let agg_desc = DescHandler::new_aggregator(Dataver::new_rand(&mut rand));
    let bridged_desc = DescHandler::new_matching(Dataver::new_rand(&mut rand), &NO_PARTS);

    let handler = (
        node,
        endpoints::EthSysHandlerBuilder::new()
            .netif_diag(&SysNetifs)
            .build(stack.matter(), rand)
            .chain(|e, c| e == 1 && c == 29, Async(agg_desc.adapt()))
            .chain(
                |e, c| is_bridged(e) && c == 29,
                Async(bridged_desc.adapt()),
            )
            .chain(|e, c| is_bridged(e) && c == 57, Async(basic_info))
            .chain(|e, c| is_light(e) && c == 6, Async(light_bank))
            .chain(|e, c| is_light(e) && c == 8, Async(level_bank))
            .chain(|e, c| is_switch(e) && c == 6, Async(switch_bank))
            .chain(|e, c| is_cover(e) && c == 258, Async(cover_bank))
            .chain(|e, c| is_contact(e) && c == 69, Async(contact_bank))
            .chain(|e, c| is_motion(e) && c == 1030, Async(motion_bank))
            .chain(|e, c| is_temperature(e) && c == 1026, Async(temperature_bank))
            .chain(|e, c| is_illuminance(e) && c == 1024, Async(illuminance_bank))
            .chain(|e, c| is_smokeco(e) && c == 92, Async(smokeco_bank)),
    );

    let mut kv_store = DirKvBlobStore::new(kv_dir.clone());
    futures_lite::future::block_on(stack.startup(&crypto, &mut kv_store))
        .map_err(|e| format!("stack startup: {e}"))?;
    let kv = stack.kv(kv_store);

    let net_stack = StdNetStack::<NoTcp>::new();
    let driver = PreexistingEthernet::new(net_stack, SysNetifs, &(), BuiltinMdns::new());

    tracing::info!(
        port = config.port,
        kv_dir = %kv_dir.display(),
        devices = specs.len(),
        "matter: running multi-endpoint bridge (BuiltinMdns, test_only_crypto)"
    );

    let stack_ref: &'static EthMatterStack<'static> = &*stack;
    let watch = watch_window_requests(stack_ref, data_dir.clone());
    futures_lite::future::block_on(futures_lite::future::or(
        stack_ref.run_eth(driver, &crypto, handler, kv, NoUserTask),
        watch,
    ))
    .map_err(|e| format!("run_eth: {e}"))?;
    Ok(())
}

struct NoUserTask;
impl rs_matter::stack::UserTask for NoUserTask {
    fn run<S, N>(
        &mut self,
        _net_stack: S,
        _netif: N,
    ) -> impl Future<Output = Result<(), Error>> + MaybeSend
    where
        S: rs_matter::stack::net::NetStack,
        N: rs_matter::dm::clusters::gen_diag::NetifDiag + rs_matter::dm::networks::NetChangeNotif,
    {
        core::future::pending()
    }
}

/// Handle to the running bridge thread.
pub struct MatterBridge {
    pub devices: usize,
    pub port: u16,
    #[allow(dead_code)]
    joiner: Option<std::thread::JoinHandle<()>>,
}

/// Wait until at least one exposed entity exists and the set has been stable
/// for a few seconds (MQTT discovery arrives after startup).
fn wait_for_specs(entities: &Entities, expose: &[String], max_devices: u16) -> Vec<Spec> {
    let started = std::time::Instant::now();
    let mut last_ids: Vec<String> = Vec::new();
    let mut stable_since: Option<std::time::Instant> = None;
    loop {
        let mut ids: Vec<String> = entities
            .list()
            .into_iter()
            .filter(|e| expose.iter().any(|p| glob_match(p, &e.id)))
            .filter(|e| kind_of(e).is_some())
            .map(|e| e.id)
            .collect();
        ids.sort();

        if !ids.is_empty() && ids == last_ids {
            let since = *stable_since.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() > std::time::Duration::from_secs(3) {
                return build_specs(entities, &ids, max_devices);
            }
        } else {
            last_ids = ids;
            stable_since = None;
        }

        if started.elapsed() > WAIT_FOR_ENTITY {
            return if last_ids.is_empty() {
                Vec::new()
            } else {
                build_specs(entities, &last_ids, max_devices)
            };
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}

/// The Z-Wave node a CC 113 notification entity belongs to: the topic prefix
/// before the channel id (`hearthwise/<loc>/<node>/113/...`).
fn notification_node_key(entity: &Entity) -> Option<String> {
    let topic = entity.topic_path.as_deref()?;
    let parts: Vec<&str> = topic.split('/').collect();
    let idx = parts.iter().position(|p| *p == "113")?;
    Some(parts[..idx].join("/"))
}

/// Alexa device name: the entity's display name, with a type suffix for the
/// multi-function sensors so the endpoints of one physical device stay
/// distinguishable in the Alexa app.
fn sensor_display_name(entity: &Entity, kind: Kind) -> String {
    match kind {
        Kind::Motion => format!("{} Motion", entity.display_name),
        Kind::Temperature => format!("{} Temperature", entity.display_name),
        Kind::Illuminance => format!("{} Illuminance", entity.display_name),
        _ => entity.display_name.clone(),
    }
}

fn build_specs(entities: &Entities, ids: &[String], max_devices: u16) -> Vec<Spec> {
    let mut out: Vec<Spec> = Vec::new();
    let mut paired_devices: std::collections::HashSet<String> = std::collections::HashSet::new();
    for id in ids {
        let Some(e) = entities.get(id) else { continue };
        let Some(kind) = kind_of(&e) else { continue };

        // The smoke and CO entities of one physical device share a single
        // Smoke CO Alarm endpoint: emit it once per device (on the smoke
        // entity when present) and pair the CO entity with it.
        let mut smoke_co = None;
        let mut primary = id.clone();
        if kind == Kind::SmokeCo {
            let key = notification_node_key(&e)
                .or_else(|| e.device_id.clone())
                .unwrap_or_else(|| id.clone());
            if !paired_devices.insert(key.clone()) {
                continue; // already paired with the endpoint emitted for this device
            }
            let mut smoke_id: Option<String> = None;
            let mut co_id: Option<String> = None;
            for other in ids {
                let Some(oe) = entities.get(other) else { continue };
                if kind_of(&oe) != Some(Kind::SmokeCo) {
                    continue;
                }
                let okey = notification_node_key(&oe)
                    .or_else(|| oe.device_id.clone())
                    .unwrap_or_else(|| oe.id.clone());
                if okey != key {
                    continue;
                }
                match device_class_of(&oe).as_str() {
                    "smoke" => smoke_id = Some(other.clone()),
                    "carbon_monoxide" => co_id = Some(other.clone()),
                    _ => {}
                }
            }
            primary = smoke_id.clone().or(co_id.clone()).unwrap_or_else(|| id.clone());
            smoke_co = Some((smoke_id, co_id));
        }

        if out.len() >= max_devices as usize {
            tracing::warn!(
                cap = max_devices,
                dropped = ids.len() - out.len(),
                "matter: device cap reached"
            );
            break;
        }
        let name = if kind == Kind::SmokeCo {
            entities
                .get(&primary)
                .map(|p| p.display_name.clone())
                .unwrap_or_else(|| e.display_name.clone())
        } else {
            sensor_display_name(&e, kind)
        };
        out.push(Spec {
            endpoint: 2 + out.len() as u16,
            entity_id: primary,
            smoke_co,
            name,
            kind,
        });
    }
    out
}

const WAIT_FOR_ENTITY: std::time::Duration = std::time::Duration::from_secs(120);

/// Stable endpoint numbers per entity id.
///
/// Matter controllers (Alexa in particular) identify bridged child devices by
/// their endpoint number and cache each child's device type when first seen.
/// Numbering endpoints by sorted position meant that adding new entities (the
/// sensor endpoints) — or a dead z-wave node dropping out — renumbered every
/// later endpoint, so a controller kept the old type for whichever entity now
/// occupied the old number (Kid's Room Door showing as a light: endpoint 8 used
/// to be the Guest Room light). Persisting `entity_id -> endpoint` in
/// `<data_dir>/matter/endpoints.json` and never reusing a number for a
/// different entity keeps existing children stable across restarts and
/// registry changes.
fn assign_stable_endpoints(data_dir: &std::path::Path, specs: &mut [Spec]) {
    let path = data_dir.join("matter").join("endpoints.json");
    let mut map: std::collections::BTreeMap<String, u16> = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();
    let mut next = map
        .values()
        .copied()
        .max()
        .map(|m| m.saturating_add(1))
        .unwrap_or(2)
        .max(2);
    let mut changed = false;
    for s in specs.iter_mut() {
        match map.get(&s.entity_id) {
            Some(&ep) => s.endpoint = ep,
            None => {
                s.endpoint = next;
                map.insert(s.entity_id.clone(), next);
                next = next.saturating_add(1);
                changed = true;
            }
        }
    }
    // rs-matter binary-searches `Node::endpoints` by id while expanding
    // wildcard paths (and only debug-asserts the order). Out-of-order
    // endpoints silently truncate every read after the first attribute.
    specs.sort_by_key(|s| s.endpoint);
    if !changed {
        return;
    }
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    match serde_json::to_string_pretty(&map) {
        Ok(json) => {
            if let Err(e) = std::fs::write(&path, json) {
                tracing::warn!(path = %path.display(), error = %e, "matter: could not persist endpoint map");
            }
        }
        Err(e) => tracing::warn!(error = %e, "matter: could not serialize endpoint map"),
    }
}

pub fn start_matter_bridge(config: &Config, entities: Arc<Entities>) -> Result<MatterBridge, String> {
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
            let mut specs = wait_for_specs(&entities, &expose, max_devices);
            if specs.is_empty() {
                tracing::warn!(
                    ?expose,
                    "matter: no exposed entities appeared; bridge not started"
                );
                return;
            }
            assign_stable_endpoints(&data_dir, &mut specs);
            for s in &specs {
                tracing::info!(endpoint = s.endpoint, entity = %s.entity_id, kind = ?s.kind, "matter: bridged");
            }
            match run_bridge(&cfg, data_dir, entities, specs) {
                Ok(()) => tracing::info!("matter: bridge exited cleanly"),
                Err(e) => tracing::error!("matter: bridge failed: {e}"),
            }
        })
        .map_err(|e| format!("spawning matter bridge thread: {e}"))?;

    Ok(MatterBridge {
        devices: 0,
        port,
        joiner: Some(joiner),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ent(id: &str, state: EntityState, brightness: Option<f64>) -> Entity {
        Entity {
            id: id.to_string(),
            display_name: id.to_string(),
            platform: crate::entities::EntityPlatform::Mqtt,
            state,
            attributes: match brightness {
                Some(b) => serde_json::json!({ "brightness": b }),
                None => serde_json::json!({}),
            },
            device_id: None,
            room: None,
            unit: None,
            updated_at: String::new(),
            topic_path: None,
        }
    }

    #[test]
    fn kinds_map_by_domain() {
        assert_eq!(kind_of(&ent("light.hall", EntityState::On, None)), Some(Kind::Light));
        assert_eq!(kind_of(&ent("switch.porch", EntityState::Off, None)), Some(Kind::Switch));
        assert_eq!(kind_of(&ent("cover.garage", EntityState::On, None)), Some(Kind::Cover));
        assert_eq!(kind_of(&ent("sensor.power", EntityState::On, None)), None);
        // Virtual ramp triggers are exposed as switches: pressing one starts a ramp.
        assert_eq!(
            kind_of(&ent("switch.virtual_kids_room_sunrise", EntityState::Off, None)),
            Some(Kind::Switch)
        );
    }

    #[test]
    fn level_and_percent_round_trip() {
        assert_eq!(pct_to_level(100), 254);
        assert_eq!(pct_to_level(0), 1);
        assert_eq!(level_to_pct(254), 100);
        assert_eq!(level_to_pct(1), 1);
        assert_eq!(level_to_pct(pct_to_level(55)), 55);
    }

    #[test]
    fn zero_percent_is_off_not_a_dim_level() {
        assert_eq!(reported_level(0), None);
        assert_eq!(reported_level(1), Some(3));
        assert_eq!(reported_level(100), Some(254));
    }

    #[test]
    fn brightness_reads_the_attribute_and_defaults_to_full() {
        assert_eq!(brightness_pct(&ent("light.a", EntityState::On, Some(42.0))), 42);
        assert_eq!(brightness_pct(&ent("light.a", EntityState::On, None)), 100);
        assert_eq!(brightness_pct(&ent("light.a", EntityState::On, Some(250.0))), 100);
    }

    #[test]
    fn bridged_endpoints_advertise_the_application_type_first() {
        for (kind, app, name) in [
            (Kind::Light, DEV_TYPE_DIMMABLE_LIGHT, "dimmable light"),
            (Kind::Switch, DEV_TYPE_ON_OFF_PLUG_IN_UNIT, "plug-in unit"),
            (Kind::Cover, DEV_TYPE_WINDOW_COVERING, "window covering"),
        ] {
            let types = device_types(kind);
            assert_eq!(types.len(), 2, "{name}");
            assert_eq!(types[0].dtype, app.dtype, "{name}: application type first");
            assert_eq!(types[1].dtype, DEV_TYPE_BRIDGED_NODE.dtype, "{name}: bridged node");
        }
    }

    #[test]
    fn every_bridged_endpoint_carries_descriptor_and_basic_info() {
        for kind in [Kind::Light, Kind::Switch, Kind::Cover] {
            let ids: Vec<_> = endpoint_clusters(kind).iter().map(|c| c.id).collect();
            assert!(ids.contains(&29), "Descriptor missing for {kind:?}");
            assert!(ids.contains(&57), "BridgedDeviceBasicInformation missing for {kind:?}");
        }
        assert_eq!(
            endpoint_clusters(Kind::Light).iter().filter(|c| c.id == 6 || c.id == 8).count(),
            2
        );
        assert!(endpoint_clusters(Kind::Cover).iter().any(|c| c.id == 258));
        assert!(!endpoint_clusters(Kind::Switch).iter().any(|c| c.id == 258));
    }

    #[test]
    fn covers_advertise_the_position_attributes_a_controller_reads() {
        let wc = endpoint_clusters(Kind::Cover)
            .into_iter()
            .find(|c| c.id == 258)
            .expect("window covering cluster");
        for id in [
            wc::AttributeId::CurrentPositionLiftPercentage,
            wc::AttributeId::CurrentPositionLiftPercent100ths,
            wc::AttributeId::CurrentPositionLift,
            wc::AttributeId::TargetPositionLiftPercent100ths,
        ] {
            assert!(wc.attribute(id as u32).is_some(), "missing attribute {id:?}");
        }
    }

    #[test]
    fn covers_are_closed_unless_on() {
        assert!(cover_closed(&ent("cover.a", EntityState::Off, None)));
        assert!(!cover_closed(&ent("cover.a", EntityState::On, None)));
        assert!(cover_closed(&ent("cover.a", EntityState::Unknown, None)));
    }

    fn sensor_ent(
        id: &str,
        name: &str,
        dc: &str,
        unit: Option<&str>,
        topic: &str,
        device_id: &str,
    ) -> Entity {
        Entity {
            id: id.to_string(),
            display_name: name.to_string(),
            platform: crate::entities::EntityPlatform::Mqtt,
            state: EntityState::Unknown,
            attributes: serde_json::json!({ "device_class": dc, "value": 0.0 }),
            device_id: Some(device_id.to_string()),
            room: None,
            unit: unit.map(str::to_string),
            updated_at: String::new(),
            topic_path: Some(topic.to_string()),
        }
    }

    #[test]
    fn sensor_entities_map_to_sensor_kinds_and_others_are_skipped() {
        let contact = sensor_ent(
            "binary_sensor.living_room_front_door_113_access_control_opening_state",
            "Front Door",
            "door",
            None,
            "hearthwise/living_room/front_door/113/0/Access_Control/Opening_state",
            "front_door",
        );
        assert_eq!(kind_of(&contact), Some(Kind::Contact));

        let motion = sensor_ent(
            "binary_sensor.kids_room_door_113_home_security_motion_sensor_status",
            "Kids Room Door",
            "motion",
            None,
            "hearthwise/Kids_Room_Door/113/0/Home_Security/Motion_sensor_status",
            "Kids_Room_Door",
        );
        assert_eq!(kind_of(&motion), Some(Kind::Motion));

        let temp = sensor_ent(
            "sensor.kids_room_door_49_air_temperature",
            "Kids Room Door",
            "temperature",
            Some("°F"),
            "hearthwise/Kids_Room_Door/49/0/Air_temperature",
            "Kids_Room_Door",
        );
        assert_eq!(kind_of(&temp), Some(Kind::Temperature));

        let lux = sensor_ent(
            "sensor.kids_room_door_49_illuminance",
            "Kids Room Door",
            "illuminance",
            None,
            "hearthwise/Kids_Room_Door/49/0/Illuminance",
            "Kids_Room_Door",
        );
        assert_eq!(kind_of(&lux), Some(Kind::Illuminance));

        let smoke = sensor_ent(
            "sensor.hall_smoke_alarm_113_smoke_alarm_sensor_status",
            "Smoke Alarm",
            "smoke",
            None,
            "hearthwise/hall/smoke_alarm/113/0/Smoke_Alarm/Sensor_status",
            "smoke_alarm",
        );
        let co = sensor_ent(
            "sensor.hall_smoke_alarm_113_co_alarm_sensor_status",
            "Smoke Alarm",
            "carbon_monoxide",
            None,
            "hearthwise/hall/smoke_alarm/113/0/CO_Alarm/Sensor_status",
            "smoke_alarm",
        );
        assert_eq!(kind_of(&smoke), Some(Kind::SmokeCo));
        assert_eq!(kind_of(&co), Some(Kind::SmokeCo));

        // Battery / power readings are not sensor endpoints.
        let battery = sensor_ent(
            "sensor.garage_garage_inside_door_128_level",
            "Battery",
            "battery",
            None,
            "hearthwise/garage/garage_inside_door/128/0/level",
            "garage_inside_door",
        );
        assert_eq!(kind_of(&battery), None);

        // Discovery-based binary sensors (ratgdo obstruction) are not z-wave.
        let mut obstruction = contact.clone();
        obstruction.id = "binary_sensor.leftgarage".to_string();
        obstruction.attributes["discovery"] = serde_json::json!(true);
        assert_eq!(kind_of(&obstruction), None);
    }

    #[test]
    fn sensor_endpoints_advertise_the_right_device_type_and_cluster() {
        for (kind, dtype, cluster_id) in [
            (Kind::Contact, DEV_TYPE_CONTACT_SENSOR, 69u32),
            (Kind::Motion, DEV_TYPE_OCCUPANCY_SENSOR, 1030),
            (Kind::Temperature, DEV_TYPE_TEMPERATURE_SENSOR, 1026),
            (Kind::Illuminance, DEV_TYPE_LIGHT_SENSOR, 1024),
            (Kind::SmokeCo, DEV_TYPE_SMOKE_CO_ALARM, 92),
        ] {
            let types = device_types(kind);
            assert_eq!(types.len(), 2, "{kind:?}");
            assert_eq!(types[0].dtype, dtype.dtype, "{kind:?}: application type first");
            assert_eq!(types[1].dtype, DEV_TYPE_BRIDGED_NODE.dtype, "{kind:?}: bridged node");
            let ids: Vec<_> = endpoint_clusters(kind).iter().map(|c| c.id).collect();
            assert!(ids.contains(&29), "{kind:?}: Descriptor");
            assert!(ids.contains(&57), "{kind:?}: BridgedDeviceBasicInformation");
            assert!(ids.contains(&cluster_id), "{kind:?}: cluster {cluster_id}");
        }
    }

    #[test]
    fn contact_state_value_is_true_when_closed() {
        let id = "binary_sensor.kids_room_door_113_access_control_opening_state";
        let entities = Arc::new(crate::entities::Entities::new());
        let handler = |state| {
            entities.upsert(ent(id, state, None));
            ContactHandler {
                endpoint: 2,
                dataver: Dataver::new(0),
                entities: entities.clone(),
                entity_id: id.to_string(),
            }
        };
        assert!(!handler(EntityState::On).contact(), "open door");
        assert!(handler(EntityState::Off).contact(), "closed door");
    }

    #[test]
    fn sensor_clusters_declare_their_mandatory_features() {
        let features = |kind, id| {
            endpoint_clusters(kind)
                .iter()
                .find(|c| c.id == id)
                .map(|c| c.feature_map)
        };
        assert_eq!(features(Kind::Motion, 1030), Some(0x2));
        assert_eq!(features(Kind::SmokeCo, 92), Some(0x3));
    }

    #[test]
    fn smoke_and_co_of_one_device_pair_into_one_endpoint() {
        let entities = crate::entities::Entities::new();
        let smoke_id = "sensor.hall_smoke_alarm_113_smoke_alarm_sensor_status";
        let co_id = "sensor.hall_smoke_alarm_113_co_alarm_sensor_status";
        entities.upsert(sensor_ent(
            smoke_id,
            "Smoke Alarm",
            "smoke",
            None,
            "hearthwise/hall/smoke_alarm/113/0/Smoke_Alarm/Sensor_status",
            "smoke_alarm",
        ));
        entities.upsert(sensor_ent(
            co_id,
            "Smoke Alarm",
            "carbon_monoxide",
            None,
            "hearthwise/hall/smoke_alarm/113/0/CO_Alarm/Sensor_status",
            "smoke_alarm",
        ));
        let ids = vec![co_id.to_string(), smoke_id.to_string()];
        let specs = build_specs(&entities, &ids, 48);
        assert_eq!(specs.len(), 1, "one endpoint for smoke + CO");
        let s = &specs[0];
        assert_eq!(s.kind, Kind::SmokeCo);
        assert_eq!(s.endpoint, 2);
        assert_eq!(s.entity_id, smoke_id);
        assert_eq!(s.name, "Smoke Alarm");
        assert_eq!(
            s.smoke_co,
            Some((Some(smoke_id.to_string()), Some(co_id.to_string())))
        );
    }

    #[test]
    fn sensor_names_get_a_type_suffix_for_alexa() {
        let motion = sensor_ent(
            "binary_sensor.kids_room_door_113_home_security_motion_sensor_status",
            "Kids Room Door",
            "motion",
            None,
            "hearthwise/Kids_Room_Door/113/0/Home_Security/Motion_sensor_status",
            "Kids_Room_Door",
        );
        assert_eq!(sensor_display_name(&motion, Kind::Motion), "Kids Room Door Motion");
        let temp = sensor_ent(
            "sensor.kids_room_door_49_air_temperature",
            "Kids Room Door",
            "temperature",
            Some("°F"),
            "hearthwise/Kids_Room_Door/49/0/Air_temperature",
            "Kids_Room_Door",
        );
        assert_eq!(sensor_display_name(&temp, Kind::Temperature), "Kids Room Door Temperature");
    }

    #[test]
    fn endpoint_numbers_stay_stable_across_registry_changes() {
        let dir = std::env::temp_dir().join(format!(
            "hearthwise-matter-endpoints-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let entities = crate::entities::Entities::new();
        entities.upsert(ent("light.hall", EntityState::On, None));
        entities.upsert(ent("cover.garage", EntityState::Off, None));
        let ids = vec!["cover.garage".to_string(), "light.hall".to_string()];
        let mut specs = build_specs(&entities, &ids, 48);
        assign_stable_endpoints(&dir, &mut specs);
        let by_id: std::collections::HashMap<String, u16> =
            specs.iter().map(|s| (s.entity_id.clone(), s.endpoint)).collect();
        assert_eq!(by_id["cover.garage"], 2);
        assert_eq!(by_id["light.hall"], 3);

        // A new entity that sorts before the existing ones must not steal
        // their endpoint numbers (Alexa keys child types by endpoint number).
        entities.upsert(ent("cover.aaa", EntityState::Off, None));
        let ids = vec![
            "cover.aaa".to_string(),
            "cover.garage".to_string(),
            "light.hall".to_string(),
        ];
        let mut specs = build_specs(&entities, &ids, 48);
        assign_stable_endpoints(&dir, &mut specs);
        let by_id: std::collections::HashMap<String, u16> =
            specs.iter().map(|s| (s.entity_id.clone(), s.endpoint)).collect();
        assert_eq!(by_id["cover.garage"], 2);
        assert_eq!(by_id["light.hall"], 3);
        assert_eq!(by_id["cover.aaa"], 4);

        // The node must list endpoints in ascending order even when a new
        // entity sorts first by name.
        let order: Vec<u16> = specs.iter().map(|s| s.endpoint).collect();
        assert_eq!(order, vec![2, 3, 4]);

        // A missing entity's number is not given to a different entity.
        entities.upsert(ent("cover.zzz", EntityState::Off, None));
        let mut specs = build_specs(&entities, &["cover.zzz".to_string()], 48);
        assign_stable_endpoints(&dir, &mut specs);
        assert_eq!(specs[0].endpoint, 5);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
