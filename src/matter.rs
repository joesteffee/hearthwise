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
    bridged_device_basic_information as bdbih, window_covering as wc,
};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _, DescHandler, PartsMatcher};
use rs_matter::dm::devices::test::{TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::{
    DEV_TYPE_AGGREGATOR, DEV_TYPE_BRIDGED_NODE, DEV_TYPE_DIMMABLE_LIGHT,
    DEV_TYPE_ON_OFF_PLUG_IN_UNIT, DEV_TYPE_WINDOW_COVERING,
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
fn is_bridged(e: EndptId) -> bool {
    is_light(e) || is_switch(e) || is_cover(e)
}

// ---------------------------------------------------------------------------
// Entity -> Matter device
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Light,
    Switch,
    Cover,
}

struct Spec {
    endpoint: EndptId,
    entity_id: String,
    name: String,
    kind: Kind,
}

fn kind_of(entity: &Entity) -> Option<Kind> {
    let domain = entity.id.split('.').next().unwrap_or("");
    // Virtual switches are ramp triggers, not hardware.
    if entity.id.starts_with("switch.virtual_") {
        return None;
    }
    match domain {
        "light" => Some(Kind::Light),
        "switch" => Some(Kind::Switch),
        "cover" => Some(Kind::Cover),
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

fn device_types(kind: Kind) -> &'static [DeviceType] {
    match kind {
        Kind::Light => &LIGHT_TYPES,
        Kind::Switch => &SWITCH_TYPES,
        Kind::Cover => &COVER_TYPES,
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

    // Aggregator endpoint.
    {
        let clusters: &'static [Cluster<'static>] =
            Box::leak(vec![DescHandler::CLUSTER].into_boxed_slice());
        endpoints_vec.push(Endpoint::new(1, &AGG_TYPES, clusters));
    }

    let (mut l_lo, mut l_hi) = (u16::MAX, 0u16);
    let (mut s_lo, mut s_hi) = (u16::MAX, 0u16);
    let (mut c_lo, mut c_hi) = (u16::MAX, 0u16);
    for s in &specs {
        match s.kind {
            Kind::Light => {
                l_lo = l_lo.min(s.endpoint);
                l_hi = l_hi.max(s.endpoint + 1);
            }
            Kind::Switch => {
                s_lo = s_lo.min(s.endpoint);
                s_hi = s_hi.max(s.endpoint + 1);
            }
            Kind::Cover => {
                c_lo = c_lo.min(s.endpoint);
                c_hi = c_hi.max(s.endpoint + 1);
            }
        }
    }
    let clean = |v: u16| if v == u16::MAX { 0 } else { v };
    LIGHT_LO.store(clean(l_lo), Ordering::SeqCst);
    LIGHT_HI.store(l_hi, Ordering::SeqCst);
    SWITCH_LO.store(clean(s_lo), Ordering::SeqCst);
    SWITCH_HI.store(s_hi, Ordering::SeqCst);
    COVER_LO.store(clean(c_lo), Ordering::SeqCst);
    COVER_HI.store(c_hi, Ordering::SeqCst);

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
        }
    }

    let endpoints: &'static [Endpoint<'static>] = Box::leak(endpoints_vec.into_boxed_slice());
    let node = Node::new(endpoints);

    let light_bank = HandlerBank::new(lights);
    let level_bank = HandlerBank::new(levels);
    let switch_bank = HandlerBank::new(switches);
    let cover_bank = HandlerBank::new(covers);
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
            .chain(|e, c| is_cover(e) && c == 258, Async(cover_bank)),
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

fn build_specs(entities: &Entities, ids: &[String], max_devices: u16) -> Vec<Spec> {
    let mut out = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        if i >= max_devices as usize {
            tracing::warn!(
                cap = max_devices,
                dropped = ids.len() - i,
                "matter: device cap reached"
            );
            break;
        }
        let Some(e) = entities.get(id) else { continue };
        let Some(kind) = kind_of(&e) else { continue };
        out.push(Spec {
            endpoint: 2 + i as u16,
            entity_id: id.clone(),
            name: e.display_name.clone(),
            kind,
        });
    }
    out
}

const WAIT_FOR_ENTITY: std::time::Duration = std::time::Duration::from_secs(120);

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
            let specs = wait_for_specs(&entities, &expose, max_devices);
            if specs.is_empty() {
                tracing::warn!(
                    ?expose,
                    "matter: no exposed entities appeared; bridge not started"
                );
                return;
            }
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
    fn kinds_map_by_domain_and_skip_virtual_switches() {
        assert_eq!(kind_of(&ent("light.hall", EntityState::On, None)), Some(Kind::Light));
        assert_eq!(kind_of(&ent("switch.porch", EntityState::Off, None)), Some(Kind::Switch));
        assert_eq!(kind_of(&ent("cover.garage", EntityState::On, None)), Some(Kind::Cover));
        assert_eq!(kind_of(&ent("sensor.power", EntityState::On, None)), None);
        assert_eq!(kind_of(&ent("switch.virtual_kids_room_sunrise", EntityState::Off, None)), None);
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
}
