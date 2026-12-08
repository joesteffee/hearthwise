# rs-matter 0.5.1 — VERIFIED API map (do not re-research)

Every path below was read directly out of the vendored registry source on
2026-12-07. Registry root (`$R`):
`/home/herdr/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f`

**Rule: if a symbol you need is not listed here, grep for it in `$R`.
Never write a path from memory.**

## 0. Read this file first, then read these three files

1. `$R/rs-matter-0.5.1/tests/commissioning.rs` — the ONLY complete,
   non-`#[ignore]`d working bring-up in the crate. It is your template.
2. `$R/rs-matter-stack-0.5.1/src/eth.rs:100-205` — `PreexistingEthernet`
   and `run_eth`, the simpler stack entry point for an Ethernet-only device.
3. `$R/rs-matter-stack-0.5.1/src/mdns.rs:39-92` — the `Mdns` trait and
   `impl Mdns for BuiltinMdns`.

`commissioning.rs:117` carries the comment *"Device data model — copied from
`examples/src/bin/onoff_light.rs`"*. Upstream therefore has an `examples/`
directory that is NOT published to crates.io. If you can fetch it, do so —
it would hand you a complete real single-device skeleton.

## 1. Feature flags — already correct, do not change

`Cargo.toml:33` currently reads:

```toml
rs-matter = { version = "0.5.1", default-features = false, features = ["os", "rustcrypto", "log", "send-sync"] }
```

`os` expands to `["std", "async-io", "rs-matter-utils/os", "rs-matter-node-core/os",
"rs-matter-transport/os", "rs-matter-node/os", "rs-matter-dm/os"]`, so **`std` and
`async-io` are already on via `os`**. `commissioning.rs:36-40` is gated

```rust
#![cfg(all(feature = "std", feature = "async-io", any(target_os = "linux", feature = "astro-dnssd")))]
```

which our feature set satisfies on Linux. No new rs-matter features are needed
for a Linux Ethernet bridge.

Other features available if you need them: `kv-blob-store-{1024,2048,4096,8192,16384,32768,65536}`,
`max-fabrics-*`, `max-sessions-*`, `max-subscriptions-*`, `stack-max-im-buffers-*`,
`large-buffers-*`, `case-resumption`, `groups`, `qr-scan`, `zeroconf`, `zbus`,
`bluer`, `astro-dnssd`, `persistent-subscriptions`, `backtrace`, `defmt`.

## 2. Confirmed import block (verbatim, `commissioning.rs:41-85`)

```rust
use core::pin::pin;
use log::{debug, info, warn};
use rand_core::Rng;

use rs_matter::cert::gen::VALID_FOREVER;
use rs_matter::cert::{MAX_CERT_TLV_AND_ASN1_LEN, MAX_CERT_TLV_LEN};
use rs_matter::crypto::{
    test_only_crypto, CanonAeadKey, CanonPkcSecretKey, Crypto, SecretKey, SigningSecretKey,
};
use rs_matter::dm::clusters::app::level_control::LevelControlHooks;
use rs_matter::dm::clusters::app::on_off::{self, test::TestOnOffDeviceLogic, OnOffHooks};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _};
use rs_matter::dm::devices::test::{TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::DEV_TYPE_ON_OFF_LIGHT;
use rs_matter::dm::{endpoints, Async, DataModel, Dataver, Endpoint, Node};
use rs_matter::error::Error;
use rs_matter::im::subscriptions::DEFAULT_MAX_SUBSCRIPTIONS;
use rs_matter::im::IMStatusCode;
use rs_matter::im::{InteractionModel, InteractionModelState};
use rs_matter::onboard::cac::{IcacGenerator, RcacGenerator};
use rs_matter::onboard::noc::NocGenerator;
use rs_matter::onboard::{CommissionOptions, CommissionResult, Commissioner};
use rs_matter::persist::DummyKvBlobStore;
use rs_matter::respond::DefaultResponder;
use rs_matter::sc::pase::MAX_COMM_WINDOW_TIMEOUT_SECS;
use rs_matter::sc::ExchangeInitiator as _;
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::network::tcp::{TcpConfig, TcpNetwork, TcpNetworkBuffers};
use rs_matter::transport::network::{Address, NoNetwork, SocketAddr, SocketAddrV6};
use rs_matter::transport::session::{Session, SessionMode};
use rs_matter::transport::MatterBuffers;
use rs_matter::transport::{TransportPreference, MATTER_SOCKET_BIND_ADDR};
use rs_matter::utils::futures::{join, select, select4, Coalesce, Either};
use rs_matter::utils::init::InitMaybeUninit;
use rs_matter::utils::timers::{Duration, Timer};
use rs_matter::{clusters, devices, root_endpoint, Matter, MATTER_PORT};
```

### CRITICAL file-attribution correction

`$R/rs-matter-dm-clusters-0.5.1/src/` contains **only `lib.rs`** and has **zero**
hits for `OnOffHandler` / `LevelControlHandler`. The real types live in

- `$R/rs-matter-dm-0.5.1/src/clusters/app/on_off.rs`
- `$R/rs-matter-dm-0.5.1/src/clusters/app/level_control.rs`

and are reached as `rs_matter::dm::clusters::app::on_off` /
`rs_matter::dm::clusters::app::level_control` — **not** through the
`rs-matter-dm-clusters` crate name. Importing from the wrong crate is exactly
what produced the earlier `NoOnOff` / `NoLevelControl` E0425 errors.

## 3. Node + data-model shape (`commissioning.rs:118-147`)

```rust
const NODE: Node<'static> = Node {
    endpoints: &[
        root_endpoint!(eth),
        Endpoint::new(1, devices!(DEV_TYPE_ON_OFF_LIGHT),
            clusters!(desc::DescHandler::CLUSTER, TestOnOffDeviceLogic::CLUSTER)),
    ],
};

fn data_model<'a, OH: OnOffHooks, LH: LevelControlHooks>(
    matter: &'a Matter<'a>,
    mut rand: impl Rng + Copy,
    on_off: &'a on_off::OnOffHandler<'a, OH, LH>,
) -> impl DataModel + 'a {
    (
        NODE,
        endpoints::EthSysHandlerBuilder::new()
            .netif_diag(&SysNetifs)
            .build(matter, rand)
            .chain(
                |e, c| e == 1 && c == desc::DescHandler::CLUSTER.id,
                Async(desc::DescHandler::new(Dataver::new_rand(&mut rand)).adapt()),
            )
            .chain(
                |e, c| e == 1 && c == TestOnOffDeviceLogic::CLUSTER.id,
                Async(on_off::HandlerAdaptor(on_off)),
            ),
    )
}
```

`DataModel` is a **tuple** `(Node, handler-chain)`. Cluster handlers attach via
`.chain(|endpoint_id, cluster_id| bool, Async(handler))`.

Device-type constants, `$R/rs-matter-dm-core-0.5.1/src/devices.rs`:
`DEV_TYPE_ROOT_NODE`:44, `DEV_TYPE_BRIDGED_NODE`:77, `DEV_TYPE_DIMMABLE_LIGHT`:138,
`DEV_TYPE_AGGREGATOR`:487.

**There is no bridged/aggregator reference implementation anywhere in `tests/`**
(`grep -rln "BRIDGED\|bridged_device\|DEV_TYPE_AGGREGATOR" tests/` → empty).
**Build a plain `DEV_TYPE_ON_OFF_LIGHT` or `DEV_TYPE_DIMMABLE_LIGHT` first** —
that path is proven — and only then attempt bridging.

## 4. Handler constructor (`on_off.rs:189`)

```rust
pub fn new_standalone(dataver: Dataver, endpoint_id: EndptId, kv_key: u16, hooks: H) -> Self {
    let this = Self::new(dataver, endpoint_id, kv_key, hooks);
    this.init(None);
    this
}
```

A second `impl<'a, H: OnOffHooks, LH: LevelControlHooks> OnOffHandler<'a, H, LH>`
starts at `on_off.rs:198`; its `new` doc says `kv_key` is *"The KV store key
under which the handler persists its non-volatile attributes (`OnOff`,
`StartUpOnOff`). Must be unique across everything stored in the store."*

Test call site passes `Dataver::new_rand(&mut rand), 1, rs_matter::persist::VENDOR_KEYS_START + 0x10`.
**Allocate a distinct `kv_key` per endpoint you add** or they will collide.

## 5. Statics + init sequence (`commissioning.rs:104-116`, `:183-200`)

```rust
type DeviceDmState = InteractionModelState<DEFAULT_MAX_SUBSCRIPTIONS, 0>;

static DEVICE_MATTER: StaticCell<Matter> = StaticCell::new();
static DEVICE_BUFFERS: StaticCell<MatterBuffers> = StaticCell::new();
static DEVICE_STATE: StaticCell<DeviceDmState> = StaticCell::new();
```

`StaticCell` is one-shot — the test keeps separate `TCP_*` copies for that reason.

```rust
let device_matter = $dev_matter.uninit().init_with(Matter::init(
    &TEST_DEV_DET, TEST_DEV_COMM, &TEST_DEV_ATT, MATTER_PORT));
let device_crypto = test_only_crypto();          // test-only; use a real Crypto in prod
let mut rand = device_crypto.rand()?;
let device_buffers = $dev_buffers.uninit().init_with(MatterBuffers::init());
let device_state = $dev_subs.init(InteractionModelState::new());
let on_off_handler = on_off::OnOffHandler::new_standalone(/* as above */);
```

## 6. Driving the futures (`commissioning.rs:248-273`)

Device side:

```rust
select4(
    device_matter.run(&device_crypto, &device_net, &device_net, NoNetwork),
    device_net.run_transport(),
    responder.run::<4, 4>(),
    dm.run(),
).coalesce().await
```

Controller side:

```rust
run_with_transport(
    select(ctrl_matter.run(&ctrl_crypto, &ctrl_net, &ctrl_net, NoNetwork),
           ctrl_net.run_transport()).coalesce(),
    run_controller_flow(ctrl_matter, &ctrl_crypto, device_matter, &ctrl_crypto, $use_tcp),
)
```

## 7. Thread / stack requirement — LOAD-BEARING

`commissioning.rs` wraps everything in:

```rust
std::thread::Builder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(|| {
        init_env_logger();
        futures_lite::future::block_on(async { $run_name().await.unwrap(); });
    })
    .unwrap()
    .join()
    .unwrap();
```

with the verbatim comment: *"In debug builds, the future barely fits the default
2 MiB test-thread stack, if at all."*

**Consequence for hearthwise: run the bridge on its own OS thread with a
16 MiB stack and `futures_lite::future::block_on`. Do not merge it into the
axum/tokio runtime.** This is why `static_cell = "2"` and `futures-lite = "2"`
are already in `Cargo.toml:37-38` even though rs-matter only declares them as
dev-dependencies.

`init_env_logger()` in `$R/rs-matter-0.5.1/tests/common/mod.rs:186-193` is just
`env_logger::try_init_from_env(...)` behind `#[cfg(all(feature = "std",
not(target_os = "espidf")))]` — nothing worth copying; hearthwise uses tracing.

## 8. mDNS — `BuiltinMdns` is real

`$R/rs-matter-stack-0.5.1/src/mdns.rs`:

- `pub trait Mdns: MaybeSend` at :39
- `impl Mdns for BuiltinMdns` at :92 ← **the Linux, no-extra-features responder**
- `AvahiMdns` :176, `ResolveMdns` :196, `ZeroconfMdns` :216, `AstroMdns` :237
- blanket `impl<T> Mdns for &mut T` :70
- `pub const MAX_NETIF_IPV6_ADDRS: usize = 4` :36
- all under `rs_matter_transport::network::mdns::*`

```rust
fn run<C, S>(&mut self, matter: &Matter<'_>, crypto: &C, net_stack: &S, mac: &[u8],
             ipv4: Ipv4Addr, ipv6: &[Ipv6Addr], interface: u32)
    -> impl Future<Output = Result<(), Error>> + MaybeSend
where C: Crypto, S: NetStack;
```

Doc note worth keeping: the `ipv6` slice wants *"a link-local one and, where the
network provides on-link prefixes, one or more routable (GUA / ULA) ones —
commissioners pick whichever of them they can reach."*

**Caveat: `commissioning.rs` deliberately does NOT start mDNS.** Comment at
`:242-247`: *"mDNS discovery is skipped in this in-process test (see
`discover_and_resolve_device`); device and controller share the host's real
:5353, which is unreliable for multicast loopback (SO_REUSEPORT semantics + any
system avahi-daemon). The mDNS protocol code is covered by unit tests instead."*
Header `:30` says Linux with no extra features uses `BuiltinMdns` (responder +
querier); macOS with `astro-dnssd` uses `AstroMdns`.

So `commissioning.rs` proves the data model + PASE + IM flow but **not** mDNS
bring-up. Note also that this host already runs avahi/pfSense mDNS reflection,
so a port-5353 conflict with a system daemon is a real risk.

## 9. Persistence

`$R/rs-matter-dm-core-0.5.1/src/persist.rs` (re-exported as
`rs_matter::persist` by `$R/rs-matter-0.5.1/src/lib.rs:71`; `persist` itself is
`pub mod persist;` at `$R/rs-matter-dm-core-0.5.1/src/lib.rs:50`):

- `pub use fileio::*;` at :30 and `pub use mem::*;` at :32, where
  `mod fileio` is at :565-566 gated **`#[cfg(feature = "std")]`** and
  `mod mem` at :831-832 also `#[cfg(feature = "std")]`.
  → **`DirKvBlobStore` is available whenever `std` is on, which it is via `os`.**
  The cfg gate is simply `std`; there is no separate `kv-blob-store-*` gate on it.
- `pub struct DirKvBlobStore(std::path::PathBuf)` at :583, `#[derive(Debug, Clone)]`
  plus a `defmt` cfg-attr. Doc: *"An implementation of the `KvBlobStore` trait
  that stores the BLOBs in a directory… The BLOBs are stored in files named
  after the keys in the specified directory."*
  - `pub fn new_default() -> Self` at :589 → `Self(std::env::temp_dir().join("rs-matter"))`
  - `pub const fn new(path: std::path::PathBuf) -> Self` at :596
  - `pub fn load(&self, key: u16, buf: &mut [u8]) -> Result<Option<usize>, Error>` at :600
  - `impl Default` :671, `impl KvBlobStore for DirKvBlobStore` :677
- `DummyKvBlobStore` :310 (noop, `impl KvBlobStore` :312)
- `SharedKvBlobStore<'a, S, const KB: usize>` :362, `impl KvBlobStoreAccess` :377
- `FileKvBlobStore` :697 ("stores all BLOBs in a single file"), `Default` :810
- blanket impls: `impl<T> KvBlobStore for &mut T` :278, `impl<T> KvBlobStoreAccess for &T` :334

**For hearthwise use `DirKvBlobStore::new(data_dir.join("matter"))` so fabric
credentials survive a container recreate.** `/data` is the bind-mounted appdata
dir.

## 10. Stack entry points

`$R/rs-matter-stack-0.5.1/src/any.rs`:

- :257 `impl<const B: usize, S, E> MatterStack<'_, B, S, E> where S: AnyStackNetwork, E: Embedding`
- :274 `pub async fn run<W, C, H, K, O>(&self, mut driver: W, crypto: C, handler: H, kv: K, options: O) -> Result<(), Error>`
  where `W: AnyDriver + EthernetDriver + ThreadCoexDriver + WifiCoexDriver`,
  `C: Crypto`, `H: DataModel`, `K: KvBlobStoreAccess`, `O: RunOptions`.
  Doc: *"Run the Matter stack over Ethernet, Wifi or Thread, whichever `driver`
  runs… `options` - the optional settings: `()` for the defaults, a `UserTask`,
  or an `Options`."*
- `run_no_coex` :342, `run_oper` :412
- second impl :683 `impl<const B: usize, const N: usize, S, E>`, `select_net_type<K>` :696

`$R/rs-matter-stack-0.5.1/src/eth.rs`:

- :100 `pub struct PreexistingEthernet<S, N, D, M>`
- :171 `pub async fn run_eth<N, C, H, K, O>(&self, mut ethernet: N, crypto: C, handler: H, kv: K, options: O) -> Result<(), Error>`
  where `N: EthernetDriver`, `C: Crypto`, `H: DataModel`, `K: KvBlobStoreAccess`,
  `O: RunOptions`.

**`run_eth` is the target for hearthwise** — Ethernet-only, no WiFi/Thread
coex driver trio to satisfy. Body takes `self.run_lock.lock().await`, logs
`info!("Matter Stack memory: {}b", size_of_val(self))`, installs a
`scopeguard::guard` doing `self.bump.reset()` on drop, then
`self.matter().reset_transport()?`, `let (gen_diag, comm_policy, user) = options.into_parts();`,
`pin_alloc!(self.bump, self.run_ethernet(&mut ethernet, crypto, handler, …))`.

`$R/rs-matter-stack-0.5.1/src/` files: any.rs, ble.rs, bump.rs, eth.rs, fmt.rs,
lib.rs, mdns.rs, net, net.rs, network.rs, tcp.rs, wireless, wireless.rs.

## 11. Open questions — resolve by grepping, in this order

1. How is `MatterStack` itself constructed? (`init`/`new` not yet located —
   grep `impl.*MatterStack` and `pub fn new` under
   `$R/rs-matter-stack-0.5.1/src/`.)
2. Which concrete `EthernetDriver` implementation to use on Linux?
   `commissioning.rs` uses `NoNetwork` in-process so it never shows this.
   Hints: `root_endpoint!(eth)`, `endpoints::EthSysHandlerBuilder`, `SysNetifs`.
   **The module path of `SysNetifs` is unconfirmed** — grep for it.
3. Real (non-`test_only_crypto`) `Crypto` wiring for production.
4. Bridged device support — see §3, de-risk by doing a light first.

## 12. Working rules for this task

- Build order: (a) ~50-line skeleton that **compiles** — one `DEV_TYPE_ON_OFF_LIGHT`
  endpoint, `DummyKvBlobStore`, no mDNS; (b) then persistence; (c) then mDNS;
  (d) then bridging. **Gate on (a) before writing more than ~50 lines.**
- `source /home/herdr/.local/zig/env.sh` before any `cargo` command — there is
  no system gcc on this host. Verify with
  `cargo check --all-targets`; expect exit 0.
- Current baseline commit is `192348c`, where `cargo check --all-targets` is
  green with `src/matter.rs` as a 21-line placeholder that references **zero**
  `rs_matter` types. Keep it that way until your skeleton compiles, so that
  "the crate is broken" and "your new code is broken" stay distinguishable.
- Do not touch `vendor/srp/`, `Cargo.toml` dependency versions, or the
  `[patch.crates-io]` block.