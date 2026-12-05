# Hearthwise

A home-automation controller for the house network. It subscribes to MQTT state from the
existing Home Assistant / zwavejs2mqtt side, keeps a local SQLite history, drives entities
back over MQTT, and exposes an HTTP API + Alexa/HomeKit/MCP surfaces so other tools can watch
and control the same entities.

## What it does

- **MQTT ingest + command replay**: subscribes `homeassistant/#`, parses both zwavejs2mqtt
  shapes — new-format `homeassistant/<nodeLocation>/<nodeName>/<channel_id>/<endpoint>/<propertyName>`
  and `.../<propertyKey>` (e.g. `.../Power_Meter/50/0/value/66049`,
  `.../garage_inside_door/48/0/Door-Window`) and the older
  `homeassistant/<nodeName>/<nodeName>/<channel_id>/<value_id>/currentValue` — into
  `<domain>.<node_slug>[_<channel>_<property>[_<key>]]` entities (domains: `sensor`,
  `binary_sensor`, `switch`, `lock`, `light`, `cover`), re-publishes `targetValue/set` commands,
  and re-publishes state so Home Assistant keeps working side-by-side. Re-subscribes
  periodically after disconnects; network errors are logged, never fatal.
- **HTTP API** (axum, JSON): `/health`, `/v1/entities`, `/v1/entities/{id}`,
  `/v1/entities/{id}/command`, `/v1/automations`, `/v1/automations/{name}/run`,
  `/v1/history/{id}`, `/v1/metrics`, `/v1/health`.
- **SQLite history** (rusqlite, WAL mode): `entities`, `state_history`, `metric_rollups`,
  `automation_runs`, `schema_version`.
- **Automations**: YAML-parsed triggers (`state_change`, `time`, `command`), conditions
  (`state_eq`, `state_neq`, `present`, `enabled`), and actions (`notify`, `set_entity`, `log`).
  A scheduler evaluates every 5 seconds and fires automation runs through the entities registry.
- **HA migration**: `hearthwise migrate --from hearthwise-source.yaml` reads a Home Assistant
  `automations.yaml`, emits a hearthwise-subset `automations.migrated.yaml` (with unsupported
  constructs dropped) and a `automations.migration-report.md` (which automations migrated,
  which were dropped, and which need manual review). Unknown triggers/actions are logged and
  skipped, never fatal.
- **HomeKit** (best-effort): serves HomeKit over IP using `homecore-hap`. mDNS announces the
  service; pairing + characteristic read are wired. `switch` → Switch Accessory (On);
  `light` → Lightbulb (On + optional Brightness); `binary_sensor` (door/window → ContactSensor,
  motion → MotionSensor, occupancy → OccupancySensor); `sensor` (temperature → TemperatureSensor,
  humidity → HumiditySensor); `cover` → Door; `lock` → Lock. Unmappable entities are skipped at
  registration (logged at debug level). **See the honest HomeKit status below.**
- **Alexa**: POST-only Smart Home skill endpoints (`/alexa/discovery`, `/alexa/execute`,
  `/alexa/report`). Responses use the Alexa directive envelope
  `{"event":{"header":{...},"payload":{...}}}`.
- **MCP** (rmcp 3.12 streamable-HTTP): `list_entities`, `get_entity`, `set_entity`,
  `list_history`, `list_automations`, `run_automation`, `system_status`. Agent-token auth only.
- **Modules**: `power`, `solar`, `envoy` — each registers its known entities and computes a
  rolled-up JSON snapshot from the registry.

## Quick start

```sh
cp hearthwise.example.yaml hearthwise.yaml   # adjust listen_addr, data_dir, mqtt, tokens
cp automations.example.yaml automations.yaml # adjust triggers/actions as needed
# Secrets: use vault://<item-id> refs (never embed values). Set VAULT_API_TOKEN or
# mount /secrets/vault_token.
cargo run -- serve
```

`serve` starts everything (default config path `hearthwise.yaml`):

- `hearthwise serve` — load config, open DB, subscribe MQTT, start API + HomeKit + Alexa + MCP,
  install graceful-shutdown handlers (SIGINT/SIGTERM) and exit cleanly.
- `hearthwise migrate --from <file> [--out <dir>]` — run the HA migration; prints the report.

## Install on unRAID

The repository ships a Community Applications-compatible Docker template in
`templates/hearthwise.xml`, plus `ca_profile.xml` and `icon.png` so the repo
can also be submitted to [ca.unraid.net/submit](https://ca.unraid.net/submit).

### Install the template (one time)

unRAID 6.10 removed remote "Template Repositories", so copy the template onto
the flash drive once:

```sh
mkdir -p /boot/config/plugins/dockerMan/templates-user
curl -fsSL https://raw.githubusercontent.com/joesteffee/hearthwise/main/templates/hearthwise.xml \
  -o /boot/config/plugins/dockerMan/templates-user/hearthwise.xml
```

Then **Docker tab → Add Container → Template: hearthwise**, set the two API
token variables (masked fields in the form; generate with
`openssl rand -hex 32`), pick the Docker network that can reach your MQTT
broker, and **Apply**. The template pulls `ghcr.io/joesteffee/hearthwise:latest`,
which is built by the GitHub Actions workflow in `.github/workflows/docker.yml`.

Before first start, create `/mnt/cache/appdata/hearthwise/hearthwise.yaml`
(from `hearthwise.example.yaml`) and set `automations.file` to
`/data/automations.yaml` if you use automations.

### Submit to Community Applications (optional)

1. Repo must be public with the MIT `LICENSE` at the root (done).
2. Go to [ca.unraid.net/submit/new](https://ca.unraid.net/submit/new), enter
   this repo's GitHub URL, then **Validate → Scan → Submit**.
3. Note: the template's default `Network` (`br0.2`) and appdata paths target a
   specific house setup; switch them to `bridge` and `/mnt/user/appdata/...`
   if you want a fully generic listing.

## Configuration

See `hearthwise.example.yaml` for every field. Highlights:

| field | meaning |
|---|---|
| `listen_addr` | HTTP listen address (required) |
| `data_dir` | SQLite database directory (required) |
| `api_tokens.local` / `.agents` | bearer tokens; `local` for dev/LAN, `agents` for MCP/agent consumers |
| `mqtt.broker` | broker host:port (required) |
| `mqtt.relay_to_broker` | re-publish state back to the broker for HA compat |
| `public_url` | base URL used for Alexa webhooks |
| `homekit.enabled` / `.host` / `.port` / `.expose` | HomeKit toggle + bind + expose globs (default `switch.*`, `light.*`, `cover.*`, `sensor.*`, `binary_sensor.*`, `lock.*`; `all` or explicit lists also work) |
| `alexa.enabled` / `.host` / `.port` | Alexa skill endpoint toggle |
| `mcp.enabled` / `.path` | MCP streamable-HTTP server |
| `automations.enabled` / `.file` / `.auto_migrate` | automations toggle + YAML path |
| `history.raw_days` / `.rollup_days` | retention hints |
| `modules.power` / `.solar` / `.envoy` | module enablement |

**Secrets.** `api_tokens` values may be literal strings or `vault://<item-id>` refs (resolved at
startup by POSTing to `https://vault.somewhat.me/api/object/<item-id>` with the bearer token from
`VAULT_API_TOKEN` or `/secrets/vault_token`; if the vault is unreachable the value is `None` with
a warning — fail-closed, and **no value is ever logged**). Environment overrides win over the
file: set `HEARTHWISE_LOCAL_API_TOKEN` and/or `HEARTHWISE_AGENTS_API_TOKEN` (e.g. via
`docker run --env-file`) to inject tokens without touching the yaml — the recommended path for
container deployments.

## HTTP endpoints

Auth: `Authorization: Bearer <token>` required on all `/v1/*` (local **or** agents token).
Constant-time comparison; does not reveal which kind matched. `/health` is open.

| route | description |
|---|---|
| `GET /health` | `{"status":"ok","uptime_sec":N,"entities":N}` |
| `GET /v1/entities` | list entities |
| `GET /v1/entities/{id}` | single entity detail |
| `POST /v1/entities/{id}/command` | body `{"value":"on"|"off"|<number>}`; 400 on unknown entity |
| `GET /v1/automations` | list parsed automations (name, trigger, enabled) |
| `POST /v1/automations/{name}/run` | run the automation now; returns `{"outcome":"success"|"error"|...}` |
| `GET /v1/history/{id}?from=&to=&granularity=raw\|hour\|day` | series of `{ts,value}` |
| `GET /v1/metrics?metric=power_w&from=&to=` | rolled-up metric rows |
| `GET /v1/health` | full status JSON |

Alexa (POST only; GET/OPTIONS → 405):

| route | description |
|---|---|
| `POST /alexa/discovery` | advertise entities exposed via `homekit.expose` |
| `POST /alexa/execute` | parse TurnOn/TurnOff/Toggle directive → `Entities::Set` |
| `POST /alexa/report` | return current state for the device |

MCP (agent-token auth only; enabled via `mcp.enabled` + `mcp.path`, default `/mcp`):
`list_entities`, `get_entity`, `set_entity`, `list_history`, `list_automations`, `run_automation`,
`system_status`.

## Automations format

```yaml
- name: Door opens announces on Alexa
  trigger:
    type: state_change
    entity_id: binary_sensor.front_door
    to: "on"                    # optional; omit to fire on any change
  condition:                     # optional list
    - type: present
      entity_id_pattern: "binary_sensor.*"
  action:
    type: notify
    channel: alexa
    message: "Front door opened"
```

Triggers: `state_change` (`entity_id`, `to`), `time` (`HH:MM`), `command` (`name`).
Conditions: `state_eq` (`entity_id`, `value`), `state_neq`, `present` (`entity_id_pattern`),
`enabled`. Actions: `notify` (`channel`, `message`), `set_entity` (`entity_id`, `value`), `log`
(`message`). Multiple actions are allowed as a list. Malformed entries are skipped with a
warning and the loader keeps going — automations must never crash the scheduler.

## HomeKit status — honest

HomeKit is **best-effort**, not production. The crate uses the `homecore-hap` crate
(`0.1.0-alpha.0`), which provides an IP-transport HAP server, pairing with the pairing store
and a setup code exposed once at startup, and mDNS announcement via `mdns-sd`. What it is
**not**: a certified HAP implementation. The mDNS advertiser only activates when `host` is an
explicit IP address (a bare hostname yields a `NullAdvertiser` and logs a warning). Entities
are exposed to HomeKit only when they pass `homekit.expose` (default
`switch.*`, `light.*`, `cover.*`, `sensor.*`, `binary_sensor.*`, `lock.*`). `switch` → Switch
Accessory (On), `light` → Lightbulb (On + optional Brightness), `binary_sensor` (door/window →
ContactSensor, motion → MotionSensor, occupancy → OccupancySensor), `sensor` (°C/°F →
TemperatureSensor, % humidity → HumiditySensor), `cover` → Door (open/closed), `lock` → Lock
(locked/unlocked). Other sensors (watts/kWh/hPa/l/m) and alarm/notification channels have no
HomeKit mapping in `homecore-hap` 0.1.0-alpha.0 and are skipped at registration (logged at
debug level), while the registry keeps them for the API/Alexa/MCP surfaces. Pairing crypto is
delegated to the crate; do not treat this as an Apple-Home-certified server.

## Alexa status — honest

The Alexa endpoints respond with the documented directive-envelope shape and route
`TurnOn`/`TurnOff`/`Toggle` through `Entities::Set` (which re-publishes on MQTT). They are
**not** a certified Smart Home skill — there is no skill-endpoint signature verification, no
token exchange, and no real Echo/Alexa compatibility guarantee. Discovery advertises only the
entities that pass `homekit.expose`. Reports reflect the registry, not a live device.

## Limitations

- **History**: `state_history` only records values that flow through `Entities::Set` /
  MQTT ingest. Readings that update via MQTT relay are stored but not rollup-aggregated on the
  write path; `GET /v1/metrics` reads stored `metric_rollups` rows, which must be populated
  (e.g. by a future rollup job) or empty.
- **Modules**: `snapshot(db, registry)` is implemented as `snapshot(registry)`; modules are
  derived views over the registry rather than autonomous MQTT subscribers. `power`, `solar`
  and `envoy` compute power/energy/production metrics from the entities they know about;
  nothing is backed up to SQLite automatically.
- **MCP**: agent-token auth only; local tokens are refused. Tool results are `serde_json`
  values; errors surface as `String` results. No pagination.
- **MQTT**: no TLS, no credentials on the default path (house network); network errors are
  logged and retried, never fatal.
- **No HomeKit pairing with a physical Echo device**; HomeKit is for a Home bridge/manual use.

## Development

```sh
cargo check   # fast type-check
cargo test    # unit + integration tests (registry, automations, migration, MQTT stub)
```
