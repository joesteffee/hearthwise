# Solar Trigger Implementation Summary

## Overview
Added sunrise/sunset automation triggers to HearthWise for controlling the porch light based on actual solar events (not fixed times).

## Changes Made

### 1. Dependencies (Cargo.toml)
- Added `sunrise` crate v2.0 for solar calculations
- Added `chrono` crate v0.4 for date/time handling

### 2. Solar Calculator (src/automations.rs)
- Created `SolarCalculator` struct with lat/lon coordinates
- Implements `today_events()` method to compute sunrise/sunset times
- Caches daily events to avoid recomputation
- Fixed type conversions between chrono and time crates:
  - `chrono::NaiveDate::from_ymd_opt()` expects `u32` for month/day
  - `time::Time::from_hms()` expects `u8` for hour/minute/second

### 3. Solar Trigger Type (src/automations.rs)
- Extended `Trigger` enum with `Solar { event: String, offset_minutes: Option<i32> }`
- `event`: "sunrise" or "sunset"
- `offset_minutes`: negative=before, positive=after, default=0
- Added `SolarCalculator` to `Automations` struct
- Builder method `with_solar(lat, lon)` to initialize

### 4. Solar Trigger Evaluation (src/automations.rs)
- Extended `on_time_tick()` to check solar triggers
- Fires when within 1 minute of solar event time
- One-shot per day using `fire_key` format `"name:YYYY-MM-DD"`
- Trigger label format: `"solar:event{+/-N}m"`

### 5. Helper Functions (src/automations.rs)
- `chrono_to_time()`: converts chrono DateTime to time::Time
- `time_to_minutes()`: converts time::Time to minutes since midnight
- `minutes_to_time_local()`: converts minutes to time::Time

### 6. Configuration (src/config.rs)
- Added `LocationConfig` struct with `latitude` and `longitude` fields
- Defaults to San Francisco (37.7749, -122.4194)
- Added to `RawConfig` as optional `latitude`/`longitude` fields
- Parsed in `Config::from_raw()` with defaults

### 7. Wiring (src/main.rs)
- Updated `Automations` initialization to use builder pattern
- Wired up solar calculator with location from config

### 8. UI Integration
- Added `Solar` trigger handling to `src/mcp.rs` (trigger_type = "solar")
- Added `Solar` trigger description to `src/web.rs`

### 9. Configuration File (hearthwise.example.yaml)
- Added commented location config section
- Documents latitude/longitude for solar calculations

### 10. Automation Rules (automations.yaml)
Added two new automations:
```yaml
- name: "Porch light on at sunset"
  trigger:
    type: solar
    event: sunset
  action:
    type: set_entity
    entity_id: switch.outside_porch_37
    value: "on"

- name: "Porch light off at sunrise"
  trigger:
    type: solar
    event: sunrise
  action:
    type: set_entity
    entity_id: switch.outside_porch_37
    value: "off"
```

## Solar Data for ZIP 94803 (San Francisco)
- December sunrise: ~6:41-6:59 AM
- December sunset: ~4:49-4:59 PM
- Year-round variation is significant (summer sunset ~8:30 PM)

## Usage
1. Set your location in `hearthwise.yaml`:
```yaml
latitude: 37.7749
longitude: -122.4194
```

2. Add solar triggers to `automations.yaml`:
```yaml
- name: "Example sunset trigger"
  trigger:
    type: solar
    event: sunset
    offset_minutes: -15  # 15 minutes before sunset
  action:
    type: set_entity
    entity_id: light.example
    value: "on"
```

## Notes
- Solar calculations use the `sunrise` crate which implements the standard solar position algorithm
- Events are cached daily to avoid redundant calculations
- Triggers fire within 1 minute of the actual solar event time
- One-shot per day prevents duplicate fires
- Offset support allows triggering before/after the solar event (e.g., sunset - 15 minutes)