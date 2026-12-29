//! Power-meter module.
//!
//! Entities are read from the registry (MQTT updates fill them in); the
//! module computes rolled-up metrics over the known sensors. Metrics:
//!   power_w    — sum of current-power sensors (W)
//!   energy_kwh — sum of energy sensors (kWh)
//!   energy_wh  — energy_kwh * 1000 (Wh)

use crate::entities::Entities;
use crate::modules::{Module, ModuleSpec, MetricSample, numeric_of};

/// Root endpoint (0) of the Z-Wave Whole House Power Meter. Clamp endpoints
/// 1/2 are deliberately separate channels; only the root is whole-house.
const ENERGY_KWH_ID: &str = "sensor.garage_power_meter_50_value_65537";
const POWER_W_ID: &str = "sensor.garage_power_meter_50_value_66049";
const PRODUCTION_KWH_ID: &str = "sensor.garage_power_meter_50_value_65538";

const ENTITIES: &[ModuleSpec] = &[
    ModuleSpec { id: ENERGY_KWH_ID, display_name: "Power meter kWh", unit: "kWh" },
    ModuleSpec { id: POWER_W_ID, display_name: "Power meter W", unit: "W" },
    ModuleSpec { id: PRODUCTION_KWH_ID, display_name: "Power production kWh", unit: "kWh" },
];

pub struct PowerModule;

impl Module for PowerModule {
    fn name(&self) -> &'static str {
        "power"
    }

    fn entities(&self) -> &'static [ModuleSpec] {
        ENTITIES
    }

    fn snapshot(&self, registry: &Entities) -> Vec<MetricSample> {
        let kwh = numeric_of(registry, ENERGY_KWH_ID).unwrap_or(0.0);
        let w = numeric_of(registry, POWER_W_ID).unwrap_or(0.0);
        let production = numeric_of(registry, PRODUCTION_KWH_ID).unwrap_or(0.0);
        vec![
            MetricSample { metric: "power_w".to_string(), value: w, unit: "w".to_string() },
            MetricSample { metric: "energy_kwh".to_string(), value: kwh, unit: "kwh".to_string() },
            MetricSample { metric: "energy_wh".to_string(), value: kwh * 1000.0, unit: "wh".to_string() },
            MetricSample { metric: "energy_production_kwh".to_string(), value: production, unit: "kwh".to_string() },
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::{Entity, EntityPlatform};

    #[test]
    fn snapshot_uses_whole_house_root_sensors() {
        let r = Entities::new();
        let mut a = Entity::new(ENERGY_KWH_ID, "kwh", EntityPlatform::Module);
        a.state = crate::entities::EntityState::Unknown;
        a.attributes = serde_json::json!({"value": 3868.509});
        r.upsert(a);
        let mut b = Entity::new(POWER_W_ID, "w", EntityPlatform::Module);
        b.state = crate::entities::EntityState::Unknown;
        b.attributes = serde_json::json!({"value": 1159.158});
        r.upsert(b);
        let snap = PowerModule.snapshot(&r);
        let by_metric: std::collections::HashMap<&str, f64> =
            snap.iter().map(|s| (s.metric.as_str(), s.value)).collect();
        assert_eq!(by_metric["energy_kwh"], 3868.509);
        assert_eq!(by_metric["power_w"], 1159.158);
        assert_eq!(by_metric["energy_wh"], 3_868_509.0);
    }
}
