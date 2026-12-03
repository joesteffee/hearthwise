//! Power-meter module.
//!
//! Entities are read from the registry (MQTT updates fill them in); the
//! module computes rolled-up metrics over the known sensors. Metrics:
//!   power_w    — sum of current-power sensors (W)
//!   energy_kwh — sum of energy sensors (kWh)
//!   energy_wh  — energy_kwh * 1000 (Wh)

use crate::entities::Entities;
use crate::modules::{Module, ModuleSpec, MetricSample, numeric_of};

const ENTITIES: &[ModuleSpec] = &[
    ModuleSpec { id: "sensor.power_meter_electric_consumption_kwh", display_name: "Power meter kWh", unit: "kwh" },
    ModuleSpec { id: "sensor.power_meter_electric_consumption_w",   display_name: "Power meter W",   unit: "w" },
    ModuleSpec { id: "sensor.power_meter_electric_consumption_kwh_2", display_name: "Power meter kWh 2", unit: "kwh" },
    ModuleSpec { id: "sensor.power_meter_electric_consumption_w_3",   display_name: "Power meter W 3",   unit: "w" },
    ModuleSpec { id: "sensor.power_meter_electric_production_kwh_3", display_name: "Power production kWh", unit: "kwh" },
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
        let kwh = numeric_of(registry, "sensor.power_meter_electric_consumption_kwh").unwrap_or(0.0)
            + numeric_of(registry, "sensor.power_meter_electric_consumption_kwh_2").unwrap_or(0.0);
        let w = numeric_of(registry, "sensor.power_meter_electric_consumption_w").unwrap_or(0.0)
            + numeric_of(registry, "sensor.power_meter_electric_consumption_w_3").unwrap_or(0.0);
        let production = numeric_of(registry, "sensor.power_meter_electric_production_kwh_3").unwrap_or(0.0);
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
    fn snapshot_sums_sensors() {
        let r = Entities::new();
        let mut a = Entity::new("sensor.power_meter_electric_consumption_kwh", "a", EntityPlatform::Module);
        a.state = crate::entities::EntityState::Unknown;
        a.attributes = serde_json::json!({"value": 1.5});
        r.upsert(a);
        let mut b = Entity::new("sensor.power_meter_electric_consumption_w", "b", EntityPlatform::Module);
        b.attributes = serde_json::json!({"value": 250.0});
        r.upsert(b);
        let snap = PowerModule.snapshot(&r);
        let by_metric: std::collections::HashMap<&str, f64> =
            snap.iter().map(|s| (s.metric.as_str(), s.value)).collect();
        assert_eq!(by_metric["energy_kwh"], 1.5);
        assert_eq!(by_metric["power_w"], 250.0);
        assert_eq!(by_metric["energy_wh"], 1500.0);
    }
}
