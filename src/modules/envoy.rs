//! Envoy (solar inverter) module.
//!
//! Metrics:
//!   envoy_w         — current power production W
//!   envoy_today_kwh — today energy production Wh / 1000
//!   envoy_lifetime_kwh — lifetime energy production Wh / 1000

use crate::entities::Entities;
use crate::modules::{Module, ModuleSpec, MetricSample, numeric_of};

const ENTITIES: &[ModuleSpec] = &[
    ModuleSpec { id: "sensor.envoy_121843034124_current_power_production_w",   display_name: "Envoy current production", unit: "w" },
    ModuleSpec { id: "sensor.envoy_121843034124_today_energy_production_wh",   display_name: "Envoy today production",   unit: "wh" },
    ModuleSpec { id: "sensor.envoy_121843034124_lifetime_energy_production_wh", display_name: "Envoy lifetime production", unit: "wh" },
    ModuleSpec { id: "sensor.envoy_121843034124_current_power_consumption_w",  display_name: "Envoy current consumption", unit: "w" },
    ModuleSpec { id: "sensor.envoy_121843034124_today_energy_consumption_wh",  display_name: "Envoy today consumption",   unit: "wh" },
    ModuleSpec { id: "sensor.envoy_121843034124_lifetime_energy_consumption_wh", display_name: "Envoy lifetime consumption", unit: "wh" },
];

pub struct EnvoyModule;

impl Module for EnvoyModule {
    fn name(&self) -> &'static str {
        "envoy"
    }

    fn entities(&self) -> &'static [ModuleSpec] {
        ENTITIES
    }

    fn snapshot(&self, registry: &Entities) -> Vec<MetricSample> {
        let current_w = numeric_of(registry, "sensor.envoy_121843034124_current_power_production_w").unwrap_or(0.0);
        let today_wh = numeric_of(registry, "sensor.envoy_121843034124_today_energy_production_wh").unwrap_or(0.0);
        let lifetime_wh = numeric_of(registry, "sensor.envoy_121843034124_lifetime_energy_production_wh").unwrap_or(0.0);
        let consumption_w = numeric_of(registry, "sensor.envoy_121843034124_current_power_consumption_w").unwrap_or(0.0);
        let consumption_today_wh = numeric_of(registry, "sensor.envoy_121843034124_today_energy_consumption_wh").unwrap_or(0.0);
        let consumption_lifetime_wh = numeric_of(registry, "sensor.envoy_121843034124_lifetime_energy_consumption_wh").unwrap_or(0.0);
        vec![
            MetricSample { metric: "envoy_w".to_string(), value: current_w, unit: "w".to_string() },
            MetricSample { metric: "envoy_today_kwh".to_string(), value: today_wh / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "envoy_lifetime_kwh".to_string(), value: lifetime_wh / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "envoy_consumption_w".to_string(), value: consumption_w, unit: "w".to_string() },
            MetricSample { metric: "envoy_today_consumption_kwh".to_string(), value: consumption_today_wh / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "envoy_lifetime_consumption_kwh".to_string(), value: consumption_lifetime_wh / 1000.0, unit: "kwh".to_string() },
        ]
    }
}
