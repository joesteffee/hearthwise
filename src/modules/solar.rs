//! Solar module (Solaredge sensors via MQTT).
//!
//! Metrics:
//!   solar_kwh   — lifetime energy Wh / 1000
//!   solar_w     — current_power kW * 1000
//!   today_kwh   — today energy Wh / 1000

use crate::entities::Entities;
use crate::modules::{Module, ModuleSpec, MetricSample, numeric_of};

const ENTITIES: &[ModuleSpec] = &[
    ModuleSpec { id: "sensor.solaredge_lifetime_energy_wh",  display_name: "Solar lifetime energy", unit: "wh" },
    ModuleSpec { id: "sensor.solaredge_today_energy_wh",     display_name: "Solar today energy",   unit: "wh" },
    ModuleSpec { id: "sensor.solaredge_current_power_kw",    display_name: "Solar current power",  unit: "kw" },
    ModuleSpec { id: "sensor.solaredge_solar_power_kw",      display_name: "Solar solar power",    unit: "kw" },
    ModuleSpec { id: "sensor.solaredge_power_consumption_kw", display_name: "Solar power consumption", unit: "kw" },
    ModuleSpec { id: "sensor.solaredge_imported_energy_wh",  display_name: "Solar imported energy", unit: "wh" },
    ModuleSpec { id: "sensor.solaredge_exported_energy_wh",  display_name: "Solar exported energy", unit: "wh" },
];

pub struct SolarModule;

impl Module for SolarModule {
    fn name(&self) -> &'static str {
        "solar"
    }

    fn entities(&self) -> &'static [ModuleSpec] {
        ENTITIES
    }

    fn snapshot(&self, registry: &Entities) -> Vec<MetricSample> {
        let lifetime = numeric_of(registry, "sensor.solaredge_lifetime_energy_wh").unwrap_or(0.0);
        let today = numeric_of(registry, "sensor.solaredge_today_energy_wh").unwrap_or(0.0);
        let current_kw = numeric_of(registry, "sensor.solaredge_current_power_kw").unwrap_or(0.0);
        let solar_kw = numeric_of(registry, "sensor.solaredge_solar_power_kw").unwrap_or(0.0);
        let consumption_kw = numeric_of(registry, "sensor.solaredge_power_consumption_kw").unwrap_or(0.0);
        let imported = numeric_of(registry, "sensor.solaredge_imported_energy_wh").unwrap_or(0.0);
        let exported = numeric_of(registry, "sensor.solaredge_exported_energy_wh").unwrap_or(0.0);
        vec![
            MetricSample { metric: "solar_kwh".to_string(), value: lifetime / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "solar_w".to_string(), value: (current_kw + solar_kw) * 1000.0, unit: "w".to_string() },
            MetricSample { metric: "today_kwh".to_string(), value: today / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "consumption_kw".to_string(), value: consumption_kw, unit: "kw".to_string() },
            MetricSample { metric: "imported_kwh".to_string(), value: imported / 1000.0, unit: "kwh".to_string() },
            MetricSample { metric: "exported_kwh".to_string(), value: exported / 1000.0, unit: "kwh".to_string() },
        ]
    }
}
