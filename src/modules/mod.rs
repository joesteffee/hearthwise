//! Built-in device modules: power, solar, envoy.
//!
//! Each module registers a set of known entities (created as placeholders
//! with state `unknown`; MQTT/state updates fill them in) and computes a set
//! of rolled-up metric samples (e.g. `power_w`, `energy_kwh`) on demand.

pub mod envoy;
pub mod power;
pub mod solar;

use crate::config::Config;
use crate::entities::{Entity, EntityPlatform, Entities};

/// Spec for a single entity a module knows about.
#[derive(Debug, Clone)]
pub struct ModuleSpec {
    pub id: &'static str,
    pub display_name: &'static str,
    pub unit: &'static str,
}

/// A single rolled-up metric sample emitted by a module.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MetricSample {
    pub metric: String,
    pub value: f64,
    pub unit: String,
}

/// A module registers entities and computes metrics from the registry.
pub trait Module: Send + Sync {
    fn name(&self) -> &'static str;
    fn entities(&self) -> &'static [ModuleSpec];
    fn snapshot(&self, registry: &Entities) -> Vec<MetricSample>;
}

/// All enabled modules, in a stable order.
pub fn enabled_modules(config: &Config) -> Vec<Box<dyn Module>> {
    let mut out: Vec<Box<dyn Module>> = Vec::new();
    if config.modules.power {
        out.push(Box::new(power::PowerModule));
    }
    if config.modules.solar {
        out.push(Box::new(solar::SolarModule));
    }
    if config.modules.envoy {
        out.push(Box::new(envoy::EnvoyModule));
    }
    out
}

/// Seed the registry with this module's declared entities so they exist
/// (and can be commanded) before the first MQTT message arrives.
pub fn register_entities(registry: &Entities, module: &dyn Module) {
    for spec in module.entities() {
        let mut entity = Entity::new(spec.id, spec.display_name, EntityPlatform::Module);
        entity.unit = Some(spec.unit.to_string());
        registry.upsert(entity);
    }
}

/// Value lookup helper used by every module (numeric attr on an entity,
/// or None when unknown/missing).
pub fn numeric_of(registry: &Entities, id: &str) -> Option<f64> {
    registry.get(id).and_then(|e| e.numeric_value())
}
