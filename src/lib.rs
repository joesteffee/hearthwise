//! Hearthwise library: home-automation controller for the Hearthwise house network.
//!
//! Exposes the full set of crate modules as a library so integration tests in
//! `tests/` can exercise the pieces without spawning the binary.

// The Matter bridge's chained handler nests one type per cluster kind, which
// needs more recursion depth than the default while rustc computes layout.
#![recursion_limit = "256"]

pub mod api;
pub mod automations;
pub mod config;
pub mod db;
pub mod entities;
pub mod history;
pub mod homekit;
pub mod mcp;
pub mod mqtt;
pub mod modules;
pub mod ramps;
pub mod web;
pub mod matter;
