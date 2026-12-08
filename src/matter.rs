//! Matter bridge — **skeleton, not yet implemented.**
//!
//! This module exists only so the crate compiles while the Matter bridge is
//! built out. It deliberately references **no** `rs_matter` types yet.
//!
//! Build order (enforced): get a ~50-line skeleton compiling with `cargo check`
//! BEFORE authoring any real bridge code. Every `rs_matter::*` path must be
//! grep-verified against
//! `~/.cargo/registry/src/index.crates.io-*/rs-matter-*-0.5.1/` before it is
//! written, not after an E0432.
//!
//! Reference implementation: the `commissioning_test!` macro in
//! `~/.cargo/registry/src/index.crates.io-*/rs-matter-0.5.1/tests/commissioning.rs`.
//! Note its 16 MiB stack requirement.

use crate::config::MatterConfig;

/// Placeholder entry point. Returns `Ok(())` without starting anything.
pub fn start_matter_bridge(_config: &MatterConfig) -> Result<(), String> {
    Ok(())
}
