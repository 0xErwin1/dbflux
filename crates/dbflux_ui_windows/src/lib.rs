//! Connection manager, settings, and shared SSH UI for DBFlux.
//!
//! This crate holds the windows subsystem extracted from `dbflux_ui`:
//! the Connection Manager window, the Settings window, and shared SSH
//! authentication UI helpers.

#![recursion_limit = "2048"]

pub mod connection_manager;
pub mod settings;
mod ssh_host_key_banner;
pub mod ssh_host_picker;
pub mod ssh_shared;

mod environment_labels;
#[cfg(test)]
mod keyboard_coverage;
mod labels;
mod style_guardrails;
mod tokens;
