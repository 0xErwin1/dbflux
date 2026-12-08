//! Headless (no GPUI) access to the application layer.
//!
//! Opens the same `AppState` the desktop app uses, resolves saved profiles by
//! name or id and connects them without ever prompting: every prompt the GUI
//! would show becomes a [`HeadlessError::PromptRequired`].

mod connect;
mod error;
pub mod execute;
mod keyring;
mod open;
mod profile;
mod secrets;

#[cfg(test)]
mod tests;

pub use connect::{HeadlessConnectOptions, connect};
pub use error::{HeadlessError, PromptKind};
pub use execute::{
    ExecuteError, ExecuteMode, ExecuteOutcome, ExecuteRequest, PolicyRefusal, StatementResult,
    execute,
};
pub use open::{open_app_state, open_app_state_with_runtime};
pub use profile::resolve_profile;
pub use secrets::{SecretRegistry, scrub_values};
