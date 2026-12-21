//! Administering a connection that lives on a linked machine from its row
//! menu (11, 12): removing it with the secrets stored for it, and replacing
//! one of those secrets.
//!
//! The machine decides what is allowed and says why when it refuses; these
//! dialogs only collect the operator's input, show what the machine says the
//! operation touches, and report the machine's answer. A request survives its
//! dialog: closing the dialog while the machine works does not stop the work,
//! and the answer arrives as a notification.

mod remove;
mod remove_view;
mod replace;
mod replace_view;
mod shared;

#[cfg(test)]
mod tests;

pub use remove::RemoveRemoteProfileDialog;
pub use replace::ReplaceRemoteSecretDialog;
pub use shared::{AdminTarget, RemoteAdminEvent};
