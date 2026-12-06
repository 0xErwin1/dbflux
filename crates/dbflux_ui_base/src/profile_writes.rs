//! Saving connection profiles with an answer for the caller.
//!
//! `AppState::add_profile_in_folder` and `update_profile` change the list and
//! the tree at once and hand the storage write to the access writer, returning
//! a [`ProfileSave`](dbflux_app::access_write::ProfileSave). Whether the row
//! was stored is only known when that write completes, so a caller that waits
//! for it registers its callback for the ticket with
//! [`ProfileWriteCompletions::register`], the one entry point; the writer
//! calls it on the foreground with the outcome. With no writer installed the
//! save is `Finished` and there is nothing to register.
//!
//! A failed write is reported to the user by the writer, once. `on_done` is
//! told about it as [`ProfileWriteOutcome::NotStored`] so a caller does not
//! report it again.

use std::collections::HashMap;

use dbflux_app::access_write::{ProfileWriteOutcome, ProfileWriteTicket};
use gpui::App;

pub type Completion = Box<dyn FnOnce(ProfileWriteOutcome, &mut App)>;

/// The callbacks waiting for a connection profile write to complete.
/// Foreground only: the callbacks are not `Send`.
#[derive(Default)]
pub struct ProfileWriteCompletions {
    waiting: HashMap<ProfileWriteTicket, Completion>,
}

impl ProfileWriteCompletions {
    /// Registers the callback that waits for the write of `ticket`.
    pub fn register(&mut self, ticket: ProfileWriteTicket, on_done: Completion) {
        self.waiting.insert(ticket, on_done);
    }

    /// Takes the callback waiting for `ticket`, if any.
    pub(crate) fn take(&mut self, ticket: ProfileWriteTicket) -> Option<Completion> {
        self.waiting.remove(&ticket)
    }
}
