//! Saving auth profiles with an answer for the caller.
//!
//! `AppState::add_auth_profile` and `update_auth_profile` change the list at
//! once and hand the storage write to the access writer. Whether the secret
//! fields reached the OS keyring is only known when that write completes, so
//! these entry points take an `on_done` that the writer calls on the
//! foreground with the outcome, after the row write and the keyring steps.
//! With no writer installed the write runs here and `on_done` is called before
//! the function returns.
//!
//! A failed row write is reported to the user by the writer, once. `on_done`
//! is told about it as [`AuthWriteOutcome::RowNotStored`] so a caller does not
//! report it again.

use std::collections::HashMap;

use dbflux_app::AppState;
use dbflux_app::access_write::{AuthProfileSave, AuthWriteOutcome, AuthWriteTicket};
use dbflux_core::AuthProfile;
use gpui::{App, Entity};

use crate::app_state_entity::AppStateEntity;

type Completion = Box<dyn FnOnce(AuthWriteOutcome, &mut App)>;

/// The callbacks waiting for an auth profile write to complete. Foreground
/// only: the callbacks are not `Send`.
#[derive(Default)]
pub struct AuthWriteCompletions {
    waiting: HashMap<AuthWriteTicket, Completion>,
}

impl AuthWriteCompletions {
    /// Takes the callback waiting for `ticket`, if any.
    pub(crate) fn take(&mut self, ticket: AuthWriteTicket) -> Option<Completion> {
        self.waiting.remove(&ticket)
    }
}

/// Adds `profile` to the stored auth profiles. The list has it when this
/// returns; `on_done` runs once the row write and the keyring writes it
/// depends on are done.
pub fn add_auth_profile(
    app_state: &Entity<AppStateEntity>,
    profile: AuthProfile,
    cx: &mut App,
    on_done: impl FnOnce(AuthWriteOutcome, &mut App) + 'static,
) {
    request(
        app_state,
        cx,
        |state| state.add_auth_profile(profile),
        on_done,
    );
}

/// Updates the stored auth profile with the id of `profile`. See
/// [`add_auth_profile`].
pub fn update_auth_profile(
    app_state: &Entity<AppStateEntity>,
    profile: AuthProfile,
    cx: &mut App,
    on_done: impl FnOnce(AuthWriteOutcome, &mut App) + 'static,
) {
    request(
        app_state,
        cx,
        |state| state.update_auth_profile(profile),
        on_done,
    );
}

fn request(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    save: impl FnOnce(&mut AppState) -> AuthProfileSave,
    on_done: impl FnOnce(AuthWriteOutcome, &mut App) + 'static,
) {
    match app_state.update(cx, |state, _| save(&mut state.inner)) {
        AuthProfileSave::Finished(outcome) => on_done(outcome, cx),
        AuthProfileSave::Deferred(ticket) => {
            app_state.update(cx, |state, _| {
                state
                    .auth_write_completions
                    .waiting
                    .insert(ticket, Box::new(on_done));
            });
        }
    }
}
