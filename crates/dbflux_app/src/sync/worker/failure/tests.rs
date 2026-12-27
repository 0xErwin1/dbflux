use std::time::Duration;

use dbflux_storage::error::StorageError;
use dbflux_sync_client::{ApiError, FlowError, StoreError};

use super::{Failure, Fault};
use crate::sync::worker::StoppedReason;

fn of(error: impl Into<Fault>) -> Failure {
    error.into().failure
}

#[test]
fn a_store_that_changed_is_opened_again() {
    assert_eq!(of(StoreError::Changed), Failure::Reopen);
}

#[test]
fn keys_that_a_rotation_has_not_given_yet_count_as_the_network() {
    assert_eq!(of(FlowError::KeysNotHeld(Vec::new())), Failure::Offline);
}

#[test]
fn what_the_server_asks_to_wait_is_kept() {
    let asked = Some(Duration::from_secs(30));

    assert_eq!(
        of(FlowError::Api(ApiError::Wait {
            retry_after: asked,
            status: 503
        })),
        Failure::Server {
            wait: asked,
            status: Some(503)
        }
    );
}

#[test]
fn a_database_that_fails_is_tried_again_and_what_cannot_be_read_waits() {
    let busy = StoreError::Failed("database is locked".to_owned());
    let newer = StorageError::TrackingNewerFormat { found: 99 };
    let unreadable = StoreError::Unreadable("newer".to_owned());
    let waits = Failure::Stop(StoppedReason::Storage);

    assert_eq!(of(busy), Failure::Storage);
    assert_eq!(of(newer), waits);
    assert_eq!(of(unreadable), waits);
}

#[test]
fn what_another_try_can_end_is_tried_again() {
    for error in [
        FlowError::StillChanging,
        FlowError::InProgress,
        FlowError::Leaving,
        FlowError::Api(ApiError::SessionEnded),
    ] {
        assert_eq!(of(error.clone()), Failure::Offline, "{error}");
    }

    // The server answers, and has no room for the keys.
    let refused = Failure::Server {
        wait: None,
        status: None,
    };
    assert_eq!(of(FlowError::RotationPending), refused);
}
