use std::time::Duration;

use dbflux_sync_client::{ApiError, FlowError, StoreError};

use super::{Failure, Fault};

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
        of(FlowError::Api(ApiError::Wait { retry_after: asked })),
        Failure::Server(asked)
    );
}
