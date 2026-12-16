use std::sync::Arc;

use super::{SessionState, Sessions};

#[test]
fn a_session_is_reachable_by_its_profile_id_while_it_lives() {
    let sessions = Sessions::new();
    let id = uuid::Uuid::new_v4();
    let state = Arc::new(SessionState::default());
    sessions.register(id, &state);

    assert!(sessions.get(id).is_some());
    drop(state);
    assert!(sessions.get(id).is_none());
}

#[test]
fn confirming_with_nothing_pending_is_refused() {
    assert_eq!(
        SessionState::default().confirm("x").unwrap_err(),
        super::ConfirmError::NothingPending
    );
}

fn challenge_with(reasons: &[&str]) -> dbflux_ipc::daemon_socket::ConfirmationChallenge {
    dbflux_ipc::daemon_socket::ConfirmationChallenge {
        token: "t".to_string(),
        phrase: "shop-eu".to_string(),
        reasons: reasons.iter().map(|reason| reason.to_string()).collect(),
        expires_in_ms: 60_000,
    }
}

#[test]
fn the_dangerous_kind_is_read_from_the_machines_reason() {
    use dbflux_core::DangerousQueryKind;

    let state = SessionState::default();
    for (reason, kind) in [
        (
            "dangerous:delete_no_where",
            DangerousQueryKind::DeleteNoWhere,
        ),
        ("dangerous:drop", DangerousQueryKind::Drop),
        (
            "dangerous:mongo_aggregate_write",
            DangerousQueryKind::MongoAggregateWrite,
        ),
    ] {
        state.record_challenge("x", challenge_with(&["environment_confirm_typed", reason]));
        assert_eq!(
            state.pending_challenge().unwrap().dangerous_kind(),
            Some(kind),
            "{reason}"
        );
    }
}

#[test]
fn an_environment_only_challenge_and_an_unknown_kind_name_no_kind() {
    let state = SessionState::default();

    state.record_challenge("x", challenge_with(&["environment_confirm_typed"]));
    assert_eq!(state.pending_challenge().unwrap().dangerous_kind(), None);

    state.record_challenge("x", challenge_with(&["dangerous:a_kind_from_the_future"]));
    assert_eq!(state.pending_challenge().unwrap().dangerous_kind(), None);
}

#[test]
fn dismissing_a_challenge_leaves_nothing_to_answer() {
    let state = SessionState::default();
    state.record_challenge("x", challenge_with(&[]));

    state.dismiss_challenge();

    assert_eq!(
        state.confirm("shop-eu").unwrap_err(),
        super::ConfirmError::NothingPending
    );
}
