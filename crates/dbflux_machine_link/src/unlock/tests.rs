use std::time::{Duration, Instant};

use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorReply, StoreState, error_code};

use super::*;

fn status(state: StoreState) -> OperatorReply {
    OperatorReply::StoreStatus {
        state,
        started_at_epoch_ms: 1_000,
        unavailable_profiles: 3,
        agent_calls_refused: 2,
    }
}

#[test]
fn a_status_reply_becomes_a_view() {
    let view = StoreView::from_reply(&status(StoreState::Locked)).expect("a status");

    assert_eq!(view.state, StoreState::Locked);
    assert_eq!(view.started_at_epoch_ms, 1_000);
    assert_eq!(view.unavailable_profiles, 3);
    assert_eq!(view.agent_calls_refused, 2);
}

#[test]
fn any_other_reply_is_not_a_view() {
    assert!(StoreView::from_reply(&OperatorReply::StoreUnlocked).is_none());
}

#[test]
fn a_pushed_change_keeps_the_start_time_and_takes_the_new_counts() {
    let mut view = StoreView::from_reply(&status(StoreState::Locked)).expect("a status");

    let changed = view.apply(&OperatorEvent::StoreStatusChanged {
        state: StoreState::Unlocked,
        unavailable_profiles: 0,
        agent_calls_refused: 2,
    });

    assert!(changed);
    assert_eq!(view.state, StoreState::Unlocked);
    assert_eq!(view.unavailable_profiles, 0);
    assert_eq!(view.started_at_epoch_ms, 1_000);
}

#[test]
fn an_event_about_something_else_leaves_the_view_alone() {
    let mut view = StoreView::from_reply(&status(StoreState::Locked)).expect("a status");
    let before = view.clone();

    assert!(!view.apply(&OperatorEvent::Unknown));

    assert_eq!(view, before);
}

fn refused(code: &str, attempts_left: u32, retry_after_ms: u64) -> OperatorReply {
    OperatorReply::UnlockRefused {
        code: code.to_string(),
        message: "refused".to_string(),
        attempts_left,
        retry_after_ms,
    }
}

fn error(code: &str) -> OperatorReply {
    OperatorReply::Error {
        code: code.to_string(),
        message: "the machine said no".to_string(),
        confirmation: None,
        file_kind: None,
    }
}

#[test]
fn a_prompt_starts_idle_and_can_submit() {
    let prompt = UnlockPrompt::new();

    assert_eq!(*prompt.phase(), UnlockPhase::Idle);
    assert!(prompt.can_submit(Instant::now()));
}

#[test]
fn submitting_blocks_a_second_submit_until_the_answer_arrives() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();

    prompt.begin(now);

    assert_eq!(*prompt.phase(), UnlockPhase::Submitting);
    assert!(!prompt.can_submit(now));
}

#[test]
fn a_wrong_passphrase_reports_the_attempts_the_server_counted() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&refused(error_code::WRONG_PASSPHRASE, 2, 0), now);

    assert_eq!(
        *prompt.phase(),
        UnlockPhase::WrongPassphrase { attempts_left: 2 }
    );
    assert!(prompt.can_submit(now));
}

#[test]
fn a_throttled_unlock_counts_down_from_the_servers_retry_after() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&refused(error_code::UNLOCK_THROTTLED, 0, 24_000), now);

    assert_eq!(prompt.retry_seconds(now), Some(24));
    assert_eq!(
        prompt.retry_seconds(now + Duration::from_millis(500)),
        Some(24)
    );
    assert_eq!(
        prompt.retry_seconds(now + Duration::from_secs(10)),
        Some(14)
    );
    assert!(!prompt.can_submit(now + Duration::from_secs(10)));
}

#[test]
fn a_throttled_prompt_can_submit_again_when_the_wait_is_over() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);
    prompt.finish(&refused(error_code::UNLOCK_THROTTLED, 0, 24_000), now);

    let later = now + Duration::from_secs(24);

    assert_eq!(prompt.retry_seconds(later), None);
    assert!(prompt.can_submit(later));
}

#[test]
fn the_countdown_never_reads_zero_before_it_ends() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);
    prompt.finish(&refused(error_code::UNLOCK_THROTTLED, 0, 1_200), now);

    assert_eq!(
        prompt.retry_seconds(now + Duration::from_millis(1_100)),
        Some(1)
    );
}

#[test]
fn an_audit_failure_is_its_own_phase_and_keeps_the_machines_message() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&error(error_code::AUDIT_UNAVAILABLE), now);

    assert_eq!(
        *prompt.phase(),
        UnlockPhase::AuditUnavailable {
            message: "the machine said no".to_string()
        }
    );
    assert!(prompt.can_submit(now));
}

#[test]
fn a_missing_store_is_its_own_phase() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&error(error_code::STORE_NOT_INITIALIZED), now);

    assert_eq!(*prompt.phase(), UnlockPhase::NotInitialized);
}

#[test]
fn an_unlock_reply_unlocks_the_prompt() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&OperatorReply::StoreUnlocked, now);

    assert_eq!(*prompt.phase(), UnlockPhase::Unlocked);
}

#[test]
fn any_other_failure_keeps_its_code_and_message() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.finish(&error(error_code::INTERNAL), now);

    assert_eq!(
        *prompt.phase(),
        UnlockPhase::Failed {
            detail: "internal: the machine said no".to_string()
        }
    );
}

#[test]
fn a_request_that_never_reached_the_machine_is_a_failure_with_its_text() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);

    prompt.fail("the machine is not connected".to_string());

    assert_eq!(
        *prompt.phase(),
        UnlockPhase::Failed {
            detail: "the machine is not connected".to_string()
        }
    );
    assert!(prompt.can_submit(now));
}

#[test]
fn a_pushed_status_moves_the_prompt_without_a_refresh() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();

    prompt.store_changed(StoreState::NotInitialized);
    assert_eq!(*prompt.phase(), UnlockPhase::NotInitialized);

    prompt.store_changed(StoreState::Locked);
    assert_eq!(*prompt.phase(), UnlockPhase::Idle);
    assert!(prompt.can_submit(now));

    prompt.store_changed(StoreState::Unlocked);
    assert_eq!(*prompt.phase(), UnlockPhase::Unlocked);
}

#[test]
fn a_pushed_locked_status_does_not_clear_a_wrong_passphrase_message() {
    let now = Instant::now();
    let mut prompt = UnlockPrompt::new();
    prompt.begin(now);
    prompt.finish(&refused(error_code::WRONG_PASSPHRASE, 2, 0), now);

    prompt.store_changed(StoreState::Locked);

    assert_eq!(
        *prompt.phase(),
        UnlockPhase::WrongPassphrase { attempts_left: 2 }
    );
}

fn names(of: &[&str]) -> Vec<String> {
    of.iter().map(|name| (*name).to_string()).collect()
}

#[test]
fn the_machines_count_decides_and_the_names_show_only_when_they_account_for_it() {
    let all = Waiting::new(Some(2), names(&["staging-pg", "staging-redis"]));
    assert_eq!(all.count, 2);
    assert_eq!(all.names, names(&["staging-pg", "staging-redis"]));

    let partial = Waiting::new(Some(3), names(&["staging-pg", "staging-redis"]));
    assert_eq!(partial.count, 3);
    assert!(
        partial.names.is_empty(),
        "two names do not account for three"
    );

    let none = Waiting::new(Some(0), names(&["staging-pg"]));
    assert_eq!(none.count, 0);
    assert!(none.names.is_empty());
}

#[test]
fn without_a_report_the_listing_is_the_count() {
    let waiting = Waiting::new(None, names(&["staging-pg"]));

    assert_eq!(waiting.count, 1);
    assert_eq!(waiting.names, names(&["staging-pg"]));
}

#[test]
fn the_count_from_before_the_store_opened_survives_the_report_that_it_opened() {
    let mut prompt = UnlockPrompt::new();
    let mut view = StoreView::from_reply(&status(StoreState::Locked)).expect("a status");
    prompt.observe(&view);
    assert_eq!(prompt.waiting_while_locked(), Some(3));

    view.apply(&OperatorEvent::StoreStatusChanged {
        state: StoreState::Unlocked,
        unavailable_profiles: 0,
        agent_calls_refused: 2,
    });
    prompt.observe(&view);

    assert_eq!(prompt.waiting_while_locked(), Some(3));
    assert_eq!(*prompt.phase(), UnlockPhase::Unlocked);
}
