use dbflux_driver_remote::{AuditNoticeSink, AuditUnavailable};
use futures::StreamExt as _;

use super::AuditNotices;

fn unaudited(detail: &str) -> AuditUnavailable {
    AuditUnavailable {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        detail: detail.to_string(),
    }
}

#[test]
fn an_unaudited_action_reaches_the_place_that_shows_the_notices() {
    let notices = AuditNotices::new();
    let mut shown = notices.take().expect("the notices");

    notices.audit_unavailable(unaudited("not written"));

    assert_eq!(
        futures::executor::block_on(shown.next()),
        Some(unaudited("not written"))
    );
}

#[test]
fn the_notices_can_be_taken_by_one_place_only() {
    let notices = AuditNotices::new();

    assert!(notices.take().is_some());
    assert!(notices.take().is_none());
}

#[test]
fn a_notice_nobody_can_show_is_not_kept_for_later() {
    let notices = AuditNotices::new();

    notices.audit_unavailable(unaudited("before anyone listens"));
    let mut shown = notices.take().expect("the notices");

    notices.audit_unavailable(unaudited("after"));
    assert_eq!(
        futures::executor::block_on(shown.next()),
        Some(unaudited("after"))
    );
}
