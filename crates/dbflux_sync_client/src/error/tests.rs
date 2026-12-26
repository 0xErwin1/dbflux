use std::time::Duration;

use dbflux_sync_protocol::{Hash, Head};

use super::{ApiError, Moved, NetworkFault, Refusal, ServerFault, from_answer};

fn answer(status: u16, code: &str) -> ApiError {
    from_answer(status, None, format!(r#"{{"error":"{code}"}}"#).as_bytes())
}

#[test]
fn each_code_says_what_to_do_next() {
    let wait = |status| ApiError::Wait {
        retry_after: None,
        status,
    };
    let refused = ApiError::Refused;
    let cases = [
        (400, "malformed", refused(Refusal::Malformed)),
        (
            400,
            "body_unreadable",
            ApiError::Network(NetworkFault::Interrupted),
        ),
        (401, "session_required", ApiError::SessionEnded),
        (401, "login_failed", ApiError::LoginFailed),
        (403, "not_allowed", refused(Refusal::NotAllowed)),
        (403, "invite_invalid", refused(Refusal::InviteInvalid)),
        (404, "not_found", refused(Refusal::NotFound)),
        (
            408,
            "request_timeout",
            ApiError::Network(NetworkFault::Timeout),
        ),
        (409, "already_exists", refused(Refusal::AlreadyExists)),
        (413, "body_too_large", refused(Refusal::BodyTooLarge)),
        (422, "rejected", refused(Refusal::Rejected)),
        (422, "space_full", refused(Refusal::SpaceFull)),
        (422, "account_full", refused(Refusal::AccountFull)),
        (429, "too_many_requests", wait(429)),
        (500, "internal", wait(500)),
        (503, "database_unavailable", wait(503)),
        (503, "busy", wait(503)),
    ];

    for (status, code, expected) in cases {
        assert_eq!(answer(status, code), expected, "{status} {code}");
    }
}

#[test]
fn a_moved_head_carries_where_to_pull_to() {
    let head = Head {
        seq: 7,
        hash: Hash::new([1; 32]),
    };
    for (code, moved) in [
        ("head_moved", Moved::Appended),
        ("space_head_moved", Moved::SpaceChain),
    ] {
        let body = serde_json::json!({"error": code, "head": head}).to_string();

        assert_eq!(
            from_answer(409, None, body.as_bytes()),
            ApiError::PullFirst { moved, head }
        );
        assert_eq!(
            answer(409, code),
            ApiError::Server(ServerFault::Status(409))
        );
    }
}

#[test]
fn the_lists_of_a_refusal_are_kept() {
    let id = "11111111-1111-1111-1111-111111111111";
    let body = format!(
        r#"{{"error":"recovery_keys_missing","missing_keys":[{{"space_id":"{id}","key_ids":["{id}"]}}]}}"#
    );
    let ApiError::Refused(Refusal::RecoveryKeysMissing(keys)) =
        from_answer(422, None, body.as_bytes())
    else {
        panic!("not the refusal");
    };
    assert_eq!((keys.len(), keys[0].key_ids.len()), (1, 1));

    let body = format!(r#"{{"error":"key_in_use","records_left":30,"record_ids":["{id}"]}}"#);
    let ApiError::Refused(Refusal::KeyInUse {
        records_left,
        record_ids,
    }) = from_answer(422, None, body.as_bytes())
    else {
        panic!("not the refusal");
    };
    assert_eq!((records_left, record_ids.len()), (30, 1));
}

#[test]
fn an_unknown_answer_is_a_fault_of_the_server() {
    let fault = |status| ApiError::Server(ServerFault::Status(status));

    assert_eq!(answer(401, "some_new_code"), fault(401));
    assert_eq!(answer(200, "session_required"), fault(200));
    assert_eq!(answer(500, "session_required"), fault(500));
    for body in ["", "<html>nginx</html>", "[]", r#"{"error":5}"#] {
        assert_eq!(
            from_answer(401, None, body.as_bytes()),
            fault(401),
            "{body}"
        );
    }
    assert_eq!(
        from_answer(302, None, b""),
        ApiError::Server(ServerFault::Redirect)
    );
}

#[test]
fn retry_after_is_read_and_bounded() {
    let waits = |header| match from_answer(429, header, br#"{"error":"too_many_requests"}"#) {
        ApiError::Wait { retry_after, .. } => retry_after,
        other => panic!("{other}"),
    };

    assert_eq!(waits(Some("7")), Some(Duration::from_secs(7)));
    assert_eq!(waits(Some("999999999999")), Some(Duration::from_secs(3600)));
    assert_eq!(waits(Some("Fri, 31 Dec 2027 23:59:59 GMT")), None);
    assert_eq!(waits(Some("-1")), None);
    assert_eq!(waits(None), None);
}

#[test]
fn no_error_repeats_what_the_server_sent() {
    let secret = "someone@example.com";

    for body in [
        format!(r#"{{"error":"{secret}"}}"#),
        format!(r#"{{"error":"rejected","{secret}":1}}"#),
        secret.to_owned(),
    ] {
        let error = from_answer(422, None, body.as_bytes());

        assert!(!format!("{error} {error:?}").contains(secret));
    }
}

#[test]
fn an_answer_the_api_does_not_name_keeps_its_status() {
    for (status, body) in [(502, "a proxy"), (409, r#"{"error":"unheard_of"}"#)] {
        assert_eq!(
            from_answer(status, None, body.as_bytes()),
            ApiError::Server(ServerFault::Status(status))
        );
    }
}
