use super::sanitize;

#[test]
fn sanitizing_removes_controls_and_bidi_overrides_and_bounds_the_length() {
    assert_eq!(sanitize("a\u{7}b\u{202e}c"), "a b c");
    assert_eq!(sanitize(&"x".repeat(1000)).chars().count(), 400);
}

#[test]
fn a_login_required_reply_is_the_typed_error_with_the_auth_profile() {
    let error = super::login_required("team\u{202e}");

    assert!(
        matches!(&error, dbflux_core::DbError::LoginRequired { profile_name } if profile_name == "team"),
        "{error:?}"
    );
}

#[test]
fn a_failed_connect_does_not_blame_the_database_for_what_it_did_not_reach() {
    let error = super::server_error(
        "box",
        dbflux_ipc::daemon_socket::error_code::CONNECT_FAILED,
        "Connection failed: Could not reach AWS",
    );

    let text = error.to_string();
    assert!(text.contains("box could not connect: "), "{text}");
    assert!(!text.contains("reach the database"), "{text}");
}
