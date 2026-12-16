use super::sanitize;

#[test]
fn sanitizing_removes_controls_and_bidi_overrides_and_bounds_the_length() {
    assert_eq!(sanitize("a\u{7}b\u{202e}c"), "a b c");
    assert_eq!(sanitize(&"x".repeat(1000)).chars().count(), 400);
}
