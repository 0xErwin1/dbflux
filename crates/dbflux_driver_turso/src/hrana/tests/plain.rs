//! The desktop policy reaches an `http://` endpoint, as a local `sqld` is.

use dbflux_egress_http::EgressPolicy;
use serde_json::json;

use crate::hrana::testing::{answer, body_of_bytes, done, serve_plain};
use crate::hrana::{Database, Statement};

#[test]
fn the_desktop_policy_runs_a_batch_over_plain_http_with_the_token() {
    let reply = body_of_bytes(&answer(None, &[done(2)], true));
    let (url, received) = serve_plain(vec![reply]);

    let results = Database::new(
        &url,
        Some("tok".to_string().into()),
        &EgressPolicy::desktop(),
    )
    .unwrap()
    .connect()
    .batch(vec![Statement::new("DELETE FROM t", Vec::new())])
    .unwrap();

    assert_eq!(results[0].rows_affected, 2);
    let request = received.lock().unwrap()[0].clone();
    assert!(
        request.starts_with("POST /v3/pipeline HTTP/1.1"),
        "{request}"
    );
    assert!(
        request.to_lowercase().contains("authorization: bearer tok"),
        "{request}"
    );
    assert!(request.contains(&json!({"type": "get_autocommit"}).to_string()));
}
