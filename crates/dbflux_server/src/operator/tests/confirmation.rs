//! Typed confirmation through the wire protocol: what the daemon refuses,
//! what it challenges, and every way a confirmation is turned away.

use std::time::Duration;

use dbflux_core::EnvironmentRule;
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, execute_op};

const WRITE: &str = "UPDATE orders SET status = 'shipped' WHERE id = 1";
const OTHER_WRITE: &str = "UPDATE orders SET status = 'lost' WHERE id = 1";
const DANGEROUS: &str = "DELETE FROM orders";

fn typed_environment() -> ProfileSetup {
    ProfileSetup {
        environment_rule: Some(EnvironmentRule::TypedConfirmation),
        ..ProfileSetup::default()
    }
}

fn confirm_op(session: &str, sql: &str, token: &str, phrase: &str) -> Value {
    let mut op = execute_op(session, sql);
    op["confirmation"] = json!({"token": token, "phrase": phrase});
    op
}

/// Runs `sql` unconfirmed and returns the challenge the daemon issued.
async fn challenge_for(peer: &mut Peer, session: &str, sql: &str) -> Value {
    let answer = peer.execute(session, sql).await;
    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(
        answer["confirmation"].is_object(),
        "a challenge is issued: {answer}"
    );
    answer["confirmation"].clone()
}

fn token(challenge: &Value) -> String {
    challenge["token"].as_str().expect("a token").to_string()
}

async fn statement_audit(harness: &Harness) -> Vec<Value> {
    harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_execute_statement"))
        .map(|row| {
            json!({
                "outcome": row.outcome,
                "error_code": row.error_code,
                "details": serde_json::from_str::<Value>(&row.details_json.unwrap_or_default())
                    .unwrap_or(Value::Null),
                "summary": row.summary,
            })
        })
        .collect()
}

#[tokio::test]
async fn the_hello_advertises_typed_confirmation() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let peer = harness.full_peer().await;

    let capabilities = peer.hello["capabilities"].as_array().expect("capabilities");
    assert!(
        capabilities.contains(&json!("typed_confirmation")),
        "{capabilities:?}"
    );
}

#[tokio::test]
async fn an_unconfirmed_statement_gets_a_challenge_and_never_reaches_the_driver() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    assert_eq!(
        challenge["phrase"], "prod-orders",
        "the operator types the profile's name"
    );
    assert_eq!(challenge["reasons"], json!(["environment_confirm_typed"]));
    assert!(challenge["expires_in_ms"].as_u64().expect("a lifetime") > 0);
    assert_eq!(token(&challenge).len(), 32, "128 random bits as hex");
    assert!(
        harness.database.executed().is_empty(),
        "nothing reached the database"
    );
}

#[tokio::test]
async fn the_exact_phrase_with_the_issued_token_runs_the_statement_once_and_is_audited() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    let answer = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert_eq!(answer["environment"], "confirm_typed");
    assert_eq!(harness.database.executed().len(), 1);
    let rows = statement_audit(&harness).await;
    let confirmed: Vec<_> = rows
        .iter()
        .filter(|row| row["details"]["confirmation"] == "confirmed")
        .collect();
    assert_eq!(
        confirmed.len(),
        1,
        "the confirmed execution is audited: {rows:?}"
    );
    assert_eq!(confirmed[0]["outcome"], "success");
    assert!(
        rows.iter()
            .any(|row| row["details"]["confirmation"] == "challenge_issued"
                && row["error_code"] == "confirmation_required"),
        "the refusal that issued the challenge is audited too: {rows:?}"
    );
    assert!(
        !serde_json::to_string(&rows)
            .expect("rows")
            .contains(&token(&challenge)),
        "the token never reaches the audit trail"
    );
}

#[tokio::test]
async fn a_wrong_phrase_is_refused_and_spends_the_token() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for wrong in [
        "",
        "prod-order",
        "PROD-ORDERS",
        " prod-orders",
        "prod-orders ",
    ] {
        let fresh = challenge_for(&mut peer, &session, WRITE).await;
        let answer = peer
            .call(confirm_op(&session, WRITE, &token(&fresh), wrong))
            .await;
        assert_eq!(
            answer["code"], "confirmation_refused",
            "{wrong:?}: {answer}"
        );
        assert!(
            answer["confirmation"].is_object(),
            "the statement can still be confirmed, so a new challenge comes back: {answer}"
        );
        // The refused token is spent even though the right phrase follows.
        let retry = peer
            .call(confirm_op(&session, WRITE, &token(&fresh), "prod-orders"))
            .await;
        assert_eq!(retry["code"], "confirmation_refused", "{wrong:?}: {retry}");
    }
    assert!(
        harness.database.executed().is_empty(),
        "no wrong phrase ran anything"
    );

    let rows = statement_audit(&harness).await;
    assert!(
        rows.iter()
            .any(|row| row["details"]["confirmation"] == "refused:wrong_phrase"),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_token_issued_for_another_statement_is_refused() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    let answer = peer
        .call(confirm_op(
            &session,
            OTHER_WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
    let rows = statement_audit(&harness).await;
    assert!(
        rows.iter()
            .any(|row| row["details"]["confirmation"] == "refused:statement_mismatch"),
        "{rows:?}"
    );

    // Changing anything the request carries is another statement.
    let challenge = challenge_for(&mut peer, &session, WRITE).await;
    let mut altered = confirm_op(&session, WRITE, &token(&challenge), "prod-orders");
    altered["request"]["params"] = json!([{"Int": 7}]);
    let answer = peer.call(altered).await;
    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_token_issued_on_another_session_is_refused() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let first = peer.open_session(&harness.profile_id).await;
    let second = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &first, WRITE).await;

    let answer = peer
        .call(confirm_op(
            &second,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(answer["code"], "confirmation_refused", "{answer}");

    // Another connection cannot even name the session.
    let mut stranger = harness.full_peer().await;
    let answer = stranger
        .call(confirm_op(&first, WRITE, &token(&challenge), "prod-orders"))
        .await;
    assert_eq!(answer["code"], "session_not_found", "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_confirmation_is_good_once() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;
    let first = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(first["type"], "statement_executed", "{first}");

    let replay = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;

    assert_eq!(replay["code"], "confirmation_refused", "{replay}");
    assert_eq!(
        harness.database.executed().len(),
        1,
        "the replay ran nothing"
    );
    let rows = statement_audit(&harness).await;
    assert!(
        rows.iter()
            .any(|row| row["details"]["confirmation"] == "refused:unknown_or_used"),
        "{rows:?}"
    );
}

#[tokio::test]
async fn an_expired_challenge_is_refused() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            confirmation_ttl: Some(Duration::from_millis(100)),
            ..typed_environment()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let answer = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_session_keeps_a_bounded_number_of_challenges_and_drops_the_oldest() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let oldest = challenge_for(&mut peer, &session, "UPDATE t SET a = 0 WHERE id = 0").await;
    for index in 1..9 {
        challenge_for(
            &mut peer,
            &session,
            &format!("UPDATE t SET a = {index} WHERE id = 0"),
        )
        .await;
    }

    let answer = peer
        .call(confirm_op(
            &session,
            "UPDATE t SET a = 0 WHERE id = 0",
            &token(&oldest),
            "prod-orders",
        ))
        .await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_dangerous_statement_is_challenged_and_runs_once_confirmed() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let challenge = challenge_for(&mut peer, &session, DANGEROUS).await;
    assert_eq!(challenge["reasons"], json!(["dangerous:delete_no_where"]));
    assert!(harness.database.executed().is_empty());

    let answer = peer
        .call(confirm_op(
            &session,
            DANGEROUS,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert_eq!(harness.database.executed().len(), 1);
}

#[tokio::test]
async fn a_dangerous_statement_in_a_typed_environment_needs_one_confirmation_for_both_reasons() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let challenge = challenge_for(&mut peer, &session, DANGEROUS).await;

    assert_eq!(
        challenge["reasons"],
        json!(["dangerous:delete_no_where", "environment_confirm_typed"])
    );
    let answer = peer
        .call(confirm_op(
            &session,
            DANGEROUS,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
}

#[tokio::test]
async fn a_statement_that_needs_no_confirmation_runs_without_one() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    let rows = statement_audit(&harness).await;
    assert_eq!(
        rows[0]["details"]["confirmation"], "not_required",
        "{rows:?}"
    );
}

#[tokio::test]
async fn an_environment_that_requires_approval_is_never_satisfied_by_a_confirmation() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            environment_rule: Some(EnvironmentRule::RequireApproval),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, WRITE).await;
    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(
        answer.get("confirmation").is_none(),
        "no challenge is offered for what a confirmation cannot satisfy: {answer}"
    );
    assert!(
        answer["message"]
            .as_str()
            .expect("message")
            .contains("approval"),
        "{answer}"
    );

    let forged = peer
        .call(confirm_op(
            &session,
            WRITE,
            "00000000000000000000000000000000",
            "prod-orders",
        ))
        .await;
    assert_eq!(forged["code"], "confirmation_required", "{forged}");
    assert!(forged.get("confirmation").is_none(), "{forged}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn the_absolute_refusals_stay_absolute_with_a_confirmation_attached() {
    // A read-only profile in a typed-confirmation environment.
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            read_only: true,
            ..typed_environment()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let plain = peer.execute(&session, WRITE).await;
    assert_eq!(
        plain["code"], "read_only",
        "no challenge for what can never run: {plain}"
    );
    assert!(plain.get("confirmation").is_none());
    let forged = peer
        .call(confirm_op(
            &session,
            WRITE,
            "00000000000000000000000000000000",
            "prod-orders",
        ))
        .await;
    assert_eq!(forged["code"], "read_only", "{forged}");

    // An environment that refuses mutations.
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            environment_rule: Some(EnvironmentRule::ReadOnly),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let forged = peer
        .call(confirm_op(
            &session,
            DANGEROUS,
            "00000000000000000000000000000000",
            "prod-orders",
        ))
        .await;
    assert_eq!(forged["code"], "environment_refused", "{forged}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_read_on_a_driver_that_cannot_enforce_read_only_stays_refused() {
    let mut database = FakeDatabase::new();
    database.cannot_enforce_read_only = true;
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let plain = peer.execute(&session, "SELECT 1").await;
    assert_eq!(plain["code"], "read_only_unenforceable", "{plain}");
    let forged = peer
        .call(confirm_op(
            &session,
            "SELECT 1",
            "00000000000000000000000000000000",
            "prod-orders",
        ))
        .await;
    assert_eq!(forged["code"], "read_only_unenforceable", "{forged}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_client_that_did_not_declare_confirmation_gets_the_old_refusal_and_cannot_confirm() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, WRITE).await;
    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(
        answer.get("confirmation").is_none(),
        "an old client gets the shape it always got: {answer}"
    );

    // A client that never declared the capability cannot use it either.
    let mut declared = harness.full_peer().await;
    let session_two = declared.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut declared, &session_two, WRITE).await;
    let smuggled = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(smuggled["code"], "confirmation_refused", "{smuggled}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_renamed_profile_invalidates_the_phrase_the_challenge_asked_for() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    {
        let mut profiles = harness.server.state.profile_manager.write().await;
        let id = harness.profile_id.parse().expect("a uuid");
        let mut renamed = profiles.find_by_id(id).expect("the profile").clone();
        renamed.name = "renamed".to_string();
        profiles.update(renamed);
    }
    let answer = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn a_requirement_only_the_driver_sees_challenges_again_for_the_whole_set() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let sql = format!(
        "UPDATE orders SET status = 'x' WHERE id = 1 {}",
        super::harness::DRIVER_ONLY_DANGER
    );

    // Before the connection only the environment is known.
    let first = challenge_for(&mut peer, &session, &sql).await;
    assert_eq!(first["reasons"], json!(["environment_confirm_typed"]));

    // The confirmation covers what the operator was shown, not what the driver
    // then finds: the statement is challenged again, with everything it needs.
    let answer = peer
        .call(confirm_op(&session, &sql, &token(&first), "prod-orders"))
        .await;
    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    let second = &answer["confirmation"];
    assert_eq!(
        second["reasons"],
        json!(["dangerous:alter", "environment_confirm_typed"])
    );
    assert!(harness.database.executed().is_empty(), "nothing ran yet");

    let answer = peer
        .call(confirm_op(&session, &sql, &token(second), "prod-orders"))
        .await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert_eq!(harness.database.executed().len(), 1);
}
