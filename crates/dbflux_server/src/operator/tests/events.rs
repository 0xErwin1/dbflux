//! Push events on the operator connection: unsolicited `event` frames, only to
//! the connections that declared `push_events`, in order, bounded per
//! connection and never carrying more than a summary.

use std::time::Duration;

use dbflux_approval::ExecutionPlan;
use dbflux_core::ExecutionClassification;
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, STORE_PASSPHRASE};
use crate::operator::events::Subscription;

const PLANTED_SECRET: &str = "do-not-leak-this-secret-value";

/// A harness whose event poll runs every few milliseconds.
async fn harness() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            event_poll: Some(Duration::from_millis(15)),
            via_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

fn plan(tool: &str) -> ExecutionPlan {
    ExecutionPlan {
        connection_id: "11111111-1111-1111-1111-111111111111".to_string(),
        actor_id: "an-agent".to_string(),
        tool_id: tool.to_string(),
        classification: ExecutionClassification::Write,
        payload: json!({
            "password": PLANTED_SECRET,
            "sql": format!("update users set token = '{PLANTED_SECRET}' where id = 1"),
        }),
    }
}

/// Queues `tool` as an agent would, returning the pending id.
async fn queue(harness: &Harness, tool: &str, expires_at: Option<i64>) -> String {
    let runtime = harness.server.state.runtime.read().await;
    runtime
        .approval_service()
        .store()
        .create_pending(&plan(tool), expires_at)
        .expect("queue the execution")
        .id
        .to_string()
}

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after the epoch")
            .as_millis(),
    )
    .expect("fits")
}

async fn event_peer(harness: &Harness) -> Peer {
    harness.full_peer().await
}

fn is_event(frame: &Value) -> bool {
    frame["type"] == "event"
}

#[tokio::test]
async fn the_hello_advertises_push_events() {
    let harness = harness().await;
    let peer = event_peer(&harness).await;

    let capabilities = peer.hello["capabilities"].as_array().expect("a list");
    assert!(
        capabilities.contains(&json!("push_events")),
        "{capabilities:?}"
    );
}

#[tokio::test]
async fn an_approval_queued_after_the_hello_is_pushed_with_its_summary_and_nothing_more() {
    let harness = harness().await;
    let mut peer = event_peer(&harness).await;

    let pending_id = queue(&harness, "update_records", None).await;
    let frame = peer.next_event().await;

    assert!(is_event(&frame), "{frame}");
    assert!(
        frame.get("id").is_none(),
        "an event answers nothing: {frame}"
    );
    assert_eq!(frame["event"], "approval_pending", "{frame}");
    assert_eq!(frame["sequence"], 1, "{frame}");
    assert_eq!(frame["lost"], 0, "{frame}");
    assert_eq!(frame["approval"]["pending_id"], pending_id, "{frame}");
    assert_eq!(frame["approval"]["tool_id"], "update_records", "{frame}");
    assert_eq!(frame["approval"]["actor_id"], "an-agent", "{frame}");
    assert_eq!(frame["approval"]["classification"], "Write", "{frame}");
    assert_eq!(frame["approval"]["status"], "pending", "{frame}");
    assert!(
        !frame.to_string().contains(PLANTED_SECRET),
        "no secret and no statement travels in an event: {frame}"
    );
    assert!(frame["approval"].get("payload").is_none(), "{frame}");
}

#[tokio::test]
async fn approvals_that_were_already_pending_at_the_hello_are_not_announced() {
    let harness = harness().await;
    let before = queue(&harness, "drop_table", None).await;
    let mut peer = event_peer(&harness).await;

    let after = queue(&harness, "delete_records", None).await;
    let frame = peer.next_event().await;

    assert_eq!(frame["approval"]["pending_id"], after, "{frame}");
    let listed = peer.call(json!({"op": "list_pending_approvals"})).await;
    assert!(
        listed["pending"]
            .as_array()
            .expect("a list")
            .iter()
            .any(|entry| entry["pending_id"] == before),
        "the earlier one is read with a list, not an event: {listed}"
    );
}

#[tokio::test]
async fn a_decision_is_pushed_to_every_connection_in_order() {
    let harness = harness().await;
    let mut deciding = event_peer(&harness).await;
    let mut watching = event_peer(&harness).await;
    let pending_id = queue(&harness, "update_records", None).await;
    for peer in [&mut deciding, &mut watching] {
        let frame = peer.next_event().await;
        assert_eq!(frame["event"], "approval_pending", "{frame}");
    }

    let answer = deciding
        .call(json!({"op": "approve_execution", "pending_id": pending_id}))
        .await;
    assert_eq!(answer["type"], "execution_decided", "{answer}");

    for peer in [&mut deciding, &mut watching] {
        let frame = peer.next_event().await;
        assert_eq!(frame["event"], "approval_decided", "{frame}");
        assert_eq!(frame["sequence"], 2, "{frame}");
        assert_eq!(frame["approval"]["pending_id"], pending_id, "{frame}");
        assert_eq!(frame["approval"]["status"], "approved", "{frame}");
    }
}

#[tokio::test]
async fn a_rejection_is_pushed_as_decided_with_its_status() {
    let harness = harness().await;
    let mut peer = event_peer(&harness).await;
    let pending_id = queue(&harness, "update_records", None).await;
    peer.next_event().await;

    peer.call(json!({"op": "reject_execution", "pending_id": pending_id, "reason": "no"}))
        .await;

    let frame = peer.next_event().await;
    assert_eq!(frame["event"], "approval_decided", "{frame}");
    assert_eq!(frame["approval"]["status"], "rejected", "{frame}");
    assert!(
        !frame.to_string().contains("\"no\""),
        "the reason stays out: {frame}"
    );
}

#[tokio::test]
async fn an_approval_that_reaches_its_deadline_is_pushed_as_expired() {
    let harness = harness().await;
    let mut peer = event_peer(&harness).await;
    let pending_id = queue(&harness, "update_records", Some(now_ms() + 700)).await;

    let added = peer.next_event().await;
    assert_eq!(added["event"], "approval_pending", "{added}");
    let expired = peer.next_event().await;

    assert_eq!(expired["event"], "approval_expired", "{expired}");
    assert_eq!(expired["approval"]["pending_id"], pending_id, "{expired}");
    assert_eq!(expired["sequence"], 2, "{expired}");
}

#[tokio::test]
async fn an_unlock_and_a_refused_agent_resolution_push_the_store_status() {
    let harness = harness().await;
    harness.initialize_store();
    let mut peer = event_peer(&harness).await;

    let unlocked = peer
        .call(json!({
            "op": "unlock_store",
            "passphrase": String::from_utf8_lossy(STORE_PASSPHRASE),
        }))
        .await;
    assert_eq!(unlocked["type"], "store_unlocked", "{unlocked}");

    let frame = peer.next_event().await;
    assert_eq!(frame["event"], "store_status_changed", "{frame}");
    assert_eq!(frame["state"], "unlocked", "{frame}");
    assert_eq!(frame["unavailable_profiles"], 0, "{frame}");
    assert_eq!(frame["agent_calls_refused"], 0, "{frame}");
}

#[tokio::test]
async fn the_refusals_the_agent_socket_met_while_locked_are_pushed_as_a_count() {
    use dbflux_core::DynSecretProvider as _;

    let harness = harness().await;
    harness.initialize_store();
    let mut peer = event_peer(&harness).await;

    let provider = crate::store::StoreSecretProvider::new(harness.server.store.clone());
    provider
        .get_secret("11111111-1111-1111-1111-111111111111/password", None)
        .await
        .expect_err("the store is locked");

    let frame = peer.next_event().await;
    assert_eq!(frame["event"], "store_status_changed", "{frame}");
    assert_eq!(frame["state"], "locked", "{frame}");
    assert_eq!(frame["agent_calls_refused"], 1, "{frame}");
    assert!(
        frame.get("actor_id").is_none(),
        "a count names nobody: {frame}"
    );
}

#[tokio::test]
async fn a_connection_that_did_not_declare_push_events_is_sent_none() {
    let harness = harness().await;
    let mut plain = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;

    queue(&harness, "update_records", None).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let answer = plain.call(json!({"op": "list_pending_approvals"})).await;

    assert_eq!(answer["type"], "pending_approvals", "{answer}");
    assert_eq!(
        plain.unclaimed_frames(),
        0,
        "nothing but the answer ever reached it"
    );
}

#[tokio::test]
async fn a_reply_is_matched_by_its_id_while_events_arrive_around_it() {
    let harness = harness().await;
    let mut peer = event_peer(&harness).await;
    queue(&harness, "update_records", None).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let answer = peer.call(json!({"op": "list_profiles"})).await;

    assert_eq!(answer["type"], "profiles", "{answer}");
    assert_eq!(answer["id"], 2, "{answer}");
    assert_eq!(peer.next_event().await["event"], "approval_pending");
}

#[tokio::test]
async fn the_poll_stops_when_the_last_connection_that_wanted_events_leaves() {
    let harness = harness().await;
    {
        let _peer = event_peer(&harness).await;
        assert!(harness.server.events.is_polling().await);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while harness.server.events.is_polling().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the poll outlived its last subscriber"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(harness.server.events.subscribers(), 0);
}

#[test]
fn a_full_queue_drops_the_oldest_events_and_counts_them() {
    let subscription = Subscription::new(3);
    for index in 0..5u32 {
        subscription.push(
            dbflux_ipc::daemon_socket::OperatorEvent::StoreStatusChanged {
                state: dbflux_ipc::daemon_socket::StoreState::Locked,
                unavailable_profiles: index,
                agent_calls_refused: 0,
            },
        );
    }

    let frames = subscription.take_all();

    let sequences: Vec<u64> = frames.iter().map(|frame| frame.sequence).collect();
    assert_eq!(sequences, [3, 4, 5], "the newest three, in order");
    assert!(frames.iter().all(|frame| frame.lost == 2), "{frames:?}");
    let next = {
        subscription.push(
            dbflux_ipc::daemon_socket::OperatorEvent::StoreStatusChanged {
                state: dbflux_ipc::daemon_socket::StoreState::Locked,
                unavailable_profiles: 9,
                agent_calls_refused: 0,
            },
        );
        subscription.take_all()
    };
    assert_eq!(next[0].sequence, 6, "the sequence goes on past the gap");
    assert_eq!(next[0].lost, 2, "lost is the total, not the delta");
}
