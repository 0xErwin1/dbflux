//! The driver tunnel's raw SQL (T9b3): a read that carries text the database
//! parses (a browse or count filter, an explained query) runs as the
//! operator's own read: the database is asked to refuse writes on a read-only
//! connection whose driver can, and nowhere else.

use std::sync::{Arc, Mutex};

use dbflux_core::{
    EnvironmentRule, ExplainRequest, QueryResult, ReadOnlyEnforcement, RowDelete, RowIdentity,
    TableBrowseRequest, TableCountRequest, TableRef, Value,
};
use dbflux_ipc::driver_protocol::DriverRequestBody;

use super::harness::{FakeDatabase, Harness, ProfileSetup};
use super::tunnel::{request, tunnel};

/// A function the shared classifier does not know: its side effects are
/// invisible to the text heuristic, so only the database can refuse them.
const UNLISTED_WRITE_FUNCTION: &str = "purge_orders() > 0";

const EXPLAINED_WRITE_FUNCTION: &str = "SELECT purge_orders()";

/// The environments whose rules gate a write: it is confirmed, approved or,
/// for a destructive one, blocked.
const GATED_RULES: [EnvironmentRule; 3] = [
    EnvironmentRule::TypedConfirmation,
    EnvironmentRule::RequireApproval,
    EnvironmentRule::BlockDestructive,
];

fn setup(rule: EnvironmentRule) -> ProfileSetup {
    ProfileSetup {
        environment_rule: Some(rule),
        ..ProfileSetup::default()
    }
}

fn browse(filter: &str) -> DriverRequestBody {
    let mut browse = TableBrowseRequest::new(TableRef::new("orders"));
    browse.filter = Some(filter.to_string());
    DriverRequestBody::BrowseTable { request: browse }
}

fn count(filter: &str) -> DriverRequestBody {
    let mut count = TableCountRequest::new(TableRef::new("orders"));
    count.filter = Some(filter.to_string());
    DriverRequestBody::CountTable { request: count }
}

fn explain(query: &str) -> DriverRequestBody {
    DriverRequestBody::Explain {
        request: ExplainRequest::new(TableRef::new("orders")).with_query(query),
    }
}

/// The raw-SQL reads, with the name of the connection call each one makes.
fn raw_sql_reads() -> [(&'static str, DriverRequestBody); 3] {
    [
        ("browse_table", browse(UNLISTED_WRITE_FUNCTION)),
        ("count_table", count(UNLISTED_WRITE_FUNCTION)),
        ("explain", explain(EXPLAINED_WRITE_FUNCTION)),
    ]
}

#[tokio::test]
async fn raw_sql_reads_ask_for_no_enforcement_where_the_profile_is_not_read_only() {
    let rules = [EnvironmentRule::None, EnvironmentRule::WarnOnly]
        .into_iter()
        .chain(GATED_RULES);
    for rule in rules {
        for enforces in [true, false] {
            for (call, body) in raw_sql_reads() {
                let mut database = FakeDatabase::new();
                database.cannot_enforce_read_only = !enforces;
                let harness = Harness::start_with(database, setup(rule)).await;
                let mut peer = harness.full_peer().await;
                let session = peer.open_session(&harness.profile_id).await;

                let answer = tunnel(&mut peer, &session, body).await;

                assert_eq!(
                    answer["type"], "driver_response",
                    "{rule:?} {call}: {answer}"
                );
                assert_eq!(
                    harness.database.enforcements_of(call),
                    vec![ReadOnlyEnforcement::None],
                    "{rule:?} {call}, enforcing {enforces}"
                );
            }
        }
    }
}

#[tokio::test]
async fn raw_sql_reads_on_a_read_only_profile_run_under_required_read_only() {
    for (call, body) in raw_sql_reads() {
        let harness = Harness::start_with(
            FakeDatabase::new(),
            ProfileSetup {
                read_only: true,
                ..ProfileSetup::default()
            },
        )
        .await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let answer = tunnel(&mut peer, &session, body).await;

        assert_eq!(answer["type"], "driver_response", "{call}: {answer}");
        assert_eq!(
            harness.database.enforcements_of(call),
            vec![ReadOnlyEnforcement::Required],
            "{call}"
        );
    }
}

#[tokio::test]
async fn a_read_only_profile_runs_raw_sql_reads_on_a_driver_that_cannot_enforce_read_only() {
    for (call, body) in raw_sql_reads() {
        let mut database = FakeDatabase::new();
        database.cannot_enforce_read_only = true;
        let harness = Harness::start_with(
            database,
            ProfileSetup {
                read_only: true,
                ..ProfileSetup::default()
            },
        )
        .await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let answer = tunnel(&mut peer, &session, body).await;

        assert_eq!(answer["type"], "driver_response", "{call}: {answer}");
        assert_eq!(
            harness.database.enforcements_of(call),
            vec![ReadOnlyEnforcement::None],
            "{call}"
        );
    }
}

/// A read with no raw text meets no new refusal: a browse and an explain of
/// the table itself build their SQL from identifiers the driver quotes.
#[tokio::test]
async fn structured_reads_still_run_on_a_driver_that_cannot_enforce_read_only() {
    let mut database = FakeDatabase::new();
    database.cannot_enforce_read_only = true;
    let harness = Harness::start_with(database, setup(EnvironmentRule::TypedConfirmation)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for body in [
        DriverRequestBody::BrowseTable {
            request: TableBrowseRequest::new(TableRef::new("orders")),
        },
        DriverRequestBody::CountTable {
            request: TableCountRequest::new(TableRef::new("orders")),
        },
        DriverRequestBody::Explain {
            request: ExplainRequest::new(TableRef::new("orders")),
        },
    ] {
        let answer = tunnel(&mut peer, &session, body).await;
        assert_eq!(answer["type"], "driver_response", "{answer}");
    }

    for call in ["browse_table", "count_table", "explain"] {
        assert_eq!(
            harness.database.enforcements_of(call),
            vec![ReadOnlyEnforcement::None],
            "{call}"
        );
    }
}

/// The wire cannot carry the enforcement: a request that names it is not
/// believed, and one that leaves it out is given what the policy calls for.
#[tokio::test]
async fn a_client_cannot_switch_the_enforcement_off_on_the_wire() {
    let harness = Harness::start_with(FakeDatabase::new(), setup(EnvironmentRule::ReadOnly)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let mut body = serde_json::to_value(browse(UNLISTED_WRITE_FUNCTION)).expect("a request");
    body["BrowseTable"]["request"]["read_only"] = serde_json::json!("None");
    assert_eq!(
        body["BrowseTable"]["request"]["read_only"], "None",
        "the forged field is in the frame: {body}"
    );

    let answer = peer
        .call(serde_json::json!({
            "op": "driver_request",
            "session_id": session,
            "body": body,
        }))
        .await;

    assert_eq!(answer["type"], "driver_response", "{answer}");
    assert_eq!(
        harness.database.enforcements_of("browse_table"),
        vec![ReadOnlyEnforcement::Required]
    );
}

/// Contrast: the same text as a statement runs where writes are refused.
#[tokio::test]
async fn the_same_text_as_a_statement_runs_under_required_read_only() {
    let seen: Arc<Mutex<Vec<ReadOnlyEnforcement>>> = Arc::default();
    let database = FakeDatabase::new().with_executor({
        let seen = Arc::clone(&seen);
        move |query| {
            if let Ok(mut seen) = seen.lock() {
                seen.push(query.read_only);
            }
            Ok(QueryResult::empty())
        }
    });
    let harness = Harness::start_with(database, setup(EnvironmentRule::ReadOnly)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    tunnel(
        &mut peer,
        &session,
        DriverRequestBody::Execute {
            request: request("SELECT purge_orders()"),
        },
    )
    .await;

    let seen = seen.lock().expect("lock").clone();
    assert_eq!(seen, vec![ReadOnlyEnforcement::Required]);
}

/// A stacked write hidden behind a filter is rated by what would run.
#[tokio::test]
async fn a_stacked_write_in_a_filter_is_challenged_and_never_reaches_the_driver() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        setup(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        browse("1=1; DELETE FROM orders; SELECT 1"),
    )
    .await;

    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(
        harness.database.calls().is_empty(),
        "{:?}",
        harness.database.calls()
    );
}

/// A stacked write behind an explained query is rated by what would run too.
#[tokio::test]
async fn a_stacked_write_in_an_explained_query_is_challenged_and_never_reaches_the_driver() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        setup(EnvironmentRule::TypedConfirmation),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        explain("SELECT 1; SELECT purge_orders()"),
    )
    .await;

    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(
        harness.database.calls().is_empty(),
        "{:?}",
        harness.database.calls()
    );
}

/// An environment that blocks destructive operations refuses a tunnelled row
/// delete before it reaches the driver.
#[tokio::test]
async fn block_destructive_refuses_a_tunnelled_row_delete_before_the_driver() {
    let harness = Harness::start_with(
        FakeDatabase::new(),
        setup(EnvironmentRule::BlockDestructive),
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let delete = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::DeleteRow {
            delete: RowDelete::new(
                RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
                "orders".to_string(),
                None,
            ),
        },
    )
    .await;

    assert_eq!(delete["code"], "environment_refused", "{delete}");
    assert!(!harness.database.calls().iter().any(|c| c == "delete_row"));
}

/// A tunnelled open_session that carries only a secret is refused, and the
/// refusal does not echo the secret.
#[tokio::test]
async fn a_tunnelled_open_session_with_only_a_password_is_refused() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::OpenSession {
            profile_json: String::new(),
            password: Some("hunter2".to_string()),
            ssh_secret: None,
        },
    )
    .await;

    assert_eq!(answer["code"], "invalid_request", "{answer}");
    assert!(!answer.to_string().contains("hunter2"), "{answer}");
}
