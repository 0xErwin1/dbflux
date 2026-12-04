//! End-to-end coverage for the root section tools: an agent drives the
//! sections a connection declares across the real JSON-RPC boundary.
//!
//! The connection is the fake S3 driver declaring a `buckets` section whose
//! deletion is classified `AdminDestructive`, so every call crosses the MCP
//! client, the governance decision and the driver seam exactly as it does on a
//! real object-storage connection: the listings answer, an approved action
//! runs, an id the connection did not declare is refused before the driver is
//! called, and an action above `read` never runs on a read-only profile.

use super::*;
use dbflux_core::{
    DbKind, ExecutionClassification, LocalizedText, RootItemPresentation, RootSectionAction,
    RootSectionDef, RootSectionPage, RootSectionPresentation,
};
use dbflux_test_support::fake_driver::{FakeDriver, fake_section_item};

const BUCKETS_SECTION_ID: &str = "buckets";
const DELETE_BUCKET_ACTION_ID: &str = "delete_bucket";

/// The `buckets` section the fake S3 connection declares: the deletion a real
/// object-storage driver offers, classified `AdminDestructive`, and a read
/// action, with two pages of items.
fn fake_s3_driver() -> FakeDriver {
    let section = RootSectionDef {
        id: BUCKETS_SECTION_ID.to_string(),
        label: LocalizedText::plain("Buckets"),
        counted_label_key: None,
        empty_label: LocalizedText::plain("No buckets"),
        presentation: Some(RootSectionPresentation::ObjectContainerTable),
        item_presentation: RootItemPresentation::ObjectBrowser,
        opens_on_profile_activation: true,
        item_actions: vec![
            RootSectionAction {
                id: DELETE_BUCKET_ACTION_ID.to_string(),
                label: LocalizedText::plain("Delete bucket"),
                description: Some(LocalizedText::plain(
                    "Deletes the bucket. This cannot be undone.",
                )),
                classification: ExecutionClassification::AdminDestructive,
            },
            RootSectionAction {
                id: "open_bucket".to_string(),
                label: LocalizedText::plain("Open bucket"),
                description: None,
                classification: ExecutionClassification::Read,
            },
        ],
    };

    let page = |ids: &[&str], token: Option<&str>| RootSectionPage {
        items: ids.iter().map(|id| fake_section_item(*id)).collect(),
        next_page_token: token.map(str::to_string),
    };
    let pages = vec![
        page(&["alpha", "beta"], Some("page-1")),
        page(&["gamma"], None),
    ];

    FakeDriver::new(DbKind::S3).with_root_sections(
        vec![section],
        HashMap::from([(BUCKETS_SECTION_ID.to_string(), pages)]),
    )
}

/// An admin agent on the fake S3 connection, keeping the driver handle so a
/// test can ask what actually reached the driver.
async fn start_root_sections_agent(read_only: bool) -> (Agent, String, FakeDriver) {
    let mut profile = ConnectionProfile::new("agent-fake-s3", DbConfig::default_s3());
    profile.read_only_flag = read_only;
    let connection_id = profile.id.to_string();
    let driver = fake_s3_driver();
    let agent = start_agent(ADMIN_ROLE, Some((driver.clone().as_driver_arc(), profile))).await;

    (agent, connection_id, driver)
}

#[tokio::test]
async fn list_root_sections_returns_the_declared_section_and_its_actions() {
    let (agent, connection_id, _driver) = start_root_sections_agent(false).await;

    let listed = agent
        .call_json(
            "list_root_sections",
            json!({ "connection_id": connection_id }),
        )
        .await;

    let sections = listed["sections"].as_array().expect("a sections array");
    assert_eq!(sections.len(), 1, "{listed}");
    assert_eq!(sections[0]["id"], json!(BUCKETS_SECTION_ID));

    let actions = sections[0]["actions"].as_array().expect("an actions array");
    let delete = actions
        .iter()
        .find(|action| action["id"] == json!(DELETE_BUCKET_ACTION_ID))
        .expect("the declared delete action is listed");
    assert_eq!(delete["classification"], json!("admin_destructive"));
    assert_eq!(delete["requires_confirmation"], json!(true));
}

#[tokio::test]
async fn list_root_section_items_walks_the_pages_with_the_next_token() {
    let (agent, connection_id, _driver) = start_root_sections_agent(false).await;

    let first = agent
        .call_json(
            "list_root_section_items",
            json!({
                "connection_id": connection_id,
                "section_id": BUCKETS_SECTION_ID,
            }),
        )
        .await;

    assert_eq!(first["section_id"], json!(BUCKETS_SECTION_ID));
    let items = first["items"].as_array().expect("an items array");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["id"], json!("alpha"));
    assert_eq!(items[1]["id"], json!("beta"));
    let token = first["next_page_token"]
        .as_str()
        .expect("a second page is declared")
        .to_string();

    let second = agent
        .call_json(
            "list_root_section_items",
            json!({
                "connection_id": connection_id,
                "section_id": BUCKETS_SECTION_ID,
                "page_token": token,
            }),
        )
        .await;

    let items = second["items"].as_array().expect("an items array");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], json!("gamma"));
    assert_eq!(second["next_page_token"], Value::Null);
}

#[tokio::test]
async fn run_root_section_action_runs_the_declared_action_once_after_approval() {
    let (agent, connection_id, driver) = start_root_sections_agent(false).await;
    let arguments = json!({
        "connection_id": connection_id,
        "section_id": BUCKETS_SECTION_ID,
        "item_id": "alpha",
        "action_id": DELETE_BUCKET_ACTION_ID,
    });

    // The built-in admin policy queues the action's own classification
    // (`admin_destructive`) for a person's approval, the way it queues every
    // mutating class.
    let executed = agent
        .call_json_with_approval("run_root_section_action", arguments)
        .await;

    assert_eq!(executed["executed"], json!(true));
    assert_eq!(executed["classification"], json!("admin_destructive"));
    assert_eq!(
        driver.executed_root_section_actions(),
        vec![(
            BUCKETS_SECTION_ID.to_string(),
            "alpha".to_string(),
            DELETE_BUCKET_ACTION_ID.to_string()
        )],
        "exactly the approved action reaches the driver"
    );
}

#[tokio::test]
async fn undeclared_ids_are_refused_before_the_driver_runs_anything() {
    let (agent, connection_id, driver) = start_root_sections_agent(false).await;

    let calls = [
        // An action id the section does not declare...
        json!({
            "connection_id": connection_id,
            "section_id": BUCKETS_SECTION_ID,
            "item_id": "alpha",
            "action_id": "no_such_action",
        }),
        // ...and an item id the section's listing does not carry.
        json!({
            "connection_id": connection_id,
            "section_id": BUCKETS_SECTION_ID,
            "item_id": "ghost",
            "action_id": DELETE_BUCKET_ACTION_ID,
        }),
    ];

    for arguments in calls {
        let error = agent
            .try_call("run_root_section_action", arguments)
            .await
            .expect_err("an id the connection did not declare is a client mistake");

        let rmcp::ServiceError::McpError(error) = error else {
            panic!("expected an MCP error for the undeclared id, got {error}");
        };
        assert_eq!(
            error.code,
            ErrorCode::INVALID_PARAMS,
            "the refusal must be invalid params: {}",
            error.message
        );
    }

    assert!(
        driver.executed_root_section_actions().is_empty(),
        "an undeclared id must never reach the driver"
    );
}

#[tokio::test]
async fn a_read_only_connection_lists_sections_but_refuses_a_destructive_action() {
    let (agent, connection_id, driver) = start_root_sections_agent(true).await;

    let listed = agent
        .call_json(
            "list_root_sections",
            json!({ "connection_id": connection_id }),
        )
        .await;
    assert_eq!(
        listed["sections"][0]["id"],
        json!(BUCKETS_SECTION_ID),
        "a read-only connection still answers the listing: {listed}"
    );

    let error = agent
        .try_call(
            "run_root_section_action",
            json!({
                "connection_id": connection_id,
                "section_id": BUCKETS_SECTION_ID,
                "item_id": "alpha",
                "action_id": DELETE_BUCKET_ACTION_ID,
            }),
        )
        .await
        .expect_err("an action above read must not run on a read-only connection");

    let rmcp::ServiceError::McpError(error) = error else {
        panic!("expected an MCP error from the read-only denial, got {error}");
    };
    assert_eq!(
        error.data.as_ref().and_then(|data| data.get("code")),
        Some(&json!("connection_read_only")),
        "the denial must carry its reason: {}",
        error.message
    );

    assert!(
        driver.executed_root_section_actions().is_empty(),
        "a read-only connection never runs the action"
    );
}

/// A connection that declares no seam is a client mistake, not a server fault:
/// both listing tools must answer invalid params and name the capability,
/// rather than reporting an empty section list or an internal error.
#[tokio::test]
async fn a_connection_without_the_seam_refuses_instead_of_listing_nothing() {
    let directory = tempfile::TempDir::new().expect("temp dir");
    let profile = sqlite_profile(&directory);
    let connection_id = profile.id.to_string();
    let agent = start_agent(
        ADMIN_ROLE,
        Some((FakeDriver::new(DbKind::SQLite).as_driver_arc(), profile)),
    )
    .await;

    for (tool, arguments) in [
        (
            "list_root_sections",
            json!({ "connection_id": connection_id }),
        ),
        (
            "list_root_section_items",
            json!({ "connection_id": connection_id, "section_id": BUCKETS_SECTION_ID }),
        ),
    ] {
        let error = agent
            .try_call(tool, arguments)
            .await
            .expect_err("a connection without the seam must not answer a listing");

        let rmcp::ServiceError::McpError(error) = error else {
            panic!("expected an MCP error from {tool}, got {error}");
        };
        assert_eq!(
            error.code,
            ErrorCode::INVALID_PARAMS,
            "{tool} must report a client mistake, not a server fault: {}",
            error.message
        );
        assert!(
            error.message.contains("ROOT_SECTIONS"),
            "{tool} must name the capability the connection lacks: {}",
            error.message
        );
    }
}
