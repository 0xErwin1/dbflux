use std::sync::Mutex;

use dbflux_core::{
    DbError, ExecutionClassification, LocalizedText, RootItemPresentation, RootSectionAction,
    RootSectionDef, RootSectionItem, RootSectionPage, RootSectionSource,
};

use super::{
    ItemProof, MAX_VALIDATION_PAGES, NO_ROOT_SECTIONS_MESSAGE, RootSectionCallError,
    declared_action, declared_section, item_is_declared, listing_json, section_json,
};

/// A connection-shaped stub: the sections it declares, the pages it lists and
/// every action that actually ran.
struct StubSource {
    sections: Vec<RootSectionDef>,
    pages: Vec<RootSectionPage>,
    executed: Mutex<Vec<(String, String, String)>>,
}

impl StubSource {
    fn with_pages(pages: Vec<RootSectionPage>) -> Self {
        Self {
            sections: vec![bucket_section()],
            pages,
            executed: Mutex::new(Vec::new()),
        }
    }

    fn executed(&self) -> Vec<(String, String, String)> {
        match self.executed.lock() {
            Ok(executed) => executed.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }
}

impl RootSectionSource for StubSource {
    fn sections(&self) -> Result<Vec<RootSectionDef>, DbError> {
        Ok(self.sections.clone())
    }

    fn list_items(
        &self,
        section_id: &str,
        page_token: Option<&str>,
    ) -> Result<RootSectionPage, DbError> {
        if section_id != "buckets" {
            return Err(DbError::NotSupported(format!("no section '{section_id}'")));
        }

        let index = match page_token {
            None => 0,
            Some(token) => token
                .strip_prefix("page-")
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or_else(|| DbError::NotSupported(format!("bad token '{token}'")))?,
        };

        self.pages
            .get(index)
            .cloned()
            .ok_or_else(|| DbError::NotSupported(format!("no page {index}")))
    }

    fn execute_action(
        &self,
        section_id: &str,
        item_id: &str,
        action_id: &str,
    ) -> Result<(), DbError> {
        match self.executed.lock() {
            Ok(mut executed) => executed.push((
                section_id.to_string(),
                item_id.to_string(),
                action_id.to_string(),
            )),
            Err(poisoned) => poisoned.into_inner().push((
                section_id.to_string(),
                item_id.to_string(),
                action_id.to_string(),
            )),
        }

        Ok(())
    }
}

fn bucket_section() -> RootSectionDef {
    RootSectionDef {
        id: "buckets".to_string(),
        label: LocalizedText::plain("Buckets"),
        counted_label_key: None,
        empty_label: LocalizedText::plain("No buckets"),
        presentation: None,
        item_presentation: RootItemPresentation::ObjectBrowser,
        opens_on_profile_activation: true,
        item_actions: vec![
            RootSectionAction {
                id: "delete_bucket".to_string(),
                label: LocalizedText::plain("Delete bucket"),
                description: Some(LocalizedText::plain("Removes the bucket and its objects")),
                classification: ExecutionClassification::AdminDestructive,
            },
            RootSectionAction {
                id: "open_bucket".to_string(),
                label: LocalizedText::plain("Open bucket"),
                description: None,
                classification: ExecutionClassification::Read,
            },
        ],
    }
}

fn page_of(ids: &[&str], next: Option<&str>) -> RootSectionPage {
    RootSectionPage {
        items: ids
            .iter()
            .map(|id| RootSectionItem {
                id: (*id).to_string(),
                label: (*id).to_string(),
            })
            .collect(),
        next_page_token: next.map(str::to_string),
    }
}

#[test]
fn declared_action_keeps_the_classification_the_driver_declared() {
    let source = StubSource::with_pages(vec![page_of(&["logs"], None)]);

    let declared = declared_action(&source, "buckets", "delete_bucket").expect("declared action");

    assert_eq!(
        declared.classification(),
        ExecutionClassification::AdminDestructive,
        "the policy engine must see the classification the driver declared"
    );
}

#[test]
fn declared_section_rejects_a_section_the_connection_never_declared() {
    let source = StubSource::with_pages(vec![page_of(&["logs"], None)]);

    let error = declared_section(&source, "topics").expect_err("undeclared section");

    let RootSectionCallError::Undeclared(message) = error else {
        panic!("an undeclared id is a client mistake, not a driver failure");
    };
    assert!(message.contains("no section 'topics'"), "{message}");
    assert!(
        !message.contains("buckets"),
        "the refusal runs before the policy decision, so it must not list declared ids: {message}"
    );
}

#[test]
fn declared_action_rejects_an_action_the_section_never_declared() {
    let source = StubSource::with_pages(vec![page_of(&["logs"], None)]);

    let error = declared_action(&source, "buckets", "purge_bucket").expect_err("undeclared action");

    let RootSectionCallError::Undeclared(message) = error else {
        panic!("an undeclared action id is a client mistake");
    };
    assert!(message.contains("no action 'purge_bucket'"), "{message}");
    assert!(
        !message.contains("delete_bucket"),
        "the refusal runs before the policy decision, so it must not list declared ids: {message}"
    );
}

#[test]
fn item_is_declared_walks_every_page_until_it_finds_the_item() {
    let source = StubSource::with_pages(vec![
        page_of(&["logs", "backups"], Some("page-1")),
        page_of(&["archive"], None),
    ]);

    assert_eq!(
        item_is_declared(&source, "buckets", "archive").expect("listing"),
        ItemProof::Listed,
        "an item on a later page is still declared"
    );
}

#[test]
fn item_is_declared_reports_an_item_no_page_lists() {
    let source = StubSource::with_pages(vec![
        page_of(&["logs"], Some("page-1")),
        page_of(&["archive"], None),
    ]);

    assert_eq!(
        item_is_declared(&source, "buckets", "missing").expect("listing"),
        ItemProof::NotListed
    );
}

/// A listing with more pages than the walk reads must not be reported as an
/// item that does not exist: the item may be on a page nobody looked at.
#[test]
fn a_listing_longer_than_the_walk_reports_the_limit_instead_of_absence() {
    let tokens: Vec<String> = (0..=MAX_VALIDATION_PAGES)
        .map(|index| format!("page-{index}"))
        .collect();

    // Each page carries the next page's token, so the walk really moves forward
    // and the last page is terminal.
    let pages: Vec<RootSectionPage> = tokens
        .iter()
        .enumerate()
        .map(|(index, _)| page_of(&["listed"], tokens.get(index + 1).map(String::as_str)))
        .collect();

    let source = StubSource::with_pages(pages);

    assert_eq!(
        item_is_declared(&source, "buckets", "unseen").expect("listing"),
        ItemProof::BeyondValidationLimit,
        "an item may be on the page the walk never read"
    );
}

#[test]
fn an_undeclared_action_never_reaches_execute_action() {
    let source = StubSource::with_pages(vec![page_of(&["logs"], None)]);

    let rejected = declared_action(&source, "buckets", "delete_everything");

    assert!(rejected.is_err());
    assert!(
        source.executed().is_empty(),
        "validation must reject the id before the driver runs anything"
    );
}

#[test]
fn a_listing_error_is_reported_as_a_driver_failure_not_a_client_mistake() {
    let source = StubSource::with_pages(vec![page_of(&["logs"], Some("page-1"))]);

    let error = item_is_declared(&source, "buckets", "logs")
        .and_then(|_| item_is_declared(&source, "buckets", "other"))
        .expect_err("the stub lists one page and points at a page that does not exist");

    assert!(
        matches!(error, RootSectionCallError::Driver(_)),
        "a driver error must stay a server error"
    );
}

#[test]
fn section_json_lists_every_action_with_its_classification() {
    let section = bucket_section();

    let json = section_json(&section);
    let actions = json["actions"].as_array().expect("actions array");

    assert_eq!(json["id"], serde_json::json!("buckets"));
    assert_eq!(json["label"], serde_json::json!("Buckets"));
    assert_eq!(actions.len(), 2);

    assert_eq!(actions[0]["id"], serde_json::json!("delete_bucket"));
    assert_eq!(
        actions[0]["classification"],
        serde_json::json!("admin_destructive")
    );
    assert_eq!(actions[0]["requires_confirmation"], serde_json::json!(true));
    assert_eq!(actions[0]["read_only"], serde_json::json!(false));

    assert_eq!(actions[1]["id"], serde_json::json!("open_bucket"));
    assert_eq!(actions[1]["read_only"], serde_json::json!(true));
    assert_eq!(
        actions[1]["requires_confirmation"],
        serde_json::json!(false)
    );
}

#[test]
fn listing_json_carries_the_page_token_and_the_section_it_came_from() {
    let page = page_of(&["logs"], Some("page-1"));

    let json = listing_json(&page, "profile-1", "buckets");

    assert_eq!(json["connection_id"], serde_json::json!("profile-1"));
    assert_eq!(json["section_id"], serde_json::json!("buckets"));
    assert_eq!(json["items"][0]["id"], serde_json::json!("logs"));
    assert_eq!(json["next_page_token"], serde_json::json!("page-1"));
    assert_eq!(
        listing_json(&page_of(&["logs"], None), "profile-1", "buckets")["next_page_token"],
        serde_json::Value::Null
    );
}

#[test]
fn a_connection_without_the_seam_is_a_client_mistake_with_a_named_reason() {
    let error =
        RootSectionCallError::Undeclared(NO_ROOT_SECTIONS_MESSAGE.to_string()).into_error_data();

    assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    assert!(error.message.contains("ROOT_SECTIONS"), "{}", error.message);
}

/// `run_root_section_action` through governance on a connection that declares
/// the `buckets` section.
mod governed {
    use super::{bucket_section, page_of};
    use crate::governance::tests::{
        CountingDriver, approve_as_person, audit_events, queued_pending_id, state_with_driver,
    };
    use crate::server::DbFluxServer;
    use crate::state::ServerState;
    use crate::tools::root_section::RunRootSectionActionParams;
    use dbflux_core::{ConnectionProfile, DbConfig, DbKind};
    use dbflux_test_support::FakeDriver;
    use rmcp::{ErrorData, handler::server::wrapper::Parameters, model::CallToolResult};
    use std::collections::HashMap;

    struct Fixture {
        server: DbFluxServer,
        state: ServerState,
        fake: FakeDriver,
        counting: CountingDriver,
        connection_id: String,
        sentinel: std::path::PathBuf,
        _sentinel_directory: tempfile::TempDir,
    }

    impl Fixture {
        async fn new(configure: impl FnOnce(&mut ServerState)) -> Self {
            let fake = FakeDriver::new(DbKind::S3).with_root_sections(
                vec![bucket_section()],
                HashMap::from([("buckets".to_string(), vec![page_of(&["alpha"], None)])]),
            );
            let counting = CountingDriver::new(fake.clone());
            let mut profile = ConnectionProfile::new("buckets", DbConfig::default_s3());
            let (sentinel_directory, sentinel) =
                crate::governance::tests::add_pre_connect_sentinel(&mut profile);
            let connection_id = profile.id.to_string();

            let mut state = state_with_driver(std::sync::Arc::new(counting.clone()), profile).await;
            configure(&mut state);

            Self {
                server: DbFluxServer::new(state.clone()),
                state,
                fake,
                counting,
                connection_id,
                sentinel,
                _sentinel_directory: sentinel_directory,
            }
        }

        async fn delete_alpha(&self) -> Result<CallToolResult, ErrorData> {
            self.server
                .run_root_section_action(Parameters(RunRootSectionActionParams {
                    connection_id: self.connection_id.clone(),
                    section_id: "buckets".to_string(),
                    item_id: "alpha".to_string(),
                    action_id: "delete_bucket".to_string(),
                }))
                .await
        }
    }

    #[tokio::test]
    async fn an_untrusted_client_is_refused_before_any_connection_is_opened() {
        let fixture = Fixture::new(|state| state.client_id = "stranger".to_string()).await;

        fixture.delete_alpha().await.expect_err("untrusted client");

        assert_eq!(fixture.counting.connects(), 0);
        assert!(!fixture.sentinel.exists(), "no PreConnect hook may run");
        let events = audit_events(&fixture.state).await;
        assert!(
            events.iter().any(|event| {
                event.action.as_deref() == Some("mcp_authorize")
                    && event.outcome.as_deref() == Some("failure")
                    && event.error_code.as_deref() == Some("untrusted_client")
                    && event.object_id.as_deref() == Some("run_root_section_action")
            }),
            "a denied authorization event must exist: {events:#?}"
        );
    }

    #[tokio::test]
    async fn a_profile_without_mcp_is_refused_before_any_connection_is_opened() {
        let fixture = Fixture::new(|state| state.mcp_enabled_by_default = false).await;

        fixture.delete_alpha().await.expect_err("mcp disabled");

        assert_eq!(fixture.counting.connects(), 0);
        assert!(!fixture.sentinel.exists(), "no PreConnect hook may run");
        let events = audit_events(&fixture.state).await;
        assert!(
            events.iter().any(|event| {
                event.error_code.as_deref() == Some("connection_not_mcp_enabled")
                    && event.object_id.as_deref() == Some("run_root_section_action")
            }),
            "a denied authorization event must exist: {events:#?}"
        );
    }

    #[tokio::test]
    async fn an_approved_action_runs_and_the_audit_names_section_item_and_action() {
        let fixture = Fixture::new(|_| {}).await;

        let queued = fixture.delete_alpha().await.expect("queued, not failed");
        approve_as_person(&fixture.state, &queued_pending_id(&queued)).await;
        let ran = fixture.delete_alpha().await.expect("approved action runs");

        assert_eq!(ran.is_error, Some(false));
        assert!(fixture.counting.connects() >= 1);
        assert!(
            fixture.sentinel.exists(),
            "the sentinel hook runs on a connection, so its absence in a refusal means something"
        );
        assert_eq!(
            fixture.fake.executed_root_section_actions(),
            vec![(
                "buckets".to_string(),
                "alpha".to_string(),
                "delete_bucket".to_string()
            )]
        );

        let events = audit_events(&fixture.state).await;
        let execution = events
            .iter()
            .find(|event| event.action.as_deref() == Some("mcp_tool_execute"))
            .unwrap_or_else(|| panic!("an execution event must exist: {events:#?}"));
        let details: serde_json::Value =
            serde_json::from_str(execution.details_json.as_deref().expect("details"))
                .expect("json");

        assert_eq!(details["section_id"], serde_json::json!("buckets"));
        assert_eq!(details["item_id"], serde_json::json!("alpha"));
        assert_eq!(details["action_id"], serde_json::json!("delete_bucket"));
    }
}
