//! The granular schema calls through the wire protocol: frames in, frames
//! out, against the daemon's own connection task.

use dbflux_core::{DatabaseInfo, DbSchemaInfo, ForeignKeyInfo, IndexData, IndexInfo};
use serde_json::json;

use super::harness::{FakeDatabase, Harness, column, table};

fn orders_catalog() -> FakeDatabase {
    let mut orders = table("orders", Some("public"));
    orders.columns = Some(vec![
        column("id", "bigint", true),
        column("customer_id", "bigint", false),
    ]);
    orders.indexes = Some(IndexData::Relational(vec![IndexInfo {
        name: "orders_pkey".to_string(),
        columns: vec!["id".to_string()],
        is_unique: true,
        is_primary: true,
    }]));
    orders.foreign_keys = Some(vec![ForeignKeyInfo {
        name: "orders_customer_fk".to_string(),
        columns: vec!["customer_id".to_string()],
        referenced_table: "customers".to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec!["id".to_string()],
        on_delete: Some("CASCADE".to_string()),
        on_update: None,
    }]);

    let mut database = FakeDatabase::new();
    database.databases = vec![
        DatabaseInfo {
            name: "orders".to_string(),
            is_current: true,
        },
        DatabaseInfo {
            name: "analytics".to_string(),
            is_current: false,
        },
    ];
    database.schemas.insert(
        "orders".to_string(),
        DbSchemaInfo {
            name: "public".to_string(),
            tables: vec![
                table("orders", Some("public")),
                table("customers", Some("public")),
            ],
            views: Vec::new(),
            custom_types: None,
        },
    );
    database
        .tables
        .push(("orders".to_string(), Some("public".to_string()), orders));
    database
}

#[tokio::test]
async fn the_hello_advertises_the_granular_schema_capability_beside_the_old_ones() {
    let harness = Harness::start(orders_catalog()).await;
    let peer = harness.full_peer().await;

    let capabilities = peer.hello["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .filter_map(|capability| capability.as_str())
        .collect::<Vec<_>>();
    for expected in [
        "sessions",
        "copy_profile",
        "approvals",
        "audit",
        "unlock",
        "schema_granular",
    ] {
        assert!(
            capabilities.contains(&expected),
            "{expected}: {capabilities:?}"
        );
    }
}

#[tokio::test]
async fn list_databases_answers_the_servers_databases() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;

    assert_eq!(answer["type"], "databases", "{answer}");
    let names: Vec<&str> = answer["databases"]
        .as_array()
        .expect("databases")
        .iter()
        .filter_map(|database| database["name"].as_str())
        .collect();
    assert_eq!(names, ["orders", "analytics"]);
    assert_eq!(answer["databases"][0]["is_current"], true);
}

#[tokio::test]
async fn schema_for_database_answers_the_tables_without_column_details() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "schema_for_database", "session_id": session, "database": "orders"}))
        .await;

    assert_eq!(answer["type"], "database_schema", "{answer}");
    assert_eq!(answer["schema"]["name"], "public");
    let tables: Vec<&str> = answer["schema"]["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .filter_map(|table| table["name"].as_str())
        .collect();
    assert_eq!(tables, ["orders", "customers"]);
    assert!(answer["schema"]["tables"][0]["columns"].is_null());
}

#[tokio::test]
async fn table_details_answers_columns_indexes_and_foreign_keys() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({
            "op": "table_details",
            "session_id": session,
            "database": "orders",
            "schema": "public",
            "table": "orders",
        }))
        .await;

    assert_eq!(answer["type"], "table_details", "{answer}");
    let table = &answer["table"];
    assert_eq!(table["name"], "orders");
    assert_eq!(table["columns"][0]["name"], "id");
    assert_eq!(table["columns"][0]["is_primary_key"], true);
    assert_eq!(table["indexes"]["Relational"][0]["name"], "orders_pkey");
    assert_eq!(table["foreign_keys"][0]["referenced_table"], "customers");
}

#[tokio::test]
async fn an_unknown_database_or_table_is_object_not_found() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let database = peer
        .call(json!({"op": "schema_for_database", "session_id": session, "database": "nope"}))
        .await;
    assert_eq!(database["type"], "error", "{database}");
    assert_eq!(database["code"], "object_not_found", "{database}");

    let missing_table = peer
        .call(json!({
            "op": "table_details",
            "session_id": session,
            "database": "orders",
            "schema": "public",
            "table": "ghosts",
        }))
        .await;
    assert_eq!(missing_table["code"], "object_not_found", "{missing_table}");

    // The connection is still usable after both refusals.
    let databases = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;
    assert_eq!(databases["type"], "databases", "{databases}");
}

#[tokio::test]
async fn a_driver_without_a_catalog_answers_not_supported() {
    let mut database = orders_catalog();
    database.catalog_unsupported = true;
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;

    assert_eq!(answer["code"], "not_supported", "{answer}");
}

#[tokio::test]
async fn a_session_of_another_connection_is_not_found() {
    let harness = Harness::start(orders_catalog()).await;
    let mut owner = harness.full_peer().await;
    let session = owner.open_session(&harness.profile_id).await;
    let mut stranger = harness.full_peer().await;

    for op in [
        json!({"op": "list_databases", "session_id": session}),
        json!({"op": "schema_for_database", "session_id": session, "database": "orders"}),
        json!({"op": "table_details", "session_id": session, "database": "orders", "table": "orders"}),
    ] {
        let answer = stranger.call(op).await;
        assert_eq!(answer["code"], "session_not_found", "{answer}");
    }
    assert_eq!(
        harness.database.catalog_calls(),
        0,
        "nothing reached the driver"
    );
}

#[tokio::test]
async fn an_empty_or_oversized_name_is_refused_before_the_driver() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for op in [
        json!({"op": "schema_for_database", "session_id": session, "database": ""}),
        json!({"op": "schema_for_database", "session_id": session, "database": "x".repeat(513)}),
        json!({"op": "table_details", "session_id": session, "database": "orders", "table": ""}),
        json!({"op": "table_details", "session_id": session, "database": "orders", "schema": "", "table": "orders"}),
        json!({"op": "table_details", "session_id": session, "database": "or\u{0}ders", "table": "orders"}),
    ] {
        let answer = peer.call(op.clone()).await;
        assert_eq!(answer["code"], "invalid_request", "{op}: {answer}");
    }
    assert_eq!(
        harness.database.catalog_calls(),
        0,
        "nothing reached the driver"
    );
}

#[tokio::test]
async fn a_reply_over_the_frame_cap_is_an_error_and_the_connection_survives() {
    let mut database = orders_catalog();
    // Enough tables that the one reply is larger than a frame may be.
    let tables: Vec<_> = (0..20_000)
        .map(|index| table(&format!("{index:08}{}", "n".repeat(1_000)), Some("public")))
        .collect();
    database.schemas.insert(
        "huge".to_string(),
        DbSchemaInfo {
            name: "public".to_string(),
            tables,
            views: Vec::new(),
            custom_types: None,
        },
    );
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer
        .call(json!({"op": "schema_for_database", "session_id": session, "database": "huge"}))
        .await;

    assert_eq!(answer["type"], "error", "the oversized reply is not sent");
    assert_eq!(answer["code"], "response_too_large");

    let next = peer
        .call(json!({"op": "list_databases", "session_id": session}))
        .await;
    assert_eq!(
        next["type"], "databases",
        "the connection stays usable: {next}"
    );
}

#[tokio::test]
async fn the_granular_calls_share_the_request_rate_limit() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let mut ids = Vec::new();
    for _ in 0..200 {
        ids.push(
            peer.send(json!({"op": "list_databases", "session_id": session}))
                .await,
        );
    }
    let mut limited = 0;
    for id in ids {
        if peer.answer(id).await["code"] == "rate_limited" {
            limited += 1;
        }
    }
    assert!(limited > 0, "a burst past the allowance is rate limited");
}

#[tokio::test]
async fn the_granular_calls_are_reads_that_write_no_audit_row_like_browse_schema() {
    let harness = Harness::start(orders_catalog()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let browse = peer
        .call(json!({"op": "browse_schema", "session_id": session}))
        .await;
    assert_eq!(
        browse["type"], "schema",
        "BrowseSchema keeps working: {browse}"
    );
    peer.call(json!({"op": "list_databases", "session_id": session}))
        .await;
    peer.call(json!({"op": "schema_for_database", "session_id": session, "database": "orders"}))
        .await;

    assert!(
        harness.audit_rows().await.is_empty(),
        "no row, exactly as BrowseSchema writes none"
    );
}
