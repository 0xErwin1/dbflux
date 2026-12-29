//! What a connection over the tunnel is, per the category the machine reports.

use std::sync::Arc;

use dbflux_core::{
    DatabaseCategory, DbDriver, DriverCapabilities, QueryLanguage, SchemaLoadingStrategy,
    SchemaSnapshotAuthority,
};
use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};

use crate::test_support::replies::{driver_response, error};
use crate::test_support::{FakeMachine, driver, metadata, remote_profile};

fn connect_as(
    category: DatabaseCategory,
    language: QueryLanguage,
    capabilities: DriverCapabilities,
    strategy: SchemaLoadingStrategy,
) -> (Arc<FakeMachine>, Box<dyn dbflux_core::Connection>) {
    let mut declared = metadata();
    declared.category = category;
    declared.query_language = language;
    declared.capabilities = capabilities;
    let machine =
        FakeMachine::describing(declared, strategy, |body, _| panic!("unexpected {body:?}"));
    let connection = driver(&machine, None)
        .connect_with_secrets(&remote_profile(), None, None)
        .expect("the connection opens");
    (machine, connection)
}

#[test]
fn a_document_profile_is_a_document_connection() {
    let (_, connection) = connect_as(
        DatabaseCategory::Document,
        QueryLanguage::MongoQuery,
        DriverCapabilities::NESTED_DOCUMENTS,
        SchemaLoadingStrategy::LazyPerDatabase,
    );

    assert_eq!(connection.metadata().category, DatabaseCategory::Document);
    assert_eq!(
        connection.metadata().query_language,
        QueryLanguage::MongoQuery
    );
    assert_eq!(
        connection.schema_loading_strategy(),
        SchemaLoadingStrategy::LazyPerDatabase
    );
    assert!(connection.key_value_api().is_none());
}

#[test]
fn a_key_value_profile_has_the_key_value_surface() {
    let (_, connection) = connect_as(
        DatabaseCategory::KeyValue,
        QueryLanguage::RedisCommands,
        DriverCapabilities::KV_SCAN,
        SchemaLoadingStrategy::SingleDatabase,
    );

    assert!(connection.key_value_api().is_some());
    assert_eq!(
        connection.schema_snapshot_authority(),
        SchemaSnapshotAuthority::Authoritative
    );
}

#[test]
fn an_object_store_profile_declares_its_root_sections() {
    let (_, connection) = connect_as(
        DatabaseCategory::ObjectStorage,
        QueryLanguage::Custom("s3".to_string()),
        DriverCapabilities::ROOT_SECTIONS,
        SchemaLoadingStrategy::SingleDatabase,
    );

    assert!(
        connection
            .metadata()
            .supports(DriverCapabilities::ROOT_SECTIONS)
    );
    assert!(connection.root_section_source().is_some());
}

#[test]
fn a_relational_profile_lists_databases_lazily_like_a_local_one() {
    let (_, connection) = connect_as(
        DatabaseCategory::Relational,
        QueryLanguage::Sql,
        DriverCapabilities::SCHEMAS | DriverCapabilities::REQUEST_ROW_LIMIT,
        SchemaLoadingStrategy::LazyPerDatabase,
    );

    assert_eq!(
        connection.schema_snapshot_authority(),
        SchemaSnapshotAuthority::EnumerationOnly
    );
    assert!(
        connection
            .metadata()
            .supports(DriverCapabilities::REQUEST_ROW_LIMIT)
    );
}

#[test]
fn the_database_listing_and_the_table_details_are_asked_of_the_machine() {
    let machine = FakeMachine::new(|body, _| match body {
        DriverRequestBody::ListDatabases => driver_response(
            DriverResponseBody::Databases {
                databases: vec![dbflux_core::DatabaseInfo {
                    name: "shop".to_string(),
                    is_current: true,
                }],
            },
            None,
        ),
        other => panic!("unexpected {other:?}"),
    });
    let connection = driver(&machine, None)
        .connect_with_secrets(&remote_profile(), None, None)
        .expect("the connection opens");

    let databases = connection.list_databases().expect("listed");

    assert_eq!(databases.len(), 1);
    assert_eq!(databases[0].name, "shop");
}

#[test]
fn the_desktop_does_not_flag_dangerous_text_a_second_time() {
    let (_, connection) = connect_as(
        DatabaseCategory::Relational,
        QueryLanguage::Sql,
        DriverCapabilities::SCHEMAS,
        SchemaLoadingStrategy::LazyPerDatabase,
    );

    assert!(
        connection
            .language_service()
            .detect_dangerous("DELETE FROM sessions")
            .is_none()
    );
}

#[test]
fn text_of_another_language_is_not_checked_as_sql() {
    let (_, connection) = connect_as(
        DatabaseCategory::Document,
        QueryLanguage::MongoQuery,
        DriverCapabilities::NESTED_DOCUMENTS,
        SchemaLoadingStrategy::LazyPerDatabase,
    );

    assert!(matches!(
        connection
            .language_service()
            .validate("db.orders.find({status: 'paid'})"),
        dbflux_core::ValidationResult::Valid
    ));
}

mod rating_parity {
    //! The desktop rates a linked connection's text as the machine rates it,
    //! from the metadata alone.

    use dbflux_core::{ExecutionClassification, classify_user_query};

    use super::*;

    fn rated(
        category: DatabaseCategory,
        language: QueryLanguage,
        query: &str,
    ) -> ExecutionClassification {
        let (_, connection) = connect_as(
            category,
            language,
            DriverCapabilities::SCHEMAS,
            SchemaLoadingStrategy::LazyPerDatabase,
        );

        classify_user_query(
            &connection.metadata().query_language,
            query,
            Some(connection.language_service()),
        )
    }

    #[test]
    fn influxdb_text_is_rated_by_its_dialect() {
        for language in [QueryLanguage::InfluxQuery, QueryLanguage::Flux] {
            for (query, class) in [
                ("SELECT usage FROM cpu", ExecutionClassification::Read),
                (
                    r#"from(bucket:"b") |> range(start:-1h)"#,
                    ExecutionClassification::Read,
                ),
                (
                    "SELECT usage INTO copy FROM (SELECT usage FROM cpu) WHERE tag = '|>'",
                    ExecutionClassification::Write,
                ),
                ("DROP MEASUREMENT cpu", ExecutionClassification::Destructive),
            ] {
                assert_eq!(
                    rated(DatabaseCategory::TimeSeries, language.clone(), query),
                    class,
                    "{query}"
                );
            }
        }
    }

    #[test]
    fn a_log_pipeline_reads_and_sql_on_the_same_connection_keeps_its_rating() {
        let logs = |query| rated(DatabaseCategory::LogStream, QueryLanguage::Sql, query);

        assert_eq!(
            logs("fields @timestamp | filter @message like /x/"),
            ExecutionClassification::Read
        );
        assert_eq!(logs("DELETE FROM t"), ExecutionClassification::Destructive);

        let relational = rated(
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
            "fields @timestamp",
        );
        assert_ne!(relational, ExecutionClassification::Read);
    }

    #[test]
    fn a_log_pipeline_is_not_checked_as_sql() {
        let (_, connection) = connect_as(
            DatabaseCategory::LogStream,
            QueryLanguage::Sql,
            DriverCapabilities::SCHEMAS,
            SchemaLoadingStrategy::LazyPerDatabase,
        );

        assert!(matches!(
            connection
                .language_service()
                .validate("fields @timestamp | filter @message like /error/"),
            dbflux_core::ValidationResult::Valid
        ));
    }
}

mod tree_parity {
    //! The calls the connections tree makes for each category, through the
    //! tunnel: what it asks and what it gets are what a local connection's.

    use dbflux_core::{
        CustomTypeInfo, CustomTypeKind, DbSchemaInfo, ExecutionClassification, KeyEntry,
        KeyScanPage, KeyScanRequest, LocalizedText, RootItemPresentation, RootSectionAction,
        RootSectionDef, RootSectionPage, RootSectionPresentation, ViewInfo,
    };

    use super::*;

    fn connect_scripted(
        category: DatabaseCategory,
        language: QueryLanguage,
        capabilities: DriverCapabilities,
        strategy: SchemaLoadingStrategy,
        script: impl FnMut(
            &DriverRequestBody,
            Option<&dbflux_ipc::daemon_socket::StatementConfirmation>,
        ) -> dbflux_ipc::daemon_socket::OperatorReply
        + Send
        + 'static,
    ) -> Box<dyn dbflux_core::Connection> {
        let mut declared = metadata();
        declared.category = category;
        declared.query_language = language;
        declared.capabilities = capabilities;
        let machine = FakeMachine::describing(declared, strategy, script);
        driver(&machine, None)
            .connect_with_secrets(&remote_profile(), None, None)
            .expect("the connection opens")
    }

    #[test]
    fn a_relational_database_lists_its_tables_views_and_custom_types() {
        let connection = connect_scripted(
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
            DriverCapabilities::SCHEMAS,
            SchemaLoadingStrategy::LazyPerDatabase,
            |body, _| match body {
                DriverRequestBody::SchemaForDatabase { database } => driver_response(
                    DriverResponseBody::SchemaForDatabase {
                        schema: DbSchemaInfo {
                            name: database.clone(),
                            tables: Vec::new(),
                            views: vec![ViewInfo {
                                name: "recent_orders".to_string(),
                                schema: Some("public".to_string()),
                            }],
                            custom_types: Some(vec![CustomTypeInfo {
                                name: "order_status".to_string(),
                                schema: Some("public".to_string()),
                                kind: CustomTypeKind::Enum,
                                enum_values: Some(vec!["new".to_string(), "paid".to_string()]),
                                base_type: None,
                            }]),
                        },
                    },
                    None,
                ),
                other => panic!("unexpected {other:?}"),
            },
        );

        let schema = connection.schema_for_database("shop").expect("loaded");

        assert_eq!(schema.name, "shop");
        assert_eq!(schema.views[0].name, "recent_orders");
        let types = schema
            .custom_types
            .expect("the types folder has its entries");
        assert_eq!(types[0].name, "order_status");
        assert_eq!(types[0].kind, CustomTypeKind::Enum);
    }

    #[test]
    fn the_types_of_a_schema_are_loaded_on_demand() {
        let connection = connect_scripted(
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
            DriverCapabilities::SCHEMAS,
            SchemaLoadingStrategy::LazyPerDatabase,
            |body, _| match body {
                DriverRequestBody::SchemaTypes { database, schema } => {
                    assert_eq!(database, "shop");
                    assert_eq!(schema.as_deref(), Some("public"));
                    driver_response(
                        DriverResponseBody::SchemaTypes {
                            types: vec![CustomTypeInfo {
                                name: "money".to_string(),
                                schema: Some("public".to_string()),
                                kind: CustomTypeKind::Domain,
                                enum_values: None,
                                base_type: Some("numeric".to_string()),
                            }],
                        },
                        None,
                    )
                }
                other => panic!("unexpected {other:?}"),
            },
        );

        let types = connection
            .schema_types("shop", Some("public"))
            .expect("loaded");

        assert_eq!(types[0].name, "money");
    }

    #[test]
    fn an_object_store_lists_its_declared_sections_and_their_items() {
        let connection = connect_scripted(
            DatabaseCategory::ObjectStorage,
            QueryLanguage::Custom("s3".to_string()),
            DriverCapabilities::ROOT_SECTIONS,
            SchemaLoadingStrategy::SingleDatabase,
            |body, _| match body {
                DriverRequestBody::RootSections => driver_response(
                    DriverResponseBody::RootSections {
                        sections: vec![RootSectionDef {
                            id: "buckets".into(),
                            label: LocalizedText::plain("Buckets"),
                            counted_label_key: None,
                            empty_label: LocalizedText::plain("No buckets"),
                            presentation: Some(RootSectionPresentation::ObjectContainerTable),
                            item_presentation: RootItemPresentation::ObjectBrowser,
                            opens_on_profile_activation: true,
                            item_actions: vec![RootSectionAction {
                                id: "delete".into(),
                                label: LocalizedText::plain("Delete bucket"),
                                description: None,
                                classification: ExecutionClassification::AdminDestructive,
                            }],
                        }],
                    },
                    None,
                ),
                DriverRequestBody::RootSectionItems { section_id, .. } => {
                    assert_eq!(section_id, "buckets");
                    driver_response(
                        DriverResponseBody::RootSectionPage {
                            page: RootSectionPage {
                                items: Vec::new(),
                                next_page_token: Some("next".to_string()),
                            },
                        },
                        None,
                    )
                }
                other => panic!("unexpected {other:?}"),
            },
        );
        let source = connection.root_section_source().expect("declares sections");

        let sections = source.sections().expect("declared");
        let page = source.list_items("buckets", None).expect("listed");

        assert_eq!(sections[0].id, "buckets");
        assert_eq!(sections[0].item_actions[0].id, "delete");
        assert_eq!(page.next_page_token.as_deref(), Some("next"));
    }

    #[test]
    fn a_key_value_store_scans_its_keys() {
        let connection = connect_scripted(
            DatabaseCategory::KeyValue,
            QueryLanguage::RedisCommands,
            DriverCapabilities::KV_SCAN,
            SchemaLoadingStrategy::SingleDatabase,
            |body, _| match body {
                DriverRequestBody::KvScanKeys { request } => {
                    assert_eq!(request.limit, 100);
                    driver_response(
                        DriverResponseBody::KvScanResult {
                            page: KeyScanPage {
                                entries: vec![KeyEntry::new("session:1")],
                                next_cursor: None,
                                scanned_keys: None,
                            },
                        },
                        None,
                    )
                }
                other => panic!("unexpected {other:?}"),
            },
        );

        let page = connection
            .key_value_api()
            .expect("a key-value store")
            .scan_keys(&KeyScanRequest {
                cursor: None,
                filter: None,
                limit: 100,
                keyspace: None,
                type_filter: None,
            })
            .expect("scanned");

        assert_eq!(page.entries[0].key, "session:1");
    }

    #[test]
    fn a_document_database_lists_its_collections_like_tables() {
        let connection = connect_scripted(
            DatabaseCategory::Document,
            QueryLanguage::MongoQuery,
            DriverCapabilities::NESTED_DOCUMENTS,
            SchemaLoadingStrategy::LazyPerDatabase,
            |body, _| match body {
                DriverRequestBody::SchemaForDatabase { database } => driver_response(
                    DriverResponseBody::SchemaForDatabase {
                        schema: DbSchemaInfo {
                            name: database.clone(),
                            tables: Vec::new(),
                            views: Vec::new(),
                            custom_types: None,
                        },
                    },
                    None,
                ),
                other => panic!("unexpected {other:?}"),
            },
        );

        let schema = connection.schema_for_database("app").expect("loaded");

        assert_eq!(schema.name, "app");
        assert_eq!(
            connection.collection_facets(&dbflux_core::CollectionRef::new("app", "users")),
            dbflux_core::category_collection_facets(DatabaseCategory::Document)
        );
    }
}

/// What the machine answers an object request with reaches the caller through
/// the same trait a local S3 connection gives the windows.
#[test]
fn an_object_store_profile_serves_the_object_store_through_the_machine() {
    use dbflux_ipc::object_store::{ObjectStoreRequest, ObjectStoreResponse};

    let mut declared = metadata();
    declared.category = DatabaseCategory::ObjectStorage;
    declared.capabilities = DriverCapabilities::OBJECT_STORAGE;
    let machine = FakeMachine::describing(
        declared,
        SchemaLoadingStrategy::SingleDatabase,
        |body, _| match body {
            DriverRequestBody::ObjectStore(ObjectStoreRequest::RangeReads) => driver_response(
                DriverResponseBody::ObjectStore(ObjectStoreResponse::RangeReads {
                    supported: true,
                }),
                None,
            ),
            DriverRequestBody::ObjectStore(ObjectStoreRequest::Delete { .. }) => driver_response(
                DriverResponseBody::ObjectStore(ObjectStoreResponse::Done),
                None,
            ),
            other => panic!("unexpected {other:?}"),
        },
    );
    let connection = driver(&machine, None)
        .connect_with_secrets(&remote_profile(), None, None)
        .expect("the connection opens");

    connection
        .object_store_api()
        .expect("the machine serves the object store")
        .delete_object("reports", "q1.csv")
        .expect("delete");

    assert_eq!(machine.tunnelled().len(), 2);
}

/// A machine limits how fast it is asked. A large transfer is many requests, so
/// a step of one that was not run is sent again; any other request is not.
#[test]
fn a_rate_limited_step_of_a_transfer_is_sent_again() {
    use dbflux_ipc::daemon_socket::error_code;
    use dbflux_ipc::object_store::{ObjectStoreRequest, ObjectStoreResponse};

    let mut declared = metadata();
    declared.category = DatabaseCategory::ObjectStorage;
    declared.capabilities = DriverCapabilities::OBJECT_STORAGE;
    let mut refused_steps = 2;
    let machine = FakeMachine::describing(
        declared,
        SchemaLoadingStrategy::SingleDatabase,
        move |body, _| {
            let answer =
                |response| driver_response(DriverResponseBody::ObjectStore(response), None);
            match body {
                DriverRequestBody::ObjectStore(ObjectStoreRequest::RangeReads) => {
                    answer(ObjectStoreResponse::RangeReads { supported: true })
                }
                DriverRequestBody::ObjectStore(ObjectStoreRequest::ReadBegin { .. })
                    if refused_steps > 0 =>
                {
                    refused_steps -= 1;
                    error(error_code::RATE_LIMITED, "too fast")
                }
                DriverRequestBody::ObjectStore(ObjectStoreRequest::ReadBegin { .. }) => {
                    answer(ObjectStoreResponse::ReadStarted {
                        transfer_id: None,
                        size: 2,
                        data: dbflux_ipc::Content(b"ok".to_vec()),
                    })
                }
                _ => error(error_code::RATE_LIMITED, "too fast"),
            }
        },
    );
    let connection = driver(&machine, None)
        .connect_with_secrets(&remote_profile(), None, None)
        .expect("the connection opens");
    let store = connection.object_store_api().expect("the object store");

    let bytes = store.get_object("reports", "q1.csv").expect("read");
    let asked_before = machine.tunnelled().len();
    let listed = store.list_buckets();

    assert_eq!(bytes, b"ok");
    assert!(listed.is_err());
    assert_eq!(machine.tunnelled().len(), asked_before + 1);
}
