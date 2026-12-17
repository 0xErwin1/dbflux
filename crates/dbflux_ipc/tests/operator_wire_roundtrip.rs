//! Operator-channel replies the real server produced must parse back through
//! the client's own types.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use dbflux_ipc::daemon_socket::{OperatorReply, OperatorResponse};

const LIST_PROFILES_FRAME: &str = include_str!("fixtures/list_profiles_frame.json");

#[test]
fn the_captured_list_profiles_frame_parses_as_an_operator_response() {
    let response: OperatorResponse = serde_json::from_str(LIST_PROFILES_FRAME.trim())
        .expect("a frame the real server wrote parses on the client");

    let OperatorReply::Profiles { profiles } = response.reply else {
        panic!("not a profiles reply");
    };
    assert_eq!(profiles.len(), 2);
    let metadata = profiles[0].driver_metadata.as_ref().expect("metadata");
    assert_eq!(metadata.id, "postgres");
    assert_eq!(metadata.capabilities.bits(), 14403004189674078143);
}

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{NaiveDate, NaiveTime, TimeZone, Utc};
use dbflux_core::{
    ColumnInfo, ColumnKind, ColumnMeta, DatabaseInfo, DbSchemaInfo, DriverCapabilities,
    DriverMetadata, DriverMetadataBuilder, QueryResult, TableInfo, Value, ViewInfo,
};
use dbflux_ipc::daemon_socket::{ConfirmationChallenge, PageInfo, ProfileSummary, TruncatedBy};
use dbflux_ipc::driver_protocol::{
    CrudResultDto, DriverResponseBody, QueryResultDto, QueryResultSetsDto, ResultSetDto,
};

/// Writes `response` the way the server does, reads it the way the client
/// does, writes it again and returns the first line after checking the second
/// is identical.
fn round_trip(response: &OperatorResponse) -> String {
    let line = serde_json::to_string(response).expect("the server writes the reply");
    let parsed: OperatorResponse = serde_json::from_str(&line)
        .unwrap_or_else(|error| panic!("the client rejects the reply: {error}\n{line}"));
    let again = serde_json::to_string(&parsed).expect("the reply writes again");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&line).unwrap(),
        serde_json::from_str::<serde_json::Value>(&again).unwrap(),
        "the reply changed on the way through"
    );
    line
}

fn reply(reply: OperatorReply) -> OperatorResponse {
    OperatorResponse { id: 7, reply }
}

fn summary_of(metadata: DriverMetadata) -> ProfileSummary {
    ProfileSummary {
        id: "p".to_string(),
        name: metadata.id.clone(),
        driver: metadata.id.clone(),
        environment: Some("production".to_string()),
        read_only: true,
        secret_source: "store".to_string(),
        driver_metadata: Some(metadata),
    }
}

fn built_in_metadata() -> Vec<(&'static str, &'static DriverMetadata)> {
    vec![
        ("postgres", &dbflux_driver_postgres::METADATA),
        ("mysql", &dbflux_driver_mysql::MYSQL_METADATA),
        ("mariadb", &dbflux_driver_mysql::MARIADB_METADATA),
        ("sqlite", &dbflux_driver_sqlite::METADATA),
        ("mongodb", &dbflux_driver_mongodb::MONGODB_METADATA),
        ("redis", &dbflux_driver_redis::REDIS_METADATA),
        ("mssql", &dbflux_driver_mssql::METADATA),
        ("clickhouse", &dbflux_driver_clickhouse::driver::METADATA),
        ("dynamodb", &dbflux_driver_dynamodb::DYNAMODB_METADATA),
        ("s3", &dbflux_driver_s3::S3_METADATA),
    ]
}

#[test]
fn every_built_in_drivers_metadata_crosses_the_operator_channel() {
    for (name, metadata) in built_in_metadata() {
        let wire = serde_json::to_value(metadata).expect("serialize metadata");
        let mut copy: DriverMetadata =
            serde_json::from_value(wire.clone()).expect("a plain value reads back");
        assert_eq!(
            serde_json::to_value(&copy).unwrap(),
            wire,
            "{name}: metadata changed"
        );
        assert_eq!(copy.capabilities, metadata.capabilities, "{name}");

        let profiles = reply(OperatorReply::Profiles {
            profiles: vec![summary_of(std::mem::replace(
                &mut copy,
                DriverMetadataBuilder::new(
                    "x",
                    "x",
                    dbflux_core::DatabaseCategory::Relational,
                    dbflux_core::QueryLanguage::Sql,
                )
                .build(),
            ))],
        });
        round_trip(&profiles);
    }
}

#[test]
fn capability_bits_past_sixty_four_survive_the_operator_channel() {
    let all = DriverCapabilities::all();
    assert!(
        all.bits() > u128::from(u64::MAX),
        "a flag past bit 63 exists"
    );

    let mut metadata = DriverMetadataBuilder::new(
        "x",
        "X",
        dbflux_core::DatabaseCategory::Relational,
        dbflux_core::QueryLanguage::Sql,
    )
    .build();
    metadata.capabilities = all;
    let line = round_trip(&reply(OperatorReply::Profiles {
        profiles: vec![summary_of(metadata)],
    }));

    let parsed: OperatorResponse = serde_json::from_str(&line).unwrap();
    let OperatorReply::Profiles { profiles } = parsed.reply else {
        panic!("not profiles");
    };
    assert_eq!(
        profiles[0].driver_metadata.as_ref().unwrap().capabilities,
        all
    );
}

fn every_value() -> Vec<Value> {
    let mut document = BTreeMap::new();
    document.insert("nested".to_string(), Value::Array(vec![Value::Int(1)]));
    vec![
        Value::Null,
        Value::Bool(true),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Float(1.5),
        Value::Text("hello".to_string()),
        Value::Bytes(vec![0, 1, 255]),
        Value::Json("{\"a\":1}".to_string()),
        Value::Decimal("12345678901234567890.123".to_string()),
        Value::DateTime(Utc.with_ymd_and_hms(2026, 5, 6, 7, 8, 9).unwrap()),
        Value::Date(NaiveDate::from_ymd_opt(2026, 5, 6).unwrap()),
        Value::Time(NaiveTime::from_hms_opt(7, 8, 9).unwrap()),
        Value::Array(vec![Value::Text("x".to_string()), Value::Null]),
        Value::Document(document),
        Value::ObjectId("507f1f77bcf86cd799439011".to_string()),
        Value::Unsupported("geometry".to_string()),
    ]
}

fn columns() -> Vec<ColumnMeta> {
    [
        ColumnKind::Timestamp,
        ColumnKind::Float,
        ColumnKind::Integer,
        ColumnKind::Text,
        ColumnKind::Unknown,
    ]
    .into_iter()
    .enumerate()
    .map(|(index, kind)| ColumnMeta {
        name: format!("c{index}"),
        type_name: "t".to_string(),
        kind,
        nullable: index % 2 == 0,
        is_primary_key: index == 0,
    })
    .collect()
}

fn result_dto() -> QueryResultDto {
    let result = QueryResult::table(
        columns(),
        vec![every_value()],
        Some(1),
        Duration::from_millis(3),
    );
    QueryResultDto::from(&result)
}

fn page(truncated_by: Option<TruncatedBy>) -> PageInfo {
    PageInfo {
        page_size: 100,
        rows_in_page: 1,
        rows_before: 0,
        rows_retained: 1,
        truncated_at_hard_cap: truncated_by.is_some(),
        truncated_by,
        next_cursor: Some("cursor".to_string()),
        cursor_unavailable: None,
    }
}

fn table() -> TableInfo {
    TableInfo {
        name: "users".to_string(),
        schema: Some("public".to_string()),
        columns: Some(vec![ColumnInfo {
            name: "id".to_string(),
            type_name: "int4".to_string(),
            nullable: false,
            is_primary_key: true,
            default_value: Some("0".to_string()),
            enum_values: Some(vec!["a".to_string()]),
        }]),
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

#[test]
fn statement_and_page_replies_with_every_value_and_truncation_round_trip() {
    for truncated_by in [
        None,
        Some(TruncatedBy::Rows),
        Some(TruncatedBy::Bytes),
        Some(TruncatedBy::Driver),
    ] {
        round_trip(&reply(OperatorReply::StatementExecuted {
            results: QueryResultSetsDto {
                primary: ResultSetDto {
                    result: result_dto(),
                    rows_truncated: true,
                },
                additional: vec![],
            },
            classification: "Read".to_string(),
            environment: "allow".to_string(),
            page: Some(page(truncated_by)),
        }));
        round_trip(&reply(OperatorReply::PageFetched {
            rows: vec![every_value()],
            page: page(truncated_by),
        }));
    }
}

#[test]
fn driver_response_bodies_round_trip() {
    let bodies = vec![
        DriverResponseBody::ExecuteResult {
            result: result_dto(),
        },
        DriverResponseBody::BrowseResult {
            result: result_dto(),
        },
        DriverResponseBody::CountResult { count: u64::MAX },
        DriverResponseBody::CrudResult {
            result: CrudResultDto {
                affected_rows: 3,
                returning_row: Some(every_value()),
                metadata_extra: None,
            },
        },
        DriverResponseBody::Databases {
            databases: vec![DatabaseInfo {
                name: "db".to_string(),
                is_current: true,
            }],
        },
        DriverResponseBody::SchemaForDatabase {
            schema: DbSchemaInfo {
                name: "public".to_string(),
                tables: vec![table()],
                views: vec![ViewInfo {
                    name: "v".to_string(),
                    schema: None,
                }],
                custom_types: None,
            },
        },
        DriverResponseBody::TableDetails { table: table() },
    ];

    for body in bodies {
        round_trip(&reply(OperatorReply::DriverResponse {
            body: Box::new(body),
            classification: "Read".to_string(),
            environment: "warn".to_string(),
            page: Some(page(Some(TruncatedBy::Rows))),
        }));
    }
}

#[test]
fn schema_and_confirmation_replies_round_trip() {
    round_trip(&reply(OperatorReply::Databases {
        databases: vec![DatabaseInfo {
            name: "db".to_string(),
            is_current: false,
        }],
    }));
    round_trip(&reply(OperatorReply::DatabaseSchema {
        schema: DbSchemaInfo {
            name: "public".to_string(),
            tables: vec![table()],
            views: vec![],
            custom_types: None,
        },
    }));
    round_trip(&reply(OperatorReply::TableDetails { table: table() }));
    round_trip(&OperatorResponse::error_with_confirmation(
        9,
        "confirmation_required",
        "type the profile name",
        ConfirmationChallenge {
            token: "t".to_string(),
            phrase: "shop-prod".to_string(),
            reasons: vec!["production".to_string()],
            expires_in_ms: 60_000,
        },
    ));
}
