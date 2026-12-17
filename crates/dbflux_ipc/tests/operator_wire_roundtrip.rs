//! Operator-channel replies the real server produced must parse back through
//! the client's own types.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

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

fn non_finite_row() -> Vec<Value> {
    let mut document = BTreeMap::new();
    document.insert("nan".to_string(), Value::Float(f64::NAN));
    document.insert(
        "list".to_string(),
        Value::Array(vec![Value::Float(f64::NEG_INFINITY), Value::Float(-0.0)]),
    );
    vec![
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(f64::MAX),
        Value::Float(f64::MIN_POSITIVE),
        Value::Array(vec![Value::Float(f64::NAN)]),
        Value::Document(document),
    ]
}

fn assert_non_finite_row(row: &[Value]) {
    assert!(matches!(row[0], Value::Float(f) if f.is_nan()));
    assert!(matches!(row[1], Value::Float(f) if f == f64::INFINITY));
    assert!(matches!(row[2], Value::Float(f) if f == f64::NEG_INFINITY));
    assert!(matches!(row[3], Value::Float(f) if f == f64::MAX));
    assert!(matches!(row[4], Value::Float(f) if f == f64::MIN_POSITIVE));
    let Value::Array(items) = &row[5] else {
        panic!("not an array");
    };
    assert!(matches!(items[0], Value::Float(f) if f.is_nan()));
    let Value::Document(document) = &row[6] else {
        panic!("not a document");
    };
    assert!(matches!(document["nan"], Value::Float(f) if f.is_nan()));
    let Value::Array(list) = &document["list"] else {
        panic!("not a list");
    };
    assert!(matches!(list[0], Value::Float(f) if f == f64::NEG_INFINITY));
    assert!(matches!(list[1], Value::Float(f) if f == 0.0 && f.is_sign_negative()));
}

fn parse_back(response: &OperatorResponse) -> OperatorReply {
    let line = serde_json::to_string(response).expect("write");
    serde_json::from_str::<OperatorResponse>(&line)
        .unwrap_or_else(|error| panic!("the client rejects the reply: {error}\n{line}"))
        .reply
}

#[test]
fn non_finite_floats_in_a_statement_result_round_trip_exactly() {
    let result = QueryResult::table(
        columns(),
        vec![non_finite_row()],
        Some(1),
        Duration::from_millis(1),
    );
    let response = reply(OperatorReply::StatementExecuted {
        results: QueryResultSetsDto::from(&result),
        classification: "Read".to_string(),
        environment: "allow".to_string(),
        page: None,
    });
    round_trip(&response);

    let OperatorReply::StatementExecuted { results, .. } = parse_back(&response) else {
        panic!("not a statement reply");
    };
    assert_non_finite_row(&results.primary.result.rows[0]);
}

#[test]
fn non_finite_floats_in_a_page_and_a_browse_result_round_trip_exactly() {
    let page_reply = reply(OperatorReply::PageFetched {
        rows: vec![non_finite_row()],
        page: page(None),
    });
    round_trip(&page_reply);
    let OperatorReply::PageFetched { rows, .. } = parse_back(&page_reply) else {
        panic!("not a page");
    };
    assert_non_finite_row(&rows[0]);

    let result = QueryResult::table(columns(), vec![non_finite_row()], Some(1), Duration::ZERO);
    let browse = reply(OperatorReply::DriverResponse {
        body: Box::new(DriverResponseBody::BrowseResult {
            result: QueryResultDto::from(&result),
        }),
        classification: "Read".to_string(),
        environment: "allow".to_string(),
        page: None,
    });
    round_trip(&browse);
    let OperatorReply::DriverResponse { body, .. } = parse_back(&browse) else {
        panic!("not a driver response");
    };
    let DriverResponseBody::BrowseResult { result } = *body else {
        panic!("not a browse result");
    };
    assert_non_finite_row(&result.rows[0]);
}

#[test]
fn a_plain_float_still_travels_as_a_json_number() {
    let line = serde_json::to_string(&Value::Float(1.5)).unwrap();
    assert_eq!(line, r#"{"Float":1.5}"#);
}

#[test]
fn non_finite_floats_stay_exact_on_the_postcard_driver_wire() {
    let bytes = postcard::to_stdvec(&Value::Float(f64::NAN)).unwrap();
    let back: Value = postcard::from_bytes(&bytes).unwrap();
    assert!(matches!(back, Value::Float(f) if f.is_nan()));
    let bytes = postcard::to_stdvec(&Value::Float(f64::INFINITY)).unwrap();
    assert_eq!(bytes.len(), 9, "a variant tag and eight float bytes");
}

#[test]
fn a_table_with_a_non_finite_occurrence_rate_round_trips_exactly() {
    use dbflux_core::FieldInfo;

    for rate in [Some(f32::NAN), Some(f32::INFINITY), Some(0.25), None] {
        let mut details = table();
        details.sample_fields = Some(vec![FieldInfo {
            name: "f".to_string(),
            common_type: "string".to_string(),
            occurrence_rate: rate,
            nested_fields: None,
        }]);
        let response = reply(OperatorReply::DriverResponse {
            body: Box::new(DriverResponseBody::TableDetails { table: details }),
            classification: "Metadata".to_string(),
            environment: "allow".to_string(),
            page: None,
        });
        round_trip(&response);

        let OperatorReply::DriverResponse { body, .. } = parse_back(&response) else {
            panic!("not a driver response");
        };
        let DriverResponseBody::TableDetails { table } = *body else {
            panic!("not table details");
        };
        let back = table.sample_fields.unwrap()[0].occurrence_rate;
        match rate {
            Some(rate) if rate.is_nan() => assert!(back.is_some_and(f32::is_nan)),
            other => assert_eq!(back, other),
        }
    }
}

#[test]
fn a_zset_add_request_with_non_finite_scores_travels_through_the_operator_wire() {
    use dbflux_core::ZSetAddRequest;
    use dbflux_ipc::driver_protocol::DriverRequestBody;

    let op = dbflux_ipc::daemon_socket::OperatorOp::DriverRequest {
        session_id: "s".to_string(),
        body: Box::new(DriverRequestBody::KvZSetAdd {
            request: ZSetAddRequest {
                key: "k".to_string(),
                members: vec![
                    ("a".to_string(), f64::INFINITY),
                    ("b".to_string(), f64::NEG_INFINITY),
                    ("c".to_string(), 1.5),
                ],
                keyspace: None,
            },
        }),
        confirmation: None,
    };
    let line = serde_json::to_string(&op).unwrap();
    let back: dbflux_ipc::daemon_socket::OperatorOp = serde_json::from_str(&line)
        .unwrap_or_else(|error| panic!("the daemon rejects the request: {error}\n{line}"));
    let dbflux_ipc::daemon_socket::OperatorOp::DriverRequest { body, .. } = back else {
        panic!("not a driver request");
    };
    let DriverRequestBody::KvZSetAdd { request } = *body else {
        panic!("not zset add");
    };
    assert_eq!(request.members[0].1, f64::INFINITY);
    assert_eq!(request.members[1].1, f64::NEG_INFINITY);
    assert_eq!(request.members[2].1, 1.5);
}

#[test]
fn postcard_bytes_of_the_float_types_are_unchanged() {
    use dbflux_core::{FieldInfo, LiteralValue, ZSetAddRequest, ZSetMember};

    let bytes = postcard::to_stdvec(&ZSetMember {
        member: "m".to_string(),
        score: f64::INFINITY,
    })
    .unwrap();
    assert_eq!(bytes, postcard::to_stdvec(&("m", f64::INFINITY)).unwrap());

    let bytes = postcard::to_stdvec(&ZSetAddRequest {
        key: "k".to_string(),
        members: vec![("a".to_string(), f64::NAN)],
        keyspace: None,
    })
    .unwrap();
    assert_eq!(
        bytes,
        postcard::to_stdvec(&("k", vec![("a", f64::NAN)], None::<u32>)).unwrap()
    );

    let field = FieldInfo {
        name: "f".to_string(),
        common_type: "t".to_string(),
        occurrence_rate: Some(0.5),
        nested_fields: None,
    };
    assert_eq!(
        postcard::to_stdvec(&field).unwrap(),
        postcard::to_stdvec(&("f", "t", Some(0.5f32), None::<u8>)).unwrap()
    );

    let bytes = postcard::to_stdvec(&LiteralValue::Float(f64::NEG_INFINITY)).unwrap();
    assert_eq!(bytes.len(), 9);
}
