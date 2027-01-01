//! Postcard wire-format regression tests for the driver RPC protocol.
//!
//! `postcard` is not self-describing: enum variants are varint discriminants
//! and struct fields are positional. A field skipped by
//! `#[serde(skip_serializing_if = ...)]` therefore does not merely shorten the
//! frame — it shifts every following byte, so a peer either fails to decode or
//! silently misreads the payload. Separately, `serde_json::Value` deserializes
//! exclusively through `deserialize_any`, which postcard rejects, so raw
//! `Value` payloads can be written but never read back.
//!
//! These tests round-trip every request and response variant with the
//! version-1.9 envelope and assert that the decoded value re-encodes to the
//! exact bytes it came from, which catches both truncation and field
//! omission. Targeted tests cover the payload shapes that regressed: JSON documents
//! carried as `JsonText`, and every formerly-skipped field on a wire-crossing
//! type.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::time::Duration;

use dbflux_core::{
    CodeGenCapabilities, CodeGenScope, CodeGeneratorInfo, CollectionBrowseRequest,
    CollectionCountRequest, CollectionRef, ColumnAssignment, ColumnInfo, ColumnKind, ColumnMeta,
    CrudResult, CustomTypeInfo, CustomTypeKind, DatabaseCategory, DatabaseInfo, DbKind,
    DbSchemaInfo, DescribeRequest, DocumentDelete, DocumentFilter, DocumentInsert, DocumentUpdate,
    DriverFormDef, DriverMetadata, DriverMetadataBuilder, ExecutionClassification,
    ExecutionContext, ExecutionSourceContext, ExplainRequest, FormSection, FormTab,
    HashDeleteRequest, HashSetRequest, KeyBulkGetRequest, KeyDeleteRequest, KeyEntry,
    KeyExistsRequest, KeyExpireRequest, KeyGetRequest, KeyGetResult, KeyLoadState,
    KeyPersistRequest, KeyRenameRequest, KeyScanPage, KeyScanRequest, KeySetRequest, KeyTtlRequest,
    KeyType, KeyTypeRequest, ListEnd, ListPushRequest, ListRemoveRequest, ListSetRequest,
    LocalizedText, PlannedQuery, QueryLanguage, QueryRequest, QueryResult, RelationalSchema,
    RootItemPresentation, RootSectionAction, RootSectionDef, RootSectionItem, RootSectionPage,
    RootSectionPresentation, RowDelete, RowIdentity, RowInsert, RowPatch, SchemaColumnInfo,
    SchemaFeatures, SchemaForeignKeyInfo, SchemaIndexInfo, SchemaLoadingStrategy, SchemaSnapshot,
    SemanticPlan, SemanticPlanKind, SemanticRequest, SetAddRequest, SetRemoveRequest,
    StreamAddRequest, StreamDeleteRequest, StreamEntryId, StreamMaxLen, TableBrowseRequest,
    TableCountRequest, TableInfo, TableRef, Value, ValueRepr, ViewInfo, ZSetAddRequest,
    ZSetRemoveRequest,
};
use dbflux_ipc::driver_protocol::{
    CollectionBrowseRequestDto, CollectionCountRequestDto, CrudResultDto, DocumentDeleteDto,
    DocumentInsertDto, DocumentUpdateDto, JsonText,
};
use dbflux_ipc::object_store::{ObjectStoreRequest, ObjectStoreResponse};
use dbflux_ipc::secret_store::{SecretStoreRequest, SecretStoreResponse, WirePayload};
use dbflux_ipc::{
    AuditEventEmitDto, DRIVER_RPC_VERSION, DriverCapability, DriverHelloRequest,
    DriverHelloResponse, DriverRequestBody, DriverRequestEnvelope, DriverResponseBody,
    DriverResponseEnvelope, DriverRpcError, DriverRpcErrorCode, EventCategoryDto, EventOutcomeDto,
    EventSeverityDto, ProtocolVersion, QueryRequestDto, QueryResultChunk, QueryResultDto,
    QueryResultSetsDto, ResultSetDto,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

/// Encodes `value`, decodes it back, and re-encodes the decoded value.
///
/// `postcard` is positional, so a field that serializes on encode but not on
/// re-encode (or vice versa) changes the frame; equal bytes prove the frame
/// carried every field both ways.
fn assert_postcard_roundtrip<T>(value: &T)
where
    T: Serialize + DeserializeOwned,
{
    let encoded = postcard::to_allocvec(value).expect("encode");
    let decoded: T = postcard::from_bytes(&encoded).expect("decode");
    let reencoded = postcard::to_allocvec(&decoded).expect("re-encode");
    assert_eq!(encoded, reencoded, "frame drifted after decode/re-encode");
}

/// [`assert_postcard_roundtrip`] with the fixture name in every failure.
fn assert_postcard_roundtrip_named<T>(name: &str, value: &T)
where
    T: Serialize + DeserializeOwned,
{
    let encoded =
        postcard::to_allocvec(value).unwrap_or_else(|error| panic!("{name}: encode: {error}"));
    let decoded: T =
        postcard::from_bytes(&encoded).unwrap_or_else(|error| panic!("{name}: decode: {error}"));
    let reencoded = postcard::to_allocvec(&decoded)
        .unwrap_or_else(|error| panic!("{name}: re-encode: {error}"));
    assert_eq!(
        encoded, reencoded,
        "{name}: frame drifted after decode/re-encode"
    );
}

fn session_id() -> Uuid {
    Uuid::from_u128(7)
}

fn request_envelope(body: DriverRequestBody) -> DriverRequestEnvelope {
    DriverRequestEnvelope::new(DRIVER_RPC_VERSION, 41, body)
        .with_session(session_id())
        .with_timeout_ms(30_000)
}

fn response_envelope(body: DriverResponseBody) -> DriverResponseEnvelope {
    DriverResponseEnvelope::ok(DRIVER_RPC_VERSION, 41, Some(session_id()), body)
}

fn driver_metadata() -> DriverMetadata {
    DriverMetadataBuilder::new(
        "sqlite",
        "SQLite",
        DatabaseCategory::Relational,
        QueryLanguage::Sql,
    )
    .description("Embedded SQL database")
    .uri_scheme("sqlite")
    .build()
}

fn hello_request() -> DriverHelloRequest {
    DriverHelloRequest {
        client_name: "dbflux".to_string(),
        client_version: "0.9.0-dev.0".to_string(),
        supported_versions: vec![DRIVER_RPC_VERSION, ProtocolVersion::new(1, 5)],
        requested_capabilities: vec![DriverCapability::Cancellation, DriverCapability::AuditEmit],
        auth_token: Some("auth-token".to_string()),
    }
}

fn hello_response() -> DriverHelloResponse {
    DriverHelloResponse {
        server_name: "dbflux-driver".to_string(),
        server_version: "0.9.0-dev.0".to_string(),
        selected_version: DRIVER_RPC_VERSION,
        capabilities: vec![
            DriverCapability::Cancellation,
            DriverCapability::ChunkedResults,
        ],
        driver_kind: DbKind::SQLite,
        driver_metadata: driver_metadata(),
        form_definition: DriverFormDef { tabs: vec![] },
        settings_schema: None,
    }
}

fn query_request_dto() -> QueryRequestDto {
    QueryRequestDto::from(&QueryRequest::new("SELECT 1"))
}

fn query_result_dto() -> QueryResultDto {
    let result = QueryResult::table(
        vec![ColumnMeta {
            name: "id".to_string(),
            type_name: "int4".to_string(),
            kind: ColumnKind::Integer,
            nullable: false,
            is_primary_key: true,
        }],
        vec![vec![Value::Int(1)], vec![Value::Null]],
        Some(2),
        Duration::from_millis(3),
    );
    QueryResultDto::from(&result)
}

fn query_result_sets_dto() -> QueryResultSetsDto {
    QueryResultSetsDto {
        primary: ResultSetDto {
            result: query_result_dto(),
            rows_truncated: true,
        },
        additional: vec![ResultSetDto {
            result: query_result_dto(),
            rows_truncated: false,
        }],
    }
}

fn dummy_table_info() -> TableInfo {
    TableInfo {
        name: "users".to_string(),
        schema: Some("public".to_string()),
        columns: Some(vec![ColumnInfo {
            name: "id".to_string(),
            type_name: "int4".to_string(),
            nullable: false,
            is_primary_key: true,
            default_value: None,
            enum_values: None,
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

fn schema_snapshot() -> SchemaSnapshot {
    let mut relational = RelationalSchema::default();
    relational.databases.push(DatabaseInfo {
        name: "analytics".to_string(),
        is_current: true,
    });
    relational.current_database = Some("analytics".to_string());
    relational.schemas.push(DbSchemaInfo {
        name: "public".to_string(),
        tables: vec![dummy_table_info()],
        views: vec![],
        custom_types: None,
    });
    relational.tables.push(dummy_table_info());
    relational.views.push(ViewInfo {
        name: "active_users".to_string(),
        schema: Some("public".to_string()),
    });
    SchemaSnapshot::relational(relational)
}

fn custom_type_info() -> CustomTypeInfo {
    CustomTypeInfo {
        name: "mood".to_string(),
        schema: Some("public".to_string()),
        kind: CustomTypeKind::Enum,
        enum_values: Some(vec!["happy".to_string(), "sad".to_string()]),
        base_type: None,
    }
}

fn key_get_result() -> KeyGetResult {
    KeyGetResult {
        entry: KeyEntry::new("user:1"),
        value: b"payload".to_vec(),
        repr: ValueRepr::Text,
        load_state: KeyLoadState::Loaded,
    }
}

fn code_generator_info() -> CodeGeneratorInfo {
    CodeGeneratorInfo {
        id: "select_star".to_string(),
        label: "SELECT *".to_string(),
        scope: CodeGenScope::Table,
        order: 1,
        destructive: false,
    }
}

fn audit_event() -> AuditEventEmitDto {
    AuditEventEmitDto {
        ts_ms: 1_710_000_000_000,
        level: EventSeverityDto::Info,
        category: EventCategoryDto::Query,
        action: "query.execute".to_string(),
        outcome: EventOutcomeDto::Success,
        summary: "Executed a query".to_string(),
        object_type: Some("table".to_string()),
        object_id: Some("users".to_string()),
        duration_ms: Some(12),
        error_code: None,
        error_message: None,
        details_json: Some(r#"{"rows":1}"#.to_string()),
    }
}

fn row_patch() -> RowPatch {
    RowPatch::new(
        RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
        "users".to_string(),
        Some("public".to_string()),
        vec![
            ("name".to_string(), Value::Text("Ada".to_string())),
            ("age".to_string(), Value::Int(36)),
        ],
    )
}

fn row_insert() -> RowInsert {
    RowInsert::new(
        "users".to_string(),
        Some("public".to_string()),
        vec!["name".to_string(), "age".to_string()],
        vec![Value::Text("Ada".to_string()), Value::Int(36)],
    )
}

fn row_delete() -> RowDelete {
    RowDelete {
        identity: RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
        table: "users".to_string(),
        schema: Some("public".to_string()),
    }
}

fn document_update() -> DocumentUpdate {
    DocumentUpdate::new(
        "events".to_string(),
        DocumentFilter::new(json!({"status": "pending"})),
        json!({"$set": {"status": "paid"}, "$inc": {"attempts": 1}}),
    )
    .many()
    .upsert()
    .with_database("analytics".to_string())
}

fn document_insert() -> DocumentInsert {
    DocumentInsert::many(
        "events".to_string(),
        vec![json!({"_id": "a", "status": "paid"}), json!({"_id": "b"})],
    )
    .with_database("analytics".to_string())
}

fn document_delete() -> DocumentDelete {
    DocumentDelete::new(
        "events".to_string(),
        DocumentFilter::new(json!({"status": "paid"})),
    )
    .many()
    .with_database("analytics".to_string())
}

/// One representative value for every `DriverRequestBody` variant.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn request_variants() -> Vec<(&'static str, DriverRequestBody)> {
    vec![
        ("Hello", DriverRequestBody::Hello(hello_request())),
        (
            "OpenSession",
            DriverRequestBody::OpenSession {
                profile_json: r#"{"kind":"sqlite"}"#.to_string(),
                password: Some("password".to_string()),
                ssh_secret: Some("ssh-secret".to_string()),
            },
        ),
        ("CloseSession", DriverRequestBody::CloseSession),
        ("Ping", DriverRequestBody::Ping),
        (
            "Execute",
            DriverRequestBody::Execute {
                request: query_request_dto(),
            },
        ),
        (
            "ExecuteWithHandle",
            DriverRequestBody::ExecuteWithHandle {
                request: query_request_dto(),
            },
        ),
        (
            "Cancel",
            DriverRequestBody::Cancel {
                handle_id: session_id(),
            },
        ),
        ("CancelActive", DriverRequestBody::CancelActive),
        ("CleanupAfterCancel", DriverRequestBody::CleanupAfterCancel),
        ("Schema", DriverRequestBody::Schema),
        ("ListDatabases", DriverRequestBody::ListDatabases),
        (
            "SchemaForDatabase",
            DriverRequestBody::SchemaForDatabase {
                database: "analytics".to_string(),
            },
        ),
        (
            "TableDetails",
            DriverRequestBody::TableDetails {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
                table: "users".to_string(),
            },
        ),
        (
            "ViewDetails",
            DriverRequestBody::ViewDetails {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
                view: "active_users".to_string(),
            },
        ),
        (
            "SetActiveDatabase",
            DriverRequestBody::SetActiveDatabase {
                database: Some("analytics".to_string()),
            },
        ),
        (
            "BrowseTable",
            DriverRequestBody::BrowseTable {
                request: TableBrowseRequest::new(TableRef::new("users")),
            },
        ),
        (
            "CountTable",
            DriverRequestBody::CountTable {
                request: TableCountRequest::new(TableRef::new("users")),
            },
        ),
        (
            "BrowseCollection",
            DriverRequestBody::BrowseCollection {
                request: CollectionBrowseRequestDto::from(CollectionBrowseRequest::new(
                    CollectionRef::new("analytics", "events"),
                )),
            },
        ),
        (
            "CountCollection",
            DriverRequestBody::CountCollection {
                request: CollectionCountRequestDto::from(CollectionCountRequest::new(
                    CollectionRef::new("analytics", "events"),
                )),
            },
        ),
        (
            "Explain",
            DriverRequestBody::Explain {
                request: ExplainRequest::new(TableRef::new("users")),
            },
        ),
        (
            "DescribeTable",
            DriverRequestBody::DescribeTable {
                request: DescribeRequest::new(TableRef::new("users")),
            },
        ),
        (
            "PlanSemantic",
            DriverRequestBody::PlanSemantic {
                request: SemanticRequest::Explain(ExplainRequest::new(TableRef::new("users"))),
            },
        ),
        (
            "UpdateRow",
            DriverRequestBody::UpdateRow { patch: row_patch() },
        ),
        (
            "InsertRow",
            DriverRequestBody::InsertRow {
                insert: row_insert(),
            },
        ),
        (
            "DeleteRow",
            DriverRequestBody::DeleteRow {
                delete: row_delete(),
            },
        ),
        (
            "UpdateDocument",
            DriverRequestBody::UpdateDocument {
                update: DocumentUpdateDto::from(document_update()),
            },
        ),
        (
            "InsertDocument",
            DriverRequestBody::InsertDocument {
                insert: DocumentInsertDto::from(document_insert()),
            },
        ),
        (
            "DeleteDocument",
            DriverRequestBody::DeleteDocument {
                delete: DocumentDeleteDto::from(document_delete()),
            },
        ),
        (
            "SchemaTypes",
            DriverRequestBody::SchemaTypes {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
            },
        ),
        (
            "SchemaIndexes",
            DriverRequestBody::SchemaIndexes {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
            },
        ),
        (
            "SchemaForeignKeys",
            DriverRequestBody::SchemaForeignKeys {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
            },
        ),
        ("ActiveDatabase", DriverRequestBody::ActiveDatabase),
        (
            "KvScanKeys",
            DriverRequestBody::KvScanKeys {
                request: KeyScanRequest::new(100)
                    .with_cursor("cursor-1")
                    .with_filter("user:*")
                    .with_keyspace(1)
                    .with_type_filter(KeyType::String),
            },
        ),
        (
            "KvGetKey",
            DriverRequestBody::KvGetKey {
                request: KeyGetRequest::new("user:1")
                    .with_keyspace(0)
                    .with_max_value_bytes(4_096),
            },
        ),
        (
            "KvSetKey",
            DriverRequestBody::KvSetKey {
                request: KeySetRequest::new("user:1", b"payload".to_vec())
                    .with_repr(ValueRepr::Text)
                    .with_keyspace(0)
                    .with_ttl(60)
                    .keeping_ttl()
                    .if_not_exists(),
            },
        ),
        (
            "KvDeleteKey",
            DriverRequestBody::KvDeleteKey {
                request: KeyDeleteRequest::new("user:1").with_keyspace(0),
            },
        ),
        (
            "KvExistsKey",
            DriverRequestBody::KvExistsKey {
                request: KeyExistsRequest::new("user:1"),
            },
        ),
        (
            "KvKeyType",
            DriverRequestBody::KvKeyType {
                request: KeyTypeRequest::new("user:1"),
            },
        ),
        (
            "KvKeyTtl",
            DriverRequestBody::KvKeyTtl {
                request: KeyTtlRequest::new("user:1"),
            },
        ),
        (
            "KvExpireKey",
            DriverRequestBody::KvExpireKey {
                request: KeyExpireRequest::new("user:1", 60),
            },
        ),
        (
            "KvPersistKey",
            DriverRequestBody::KvPersistKey {
                request: KeyPersistRequest::new("user:1"),
            },
        ),
        (
            "KvRenameKey",
            DriverRequestBody::KvRenameKey {
                request: KeyRenameRequest::new("user:1", "user:2"),
            },
        ),
        (
            "KvBulkGet",
            DriverRequestBody::KvBulkGet {
                request: KeyBulkGetRequest::new(vec!["user:1".to_string(), "user:2".to_string()]),
            },
        ),
        (
            "KvHashSet",
            DriverRequestBody::KvHashSet {
                request: HashSetRequest {
                    key: "hash".to_string(),
                    fields: vec![("field".to_string(), "value".to_string())],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvHashDelete",
            DriverRequestBody::KvHashDelete {
                request: HashDeleteRequest {
                    key: "hash".to_string(),
                    fields: vec!["field".to_string()],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvListSet",
            DriverRequestBody::KvListSet {
                request: ListSetRequest {
                    key: "list".to_string(),
                    index: 0,
                    value: "value".to_string(),
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvListPush",
            DriverRequestBody::KvListPush {
                request: ListPushRequest {
                    key: "list".to_string(),
                    values: vec!["a".to_string(), "b".to_string()],
                    end: ListEnd::Tail,
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvListRemove",
            DriverRequestBody::KvListRemove {
                request: ListRemoveRequest {
                    key: "list".to_string(),
                    value: "a".to_string(),
                    count: 1,
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvSetAdd",
            DriverRequestBody::KvSetAdd {
                request: SetAddRequest {
                    key: "set".to_string(),
                    members: vec!["member".to_string()],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvSetRemove",
            DriverRequestBody::KvSetRemove {
                request: SetRemoveRequest {
                    key: "set".to_string(),
                    members: vec!["member".to_string()],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvZSetAdd",
            DriverRequestBody::KvZSetAdd {
                request: ZSetAddRequest {
                    key: "zset".to_string(),
                    members: vec![("member".to_string(), 1.5)],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvZSetRemove",
            DriverRequestBody::KvZSetRemove {
                request: ZSetRemoveRequest {
                    key: "zset".to_string(),
                    members: vec!["member".to_string()],
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvStreamAdd",
            DriverRequestBody::KvStreamAdd {
                request: StreamAddRequest {
                    key: "stream".to_string(),
                    id: StreamEntryId::Explicit("1-1".to_string()),
                    fields: vec![("field".to_string(), "value".to_string())],
                    maxlen: Some(StreamMaxLen {
                        count: 10,
                        approximate: true,
                    }),
                    keyspace: Some(0),
                },
            },
        ),
        (
            "KvStreamDelete",
            DriverRequestBody::KvStreamDelete {
                request: StreamDeleteRequest {
                    key: "stream".to_string(),
                    ids: vec!["1-1".to_string()],
                    keyspace: Some(0),
                },
            },
        ),
        ("CodeGenerators", DriverRequestBody::CodeGenerators),
        (
            "GenerateCode",
            DriverRequestBody::GenerateCode {
                generator_id: "create_table".to_string(),
                table: dummy_table_info(),
            },
        ),
        (
            "SchemaColumns",
            DriverRequestBody::SchemaColumns {
                database: "analytics".to_string(),
                schema: Some("public".to_string()),
            },
        ),
        (
            "KvKeyCount",
            DriverRequestBody::KvKeyCount { keyspace: Some(2) },
        ),
        ("RootSections", DriverRequestBody::RootSections),
        (
            "RootSectionItems",
            DriverRequestBody::RootSectionItems {
                section_id: "buckets".to_string(),
                page_token: Some("page-2".to_string()),
            },
        ),
        (
            "ExecuteRootSectionAction",
            DriverRequestBody::ExecuteRootSectionAction {
                section_id: "buckets".to_string(),
                item_id: "logs".to_string(),
                action_id: "delete".to_string(),
            },
        ),
        (
            "InsertRowV2",
            DriverRequestBody::InsertRowV2 {
                insert: row_insert(),
            },
        ),
        (
            "UpdateRowV2",
            DriverRequestBody::UpdateRowV2 { patch: row_patch() },
        ),
        (
            "ObjectStore",
            DriverRequestBody::ObjectStore(ObjectStoreRequest::ListBuckets),
        ),
        (
            "SecretStore",
            DriverRequestBody::SecretStore(SecretStoreRequest::Stores),
        ),
    ]
}

/// One representative value for every `DriverResponseBody` variant.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn response_variants() -> Vec<(&'static str, DriverResponseBody)> {
    vec![
        ("Hello", DriverResponseBody::Hello(hello_response())),
        (
            "SessionOpened",
            DriverResponseBody::SessionOpened {
                session_id: session_id(),
                kind: DbKind::SQLite,
                metadata: driver_metadata(),
                schema_loading_strategy: SchemaLoadingStrategy::SingleDatabase,
                schema_features: SchemaFeatures::all(),
                code_gen_capabilities: CodeGenCapabilities::all(),
            },
        ),
        ("SessionClosed", DriverResponseBody::SessionClosed),
        ("Pong", DriverResponseBody::Pong),
        (
            "ExecuteResult",
            DriverResponseBody::ExecuteResult {
                result: query_result_dto(),
            },
        ),
        (
            "ExecuteWithHandleResult",
            DriverResponseBody::ExecuteWithHandleResult {
                handle_id: session_id(),
                result: query_result_dto(),
            },
        ),
        (
            "ResponseFragment",
            DriverResponseBody::ResponseFragment {
                data: vec![0, 127, 128, 255],
            },
        ),
        (
            "QueryChunk",
            DriverResponseBody::QueryChunk(QueryResultChunk {
                chunk_index: 0,
                rows: vec![vec![Value::Int(1)], vec![Value::Null]],
                done: false,
            }),
        ),
        ("Cancelled", DriverResponseBody::Cancelled),
        ("CleanupComplete", DriverResponseBody::CleanupComplete),
        (
            "Schema",
            DriverResponseBody::Schema {
                schema: schema_snapshot(),
            },
        ),
        (
            "Databases",
            DriverResponseBody::Databases {
                databases: vec![DatabaseInfo {
                    name: "analytics".to_string(),
                    is_current: true,
                }],
            },
        ),
        (
            "SchemaForDatabase",
            DriverResponseBody::SchemaForDatabase {
                schema: DbSchemaInfo {
                    name: "public".to_string(),
                    tables: vec![dummy_table_info()],
                    views: vec![ViewInfo {
                        name: "active_users".to_string(),
                        schema: Some("public".to_string()),
                    }],
                    custom_types: Some(vec![custom_type_info()]),
                },
            },
        ),
        (
            "TableDetails",
            DriverResponseBody::TableDetails {
                table: dummy_table_info(),
            },
        ),
        (
            "ViewDetails",
            DriverResponseBody::ViewDetails {
                view: ViewInfo {
                    name: "active_users".to_string(),
                    schema: Some("public".to_string()),
                },
            },
        ),
        ("ActiveDatabaseSet", DriverResponseBody::ActiveDatabaseSet),
        (
            "BrowseResult",
            DriverResponseBody::BrowseResult {
                result: query_result_dto(),
            },
        ),
        ("CountResult", DriverResponseBody::CountResult { count: 42 }),
        (
            "SemanticPlan",
            DriverResponseBody::SemanticPlan {
                plan: SemanticPlan::single_query(
                    SemanticPlanKind::Query,
                    PlannedQuery::new(QueryLanguage::Sql, "SELECT 1"),
                ),
            },
        ),
        (
            "CrudResult",
            DriverResponseBody::CrudResult {
                result: CrudResultDto::from(CrudResult::new(1, None)),
            },
        ),
        (
            "SchemaTypes",
            DriverResponseBody::SchemaTypes {
                types: vec![custom_type_info()],
            },
        ),
        (
            "SchemaIndexes",
            DriverResponseBody::SchemaIndexes {
                indexes: vec![SchemaIndexInfo {
                    name: "users_pkey".to_string(),
                    table_name: "users".to_string(),
                    columns: vec!["id".to_string()],
                    is_unique: true,
                    is_primary: true,
                }],
            },
        ),
        (
            "SchemaForeignKeys",
            DriverResponseBody::SchemaForeignKeys {
                foreign_keys: vec![SchemaForeignKeyInfo {
                    name: "fk_users_org".to_string(),
                    table_name: "users".to_string(),
                    columns: vec!["org_id".to_string()],
                    referenced_schema: Some("public".to_string()),
                    referenced_table: "orgs".to_string(),
                    referenced_columns: vec!["id".to_string()],
                    on_delete: Some("CASCADE".to_string()),
                    on_update: None,
                }],
            },
        ),
        (
            "ActiveDatabaseResult",
            DriverResponseBody::ActiveDatabaseResult {
                database: Some("analytics".to_string()),
            },
        ),
        (
            "KvScanResult",
            DriverResponseBody::KvScanResult {
                page: KeyScanPage {
                    entries: vec![KeyEntry::new("user:1")],
                    next_cursor: Some("cursor-2".to_string()),
                    scanned_keys: Some(17),
                },
            },
        ),
        (
            "KvGetResult",
            DriverResponseBody::KvGetResult {
                result: key_get_result(),
            },
        ),
        (
            "KvBoolResult",
            DriverResponseBody::KvBoolResult { value: true },
        ),
        (
            "KvStringResult",
            DriverResponseBody::KvStringResult {
                value: "OK".to_string(),
            },
        ),
        ("KvU64Result", DriverResponseBody::KvU64Result { value: 7 }),
        (
            "KvBulkGetResult",
            DriverResponseBody::KvBulkGetResult {
                results: vec![Some(key_get_result()), None],
            },
        ),
        (
            "CodeGeneratorsResult",
            DriverResponseBody::CodeGeneratorsResult {
                generators: vec![code_generator_info()],
            },
        ),
        (
            "GenerateCodeResult",
            DriverResponseBody::GenerateCodeResult {
                code: "SELECT * FROM users;".to_string(),
            },
        ),
        (
            "EmitAuditEvent",
            DriverResponseBody::EmitAuditEvent(audit_event()),
        ),
        (
            "Error",
            DriverResponseBody::Error(DriverRpcError {
                code: DriverRpcErrorCode::Driver,
                message: "boom".to_string(),
                retriable: true,
            }),
        ),
        (
            "SchemaColumns",
            DriverResponseBody::SchemaColumns {
                columns: vec![SchemaColumnInfo {
                    table_name: "users".to_string(),
                    column: ColumnInfo {
                        name: "email".to_string(),
                        type_name: "varchar(255)".to_string(),
                        nullable: true,
                        is_primary_key: false,
                        default_value: None,
                        enum_values: None,
                    },
                }],
            },
        ),
        (
            "KvKeyCountResult",
            DriverResponseBody::KvKeyCountResult { count: 1_234 },
        ),
        (
            "ExecuteResultWithTruncation",
            DriverResponseBody::ExecuteResultWithTruncation {
                result: query_result_dto(),
                rows_truncated: true,
            },
        ),
        (
            "ExecuteWithHandleResultWithTruncation",
            DriverResponseBody::ExecuteWithHandleResultWithTruncation {
                handle_id: Uuid::from_u128(11),
                result: query_result_dto(),
                rows_truncated: false,
            },
        ),
        (
            "ExecuteResultSets",
            DriverResponseBody::ExecuteResultSets {
                results: query_result_sets_dto(),
            },
        ),
        (
            "ExecuteWithHandleResultSets",
            DriverResponseBody::ExecuteWithHandleResultSets {
                handle_id: Uuid::from_u128(12),
                results: query_result_sets_dto(),
            },
        ),
        (
            "BrowseResultSets",
            DriverResponseBody::BrowseResultSets {
                results: query_result_sets_dto(),
            },
        ),
        (
            "RootSections",
            DriverResponseBody::RootSections {
                sections: vec![full_root_section(), bare_root_section()],
            },
        ),
        (
            "RootSectionPage",
            DriverResponseBody::RootSectionPage {
                page: root_section_page(),
            },
        ),
        (
            "RootSectionActionDone",
            DriverResponseBody::RootSectionActionDone,
        ),
        (
            "ObjectStore",
            DriverResponseBody::ObjectStore(ObjectStoreResponse::Done),
        ),
        (
            "SecretStore",
            DriverResponseBody::SecretStore(SecretStoreResponse::Done),
        ),
    ]
}

/// A section with every optional field set.
fn full_root_section() -> RootSectionDef {
    RootSectionDef {
        id: "buckets".to_string(),
        label: LocalizedText::keyed("sidebar.buckets", "Buckets"),
        counted_label_key: Some("sidebar.buckets_count".to_string()),
        empty_label: LocalizedText::keyed("sidebar.no_buckets", "No buckets"),
        presentation: Some(RootSectionPresentation::ObjectContainerTable),
        item_presentation: RootItemPresentation::ObjectBrowser,
        opens_on_profile_activation: true,
        item_actions: vec![RootSectionAction {
            id: "delete".to_string(),
            label: LocalizedText::keyed("sidebar.delete_bucket", "Delete bucket"),
            description: Some(LocalizedText::plain("Deletes the bucket")),
            classification: ExecutionClassification::AdminDestructive,
        }],
    }
}

/// A section with every optional field unset.
fn bare_root_section() -> RootSectionDef {
    RootSectionDef {
        id: "topics".to_string(),
        label: LocalizedText::plain("Topics"),
        counted_label_key: None,
        empty_label: LocalizedText::plain("No topics"),
        presentation: None,
        item_presentation: RootItemPresentation::ObjectBrowser,
        opens_on_profile_activation: false,
        item_actions: vec![RootSectionAction {
            id: "inspect".to_string(),
            label: LocalizedText::plain("Inspect"),
            description: None,
            classification: ExecutionClassification::Read,
        }],
    }
}

fn root_section_page() -> RootSectionPage {
    RootSectionPage {
        items: vec![RootSectionItem {
            id: "logs".to_string(),
            label: "logs".to_string(),
        }],
        next_page_token: Some("page-2".to_string()),
    }
}

/// Names a request variant. The match has no wildcard arm, so adding a
/// `DriverRequestBody` variant fails to compile here until it is named, and
/// `request_fixtures_cover_every_variant` then fails until it has a fixture.
fn request_variant_name(body: &DriverRequestBody) -> &'static str {
    match body {
        DriverRequestBody::Hello(_) => "Hello",
        DriverRequestBody::OpenSession { .. } => "OpenSession",
        DriverRequestBody::CloseSession => "CloseSession",
        DriverRequestBody::Ping => "Ping",
        DriverRequestBody::Execute { .. } => "Execute",
        DriverRequestBody::ExecuteWithHandle { .. } => "ExecuteWithHandle",
        DriverRequestBody::Cancel { .. } => "Cancel",
        DriverRequestBody::CancelActive => "CancelActive",
        DriverRequestBody::CleanupAfterCancel => "CleanupAfterCancel",
        DriverRequestBody::Schema => "Schema",
        DriverRequestBody::ListDatabases => "ListDatabases",
        DriverRequestBody::SchemaForDatabase { .. } => "SchemaForDatabase",
        DriverRequestBody::TableDetails { .. } => "TableDetails",
        DriverRequestBody::ViewDetails { .. } => "ViewDetails",
        DriverRequestBody::SetActiveDatabase { .. } => "SetActiveDatabase",
        DriverRequestBody::BrowseTable { .. } => "BrowseTable",
        DriverRequestBody::CountTable { .. } => "CountTable",
        DriverRequestBody::BrowseCollection { .. } => "BrowseCollection",
        DriverRequestBody::CountCollection { .. } => "CountCollection",
        DriverRequestBody::Explain { .. } => "Explain",
        DriverRequestBody::DescribeTable { .. } => "DescribeTable",
        DriverRequestBody::PlanSemantic { .. } => "PlanSemantic",
        DriverRequestBody::UpdateRow { .. } => "UpdateRow",
        DriverRequestBody::InsertRow { .. } => "InsertRow",
        DriverRequestBody::DeleteRow { .. } => "DeleteRow",
        DriverRequestBody::UpdateDocument { .. } => "UpdateDocument",
        DriverRequestBody::InsertDocument { .. } => "InsertDocument",
        DriverRequestBody::DeleteDocument { .. } => "DeleteDocument",
        DriverRequestBody::SchemaTypes { .. } => "SchemaTypes",
        DriverRequestBody::SchemaIndexes { .. } => "SchemaIndexes",
        DriverRequestBody::SchemaForeignKeys { .. } => "SchemaForeignKeys",
        DriverRequestBody::ActiveDatabase => "ActiveDatabase",
        DriverRequestBody::KvScanKeys { .. } => "KvScanKeys",
        DriverRequestBody::KvGetKey { .. } => "KvGetKey",
        DriverRequestBody::KvSetKey { .. } => "KvSetKey",
        DriverRequestBody::KvDeleteKey { .. } => "KvDeleteKey",
        DriverRequestBody::KvExistsKey { .. } => "KvExistsKey",
        DriverRequestBody::KvKeyType { .. } => "KvKeyType",
        DriverRequestBody::KvKeyTtl { .. } => "KvKeyTtl",
        DriverRequestBody::KvExpireKey { .. } => "KvExpireKey",
        DriverRequestBody::KvPersistKey { .. } => "KvPersistKey",
        DriverRequestBody::KvRenameKey { .. } => "KvRenameKey",
        DriverRequestBody::KvBulkGet { .. } => "KvBulkGet",
        DriverRequestBody::KvHashSet { .. } => "KvHashSet",
        DriverRequestBody::KvHashDelete { .. } => "KvHashDelete",
        DriverRequestBody::KvListSet { .. } => "KvListSet",
        DriverRequestBody::KvListPush { .. } => "KvListPush",
        DriverRequestBody::KvListRemove { .. } => "KvListRemove",
        DriverRequestBody::KvSetAdd { .. } => "KvSetAdd",
        DriverRequestBody::KvSetRemove { .. } => "KvSetRemove",
        DriverRequestBody::KvZSetAdd { .. } => "KvZSetAdd",
        DriverRequestBody::KvZSetRemove { .. } => "KvZSetRemove",
        DriverRequestBody::KvStreamAdd { .. } => "KvStreamAdd",
        DriverRequestBody::KvStreamDelete { .. } => "KvStreamDelete",
        DriverRequestBody::CodeGenerators => "CodeGenerators",
        DriverRequestBody::GenerateCode { .. } => "GenerateCode",
        DriverRequestBody::SchemaColumns { .. } => "SchemaColumns",
        DriverRequestBody::KvKeyCount { .. } => "KvKeyCount",
        DriverRequestBody::RootSections => "RootSections",
        DriverRequestBody::RootSectionItems { .. } => "RootSectionItems",
        DriverRequestBody::ExecuteRootSectionAction { .. } => "ExecuteRootSectionAction",
        DriverRequestBody::InsertRowV2 { .. } => "InsertRowV2",
        DriverRequestBody::UpdateRowV2 { .. } => "UpdateRowV2",
        DriverRequestBody::ObjectStore(_) => "ObjectStore",
        DriverRequestBody::SecretStore(_) => "SecretStore",
    }
}

/// Names a response variant; see [`request_variant_name`].
fn response_variant_name(body: &DriverResponseBody) -> &'static str {
    match body {
        DriverResponseBody::Hello(_) => "Hello",
        DriverResponseBody::SessionOpened { .. } => "SessionOpened",
        DriverResponseBody::SessionClosed => "SessionClosed",
        DriverResponseBody::Pong => "Pong",
        DriverResponseBody::ExecuteResult { .. } => "ExecuteResult",
        DriverResponseBody::ExecuteWithHandleResult { .. } => "ExecuteWithHandleResult",
        DriverResponseBody::QueryChunk(_) => "QueryChunk",
        DriverResponseBody::ResponseFragment { .. } => "ResponseFragment",
        DriverResponseBody::Cancelled => "Cancelled",
        DriverResponseBody::CleanupComplete => "CleanupComplete",
        DriverResponseBody::Schema { .. } => "Schema",
        DriverResponseBody::Databases { .. } => "Databases",
        DriverResponseBody::SchemaForDatabase { .. } => "SchemaForDatabase",
        DriverResponseBody::TableDetails { .. } => "TableDetails",
        DriverResponseBody::ViewDetails { .. } => "ViewDetails",
        DriverResponseBody::ActiveDatabaseSet => "ActiveDatabaseSet",
        DriverResponseBody::BrowseResult { .. } => "BrowseResult",
        DriverResponseBody::CountResult { .. } => "CountResult",
        DriverResponseBody::SemanticPlan { .. } => "SemanticPlan",
        DriverResponseBody::CrudResult { .. } => "CrudResult",
        DriverResponseBody::SchemaTypes { .. } => "SchemaTypes",
        DriverResponseBody::SchemaIndexes { .. } => "SchemaIndexes",
        DriverResponseBody::SchemaForeignKeys { .. } => "SchemaForeignKeys",
        DriverResponseBody::ActiveDatabaseResult { .. } => "ActiveDatabaseResult",
        DriverResponseBody::KvScanResult { .. } => "KvScanResult",
        DriverResponseBody::KvGetResult { .. } => "KvGetResult",
        DriverResponseBody::KvBoolResult { .. } => "KvBoolResult",
        DriverResponseBody::KvStringResult { .. } => "KvStringResult",
        DriverResponseBody::KvU64Result { .. } => "KvU64Result",
        DriverResponseBody::KvBulkGetResult { .. } => "KvBulkGetResult",
        DriverResponseBody::CodeGeneratorsResult { .. } => "CodeGeneratorsResult",
        DriverResponseBody::GenerateCodeResult { .. } => "GenerateCodeResult",
        DriverResponseBody::EmitAuditEvent(_) => "EmitAuditEvent",
        DriverResponseBody::Error(_) => "Error",
        DriverResponseBody::SchemaColumns { .. } => "SchemaColumns",
        DriverResponseBody::KvKeyCountResult { .. } => "KvKeyCountResult",
        DriverResponseBody::ExecuteResultWithTruncation { .. } => "ExecuteResultWithTruncation",
        DriverResponseBody::ExecuteWithHandleResultWithTruncation { .. } => {
            "ExecuteWithHandleResultWithTruncation"
        }
        DriverResponseBody::ExecuteResultSets { .. } => "ExecuteResultSets",
        DriverResponseBody::ExecuteWithHandleResultSets { .. } => "ExecuteWithHandleResultSets",
        DriverResponseBody::BrowseResultSets { .. } => "BrowseResultSets",
        DriverResponseBody::RootSections { .. } => "RootSections",
        DriverResponseBody::RootSectionPage { .. } => "RootSectionPage",
        DriverResponseBody::RootSectionActionDone => "RootSectionActionDone",
        DriverResponseBody::ObjectStore(_) => "ObjectStore",
        DriverResponseBody::SecretStore(_) => "SecretStore",
    }
}

/// Deserializer that only records the variant list serde derives for an enum,
/// so the fixture lists can be checked against every variant the type has
/// rather than against a list written by hand.
struct EnumVariantNames(Option<&'static [&'static str]>);

impl<'de> serde::Deserializer<'de> for &mut EnumVariantNames {
    type Error = serde::de::value::Error;

    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        Err(serde::de::Error::custom("only enums are inspected"))
    }

    fn deserialize_enum<V: serde::de::Visitor<'de>>(
        self,
        _name: &'static str,
        variants: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.0 = Some(variants);
        Err(serde::de::Error::custom("variant names recorded"))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map struct identifier
        ignored_any
    }
}

fn enum_variant_names<T: DeserializeOwned>() -> BTreeSet<&'static str> {
    let mut recorder = EnumVariantNames(None);
    assert!(
        T::deserialize(&mut recorder).is_err(),
        "the recorder never produces a value"
    );
    recorder
        .0
        .expect("the type deserializes as an enum")
        .iter()
        .copied()
        .collect()
}

#[test]
fn every_object_store_request_round_trips() {
    use dbflux_core::{BucketCreateOptions, BucketEncryption, PresignMethod};

    let bucket = || "reports".to_string();
    let key = || "2026/q1.csv".to_string();
    for request in [
        ObjectStoreRequest::ListBuckets,
        ObjectStoreRequest::BucketDetails { bucket: bucket() },
        ObjectStoreRequest::EstimateBucketSize {
            bucket: bucket(),
            object_cap: 10,
        },
        ObjectStoreRequest::List {
            bucket: bucket(),
            prefix: String::new(),
            continuation_token: None,
        },
        ObjectStoreRequest::Head {
            bucket: bucket(),
            key: key(),
        },
        ObjectStoreRequest::Versions {
            bucket: bucket(),
            key: key(),
        },
        ObjectStoreRequest::Copy {
            bucket: bucket(),
            source_key: key(),
            target_key: key(),
        },
        ObjectStoreRequest::CreateEmpty {
            bucket: bucket(),
            key: key(),
            content_type: None,
        },
        ObjectStoreRequest::Delete {
            bucket: bucket(),
            key: key(),
        },
        ObjectStoreRequest::DeletePrefix {
            bucket: bucket(),
            prefix: String::new(),
        },
        ObjectStoreRequest::Presign {
            bucket: bucket(),
            key: key(),
            method: PresignMethod::Put,
            expiry_secs: 60,
        },
        ObjectStoreRequest::CreateBucket {
            bucket: bucket(),
            options: BucketCreateOptions {
                region: "us-east-1".to_string(),
                versioning: true,
                block_public_access: true,
                object_lock: false,
                encryption: BucketEncryption::SseKms { key_id: None },
            },
        },
        ObjectStoreRequest::DeleteBucket { bucket: bucket() },
    ] {
        assert_postcard_roundtrip(&request_envelope(DriverRequestBody::ObjectStore(request)));
    }
}

#[test]
fn every_object_store_response_round_trips() {
    use dbflux_core::{
        BucketCreateOutcome, BucketDetails, BucketInfo, BucketSizeEstimate, DeletePrefixOutcome,
        ObjectListingPage, ObjectMetadata, ObjectSummary, ObjectVersionSummary, VersioningStatus,
    };

    for response in [
        ObjectStoreResponse::Buckets {
            buckets: vec![BucketInfo {
                name: "reports".to_string(),
                created_at: None,
            }],
        },
        ObjectStoreResponse::BucketDetails {
            details: BucketDetails {
                region: "us-east-1".to_string(),
                versioning: VersioningStatus::Suspended,
                encryption: None,
                public_access: None,
            },
        },
        ObjectStoreResponse::SizeEstimate {
            estimate: BucketSizeEstimate {
                object_count: 1,
                total_bytes: 2,
                truncated: true,
            },
        },
        ObjectStoreResponse::Page {
            page: ObjectListingPage {
                objects: vec![ObjectSummary {
                    key: "a".to_string(),
                    size_bytes: 1,
                    storage_class: None,
                    last_modified: None,
                }],
                common_prefixes: vec!["b/".to_string()],
                next_continuation_token: Some("next".to_string()),
            },
        },
        ObjectStoreResponse::Metadata {
            metadata: ObjectMetadata {
                key: "a".to_string(),
                size_bytes: 1,
                content_type: None,
                last_modified: None,
                etag: None,
                storage_class: None,
                encryption: None,
                version_count: None,
            },
        },
        ObjectStoreResponse::Versions {
            versions: vec![ObjectVersionSummary {
                version_id: "v1".to_string(),
                is_latest: true,
                size_bytes: 1,
                last_modified: None,
            }],
        },
        ObjectStoreResponse::Done,
        ObjectStoreResponse::PrefixDeleted {
            outcome: DeletePrefixOutcome { deleted_count: 3 },
        },
        ObjectStoreResponse::Presigned {
            url: dbflux_ipc::SignedUrl("https://store.invalid/a".to_string()),
        },
        ObjectStoreResponse::BucketCreated {
            outcome: BucketCreateOutcome {
                warnings: vec!["no versioning".to_string()],
            },
        },
    ] {
        assert_postcard_roundtrip(&response_envelope(DriverResponseBody::ObjectStore(
            response,
        )));
    }
}

#[test]
fn request_fixtures_cover_every_variant() {
    let mut covered = BTreeSet::new();
    for (name, body) in request_variants() {
        assert_eq!(name, request_variant_name(&body), "fixture label");
        assert!(covered.insert(name), "duplicate fixture for {name}");
    }
    assert_eq!(covered, enum_variant_names::<DriverRequestBody>());
}

#[test]
fn response_fixtures_cover_every_variant() {
    let mut covered = BTreeSet::new();
    for (name, body) in response_variants() {
        assert_eq!(name, response_variant_name(&body), "fixture label");
        assert!(covered.insert(name), "duplicate fixture for {name}");
    }
    assert_eq!(covered, enum_variant_names::<DriverResponseBody>());
}

#[test]
fn every_request_variant_round_trips() {
    for (name, body) in request_variants() {
        assert_postcard_roundtrip_named(name, &request_envelope(body));
    }
}

#[test]
fn every_response_variant_round_trips() {
    for (name, body) in response_variants() {
        assert_postcard_roundtrip_named(name, &response_envelope(body));
    }
}

#[test]
fn root_section_def_round_trips_with_optional_fields_set_and_unset() {
    for section in [full_root_section(), bare_root_section()] {
        assert_postcard_roundtrip(&section);

        let encoded = postcard::to_allocvec(&section).expect("encode");
        let decoded: RootSectionDef = postcard::from_bytes(&encoded).expect("decode");
        assert_eq!(decoded, section);
    }
}

#[test]
fn root_section_page_round_trips_on_the_last_page() {
    for page in [
        root_section_page(),
        RootSectionPage {
            items: Vec::new(),
            next_page_token: None,
        },
    ] {
        let encoded = postcard::to_allocvec(&page).expect("encode");
        let decoded: RootSectionPage = postcard::from_bytes(&encoded).expect("decode");
        assert_eq!(decoded, page);
    }
}

#[test]
fn json_text_round_trips_through_postcard() {
    let value = json!({"a": 1, "nested": [true, null, "x"]});
    let text = JsonText::new(value.clone());

    assert_postcard_roundtrip(&text);

    let encoded = postcard::to_allocvec(&text).expect("encode");
    let decoded: JsonText = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(decoded.value(), &value);
}

#[test]
fn document_insert_round_trips_with_filter_values() {
    let documents = vec![
        json!({"_id": "a", "status": "paid", "tags": ["x", "y"]}),
        json!({"_id": "b", "nested": {"ok": true, "n": null}}),
    ];
    let insert = DocumentInsert::many("events".to_string(), documents.clone());
    let dto = DocumentInsertDto::from(insert);

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: DocumentInsertDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = DocumentInsert::from(decoded);
    assert_eq!(restored.documents, documents);
    assert_eq!(restored.database, None);
}

#[test]
fn document_update_and_delete_round_trip() {
    let update = document_update();
    let dto = DocumentUpdateDto::from(update.clone());

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: DocumentUpdateDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = DocumentUpdate::from(decoded);
    assert_eq!(restored.collection, "events");
    assert_eq!(restored.database.as_deref(), Some("analytics"));
    assert_eq!(restored.filter.filter, json!({"status": "pending"}));
    assert_eq!(
        restored.update,
        json!({"$set": {"status": "paid"}, "$inc": {"attempts": 1}})
    );
    assert!(restored.many);
    assert!(restored.upsert);

    let delete = document_delete();
    let dto = DocumentDeleteDto::from(delete.clone());

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: DocumentDeleteDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = DocumentDelete::from(decoded);
    assert_eq!(restored.collection, "events");
    assert_eq!(restored.database.as_deref(), Some("analytics"));
    assert_eq!(restored.filter.filter, json!({"status": "paid"}));
    assert!(restored.many);
}

#[test]
fn filtered_collection_browse_round_trips() {
    let request = CollectionBrowseRequest::new(CollectionRef::new("analytics", "events"))
        .with_filter(json!({"status": "paid"}))
        .with_projection(json!({"status": 1, "total": 1}))
        .with_sort(json!({"total": -1}));
    let dto = CollectionBrowseRequestDto::from(request);

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: CollectionBrowseRequestDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = CollectionBrowseRequest::from(decoded);
    assert_eq!(restored.filter, Some(json!({"status": "paid"})));
    assert_eq!(restored.projection, Some(json!({"status": 1, "total": 1})));
    assert_eq!(restored.sort, Some(json!({"total": -1})));
    assert!(restored.semantic_filter.is_none());
}

#[test]
fn collection_browse_without_a_semantic_filter_still_encodes_semantic_filter() {
    let request = CollectionBrowseRequest::new(CollectionRef::new("analytics", "events"));
    assert!(request.semantic_filter.is_none());

    let dto = CollectionBrowseRequestDto::from(request);
    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: CollectionBrowseRequestDto = postcard::from_bytes(&encoded).expect("decode");
    assert!(
        decoded.semantic_filter.is_none(),
        "a None semantic_filter must still occupy a frame slot"
    );

    let reencoded = postcard::to_allocvec(&decoded).expect("re-encode");
    assert_eq!(
        encoded, reencoded,
        "semantic_filter omission desynchronised the frame"
    );
}

#[test]
fn unfiltered_count_collection_round_trips() {
    let request = CollectionCountRequest::new(CollectionRef::new("analytics", "events"));
    assert!(request.filter.is_none());
    assert!(request.semantic_filter.is_none());

    let dto = CollectionCountRequestDto::from(request);

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: CollectionCountRequestDto = postcard::from_bytes(&encoded).expect("decode");
    assert!(decoded.filter.is_none());
    assert!(decoded.semantic_filter.is_none());
}

#[test]
fn table_browse_and_count_without_semantic_filter_round_trip() {
    let browse = TableBrowseRequest::new(TableRef::new("users"));
    assert!(browse.semantic_filter.is_none());
    assert!(browse.columns.is_empty());

    assert_postcard_roundtrip(&browse);

    let encoded = postcard::to_allocvec(&browse).expect("encode");
    let decoded: TableBrowseRequest = postcard::from_bytes(&encoded).expect("decode");
    assert!(decoded.semantic_filter.is_none());
    assert!(decoded.columns.is_empty());

    let count = TableCountRequest::new(TableRef::new("users"));
    assert!(count.semantic_filter.is_none());

    assert_postcard_roundtrip(&count);

    let encoded = postcard::to_allocvec(&count).expect("encode");
    let decoded: TableCountRequest = postcard::from_bytes(&encoded).expect("decode");
    assert!(decoded.semantic_filter.is_none());
}

#[test]
fn column_info_without_enum_values_round_trips() {
    let columns = vec![
        SchemaColumnInfo {
            table_name: "users".to_string(),
            column: ColumnInfo {
                name: "id".to_string(),
                type_name: "int4".to_string(),
                nullable: false,
                is_primary_key: true,
                default_value: None,
                enum_values: None,
            },
        },
        SchemaColumnInfo {
            table_name: "users".to_string(),
            column: ColumnInfo {
                name: "email".to_string(),
                type_name: "varchar(255)".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: Some("''".to_string()),
                enum_values: None,
            },
        },
    ];

    assert_postcard_roundtrip(&columns);

    let encoded = postcard::to_allocvec(&columns).expect("encode");
    let decoded: Vec<SchemaColumnInfo> = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(decoded.len(), 2);
    assert!(
        decoded
            .iter()
            .all(|column| column.column.enum_values.is_none())
    );
    assert_eq!(decoded[1].column.default_value.as_deref(), Some("''"));
}

#[test]
fn crud_result_without_metadata_round_trips() {
    let dto = CrudResultDto::from(CrudResult::new(1, None));

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: CrudResultDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = CrudResult::from(decoded);
    assert_eq!(restored.affected_rows, 1);
    assert!(restored.returning_row.is_none());
    assert!(restored.metadata_extra.is_none());

    let dto = CrudResultDto::from(CrudResult::empty());

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: CrudResultDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = CrudResult::from(decoded);
    assert_eq!(restored.affected_rows, 0);
    assert!(restored.returning_row.is_none());
    assert!(restored.metadata_extra.is_none());
}

#[test]
fn row_patch_and_insert_without_type_names_round_trip() {
    let patch = row_patch();

    assert_postcard_roundtrip(&patch);

    let encoded = postcard::to_allocvec(&patch).expect("encode");
    let decoded: RowPatch = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(decoded.changes.len(), 2);
    assert_eq!(decoded.changes[0].name, "name");
    assert_eq!(decoded.changes[0].value, Value::Text("Ada".to_string()));
    assert_eq!(decoded.changes[1].name, "age");
    assert_eq!(decoded.changes[1].value, Value::Int(36));
    assert!(
        decoded
            .changes
            .iter()
            .all(|change| change.type_name.is_none())
    );

    let insert = row_insert();

    assert_postcard_roundtrip(&insert);

    let encoded = postcard::to_allocvec(&insert).expect("encode");
    let decoded: RowInsert = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(decoded.assignments.len(), 2);
    assert_eq!(decoded.assignments[0].name, "name");
    assert_eq!(decoded.assignments[0].value, Value::Text("Ada".to_string()));
    assert!(
        decoded
            .assignments
            .iter()
            .all(|assignment| assignment.type_name.is_none())
    );
}

#[test]
fn row_patch_and_insert_with_expressions_round_trip() {
    let insert = RowInsert::with_typed_assignments(
        "users".to_string(),
        Some("public".to_string()),
        vec![
            ColumnAssignment::expression("id", "gen_random_uuid()"),
            ColumnAssignment::typed("name", Value::Text("now()".to_string()), "text"),
        ],
    );
    assert_postcard_roundtrip(&insert);

    let encoded = postcard::to_allocvec(&insert).expect("encode");
    let decoded: RowInsert = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(
        decoded.assignments[0].expression.as_deref(),
        Some("gen_random_uuid()")
    );
    assert_eq!(decoded.assignments[0].value, Value::Null);
    assert!(decoded.assignments[1].expression.is_none());
    assert_eq!(
        decoded.assignments[1].value,
        Value::Text("now()".to_string())
    );
    assert_eq!(decoded.assignments[1].type_name.as_deref(), Some("text"));

    let patch = RowPatch::with_typed_changes(
        RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
        "users".to_string(),
        None,
        vec![
            ColumnAssignment::new("name", Value::Text("Ada".to_string())),
            ColumnAssignment::expression("deleted_at", "now()"),
        ],
    );
    assert_postcard_roundtrip(&patch);

    let encoded = postcard::to_allocvec(&patch).expect("encode");
    let decoded: RowPatch = postcard::from_bytes(&encoded).expect("decode");
    assert!(decoded.changes[0].expression.is_none());
    assert_eq!(decoded.changes[1].expression.as_deref(), Some("now()"));
}

/// The v1.9 `RowInsert` wire shape, copied byte-for-byte from before cell
/// expressions existed. A v1.9 peer decodes exactly this and ignores trailing
/// bytes, so the old request variants must never carry more.
#[derive(Serialize, Deserialize)]
struct BaselineRowInsertV19 {
    table: String,
    schema: Option<String>,
    columns: Vec<String>,
    values: Vec<Value>,
    column_types: Vec<Option<String>>,
}

/// The v1.9 `RowPatch` wire shape; see [`BaselineRowInsertV19`].
#[derive(Serialize, Deserialize)]
struct BaselineRowPatchV19 {
    identity: RowIdentity,
    table: String,
    schema: Option<String>,
    changes: Vec<(String, Value)>,
    change_types: Vec<Option<String>>,
}

fn typed_insert() -> RowInsert {
    RowInsert::with_typed_assignments(
        "users".to_string(),
        Some("public".to_string()),
        vec![
            ColumnAssignment::typed("name", Value::Text("Ada".to_string()), "text"),
            ColumnAssignment::new("age", Value::Int(36)),
        ],
    )
}

fn typed_patch() -> RowPatch {
    RowPatch::with_typed_changes(
        RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
        "users".to_string(),
        None,
        vec![
            ColumnAssignment::typed("name", Value::Text("Ada".to_string()), "text"),
            ColumnAssignment::new("age", Value::Int(36)),
        ],
    )
}

#[test]
fn insert_row_without_expressions_keeps_the_v1_9_frame_byte_for_byte() {
    let body = DriverRequestBody::InsertRow {
        insert: typed_insert(),
    };
    let encoded = postcard::to_allocvec(&body).expect("encode");

    let baseline = BaselineRowInsertV19 {
        table: "users".to_string(),
        schema: Some("public".to_string()),
        columns: vec!["name".to_string(), "age".to_string()],
        values: vec![Value::Text("Ada".to_string()), Value::Int(36)],
        column_types: vec![Some("text".to_string()), None],
    };
    let expected = postcard::to_allocvec(&baseline).expect("baseline");

    assert_eq!(&encoded[1..], expected.as_slice());
    assert_postcard_roundtrip(&body);
}

#[test]
fn update_row_without_expressions_keeps_the_v1_9_frame_byte_for_byte() {
    let body = DriverRequestBody::UpdateRow {
        patch: typed_patch(),
    };
    let encoded = postcard::to_allocvec(&body).expect("encode");

    let baseline = BaselineRowPatchV19 {
        identity: RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
        table: "users".to_string(),
        schema: None,
        changes: vec![
            ("name".to_string(), Value::Text("Ada".to_string())),
            ("age".to_string(), Value::Int(36)),
        ],
        change_types: vec![Some("text".to_string()), None],
    };
    let expected = postcard::to_allocvec(&baseline).expect("baseline");

    assert_eq!(&encoded[1..], expected.as_slice());
    assert_postcard_roundtrip(&body);
}

#[test]
fn a_v1_9_frame_decodes_into_the_old_request_variants() {
    let baseline = BaselineRowInsertV19 {
        table: "users".to_string(),
        schema: None,
        columns: vec!["name".to_string()],
        values: vec![Value::Text("Ada".to_string())],
        column_types: vec![],
    };
    let reference = postcard::to_allocvec(&DriverRequestBody::InsertRow {
        insert: typed_insert(),
    })
    .expect("encode");
    let mut frame = vec![reference[0]];
    frame.extend(postcard::to_allocvec(&baseline).expect("baseline"));

    match postcard::from_bytes::<DriverRequestBody>(&frame).expect("decode") {
        DriverRequestBody::InsertRow { insert } => {
            assert_eq!(insert.assignments.len(), 1);
            assert!(insert.assignments[0].expression.is_none());
        }
        other => panic!("expected InsertRow, got {other:?}"),
    }
}

#[test]
fn the_old_row_variants_refuse_to_drop_an_expression() {
    let insert = DriverRequestBody::InsertRow {
        insert: RowInsert::with_typed_assignments(
            "users".to_string(),
            None,
            vec![ColumnAssignment::expression("id", "gen_random_uuid()")],
        ),
    };
    assert!(postcard::to_allocvec(&insert).is_err());

    let update = DriverRequestBody::UpdateRow {
        patch: RowPatch::with_typed_changes(
            RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
            "users".to_string(),
            None,
            vec![ColumnAssignment::expression("deleted_at", "now()")],
        ),
    };
    assert!(postcard::to_allocvec(&update).is_err());
}

#[test]
fn the_v2_row_variants_carry_expressions_and_are_appended_last() {
    let insert = DriverRequestBody::InsertRowV2 {
        insert: RowInsert::with_typed_assignments(
            "users".to_string(),
            None,
            vec![
                ColumnAssignment::expression("id", "gen_random_uuid()"),
                ColumnAssignment::new("name", Value::Text("Ada".to_string())),
            ],
        ),
    };
    assert_postcard_roundtrip(&insert);
    let encoded = postcard::to_allocvec(&insert).expect("encode");
    match postcard::from_bytes::<DriverRequestBody>(&encoded).expect("decode") {
        DriverRequestBody::InsertRowV2 { insert } => {
            assert_eq!(
                insert.assignments[0].expression.as_deref(),
                Some("gen_random_uuid()")
            );
            assert!(insert.assignments[1].expression.is_none());
        }
        other => panic!("expected InsertRowV2, got {other:?}"),
    }

    let update = DriverRequestBody::UpdateRowV2 {
        patch: RowPatch::with_typed_changes(
            RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
            "users".to_string(),
            None,
            vec![ColumnAssignment::expression("deleted_at", "now()")],
        ),
    };
    assert_postcard_roundtrip(&update);
    let encoded = postcard::to_allocvec(&update).expect("encode");
    match postcard::from_bytes::<DriverRequestBody>(&encoded).expect("decode") {
        DriverRequestBody::UpdateRowV2 { patch } => {
            assert_eq!(patch.changes[0].expression.as_deref(), Some("now()"));
        }
        other => panic!("expected UpdateRowV2, got {other:?}"),
    }
}

#[test]
fn execution_context_without_source_round_trips() {
    let request = QueryRequest {
        execution_context: Some(ExecutionContext {
            connection_id: Some(session_id()),
            database: Some("analytics".to_string()),
            schema: Some("public".to_string()),
            container: None,
            source: None,
        }),
        ..Default::default()
    };
    let dto = QueryRequestDto::from(&request);

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: QueryRequestDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = QueryRequest::from(decoded);
    match restored.execution_context {
        Some(ExecutionContext {
            database,
            source: None,
            ..
        }) => assert_eq!(database.as_deref(), Some("analytics")),
        other => panic!("unexpected execution context: {other:?}"),
    }

    let request = QueryRequest {
        execution_context: Some(ExecutionContext {
            connection_id: Some(session_id()),
            database: Some("analytics".to_string()),
            schema: None,
            container: Some("events".to_string()),
            source: Some(ExecutionSourceContext::CollectionWindow {
                targets: vec!["/aws/lambda/app".to_string(), "/aws/ecs/api".to_string()],
                start_ms: 1_710_000_000_000,
                end_ms: 1_710_000_300_000,
                query_mode: None,
            }),
        }),
        ..Default::default()
    };
    let dto = QueryRequestDto::from(&request);

    assert_postcard_roundtrip(&dto);

    let encoded = postcard::to_allocvec(&dto).expect("encode");
    let decoded: QueryRequestDto = postcard::from_bytes(&encoded).expect("decode");
    let restored = QueryRequest::from(decoded);
    match restored.execution_context {
        Some(ExecutionContext {
            source:
                Some(ExecutionSourceContext::CollectionWindow {
                    targets,
                    query_mode,
                    ..
                }),
            ..
        }) => {
            assert!(
                query_mode.is_none(),
                "a None query_mode must still occupy a frame slot"
            );
            assert_eq!(targets.len(), 2);
        }
        other => panic!("unexpected execution context: {other:?}"),
    }
}

#[test]
fn form_section_without_icon_round_trips() {
    let form = DriverFormDef {
        tabs: vec![FormTab {
            id: "main".to_string(),
            label: "Main".to_string(),
            sections: vec![FormSection {
                title: "Server".to_string(),
                icon: None,
                fields: Vec::new(),
            }],
        }],
    };

    assert_postcard_roundtrip(&form);

    let encoded = postcard::to_allocvec(&form).expect("encode");
    let decoded: DriverFormDef = postcard::from_bytes(&encoded).expect("decode");
    assert_eq!(decoded.tabs.len(), 1);
    assert_eq!(decoded.tabs[0].sections.len(), 1);
    assert!(
        decoded.tabs[0].sections[0].icon.is_none(),
        "a None icon must still occupy a frame slot"
    );

    let response = DriverResponseBody::Hello(hello_response());
    assert_postcard_roundtrip(&response);
}

#[test]
fn data_structure_variants_keep_their_postcard_indices() {
    use dbflux_core::{DataStructure, DocumentSchema, KeyValueSchema, TimeSeriesSchema};

    let cases = [
        (DataStructure::Relational(RelationalSchema::default()), 0u8),
        (DataStructure::Document(DocumentSchema::default()), 1),
        (DataStructure::KeyValue(KeyValueSchema::default()), 2),
        (DataStructure::ReservedGraph, 3),
        (DataStructure::ReservedWideColumn, 4),
        (DataStructure::TimeSeries(TimeSeriesSchema::default()), 5),
    ];

    for (structure, expected_index) in cases {
        let bytes = postcard::to_allocvec(&structure).expect("encode data structure");
        assert_eq!(bytes.first(), Some(&expected_index), "{structure:?}");

        let decoded: DataStructure = postcard::from_bytes(&bytes).expect("decode data structure");
        let reencoded = postcard::to_allocvec(&decoded).expect("re-encode data structure");
        assert_eq!(reencoded, bytes, "{structure:?}");
    }
}

#[test]
fn database_category_variants_keep_their_postcard_indices() {
    use dbflux_core::DatabaseCategory;

    let cases = [
        (DatabaseCategory::Relational, 0u8),
        (DatabaseCategory::Document, 1),
        (DatabaseCategory::KeyValue, 2),
        (DatabaseCategory::ReservedGraph, 3),
        (DatabaseCategory::TimeSeries, 4),
        (DatabaseCategory::ReservedWideColumn, 5),
        (DatabaseCategory::LogStream, 6),
        (DatabaseCategory::ObjectStorage, 7),
        (DatabaseCategory::SecretStore, 8),
    ];

    for (category, expected_index) in cases {
        let bytes = postcard::to_allocvec(&category).expect("encode category");
        assert_eq!(bytes, vec![expected_index], "{category:?}");

        let decoded: DatabaseCategory = postcard::from_bytes(&bytes).expect("decode category");
        assert_eq!(decoded, category);
    }
}

/// The base `RowInsert`/`RowPatch` wire shapes default their trailing type
/// vectors, so a self-describing frame that omits them still decodes through
/// the frozen v1.9 shapes. `postcard` frames are positional and unaffected.
#[test]
fn self_describing_row_write_frames_without_type_vectors_still_decode() {
    let insert: DriverRequestBody = serde_json::from_value(json!({
        "InsertRow": {
            "insert": { "table": "users", "schema": null, "columns": [], "values": [] }
        }
    }))
    .expect("insert frame without column_types");
    assert!(matches!(insert, DriverRequestBody::InsertRow { .. }));

    let patch: DriverRequestBody = serde_json::from_value(json!({
        "UpdateRow": {
            "patch": {
                "identity": serde_json::to_value(RowIdentity::composite(vec![], vec![]))
                    .expect("identity"),
                "table": "users",
                "schema": null,
                "changes": []
            }
        }
    }))
    .expect("patch frame without change_types");
    assert!(matches!(patch, DriverRequestBody::UpdateRow { .. }));
}

/// Content travels as bytes on the driver socket and as base64 on the JSON
/// operator channel, and no log of a message shows it.
#[test]
fn every_object_content_request_round_trips_on_both_channels() {
    let data = dbflux_ipc::Content(b"topsecret".to_vec());
    let id = uuid::Uuid::from_u128(3);
    let requests = [
        ObjectStoreRequest::ReadBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            range: Some((1, 2)),
        },
        ObjectStoreRequest::ReadChunk {
            transfer_id: id,
            offset: 4,
        },
        ObjectStoreRequest::WriteBegin {
            bucket: "b".to_string(),
            key: "k".to_string(),
            content_type: None,
            size: 9,
        },
        ObjectStoreRequest::WriteChunk {
            transfer_id: id,
            offset: 0,
            data: data.clone(),
        },
        ObjectStoreRequest::WriteCommit { transfer_id: id },
        ObjectStoreRequest::EndTransfer { transfer_id: id },
        ObjectStoreRequest::RangeReads,
    ];
    for request in requests {
        let shown = format!("{request:?}");
        let bytes = postcard::to_allocvec(&request).expect("encode");
        let decoded: ObjectStoreRequest = postcard::from_bytes(&bytes).expect("decode");
        let text = serde_json::to_string(&request).expect("encode as text");
        let parsed: ObjectStoreRequest = serde_json::from_str(&text).expect("decode the text");

        assert_eq!(format!("{decoded:?}"), shown);
        assert_eq!(format!("{parsed:?}"), shown);
        // `Debug` shows only how much content there is.
        for received in [&decoded, &parsed] {
            if let ObjectStoreRequest::WriteChunk { data: received, .. } = received {
                assert_eq!(received.0, data.0);
            }
        }
        assert!(!shown.contains("116, 111"), "{shown}");
        assert!(!text.contains("topsecret"), "{text}");
    }

    let chunk = vec![200u8; dbflux_ipc::CONTENT_CHUNK_BYTES as usize];
    let response = ObjectStoreResponse::ReadData {
        data: dbflux_ipc::Content(chunk.clone()),
    };
    let binary = postcard::to_allocvec(&response).expect("encode");
    let text = serde_json::to_string(&response).expect("encode as text");

    for received in [
        postcard::from_bytes::<ObjectStoreResponse>(&binary).expect("decode"),
        serde_json::from_str(&text).expect("decode the text"),
    ] {
        let ObjectStoreResponse::ReadData { data } = received else {
            panic!("read data");
        };
        assert_eq!(data.0, chunk);
    }
    assert!(binary.len() < chunk.len() + 16, "{}", binary.len());
    assert!(text.len() < chunk.len() * 3 / 2, "{}", text.len());
}

/// A value crosses both encodings whole, and never shows in `Debug`.
#[test]
fn a_secret_value_round_trips_and_is_redacted() {
    use dbflux_core::SecretPayload;
    use dbflux_core::secrecy::ExposeSecret;

    let bytes: Vec<u8> = vec![0, 159, 255, 10];
    for payload in [
        SecretPayload::Text("marker-wire-value \"quoted\"".to_string().into()),
        SecretPayload::Binary(bytes.clone().into()),
    ] {
        let request = DriverRequestBody::SecretStore(SecretStoreRequest::PutValue {
            store_id: "flat".to_string(),
            name: "app/db".to_string(),
            payload: WirePayload(payload),
            stage: None,
        });
        let shown = format!("{request:?}");
        assert!(!shown.contains("marker-wire-value"), "{shown}");
        assert!(!shown.contains("159"), "{shown}");

        let binary = postcard::to_allocvec(&request).expect("encode");
        let json = serde_json::to_vec(&request).expect("encode");
        for decoded in [
            postcard::from_bytes::<DriverRequestBody>(&binary).expect("decode"),
            serde_json::from_slice::<DriverRequestBody>(&json).expect("decode"),
        ] {
            let DriverRequestBody::SecretStore(SecretStoreRequest::PutValue { payload, .. }) =
                decoded
            else {
                panic!("another request");
            };
            match payload.0 {
                SecretPayload::Text(text) => {
                    assert_eq!(text.expose_secret(), "marker-wire-value \"quoted\"");
                }
                SecretPayload::Binary(found) => assert_eq!(found.expose_secret(), bytes),
            }
        }
    }
}
