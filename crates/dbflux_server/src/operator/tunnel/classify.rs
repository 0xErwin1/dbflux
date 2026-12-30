//! What the daemon makes of one tunnelled request, decided from the request
//! alone and never from anything the client says about it.
//!
//! The match over [`DriverRequestBody`] below has no catch-all arm on purpose:
//! a request kind the driver protocol gains later does not compile here until
//! somebody decides what it is, so the daemon can never run a request it was
//! not taught to classify.

use dbflux_core::{
    ColumnAssignment, DangerousQueryKind, DocumentDelete, DocumentUpdate, ExecutionClassification,
    LanguageService, QueryLanguage, RecordIdentity, classify_query_for_language,
    classify_user_query, classify_user_request,
};
use dbflux_ipc::ProtocolVersion;
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::driver_protocol::DriverRequestBody;
use serde_json::Value as Json;

use super::super::ChannelError;
use super::super::audit::AuditTarget;
use super::super::policy::classification_rank;
use super::super::statement::query_mode_of;

/// What the pipeline does with a request.
pub(in crate::operator) enum Verdict {
    /// Answered from the session's driver; nothing runs. It carries the
    /// protocol versions the client speaks.
    Hello(Vec<ProtocolVersion>),
    /// Answered from the session's own connection: the facts of the session.
    /// A region opens the connection there instead of the profile's own.
    OpenSession {
        region: Option<String>,
    },
    /// Reaches the connection under the rules at the rated class.
    Run(Rated),
    /// A root section action: its class is what the driver declares for it,
    /// so it is known once the connection is open.
    RootSectionAction {
        section_id: String,
        item_id: String,
        action_id: String,
    },
    Refuse(Refusal),
}

/// A request the daemon refuses outright, and whether the refusal is a row of
/// the audit log.
pub(in crate::operator) struct Refusal {
    pub(in crate::operator) error: ChannelError,
    pub(in crate::operator) kind: &'static str,
    pub(in crate::operator) audited: bool,
}

/// The shape of the answer a request produces, for the paging of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::operator) enum ResultShape {
    /// No rows.
    None,
    /// A statement's result sets, run as `execute_statement` runs them.
    Statement { with_handle: bool },
    /// The result sets of a browse, an explain or a describe.
    Browse,
}

/// A request rated, with what the gate needs to judge it.
pub(in crate::operator) struct Rated {
    pub(in crate::operator) class: ExecutionClassification,
    /// The request's name in the audit log.
    pub(in crate::operator) kind: &'static str,
    /// Whether the request is a row of the audit log: everything but
    /// metadata, which is not audited on this channel either.
    pub(in crate::operator) audited: bool,
    /// The text the driver will read, judged by the driver's language
    /// service once the connection is open.
    pub(in crate::operator) text: Option<String>,
    /// The query mode the text runs in, when the request names one.
    pub(in crate::operator) mode: Option<String>,
    /// A danger the request's structure shows without reading text.
    pub(in crate::operator) structural_danger: Option<DangerousQueryKind>,
    pub(in crate::operator) shape: ResultShape,
    /// The text is raw SQL the driver splices into a query of its own (a
    /// filter, an explained query): it runs where the database refuses
    /// writes, or not at all.
    pub(in crate::operator) raw_text: bool,
    /// What the request acts on, for its audit row.
    pub(in crate::operator) target: Option<AuditTarget>,
}

impl Rated {
    fn new(class: ExecutionClassification, kind: &'static str) -> Self {
        Self {
            class,
            kind,
            audited: classification_rank(class)
                > classification_rank(ExecutionClassification::Metadata),
            text: None,
            mode: None,
            structural_danger: None,
            shape: ResultShape::None,
            raw_text: false,
            target: None,
        }
    }

    /// A root section action, rated at the class its driver declares.
    pub(in crate::operator) fn for_root_action(
        class: ExecutionClassification,
        kind: &'static str,
    ) -> Self {
        Self::new(class, kind)
    }

    fn metadata(kind: &'static str) -> Self {
        Self::new(ExecutionClassification::Metadata, kind)
    }

    fn read(kind: &'static str) -> Self {
        Self::new(ExecutionClassification::Read, kind)
    }

    fn write(kind: &'static str) -> Self {
        Self::new(ExecutionClassification::Write, kind)
    }

    fn destructive(kind: &'static str) -> Self {
        Self::new(ExecutionClassification::Destructive, kind)
    }

    fn browsing(mut self) -> Self {
        self.shape = ResultShape::Browse;
        self
    }

    fn danger(mut self, danger: Option<DangerousQueryKind>) -> Self {
        self.structural_danger = danger;
        self
    }
}

/// Whether the request controls the session's own work instead of reaching
/// for data: these are answered at once, on a bucket of their own, so a
/// statement in flight can still be stopped.
pub(in crate::operator) fn is_control(body: &DriverRequestBody) -> bool {
    matches!(
        body,
        DriverRequestBody::Cancel { .. }
            | DriverRequestBody::CancelActive
            | DriverRequestBody::CleanupAfterCancel
    )
}

fn refuse(code: &'static str, kind: &'static str, message: &str) -> Verdict {
    Verdict::Refuse(Refusal {
        error: ChannelError::new(code, message),
        kind,
        audited: false,
    })
}

fn invalid(kind: &'static str, message: &str) -> Verdict {
    refuse(error_code::INVALID_REQUEST, kind, message)
}

/// The higher of two classifications.
fn at_least(
    class: ExecutionClassification,
    floor: ExecutionClassification,
) -> ExecutionClassification {
    if classification_rank(class) >= classification_rank(floor) {
        class
    } else {
        floor
    }
}

/// An empty filter selects everything.
fn filter_selects_everything(filter: &Json) -> bool {
    match filter {
        Json::Null => true,
        Json::Object(object) => object.is_empty(),
        _ => false,
    }
}

/// The danger a row identity shows: one that names no column selects every
/// row of the table.
fn identity_danger(
    identity: &RecordIdentity,
    unbounded: DangerousQueryKind,
) -> Result<Option<DangerousQueryKind>, ()> {
    match identity {
        RecordIdentity::Composite { columns, values } if columns.len() != values.len() => Err(()),
        RecordIdentity::Composite { columns, .. } if columns.is_empty() => Ok(Some(unbounded)),
        RecordIdentity::Composite { .. } | RecordIdentity::ObjectId(_) | RecordIdentity::Key(_) => {
            Ok(None)
        }
    }
}

fn expression_danger(assignments: &[ColumnAssignment]) -> Option<DangerousQueryKind> {
    assignments
        .iter()
        .any(ColumnAssignment::is_expression)
        .then_some(DangerousQueryKind::RawExpressionInSet)
}

/// A SQL filter as the statement the driver will build around it, so the
/// shared classifier reads what would run (a stacked statement included).
fn filter_statement(filter: &str) -> Option<String> {
    let trimmed = filter.trim();
    (!trimmed.is_empty()).then(|| format!("SELECT 1 FROM t WHERE {trimmed}"))
}

/// A read that carries raw SQL: rated at the higher of a read and what the
/// text itself is.
fn raw_sql_read(
    kind: &'static str,
    text: Option<String>,
    language: &QueryLanguage,
    service: Option<&dyn LanguageService>,
) -> Rated {
    let Some(text) = text else {
        return Rated::read(kind).browsing();
    };
    let class = at_least(
        match service {
            Some(_) => classify_user_query(language, &text, service),
            None => classify_query_for_language(language, &text),
        },
        ExecutionClassification::Read,
    );
    let mut rated = Rated::new(class, kind).browsing();
    rated.text = Some(text);
    rated.raw_text = true;
    rated
}

fn row_write(
    kind: &'static str,
    class: ExecutionClassification,
    danger: Result<Option<DangerousQueryKind>, ()>,
) -> Verdict {
    match danger {
        Ok(danger) => Verdict::Run(Rated::new(class, kind).danger(danger)),
        Err(()) => Verdict::Refuse(Refusal {
            error: ChannelError::new(
                error_code::UNCLASSIFIABLE_REQUEST,
                "the row identity names columns and values that do not pair up, so the daemon \
                 cannot tell which rows it selects",
            ),
            kind,
            audited: true,
        }),
    }
}

/// Rates one request. `language` is the query language of the session's
/// driver and `service` its language service when that needs no connection;
/// they decide how the text of a statement is read.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub(in crate::operator) fn classify(
    body: &DriverRequestBody,
    language: &QueryLanguage,
    service: Option<&dyn LanguageService>,
) -> Verdict {
    use DriverRequestBody as Body;

    match body {
        // The operator session is the only session: the driver protocol's
        // handshake and session lifecycle open and close nothing here.
        Body::Hello(hello) => Verdict::Hello(hello.supported_versions.clone()),
        Body::OpenSession {
            profile_json,
            password,
            ssh_secret,
        } => {
            if profile_json.is_empty() && password.is_none() && ssh_secret.is_none() {
                Verdict::OpenSession { region: None }
            } else {
                invalid(
                    "open_session",
                    "the operator session is bound to its profile; a tunnelled open_session \
                     carries no profile and no secret and only describes the session",
                )
            }
        }
        Body::CloseSession => invalid(
            "close_session",
            "a tunnelled close_session closes nothing; close the operator session with \
             close_session",
        ),

        // Control of the session's own work: handled before classification
        // by the dispatch loop, and never reaches the pipeline.
        Body::Cancel { .. } | Body::CancelActive | Body::CleanupAfterCancel => invalid(
            "cancel",
            "a cancel is answered on the control path, not through the request pipeline",
        ),

        // Statements: rated by the language's classifier, the same way
        // `execute_statement` rates them.
        Body::Execute { request } | Body::ExecuteWithHandle { request } => {
            let with_handle = matches!(body, Body::ExecuteWithHandle { .. });
            let mode = query_mode_of(request);
            let class = classify_user_request(language, &request.sql, mode, service);
            let mut rated = Rated::new(class, "execute");
            rated.mode = mode.map(str::to_string);
            rated.audited = true;
            rated.text = Some(request.sql.clone());
            rated.shape = ResultShape::Statement { with_handle };
            Verdict::Run(rated)
        }

        // Metadata: no row of data is read or written.
        Body::Ping => Verdict::Run(Rated::metadata("ping")),
        Body::Schema => Verdict::Run(Rated::metadata("schema")),
        Body::ListDatabases => Verdict::Run(Rated::metadata("list_databases")),
        Body::SchemaForDatabase { .. } => Verdict::Run(Rated::metadata("schema_for_database")),
        Body::TableDetails { .. } => Verdict::Run(Rated::metadata("table_details")),
        Body::ViewDetails { .. } => Verdict::Run(Rated::metadata("view_details")),
        Body::SchemaTypes { .. } => Verdict::Run(Rated::metadata("schema_types")),
        Body::SchemaIndexes { .. } => Verdict::Run(Rated::metadata("schema_indexes")),
        Body::SchemaForeignKeys { .. } => Verdict::Run(Rated::metadata("schema_foreign_keys")),
        Body::SchemaColumns { .. } => Verdict::Run(Rated::metadata("schema_columns")),
        Body::ActiveDatabase => Verdict::Run(Rated::metadata("active_database")),
        // The session's own connection moves to another database; no data
        // changes, and no other session is touched.
        Body::SetActiveDatabase { .. } => Verdict::Run(Rated::metadata("set_active_database")),
        Body::PlanSemantic { .. } => Verdict::Run(Rated::metadata("plan_semantic")),
        // Code generators write text from a table's description and run
        // nothing.
        Body::CodeGenerators => Verdict::Run(Rated::metadata("code_generators")),
        Body::GenerateCode { .. } => Verdict::Run(Rated::metadata("generate_code")),
        Body::RootSections => Verdict::Run(Rated::metadata("root_sections")),

        Body::ObjectStore(request) => {
            let rating = super::object_store::rate(request);
            let mut rated = Rated::new(rating.class, rating.kind);
            rated.target = Some(rating.target);
            Verdict::Run(rated)
        }

        Body::SecretStore(dbflux_ipc::SecretStoreRequest::OpenInRegion { region }) => {
            Verdict::OpenSession {
                region: Some(region.clone()),
            }
        }
        Body::SecretStore(request) => {
            let rating = super::secret_store::rate(request);
            if rating.class == ExecutionClassification::Metadata {
                Verdict::Run(Rated::metadata(rating.kind))
            } else {
                Verdict::Run(Rated::new(rating.class, rating.kind))
            }
        }

        // Reads of data.
        Body::BrowseTable { request } => Verdict::Run(raw_sql_read(
            "browse_table",
            request.filter.as_deref().and_then(filter_statement),
            &QueryLanguage::Sql,
            None,
        )),
        Body::CountTable { request } => {
            let mut rated = raw_sql_read(
                "count_table",
                request.filter.as_deref().and_then(filter_statement),
                &QueryLanguage::Sql,
                None,
            );
            rated.shape = ResultShape::None;
            Verdict::Run(rated)
        }
        Body::Explain { request } => Verdict::Run(raw_sql_read(
            "explain",
            request
                .query
                .clone()
                .filter(|query| !query.trim().is_empty()),
            language,
            service,
        )),
        Body::DescribeTable { .. } => Verdict::Run(Rated::read("describe_table").browsing()),
        Body::BrowseCollection { .. } => Verdict::Run(Rated::read("browse_collection").browsing()),
        Body::CountCollection { .. } => Verdict::Run(Rated::read("count_collection")),
        Body::RootSectionItems { .. } => Verdict::Run(Rated::read("root_section_items")),
        Body::KvScanKeys { .. } => Verdict::Run(Rated::read("kv_scan_keys")),
        Body::KvGetKey { .. } => Verdict::Run(Rated::read("kv_get_key")),
        Body::KvExistsKey { .. } => Verdict::Run(Rated::read("kv_exists_key")),
        Body::KvKeyType { .. } => Verdict::Run(Rated::read("kv_key_type")),
        Body::KvKeyTtl { .. } => Verdict::Run(Rated::read("kv_key_ttl")),
        Body::KvBulkGet { .. } => Verdict::Run(Rated::read("kv_bulk_get")),
        Body::KvKeyCount { .. } => Verdict::Run(Rated::read("kv_key_count")),

        // Writes.
        Body::UpdateRow { patch } | Body::UpdateRowV2 { patch } => row_write(
            "update_row",
            ExecutionClassification::Write,
            identity_danger(&patch.identity, DangerousQueryKind::UpdateNoWhere)
                .map(|danger| danger.or(expression_danger(&patch.changes))),
        ),
        Body::InsertRow { insert } | Body::InsertRowV2 { insert } => {
            Verdict::Run(Rated::write("insert_row").danger(expression_danger(&insert.assignments)))
        }
        Body::DeleteRow { delete } => row_write(
            "delete_row",
            ExecutionClassification::Destructive,
            identity_danger(&delete.identity, DangerousQueryKind::DeleteNoWhere),
        ),
        Body::UpdateDocument { update } => {
            let update: DocumentUpdate = update.clone().into();
            let danger = (update.many && filter_selects_everything(&update.filter.filter))
                .then_some(DangerousQueryKind::MongoUpdateMany);
            Verdict::Run(Rated::write("update_document").danger(danger))
        }
        Body::InsertDocument { .. } => Verdict::Run(Rated::write("insert_document")),
        Body::DeleteDocument { delete } => {
            let delete: DocumentDelete = delete.clone().into();
            let danger = (delete.many && filter_selects_everything(&delete.filter.filter))
                .then_some(DangerousQueryKind::MongoDeleteMany);
            Verdict::Run(Rated::destructive("delete_document").danger(danger))
        }
        Body::KvSetKey { .. } => Verdict::Run(Rated::write("kv_set_key")),
        Body::KvExpireKey { .. } => Verdict::Run(Rated::write("kv_expire_key")),
        Body::KvPersistKey { .. } => Verdict::Run(Rated::write("kv_persist_key")),
        Body::KvRenameKey { .. } => Verdict::Run(Rated::write("kv_rename_key")),
        Body::KvHashSet { .. } => Verdict::Run(Rated::write("kv_hash_set")),
        Body::KvListSet { .. } => Verdict::Run(Rated::write("kv_list_set")),
        Body::KvListPush { .. } => Verdict::Run(Rated::write("kv_list_push")),
        Body::KvSetAdd { .. } => Verdict::Run(Rated::write("kv_set_add")),
        Body::KvZSetAdd { .. } => Verdict::Run(Rated::write("kv_zset_add")),
        Body::KvStreamAdd { .. } => Verdict::Run(Rated::write("kv_stream_add")),
        Body::KvDeleteKey { .. } => Verdict::Run(Rated::destructive("kv_delete_key")),
        Body::KvHashDelete { .. } => Verdict::Run(Rated::destructive("kv_hash_delete")),
        Body::KvListRemove { .. } => Verdict::Run(Rated::destructive("kv_list_remove")),
        Body::KvSetRemove { .. } => Verdict::Run(Rated::destructive("kv_set_remove")),
        Body::KvZSetRemove { .. } => Verdict::Run(Rated::destructive("kv_zset_remove")),
        Body::KvStreamDelete { .. } => Verdict::Run(Rated::destructive("kv_stream_delete")),

        Body::ExecuteRootSectionAction {
            section_id,
            item_id,
            action_id,
        } => Verdict::RootSectionAction {
            section_id: section_id.clone(),
            item_id: item_id.clone(),
            action_id: action_id.clone(),
        },
    }
}
