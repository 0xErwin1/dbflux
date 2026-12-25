//! Export orchestration (Table -> File): composes `TableSource`, an identity
//! `AutoColumnMap`, and `FileSink` through `run_transfer` for every selected
//! table, then writes one `manifest.json` for the whole folder.
//!
//! A table failure partway through the run (R4-002/B-007) does NOT abort the
//! whole run with a bare `Err`, which would discard every already-exported
//! table's result. `run_export` always returns `Ok(ExportOutcome)`, itemizing
//! every planned table's [`TableTransferStatus`]. Like a cancelled run, a run
//! with any `Failed` table skips writing `manifest.json` — a manifest missing
//! an entire table would misrepresent the bundle it points to.
//!
//! Deliberately GPUI-free (this crate has no GPUI dependency) — the caller
//! (an app/UI layer with a `TaskManager`) supplies `on_progress` and is
//! responsible for wiring it to real task-progress reporting, and for
//! dispatching this synchronous, blocking work onto a background thread.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use unicode_normalization::UnicodeNormalization;

use dbflux_core::{CancelToken, Connection, TransferColumn};
use dbflux_export::FormatOptions;

use crate::column_map::AutoColumnMap;
use crate::file_sink::{FileFormat, FileSink};
use crate::manifest::{ManifestSource, ManifestTable, TransferManifest};
use crate::pipeline::{
    TableMappingMode, TableTransferStatus, TransferError, TransferOutcome, run_transfer,
};
use crate::table_source::TableSource;

/// One table selected for export, with its column shape already resolved by
/// the caller (e.g. from `Connection::table_details`).
pub struct ExportTable {
    pub schema: Option<String>,
    pub name: String,
    pub columns: Vec<TransferColumn>,
    /// Best-effort row count, when cheaply known, for progress reporting.
    pub estimated_total: Option<u64>,
}

/// Fixed per-run settings for [`run_export`], grouped to keep the function's
/// argument count reasonable.
pub struct ExportOptions<'a> {
    pub driver_id: &'a str,
    pub database: &'a str,
    pub format: FileFormat,
    /// Maximum rows per chunk read from the source / written to the sink.
    pub segment_size: u32,
    /// CSV delimiter and encoding, NULL text and date format. A format
    /// ignores the options it does not use; the manifest records the rest so
    /// Import reads the files back the same way.
    pub format_options: FormatOptions,
}

/// Result of exporting one planned table.
pub struct ExportedTable {
    pub schema: Option<String>,
    pub name: String,
    pub status: TableTransferStatus,
}

/// Result of a `run_export` call. Always returned once `output_dir` is
/// created — even when a table fails mid-run — so the caller never loses the
/// itemized status of tables that already exported (R4-002/B-007).
pub struct ExportOutcome {
    /// `None` when the run was cancelled OR any table's status is `Failed` —
    /// a manifest describing a partially-written bundle (truncated by
    /// cancellation, or missing a whole failed table) would misrepresent the
    /// files it points to, so no `manifest.json` is written in either case.
    pub manifest: Option<TransferManifest>,
    pub warnings: Vec<String>,
    pub tables: Vec<ExportedTable>,
    pub cancelled: bool,
}

/// The identity, sequence-backed and generated columns of a table.
struct ScriptColumnTraits {
    identity: Vec<String>,
    sequences: Vec<String>,
    generated: Vec<String>,
}

/// The column traits of `table`, which a SQL export needs and no other format
/// reads.
fn script_column_traits(
    connection: &dyn Connection,
    table: &ExportTable,
) -> Result<ScriptColumnTraits, String> {
    let schema = table.schema.as_deref();
    let identity = connection
        .identity_columns(schema, &table.name)
        .map_err(|error| error.to_string())?;
    let sequences = connection
        .sequence_columns(schema, &table.name)
        .map_err(|error| error.to_string())?;
    let generated = connection
        .generated_columns(schema, &table.name)
        .map_err(|error| error.to_string())?;

    Ok(ScriptColumnTraits {
        identity,
        sequences,
        generated,
    })
}

/// One distinct file name per table, in table order. Names that need no change
/// are claimed first, so a sanitised name never takes one of them.
fn table_file_names(tables: &[ExportTable], format: FileFormat) -> Vec<String> {
    let mut wanted: Vec<(usize, bool, String)> = tables
        .iter()
        .enumerate()
        .map(|(index, table)| {
            let sink = FileSink::new("", table.schema.clone(), table.name.clone(), format);
            let name = sink.file_name();
            (index, name != sink.unsanitized_file_name(), name)
        })
        .collect();
    wanted.sort_by_key(|(_, changed, _)| *changed);

    let mut taken = HashSet::from(["manifest.json".to_string()]);
    let mut claimed: Vec<(usize, String)> = wanted
        .into_iter()
        .map(|(index, _, name)| (index, claim_file_name(name, format, &mut taken)))
        .collect();
    claimed.sort_by_key(|(index, _)| *index);

    claimed.into_iter().map(|(_, name)| name).collect()
}

/// `name`, numbered `-2`, `-3`, ... while it is taken. Case is ignored, as the
/// default macOS and Windows filesystems ignore it, and so is how an accented
/// letter is composed, as macOS ignores that too.
fn claim_file_name(name: String, format: FileFormat, taken: &mut HashSet<String>) -> String {
    let extension = format.extension();
    let stem = name
        .strip_suffix(extension)
        .and_then(|stem| stem.strip_suffix('.'))
        .unwrap_or(&name)
        .to_string();

    let mut candidate = name;
    let mut number = 1_usize;
    while !taken.insert(candidate.to_lowercase().nfc().collect()) {
        number += 1;
        candidate = format!("{stem}-{number}.{extension}");
    }

    candidate
}

/// Exports every table in `tables` from `connection` into `output_dir`,
/// writing one `schema.table.<ext>` file per table plus a `manifest.json`
/// (unless cancelled or a table failed), and returns the outcome.
///
/// `on_progress` is invoked with `(table_index, rows_done_in_table,
/// estimated_total_in_table)` after each written chunk of any table.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub fn run_export(
    connection: &Arc<dyn Connection>,
    tables: &[ExportTable],
    output_dir: &Path,
    options: &ExportOptions<'_>,
    cancel: &CancelToken,
    mut on_progress: impl FnMut(usize, u64, Option<u64>),
) -> Result<ExportOutcome, TransferError> {
    std::fs::create_dir_all(output_dir)
        .map_err(|e| TransferError::Sink(format!("{}: {e}", output_dir.display())))?;

    let mut manifest_tables = Vec::with_capacity(tables.len());
    let mut warnings = Vec::new();
    let mut table_statuses: Vec<ExportedTable> = tables
        .iter()
        .map(|t| ExportedTable {
            schema: t.schema.clone(),
            name: t.name.clone(),
            status: TableTransferStatus::NotStarted,
        })
        .collect();

    let format_options = options.format.applicable_options(&options.format_options);
    let file_names = table_file_names(tables, options.format);

    for ((index, table), file_name) in tables.iter().enumerate().zip(&file_names) {
        if cancel.is_cancelled() {
            break;
        }

        let mut source = TableSource::new(
            Arc::clone(connection),
            table.schema.clone(),
            table.name.clone(),
            table.columns.clone(),
            options.segment_size,
            table.estimated_total,
        );

        // Export never remaps columns — the file mirrors the source table
        // exactly — so source and target column lists are identical.
        let column_map = AutoColumnMap::new(&table.columns, &table.columns);
        let mut sink = FileSink::new(
            output_dir,
            table.schema.clone(),
            table.name.clone(),
            options.format,
        )
        .writing_as(file_name)
        .with_options(format_options.clone())
        .with_connection(Arc::clone(connection));
        if options.format == FileFormat::Sql {
            match script_column_traits(connection.as_ref(), table) {
                Ok(traits) => {
                    sink = sink
                        .with_identity_columns(traits.identity)
                        .with_sequence_columns(traits.sequences)
                        .with_generated_columns(traits.generated);
                }
                Err(error) => {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "table_statuses is built one-to-one from `tables`, which this loop enumerates; its length never changes"
                    )]
                    {
                        table_statuses[index].status = TableTransferStatus::Failed { error };
                    }
                    break;
                }
            }
        }

        let result = run_transfer(
            &mut source,
            &column_map,
            &mut sink,
            TableMappingMode::Existing,
            cancel,
            &mut |rows_done, estimated_total| on_progress(index, rows_done, estimated_total),
        );

        let report = match result {
            Ok(report) => report,
            Err(e) => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "table_statuses is built one-to-one from `tables`, which this loop enumerates; its length never changes"
                )]
                {
                    table_statuses[index].status = TableTransferStatus::Failed {
                        error: e.to_string(),
                    };
                }
                break;
            }
        };

        let was_cancelled = report.outcome == TransferOutcome::Cancelled;
        warnings.extend(report.warnings);
        #[expect(
            clippy::indexing_slicing,
            reason = "table_statuses is built one-to-one from `tables`, which this loop enumerates; its length never changes"
        )]
        {
            table_statuses[index].status = if was_cancelled {
                TableTransferStatus::Cancelled {
                    rows: report.rows_transferred,
                }
            } else {
                TableTransferStatus::Completed {
                    rows: report.rows_transferred,
                }
            };
        }

        manifest_tables.push(ManifestTable {
            schema: table.schema.clone(),
            name: table.name.clone(),
            file: file_name.clone(),
            format: options.format.extension().to_string(),
            columns: table.columns.clone(),
            row_count: report.rows_transferred,
            fk_order_index: index,
            options: format_options.clone(),
        });

        if was_cancelled {
            break;
        }
    }

    let cancelled = cancel.is_cancelled();
    let any_failed = table_statuses
        .iter()
        .any(|t| matches!(t.status, TableTransferStatus::Failed { .. }));

    let manifest = if cancelled || any_failed {
        None
    } else {
        let manifest = TransferManifest {
            version: TransferManifest::CURRENT_VERSION,
            source: ManifestSource {
                driver: options.driver_id.to_string(),
                database: options.database.to_string(),
                schema: tables.first().and_then(|t| t.schema.clone()),
            },
            created_at: dbflux_core::chrono::Utc::now().to_rfc3339(),
            tables: manifest_tables,
        };

        let manifest_json = serde_json::to_string_pretty(&manifest)
            .map_err(|e| TransferError::Sink(format!("failed to serialize manifest: {e}")))?;

        std::fs::write(output_dir.join("manifest.json"), manifest_json).map_err(|e| {
            TransferError::Sink(format!(
                "{}: {e}",
                output_dir.join("manifest.json").display()
            ))
        })?;

        Some(manifest)
    };

    Ok(ExportOutcome {
        manifest,
        warnings,
        tables: table_statuses,
        cancelled,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{
        DbError, DbKind, DefaultSqlDialect, DriverMetadata, QueryRequest, QueryResult,
        SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, Value,
    };
    use std::collections::VecDeque;
    use std::sync::Mutex;

    static DIALECT: DefaultSqlDialect = DefaultSqlDialect;

    /// Fake connection returning one canned page of rows per table (in the
    /// order tables are exported), then an empty page to signal exhaustion.
    struct FakeConnection {
        pages_by_table: Mutex<std::collections::HashMap<String, VecDeque<Vec<Vec<Value>>>>>,
        /// When set, every query naming this table fails — a stand-in for a
        /// mid-run table failure, used to prove `run_export` itemizes the
        /// tables around the failure instead of discarding their status.
        fail_for_table: Option<String>,
    }

    impl FakeConnection {
        fn new(pages_by_table: std::collections::HashMap<String, Vec<Vec<Vec<Value>>>>) -> Self {
            Self {
                pages_by_table: Mutex::new(
                    pages_by_table
                        .into_iter()
                        .map(|(k, v)| (k, v.into()))
                        .collect(),
                ),
                fail_for_table: None,
            }
        }

        fn failing_for_table(mut self, table: &str) -> Self {
            self.fail_for_table = Some(table.to_string());
            self
        }
    }

    impl Connection for FakeConnection {
        #[expect(
            clippy::unimplemented,
            reason = "test mock: export tests never read connection metadata"
        )]
        fn metadata(&self) -> &DriverMetadata {
            unimplemented!("not needed for export tests")
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test mock: a poisoned page mutex means the test itself is broken; unwrap is the intended failure path"
        )]
        fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
            if let Some(name) = &self.fail_for_table
                && req.sql.contains(name.as_str())
            {
                return Err(DbError::NotSupported("forced query failure".to_string()));
            }

            // TableSource issues a COUNT(*) probe before its first paginated
            // SELECT (W1's real-progress-total fix); answer it with a single
            // dummy row rather than letting it fall through to the
            // table-name dispatch below and steal a page meant for an actual
            // chunk.
            if req.sql.contains("COUNT(*)") {
                return Ok(QueryResult::table(
                    Vec::new(),
                    vec![vec![Value::Int(0)]],
                    None,
                    std::time::Duration::ZERO,
                ));
            }

            // Each table's SQL contains its (quoted) table name; use that to
            // dispatch to the right page queue without parsing SQL properly.
            let mut pages = self.pages_by_table.lock().unwrap();
            let table_name = pages
                .keys()
                .find(|name| req.sql.contains(name.as_str()))
                .cloned();

            let rows = match table_name {
                Some(name) => pages
                    .get_mut(&name)
                    .and_then(|q| q.pop_front())
                    .unwrap_or_default(),
                None => Vec::new(),
            };

            Ok(QueryResult::table(
                Vec::new(),
                rows,
                None,
                std::time::Duration::ZERO,
            ))
        }

        fn cancel(&self, _handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Err(DbError::NotSupported("stub".to_string()))
        }

        fn kind(&self) -> DbKind {
            DbKind::SQLite
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            SchemaLoadingStrategy::SingleDatabase
        }

        fn dialect(&self) -> &dyn SqlDialect {
            &DIALECT
        }
    }

    fn pk_column(name: &str) -> TransferColumn {
        TransferColumn {
            name: name.to_string(),
            type_name: Some("integer".to_string()),
            nullable: false,
            is_primary_key: true,
            kind: dbflux_core::ColumnKind::Unknown,
        }
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_export_test_{label}_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).ok();
        dir
    }

    #[test]
    fn exports_two_tables_and_writes_a_manifest() {
        let mut pages = std::collections::HashMap::new();
        pages.insert(
            "users".to_string(),
            vec![vec![vec![Value::Int(1)], vec![Value::Int(2)]]],
        );
        pages.insert("orders".to_string(), vec![vec![vec![Value::Int(10)]]]);

        let connection: Arc<dyn Connection> = Arc::new(FakeConnection::new(pages));
        let tables = vec![
            ExportTable {
                schema: Some("public".to_string()),
                name: "users".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
            ExportTable {
                schema: Some("public".to_string()),
                name: "orders".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
        ];
        let dir = temp_dir("two_tables");
        let cancel = CancelToken::new();

        let options = ExportOptions {
            driver_id: "postgres",
            database: "app",
            format: FileFormat::Csv,
            segment_size: 10,
            format_options: Default::default(),
        };
        let outcome =
            run_export(&connection, &tables, &dir, &options, &cancel, |_, _, _| {}).unwrap();

        assert!(!outcome.cancelled);
        assert_eq!(outcome.tables.len(), 2);
        assert_eq!(
            outcome.tables[0].status,
            TableTransferStatus::Completed { rows: 2 }
        );
        assert_eq!(
            outcome.tables[1].status,
            TableTransferStatus::Completed { rows: 1 }
        );

        let manifest = outcome.manifest.expect("manifest must be written");
        assert_eq!(manifest.tables.len(), 2);
        assert_eq!(manifest.tables[0].name, "users");
        assert_eq!(manifest.tables[0].row_count, 2);
        assert_eq!(manifest.tables[1].name, "orders");
        assert_eq!(manifest.tables[1].row_count, 1);

        assert!(dir.join("public.users.csv").exists());
        assert!(dir.join("public.orders.csv").exists());

        let manifest_on_disk =
            std::fs::read_to_string(dir.join("manifest.json")).expect("manifest.json exists");
        let parsed: TransferManifest =
            serde_json::from_str(&manifest_on_disk).expect("manifest.json is valid JSON");
        assert_eq!(parsed, manifest);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn cancellation_stops_further_tables_and_skips_the_manifest() {
        let mut pages = std::collections::HashMap::new();
        pages.insert(
            "users".to_string(),
            vec![vec![vec![Value::Int(1)]], vec![vec![Value::Int(2)]]],
        );
        pages.insert("orders".to_string(), vec![vec![vec![Value::Int(10)]]]);

        let connection: Arc<dyn Connection> = Arc::new(FakeConnection::new(pages));
        let tables = vec![
            ExportTable {
                schema: None,
                name: "users".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
            ExportTable {
                schema: None,
                name: "orders".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
        ];
        let dir = temp_dir("cancelled");
        let cancel = CancelToken::new();

        let options = ExportOptions {
            driver_id: "postgres",
            database: "app",
            format: FileFormat::Csv,
            segment_size: 1,
            format_options: Default::default(),
        };
        let outcome = run_export(
            &connection,
            &tables,
            &dir,
            &options,
            &cancel,
            |_, rows_done, _| {
                if rows_done == 1 {
                    cancel.cancel();
                }
            },
        )
        .unwrap();

        assert!(outcome.cancelled);
        assert_eq!(
            outcome.tables[0].status,
            TableTransferStatus::Cancelled { rows: 1 },
            "the table in flight when the cancel arrived must report the rows it wrote"
        );
        assert_eq!(outcome.tables[1].status, TableTransferStatus::NotStarted);
        assert!(
            outcome.manifest.is_none(),
            "a cancelled export must not write a manifest"
        );
        assert!(!dir.join("manifest.json").exists());
        assert!(
            !dir.join("orders.csv").exists(),
            "orders must never have started"
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    /// R4-002/B-007 regression: a table failure partway through the run must
    /// not abort the whole export with a bare `Err` — the already-exported
    /// table's status must survive in an itemized `Ok(ExportOutcome)`, and
    /// (like cancellation) the manifest must not be written since it would
    /// misrepresent a bundle missing an entire table.
    #[test]
    fn a_mid_run_table_failure_itemizes_tables_and_skips_the_manifest() {
        let mut pages = std::collections::HashMap::new();
        pages.insert(
            "users".to_string(),
            vec![vec![vec![Value::Int(1)], vec![Value::Int(2)]]],
        );

        let connection: Arc<dyn Connection> =
            Arc::new(FakeConnection::new(pages).failing_for_table("orders"));
        let tables = vec![
            ExportTable {
                schema: None,
                name: "users".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
            ExportTable {
                schema: None,
                name: "orders".to_string(),
                columns: vec![pk_column("id")],
                estimated_total: None,
            },
        ];
        let dir = temp_dir("mid_run_failure");
        let cancel = CancelToken::new();

        let options = ExportOptions {
            driver_id: "postgres",
            database: "app",
            format: FileFormat::Csv,
            segment_size: 10,
            format_options: Default::default(),
        };
        let outcome = run_export(&connection, &tables, &dir, &options, &cancel, |_, _, _| {})
            .expect("a per-table failure must not abort the whole run with Err");

        assert!(!outcome.cancelled);
        assert_eq!(outcome.tables.len(), 2);
        assert_eq!(
            outcome.tables[0].status,
            TableTransferStatus::Completed { rows: 2 },
            "users must stay reported as completed despite orders failing later"
        );
        assert!(
            matches!(outcome.tables[1].status, TableTransferStatus::Failed { .. }),
            "orders must be reported as Failed: {:?}",
            outcome.tables[1].status
        );
        assert!(
            outcome.manifest.is_none(),
            "a run with a failed table must not write a manifest"
        );
        assert!(!dir.join("manifest.json").exists());
        assert!(dir.join("users.csv").exists());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn empty_table_list_still_creates_the_output_dir() {
        let connection: Arc<dyn Connection> =
            Arc::new(FakeConnection::new(std::collections::HashMap::new()));
        let dir = temp_dir("no_tables");
        std::fs::remove_dir_all(&dir).ok();
        let cancel = CancelToken::new();

        let options = ExportOptions {
            driver_id: "postgres",
            database: "app",
            format: FileFormat::Csv,
            segment_size: 10,
            format_options: Default::default(),
        };
        let outcome = run_export(&connection, &[], &dir, &options, &cancel, |_, _, _| {}).unwrap();

        assert!(dir.exists());
        assert_eq!(outcome.tables.len(), 0);
        assert!(outcome.manifest.is_some());

        std::fs::remove_dir_all(&dir).ok();
    }

    /// The date preset applies to column values only. A date nested in an
    /// array or document has no column type to decode it by on import, so it
    /// keeps its tagged form and comes back as the same value.
    #[test]
    fn json_date_preset_keeps_nested_dates_importable() {
        use dbflux_core::Value;
        use dbflux_core::chrono::{TimeZone, Utc};
        use dbflux_export::DateFormat;

        let Some(moment) = Utc.with_ymd_and_hms(2021, 1, 1, 0, 0, 0).single() else {
            panic!("valid timestamp");
        };
        let nested_array = Value::Array(vec![Value::Int(1), Value::DateTime(moment)]);
        let nested_document = Value::Document(
            [("k".to_string(), Value::DateTime(moment))]
                .into_iter()
                .collect(),
        );
        let columns = vec![typed_column("arr", "jsonb"), typed_column("doc", "jsonb")];

        for format in [FileFormat::Json, FileFormat::JsonLines] {
            for date_format in [DateFormat::DateTime, DateFormat::Epoch] {
                let options = FormatOptions {
                    date_format,
                    ..FormatOptions::default()
                };
                let dir = temp_dir(&format!("nested_{}_{date_format:?}", format.extension()));
                use crate::pipeline::RowSink;
                let mut sink = FileSink::new(&dir, None, "t", format).with_options(options.clone());
                sink.begin(&columns, crate::pipeline::TableMappingMode::Existing)
                    .expect("begin");
                sink.write_chunk(&crate::pipeline::RowChunk(vec![vec![
                    nested_array.clone(),
                    nested_document.clone(),
                ]]))
                .expect("write");
                sink.finish().expect("finish");

                let mut source = crate::file_source::FileSource::open_with(
                    &dir.join(format!("t.{}", format.extension())),
                    format,
                    columns.clone(),
                    10,
                    None,
                    options,
                )
                .expect("open");
                let chunk =
                    crate::pipeline::RowSource::next_chunk(&mut source, &CancelToken::new())
                        .expect("read")
                        .expect("one chunk");
                std::fs::remove_dir_all(&dir).ok();

                assert_eq!(
                    chunk.0,
                    vec![vec![nested_array.clone(), nested_document.clone()]],
                    "{format:?} {date_format:?}"
                );
            }
        }
    }

    /// Top-level date columns follow the preset; dates nested at any depth keep
    /// the tagged form; every preset round-trips.
    #[test]
    fn json_date_presets_shape_top_level_and_keep_deep_nested_tags() {
        use crate::pipeline::{RowChunk, RowSink, RowSource, TableMappingMode};
        use dbflux_core::Value;
        use dbflux_core::chrono::{NaiveDate, NaiveTime, TimeZone, Utc};
        use dbflux_export::DateFormat;

        let Some(moment) = Utc.with_ymd_and_hms(2021, 3, 4, 5, 6, 7).single() else {
            panic!("valid timestamp");
        };
        let (Some(date), Some(time)) = (
            NaiveDate::from_ymd_opt(2021, 3, 4),
            NaiveTime::from_hms_opt(5, 6, 7),
        ) else {
            panic!("valid date and time");
        };
        let columns = vec![
            typed_column("ts", "timestamptz"),
            typed_column("d", "date"),
            typed_column("t", "time"),
            typed_column("doc", "jsonb"),
        ];
        let deep = Value::Document(
            [(
                "deep".to_string(),
                Value::Array(vec![Value::DateTime(moment)]),
            )]
            .into_iter()
            .collect(),
        );
        let row = vec![
            Value::DateTime(moment),
            Value::Date(date),
            Value::Time(time),
            Value::Document([("inner".to_string(), deep)].into_iter().collect()),
        ];
        let cases = [
            (DateFormat::DateTime, "\"ts\":\"2021-03-04 05:06:07\""),
            (DateFormat::Epoch, "\"ts\":1614834367"),
        ];

        for format in [FileFormat::Json, FileFormat::JsonLines] {
            for (date_format, top_level) in cases {
                let options = FormatOptions {
                    date_format,
                    ..FormatOptions::default()
                };
                let dir = temp_dir(&format!("deep_{}_{date_format:?}", format.extension()));
                let mut sink = FileSink::new(&dir, None, "t", format).with_options(options.clone());
                sink.begin(&columns, TableMappingMode::Existing)
                    .expect("begin");
                sink.write_chunk(&RowChunk(vec![row.clone()]))
                    .expect("write");
                sink.finish().expect("finish");
                let path = dir.join(format!("t.{}", format.extension()));
                let text = std::fs::read_to_string(&path).expect("read file");
                let mut source = crate::file_source::FileSource::open_with(
                    &path,
                    format,
                    columns.clone(),
                    10,
                    None,
                    options,
                )
                .expect("open");
                let chunk = RowSource::next_chunk(&mut source, &CancelToken::new())
                    .expect("read")
                    .expect("one chunk");
                std::fs::remove_dir_all(&dir).ok();

                assert!(
                    text.contains(top_level),
                    "{format:?} {date_format:?}: {text}"
                );
                assert!(
                    text.contains("\"deep\":[{\"$date\":\"2021-03-04T05:06:07+00:00\"}]"),
                    "{format:?} {date_format:?}: {text}"
                );
                assert_eq!(chunk.0, vec![row.clone()], "{format:?} {date_format:?}");
            }
        }
    }

    fn typed_column(name: &str, type_name: &str) -> TransferColumn {
        TransferColumn {
            name: name.to_string(),
            type_name: Some(type_name.to_string()),
            nullable: true,
            is_primary_key: false,
            kind: dbflux_core::ColumnKind::Unknown,
        }
    }

    fn export_and_read_back(
        label: &str,
        format: FileFormat,
        format_options: FormatOptions,
    ) -> (TransferManifest, Vec<Vec<Value>>) {
        use dbflux_core::chrono::{TimeZone, Utc};

        let rows = vec![
            vec![
                Value::Int(1),
                Value::Text("café; \"quoted\"".to_string()),
                Value::DateTime(Utc.with_ymd_and_hms(2026, 7, 7, 10, 30, 15).unwrap()),
            ],
            vec![Value::Int(2), Value::Null, Value::Null],
        ];
        let mut pages = std::collections::HashMap::new();
        pages.insert("notes".to_string(), vec![rows.clone()]);
        let connection: Arc<dyn Connection> = Arc::new(FakeConnection::new(pages));
        let columns = vec![
            typed_column("id", "integer"),
            typed_column("note", "text"),
            typed_column("at", "timestamptz"),
        ];
        let tables = vec![ExportTable {
            schema: None,
            name: "notes".to_string(),
            columns: columns.clone(),
            estimated_total: None,
        }];
        let dir = temp_dir(label);
        let options = ExportOptions {
            driver_id: "postgres",
            database: "app",
            format,
            segment_size: 10,
            format_options,
        };

        let outcome = run_export(
            &connection,
            &tables,
            &dir,
            &options,
            &CancelToken::new(),
            |_, _, _| {},
        )
        .unwrap();
        assert!(matches!(
            outcome.tables[0].status,
            TableTransferStatus::Completed { rows: 2 }
        ));

        let manifest = crate::manifest::read_manifest(&dir.join("manifest.json")).unwrap();
        let table = &manifest.tables[0];
        let mut source = crate::file_source::FileSource::open_with(
            &dir.join(&table.file),
            format,
            table.columns.clone(),
            10,
            None,
            table.options.clone(),
        )
        .unwrap();
        let cancel = CancelToken::new();
        let mut read = Vec::new();
        while let Some(chunk) =
            crate::pipeline::RowSource::next_chunk(&mut source, &cancel).unwrap()
        {
            read.extend(chunk.0);
        }
        std::fs::remove_dir_all(&dir).ok();
        assert_eq!(read, rows);
        (manifest, read)
    }

    #[test]
    fn export_with_non_default_options_records_them_and_imports_the_same_values() {
        use dbflux_export::{CsvDelimiter, DateFormat, TextEncoding};

        let options = FormatOptions {
            delimiter: CsvDelimiter::Semicolon,
            encoding: TextEncoding::Windows1252,
            null_text: "\\N".to_string(),
            date_format: DateFormat::Epoch,
            ..FormatOptions::default()
        };

        let (manifest, _) =
            export_and_read_back("round_trip_csv", FileFormat::Csv, options.clone());

        assert_eq!(manifest.tables[0].options, options);
    }

    #[test]
    fn json_export_records_only_the_options_it_uses() {
        use dbflux_export::{CsvDelimiter, DateFormat};

        let options = FormatOptions {
            delimiter: CsvDelimiter::Pipe,
            null_text: "NULL".to_string(),
            date_format: DateFormat::Epoch,
            ..FormatOptions::default()
        };

        let (manifest, _) = export_and_read_back("round_trip_json", FileFormat::JsonLines, options);

        assert_eq!(
            manifest.tables[0].options,
            FormatOptions {
                date_format: DateFormat::Epoch,
                ..FormatOptions::default()
            }
        );
    }

    #[test]
    fn default_export_writes_a_manifest_without_options_and_imports_with_defaults() {
        let (manifest, _) = export_and_read_back(
            "round_trip_defaults",
            FileFormat::Csv,
            FormatOptions::default(),
        );

        assert!(manifest.tables[0].options.is_default());
    }

    /// Exports one one-row table per `(schema, name)` as CSV into `output` and
    /// returns the manifest's file names.
    fn export_named(tables: &[(Option<&str>, &str)], output: &Path) -> Vec<String> {
        let pages = tables
            .iter()
            .enumerate()
            .map(|(index, (_, name))| {
                let rows = vec![vec![
                    Value::Int(index as i64),
                    Value::Text(name.to_string()),
                ]];
                (name.to_string(), vec![rows])
            })
            .collect();
        let connection: Arc<dyn Connection> = Arc::new(FakeConnection::new(pages));
        let tables: Vec<ExportTable> = tables
            .iter()
            .map(|(schema, name)| ExportTable {
                schema: schema.map(str::to_string),
                name: name.to_string(),
                columns: vec![pk_column("id"), typed_column("name", "text")],
                estimated_total: None,
            })
            .collect();

        let outcome = run_export(
            &connection,
            &tables,
            output,
            &ExportOptions {
                format: FileFormat::Csv,
                segment_size: 100,
                driver_id: "fake",
                database: "app",
                format_options: FormatOptions::default(),
            },
            &CancelToken::new(),
            |_, _, _| {},
        )
        .expect("export");

        outcome
            .manifest
            .expect("manifest")
            .tables
            .into_iter()
            .map(|table| table.file)
            .collect()
    }

    fn scratch(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_export_names_{label}_{}",
            std::process::id()
        ));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn assert_each_file_holds_its_table(output: &Path, files: &[String], names: &[&str]) {
        for (file, name) in files.iter().zip(names) {
            let contents = std::fs::read_to_string(output.join(file)).expect(file);
            assert!(contents.contains(name), "{file}: {contents}");
        }
    }

    #[test]
    fn hostile_schema_and_table_names_stay_inside_the_folder() {
        let root = scratch("hostile");
        let output = root.join("a").join("b");
        let tables = [
            (None, "../../x"),
            (Some("/home/u"), "y"),
            (Some(".."), "..\\z"),
        ];

        let files = export_named(&tables, &output);

        assert_eq!(files, [".._.._x.csv", "_home_u.y.csv", "....._z.csv"]);
        assert_each_file_holds_its_table(&output, &files, &["../../x", "y", "..\\z"]);
        assert_eq!(std::fs::read_dir(&root).expect("read root").count(), 1);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn tables_with_the_same_safe_name_do_not_overwrite_each_other() {
        let output = scratch("collision");
        let names = ["a/b", "a_b", "A_B", "a:b"];

        let files = export_named(&names.map(|name| (None, name)), &output);

        assert_eq!(files, ["a_b-3.csv", "a_b.csv", "A_B-2.csv", "a_b-4.csv"]);
        assert_each_file_holds_its_table(&output, &files, &names);
        std::fs::remove_dir_all(&output).ok();
    }

    #[test]
    fn composed_and_decomposed_letters_do_not_share_a_file() {
        let output = scratch("unicode");

        let files = export_named(&[(None, "caf\u{e9}"), (None, "cafe\u{301}")], &output);

        assert_eq!(files, ["caf\u{e9}.csv", "cafe\u{301}-2.csv"]);
        std::fs::remove_dir_all(&output).ok();
    }

    #[test]
    fn ordinary_names_are_written_unchanged() {
        let output = scratch("ordinary");

        let files = export_named(
            &[(Some("public"), "users"), (None, "Order Items (2)")],
            &output,
        );

        assert_eq!(files, ["public.users.csv", "Order Items (2).csv"]);
        std::fs::remove_dir_all(&output).ok();
    }

    #[test]
    fn a_table_file_never_takes_the_manifest_name() {
        assert_eq!(
            table_file_names(
                &[ExportTable {
                    schema: None,
                    name: "Manifest".to_string(),
                    columns: Vec::new(),
                    estimated_total: None,
                }],
                FileFormat::Json,
            ),
            ["Manifest-2.json"]
        );
    }
}
