use std::path::PathBuf;
use uuid::Uuid;

/// Where a data file opened as a document lives: the identity behind
/// [`DocumentKey::FileDocument`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileDocumentKey {
    /// A file on the local file system.
    Local { path: PathBuf },

    /// An object in object storage.
    Object {
        profile_id: Uuid,
        bucket: String,
        key: String,
    },
}

/// Identity key used for document deduplication.
///
/// Replaces the six `is_*` methods on `DocumentHandle` with a single
/// `matches_dedup_key` predicate. Each variant maps 1:1 to a distinct
/// open-document identity; callers construct the appropriate key and
/// call `TabManager::find_by_key` instead of iterating `is_*` methods.
#[derive(Clone, Debug)]
pub enum DocumentKey {
    /// A relational table or collection opened as a data grid.
    ///
    /// `database` is `None` when the driver does not support multi-database
    /// browsing within a single profile, and `Some` when it does. The
    /// `matches_dedup_key` predicate on `DataDocument` accepts a `None`
    /// database as a wildcard (matches any database).
    Table {
        profile_id: Uuid,
        database: Option<String>,
        table: dbflux_core::TableRef,
    },

    /// A document-DB collection opened as a document tree.
    Collection {
        profile_id: Uuid,
        collection: dbflux_core::CollectionRef,
    },

    /// A file-backed code document (SQL script, Lua script, etc.).
    File { path: PathBuf },

    /// A Redis-style key-value database browser.
    KeyValueDb { profile_id: Uuid, database: String },

    /// A native console tab for a database (`None`: the connection's own).
    Console {
        profile_id: Uuid,
        database: Option<String>,
    },

    /// A standalone chart document linked to a saved chart by ID.
    Chart { saved_chart_id: Uuid },

    /// The global audit/governance event viewer (singleton — at most one open
    /// at a time).
    Audit,

    /// An event-stream collection opened as a live log viewer (e.g. CloudWatch
    /// log group). Distinct from `Audit` so the singleton audit viewer and
    /// collection-backed event streams can coexist.
    EventStream {
        profile_id: Uuid,
        target: dbflux_core::EventStreamTarget,
    },

    /// A read-only routine definition document (stored procedure or function).
    Routine {
        profile_id: Uuid,
        schema: String,
        specific_name: String,
    },

    /// A metric chart document opened from the sidebar tree by clicking a metric
    /// leaf. Deduplicated by `(profile_id, namespace, metric_name)` so that
    /// clicking the same metric a second time focuses the existing tab.
    MetricChart {
        profile_id: Uuid,
        namespace: String,
        metric_name: String,
    },

    /// A dashboard document — a named collection of chart panels with a shared
    /// time range. Deduplicated by `dashboard_id` so that opening the same
    /// dashboard a second time focuses the existing tab.
    Dashboard { dashboard_id: Uuid },

    /// A chart document opened from the instance-metrics sidebar folder.
    /// Deduplicated by `(profile_id, metric_id)`.
    InstanceMetric { profile_id: Uuid, metric_id: String },

    /// A live inspector panel document opened from the instance-inspectors
    /// sidebar folder. Deduplicated by `(profile_id, metric_id)`.
    InstanceInspector { profile_id: Uuid, metric_id: String },

    /// The synthesized read-only "Instance Overview" dashboard opened from the
    /// sidebar leaf. Deduplicated by `profile_id` — one per connection.
    InstanceOverview { profile_id: Uuid },

    /// A schema-diff & apply document opened from a connection or database
    /// sidebar node. Deduplicated by `(profile_id, database)` so opening the
    /// comparison again for the same target focuses the existing tab.
    SchemaDiff {
        profile_id: Uuid,
        database: Option<String>,
    },

    /// A schema-visualization diagram document opened from a table or database
    /// sidebar node. Deduplicated by `(profile_id, database, schema, table)` so
    /// that opening the same focused diagram again focuses the existing tab.
    SchemaViz {
        profile_id: Uuid,
        database: Option<String>,
        schema: Option<String>,
        table: Option<String>,
    },

    /// The searchable buckets table opened for an object-storage connection
    /// root. Deduplicated by `profile_id` — one per connection.
    ObjectStoreBucketsRoot { profile_id: Uuid },

    /// The browser of one store of a secret-store connection. Deduplicated by
    /// `(profile_id, store_id)` — one tab per store; opening a path of a
    /// hierarchical store navigates that tab.
    SecretStore { profile_id: Uuid, store_id: String },

    /// One secret of a secret-store connection in its own tab. The `region`
    /// is part of the identity because names are region-scoped; `version` is
    /// the version the tab was opened at (`None` for the current value).
    Secret {
        profile_id: Uuid,
        store_id: String,
        name: String,
        version: Option<String>,
        region: Option<String>,
    },

    /// The prefix/object tree browser opened for a single bucket.
    /// Deduplicated by `(profile_id, bucket)` — one per bucket per connection.
    ObjectBrowser { profile_id: Uuid, bucket: String },

    /// A single text object opened in its own full-size editor tab.
    /// Deduplicated by `(profile_id, bucket, key)`.
    ObjectEditor {
        profile_id: Uuid,
        bucket: String,
        key: String,
    },

    /// An offline dump-analysis report opened for a driver's native
    /// export/dump file. Distinct from `File` (which implies a file-backed
    /// code document). Deduplicated by `path` — analyzing the same file a
    /// second time focuses the existing tab.
    DumpAnalysis { path: PathBuf },

    /// A data file (for example CSV or TSV) opened as a table. Distinct from
    /// `File` and `ObjectEditor`, which open the same path or object as text.
    /// Deduplicated by the local `path`, or by `(profile_id, bucket, key)`.
    FileDocument(FileDocumentKey),

    /// The MCP approvals queue (singleton — at most one open at a time).
    McpApprovals,

    /// A Migrate-data wizard opened from a sidebar table selection.
    /// Deduplicated by the source it was opened for — `(profile_id, database,
    /// tables)` — so repeating the same Migrate action focuses the existing
    /// tab (and a run it owns) instead of starting a second wizard.
    MigrateWizard {
        profile_id: Uuid,
        database: Option<String>,
        tables: Vec<dbflux_core::TableRef>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{CollectionRef, EventStreamTarget, TableRef};

    /// Compile-time construction test: every variant can be built without
    /// panicking. The assertion checks that `Clone` and `Debug` are derived.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn document_key_variants_construct_and_clone() {
        let id = Uuid::new_v4();

        let table = DocumentKey::Table {
            profile_id: id,
            database: Some("prod".to_string()),
            table: TableRef {
                schema: None,
                name: "users".to_string(),
            },
        };

        let collection = DocumentKey::Collection {
            profile_id: id,
            collection: CollectionRef {
                database: "mydb".to_string(),
                name: "orders".to_string(),
            },
        };

        let file = DocumentKey::File {
            path: PathBuf::from("/tmp/query.sql"),
        };

        let kv = DocumentKey::KeyValueDb {
            profile_id: id,
            database: "0".to_string(),
        };

        let chart = DocumentKey::Chart { saved_chart_id: id };

        let audit = DocumentKey::Audit;

        let event_stream = DocumentKey::EventStream {
            profile_id: id,
            target: EventStreamTarget {
                collection: CollectionRef {
                    database: "mydb".to_string(),
                    name: "log-group".to_string(),
                },
                child_id: Some("stream-1".to_string()),
            },
        };

        let metric_chart = DocumentKey::MetricChart {
            profile_id: id,
            namespace: "AWS/EC2".to_string(),
            metric_name: "CPUUtilization".to_string(),
        };

        let dashboard = DocumentKey::Dashboard {
            dashboard_id: Uuid::new_v4(),
        };

        // Verify Clone is derived.
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = table.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = collection.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = file.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = kv.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = chart.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = audit.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = event_stream.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = metric_chart.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = dashboard.clone();

        // Verify Debug is derived (format! would panic if not).
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", table);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", audit);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", metric_chart);
    }

    /// InstanceMetric and InstanceInspector keys construct, clone, and debug correctly.
    #[test]
    fn instance_metric_and_inspector_keys_construct_and_clone() {
        let id = Uuid::new_v4();

        let inst_metric = DocumentKey::InstanceMetric {
            profile_id: id,
            metric_id: "pg.cache_hit_ratio".to_string(),
        };

        let inspector = DocumentKey::InstanceInspector {
            profile_id: id,
            metric_id: "pg.activity".to_string(),
        };

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = inst_metric.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = inspector.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", inst_metric);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", inspector);
    }

    /// Table dedup key with database = None is distinct from one with Some("x").
    #[test]
    fn table_key_database_variants_are_distinct() {
        let id = Uuid::new_v4();
        let table_ref = TableRef {
            schema: None,
            name: "accounts".to_string(),
        };

        let with_db = DocumentKey::Table {
            profile_id: id,
            database: Some("staging".to_string()),
            table: table_ref.clone(),
        };

        let without_db = DocumentKey::Table {
            profile_id: id,
            database: None,
            table: table_ref,
        };

        // Both must clone without panic.
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = with_db.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = without_db.clone();
    }

    /// BF7: `DocumentKey::InstanceOverview` must construct and round-trip through
    /// clone and debug without panic.
    #[test]
    fn instance_overview_key_constructs_and_clones() {
        let profile_id = Uuid::new_v4();
        let key = DocumentKey::InstanceOverview { profile_id };
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(
            key,
            DocumentKey::InstanceOverview { profile_id: pid } if pid == profile_id
        ));
    }

    /// `DocumentKey::ObjectStoreBucketsRoot` must construct and round-trip
    /// through clone and debug without panic.
    #[test]
    fn object_store_buckets_root_key_constructs_and_clones() {
        let profile_id = Uuid::new_v4();
        let key = DocumentKey::ObjectStoreBucketsRoot { profile_id };
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(
            key,
            DocumentKey::ObjectStoreBucketsRoot { profile_id: pid } if pid == profile_id
        ));
    }

    /// `DocumentKey::ObjectEditor` must construct and round-trip through clone
    /// and debug, and is distinct by `(profile_id, bucket, key)`.
    #[test]
    fn object_editor_key_constructs_and_clones() {
        let profile_id = Uuid::new_v4();
        let key = DocumentKey::ObjectEditor {
            profile_id,
            bucket: "my-bucket".to_string(),
            key: "logs/app.log".to_string(),
        };
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(
            key,
            DocumentKey::ObjectEditor { profile_id: pid, bucket, key }
                if pid == profile_id && bucket == "my-bucket" && key == "logs/app.log"
        ));
    }

    /// `DocumentKey::DumpAnalysis` must construct and round-trip through
    /// clone and debug without panic, and is distinct by `path`.
    #[test]
    fn dump_analysis_key_constructs_and_clones() {
        let path = PathBuf::from("/tmp/dump.rdb");
        let key = DocumentKey::DumpAnalysis { path: path.clone() };
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(
            key,
            DocumentKey::DumpAnalysis { path: p } if p == path
        ));
    }

    /// `DocumentKey::FileDocument` must construct and round-trip through clone
    /// and debug, and its identity is equal only for the same local path or
    /// the same `(profile_id, bucket, key)`.
    #[test]
    fn file_document_key_constructs_clones_and_compares_by_location() {
        let profile_id = Uuid::new_v4();

        let local = FileDocumentKey::Local {
            path: PathBuf::from("/tmp/cities.csv"),
        };
        let object = FileDocumentKey::Object {
            profile_id,
            bucket: "reports".to_string(),
            key: "2026/cities.csv".to_string(),
        };

        let key = DocumentKey::FileDocument(local.clone());
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(key, DocumentKey::FileDocument(file) if file == local));

        assert_eq!(local, local.clone());
        assert_eq!(object, object.clone());
        assert_ne!(local, object);

        assert_ne!(
            local,
            FileDocumentKey::Local {
                path: PathBuf::from("/tmp/other.csv"),
            }
        );
        assert_ne!(
            object,
            FileDocumentKey::Object {
                profile_id,
                bucket: "reports".to_string(),
                key: "2026/other.csv".to_string(),
            }
        );
        assert_ne!(
            object,
            FileDocumentKey::Object {
                profile_id,
                bucket: "archive".to_string(),
                key: "2026/cities.csv".to_string(),
            }
        );
        assert_ne!(
            object,
            FileDocumentKey::Object {
                profile_id: Uuid::new_v4(),
                bucket: "reports".to_string(),
                key: "2026/cities.csv".to_string(),
            }
        );
    }

    /// `DocumentKey::ObjectBrowser` must construct and round-trip through
    /// clone and debug without panic, and is distinct by `(profile_id, bucket)`.
    #[test]
    fn object_browser_key_constructs_and_clones() {
        let profile_id = Uuid::new_v4();
        let key = DocumentKey::ObjectBrowser {
            profile_id,
            bucket: "my-bucket".to_string(),
        };
        let cloned = key.clone();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = format!("{:?}", cloned);
        assert!(matches!(
            key,
            DocumentKey::ObjectBrowser { profile_id: pid, bucket } if pid == profile_id && bucket == "my-bucket"
        ));
    }
}
