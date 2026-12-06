pub(crate) mod builder;
pub(crate) mod dependency_order;
pub(crate) mod dependents;
pub(crate) mod drift_check;
pub(crate) mod facet;
pub(crate) mod fingerprint;
pub(crate) mod listing;
pub mod node_id;
pub(crate) mod query_parser;
pub(crate) mod schema_drift;
pub(crate) mod snapshot_record;
pub(crate) mod types;

pub use builder::{ForeignKeyBuilder, IndexBuilder, SchemaForeignKeyBuilder, SchemaIndexBuilder};
pub use dependency_order::{OrderResult, topological_order};
pub use dependents::{RelationKind, RelationRef};
pub use drift_check::{PrimaryKeyCheck, check_primary_key};
pub use facet::{
    NEAREST_DISTANCE_COLUMN, NearestNeighborRequest, ObjectFacet, TimeSeriesFacet, VectorDistance,
    VectorFacet, category_collection_facets,
};
pub use fingerprint::SchemaFingerprint;
pub use listing::{DatabaseLayout, ObjectFolder};
pub use node_id::{ParseSchemaNodeIdError, SchemaNodeId, SchemaNodeKind};
pub use query_parser::{QueryTableRef, extract_referenced_tables};
pub use schema_drift::{
    ApplyOrderError, ApplyPhase, ApplyPlan, ApplyStep, CheckSnapshot, ColumnDiff,
    ColumnRenameError, ColumnRenames, ColumnSnapshot, ForeignKeySnapshot, IndexSnapshot, ReviewRow,
    RiskedChange, SchemaChange, SchemaRenames, StepPart, StepSource, TableAlterNormalizationError,
    TableChange, UniqueSnapshot, classify_table_added, classify_table_removed, diff_schema,
    diff_schema_with_renames, diff_table_info, diff_table_info_with_renames,
    normalize_selected_table_alter, plan_apply_order,
};
pub use snapshot_record::{SchemaSnapshotRecord, SnapshotDepth};
pub use types::{
    CollectionChildInfo, CollectionChildrenCache, CollectionChildrenPage,
    CollectionChildrenRequest, CollectionIndexInfo, CollectionInfo, CollectionPresentation,
    ColumnInfo, ConstraintInfo, ConstraintKind, ContainerInfo, CreationBlocker, CustomTypeInfo,
    CustomTypeKind, DataStructure, DatabaseInfo, DbSchemaInfo, DocumentSchema, FieldInfo,
    ForeignKeyInfo, IdentitySpec, IndexData, IndexDirection, IndexInfo, KeyInfo, KeySpaceInfo,
    KeyValueSchema, MeasurementInfo, MetadataCompleteness, MissingCreationMetadata, PrimaryKeySpec,
    RelationalSchema, RetentionPolicyInfo, RoutineInfo, RoutineKind, SchemaColumnInfo,
    SchemaForeignKeyInfo, SchemaIndexInfo, SchemaSnapshot, TableCreationMetadata, TableInfo,
    TableStorageHint, TimeSeriesFieldInfo, TimeSeriesSchema, ViewInfo,
};
