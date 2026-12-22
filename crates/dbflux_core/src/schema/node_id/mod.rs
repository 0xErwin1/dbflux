use std::fmt;
use uuid::Uuid;

mod display;
mod kind_flags;
mod parse;

/// Typed representation of a sidebar tree node ID.
///
/// Every node in the sidebar schema tree has a string ID that encodes its type
/// and parentage. `SchemaNodeId` replaces the fragile prefix-based string parsing
/// with a typed enum that can be constructed, matched, and round-tripped via
/// `Display`/`FromStr`.
///
/// Encoding uses pipe (`|`) as the separator since it cannot appear in database
/// identifiers, unlike underscore which is common in table/schema names.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SchemaNodeId {
    ConnectionFolder {
        node_id: Uuid,
    },
    Profile {
        profile_id: Uuid,
    },
    /// Top-level grouping folder that contains all `Database` children under a
    /// connected profile. Expanded by default on first profile expansion.
    DatabasesFolder {
        profile_id: Uuid,
    },
    Database {
        profile_id: Uuid,
        name: String,
    },
    /// Folds the databases of a connection that hold no keys into one row,
    /// so a keyspace-per-index server does not list a dozen empty entries.
    EmptyDatabasesFolder {
        profile_id: Uuid,
    },
    Loading {
        profile_id: Uuid,
        database: String,
    },
    Schema {
        profile_id: Uuid,
        database: Option<String>,
        name: String,
    },

    // Folder variants
    TablesFolder {
        profile_id: Uuid,
        database: Option<String>,
        schema: String,
    },
    ViewsFolder {
        profile_id: Uuid,
        database: Option<String>,
        schema: String,
    },
    TypesFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    TypesLoadingFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    SchemaIndexesFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    SchemaIndexesLoadingFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    SchemaForeignKeysFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    SchemaForeignKeysLoadingFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    RoutinesFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    RoutinesLoadingFolder {
        profile_id: Uuid,
        database: String,
        schema: String,
    },
    CollectionsFolder {
        profile_id: Uuid,
        database: String,
    },

    /// Root folder for the metric catalog under a CloudWatch connection.
    /// Rendered as a sibling of "Collections" when `METRIC_CATALOG` capability is set.
    MetricsFolder {
        profile_id: Uuid,
        database: String,
    },
    /// Expandable folder for a single CloudWatch namespace (e.g. `AWS/EC2`).
    MetricNamespaceFolder {
        profile_id: Uuid,
        database: String,
        namespace: String,
    },
    /// Clickable leaf for a single CloudWatch metric.
    /// Clicking opens a ChartDocument pre-populated with this metric's defaults.
    MetricLeaf {
        profile_id: Uuid,
        database: String,
        namespace: String,
        metric_name: String,
    },

    /// Root folder for dashboards under a connection profile.
    /// Always visible, regardless of driver capabilities.
    DashboardsFolder {
        profile_id: Uuid,
    },
    /// Clickable item for a single saved dashboard.
    DashboardItem {
        profile_id: Uuid,
        dashboard_id: Uuid,
    },
    /// Root folder listing dashboards fetched live from an upstream source
    /// (e.g. CloudWatch). Children load lazily via `DashboardSource` and are
    /// never persisted. Shown when the connection advertises `DASHBOARD_SYNC`.
    RemoteDashboardsFolder {
        profile_id: Uuid,
    },
    /// Clickable item for a single upstream dashboard, identified by its source
    /// name. Opens read-only; nothing is persisted.
    RemoteDashboardItem {
        profile_id: Uuid,
        name: String,
    },
    /// Root folder for saved charts under a connection profile.
    /// Always visible, regardless of driver capabilities.
    SavedChartsFolder {
        profile_id: Uuid,
    },
    /// Clickable item for a single saved chart.
    SavedChartItem {
        profile_id: Uuid,
        chart_id: Uuid,
    },

    // Object variants
    Table {
        profile_id: Uuid,
        database: Option<String>,
        schema: String,
        name: String,
    },
    View {
        profile_id: Uuid,
        database: Option<String>,
        schema: String,
        name: String,
    },
    Collection {
        profile_id: Uuid,
        database: String,
        name: String,
    },
    CollectionChild {
        profile_id: Uuid,
        database: String,
        collection: String,
        child_id: String,
        name: String,
    },
    CollectionChildrenMore {
        profile_id: Uuid,
        database: String,
        collection: String,
    },
    CustomType {
        profile_id: Uuid,
        schema: String,
        name: String,
    },

    // Table detail folder variants
    ColumnsFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },
    IndexesFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },
    ForeignKeysFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },
    ConstraintsFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },
    /// Generic folder rendering driver-reported storage hints (e.g. Redshift
    /// distribution/sort keys, informational-only constraints) via
    /// `TableInfo.storage_hints`. Absent from the tree entirely when a
    /// driver populates no hints for a table.
    StorageHintsFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },

    // Detail variants
    Column {
        profile_id: Uuid,
        table: String,
        name: String,
    },
    Index {
        profile_id: Uuid,
        table: String,
        name: String,
    },
    ForeignKey {
        profile_id: Uuid,
        table: String,
        name: String,
    },
    Constraint {
        profile_id: Uuid,
        table: String,
        name: String,
    },
    /// One entry inside a `StorageHintsFolder`. `name` carries the hint's
    /// `label` (e.g. "Distribution Key"), which is unique per table since a
    /// driver reports at most one hint per label.
    StorageHintItem {
        profile_id: Uuid,
        table: String,
        name: String,
    },
    SchemaIndex {
        profile_id: Uuid,
        schema: String,
        name: String,
    },
    SchemaForeignKey {
        profile_id: Uuid,
        schema: String,
        name: String,
    },
    Routine {
        profile_id: Uuid,
        schema: String,
        /// Engine-specific unique identity (name + argument signature).
        /// Uses `specific_name` from `RoutineInfo` to distinguish overloads.
        specific_name: String,
    },

    // Collection detail variants
    DatabaseIndexesFolder {
        profile_id: Uuid,
        database: String,
    },
    CollectionFieldsFolder {
        profile_id: Uuid,
        database: String,
        collection: String,
    },
    CollectionField {
        profile_id: Uuid,
        collection: String,
        name: String,
    },
    CollectionIndexesFolder {
        profile_id: Uuid,
        database: String,
        collection: String,
    },
    CollectionIndex {
        profile_id: Uuid,
        collection: String,
        name: String,
    },

    // Type detail variants
    EnumValue {
        profile_id: Uuid,
        schema: String,
        type_name: String,
        value: String,
    },
    BaseType {
        profile_id: Uuid,
        schema: String,
        type_name: String,
    },

    // Placeholder
    Placeholder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },

    // Dependents disclosure (views, FK children, triggers that use a table)
    DependentsFolder {
        profile_id: Uuid,
        schema: String,
        table: String,
    },
    DependentItem {
        profile_id: Uuid,
        schema: String,
        table: String,
        /// The `qualified_name` of the `RelationRef`.
        name: String,
    },

    // Scripts section (not connection-bound)
    ScriptsFolder {
        path: Option<String>,
    },
    ScriptFile {
        path: String,
    },
    /// An external folder registered as a scripts root; `path` is its canonical
    /// path. Unlike a `ScriptsFolder` it is never renamed, moved or deleted.
    ScriptsRoot {
        path: String,
    },

    // Instance metrics sidebar nodes (gated on DriverCapabilities::INSTANCE_METRICS)
    /// Root folder for per-server chartable metric series.
    InstanceMetricsFolder {
        profile_id: Uuid,
    },
    /// Clickable leaf for a single instance metric series.
    InstanceMetricLeaf {
        profile_id: Uuid,
        metric_id: String,
    },

    // Instance inspector sidebar nodes (gated on DriverCapabilities::INSTANCE_INSPECTOR)
    /// Root folder for per-server tabular inspector entries.
    InstanceInspectorsFolder {
        profile_id: Uuid,
    },
    /// Clickable leaf for a single instance inspector view.
    InstanceInspectorLeaf {
        profile_id: Uuid,
        metric_id: String,
    },

    /// Folder that holds the instance overview, metrics and inspectors in the
    /// Simple navigator view.
    InstanceFolder {
        profile_id: Uuid,
    },

    // Instance overview sidebar node (gated on INSTANCE_METRICS | INSTANCE_INSPECTOR)
    /// Clickable leaf that opens the synthesized read-only "Instance Overview" dashboard.
    InstanceOverviewLeaf {
        profile_id: Uuid,
    },

    /// Folder of a driver-declared root section (`RootSectionDef::id`).
    RootSection {
        profile_id: Uuid,
        section_id: String,
    },

    /// One listed item of a root section. `item_id` may contain `|`.
    RootSectionItem {
        profile_id: Uuid,
        section_id: String,
        item_id: String,
    },

    /// Row that loads the next page of a root section listing.
    RootSectionLoadMore {
        profile_id: Uuid,
        section_id: String,
    },

    /// One store of a secret-store connection (`DatabaseCategory::SecretStore`),
    /// keyed by its `SecretStoreDescriptor::id`. Activating it opens the
    /// store's document.
    SecretStore {
        profile_id: Uuid,
        store_id: String,
    },

    /// A path level of a hierarchical secret store, such as `/app/prod/`.
    /// Expanding it lists its sub-paths; activating it opens the store's
    /// document at that path.
    SecretPath {
        profile_id: Uuid,
        store_id: String,
        path: String,
    },

    /// A linked machine at the top of the connections tree. App-level, not a
    /// driver object: it belongs to no connection profile, which is why it
    /// does not follow the rule that root-section object kinds get no kind of
    /// their own.
    Machine {
        /// The machine record's id: letters, digits and dashes only.
        machine_id: String,
    },
    /// The "This computer" group that holds the local connections while any
    /// machine is linked.
    LocalGroup,
}

/// Simple kind enum for cheap matching without data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaNodeKind {
    ConnectionFolder,
    Profile,
    DatabasesFolder,
    Database,
    EmptyDatabasesFolder,
    Loading,
    Schema,
    TablesFolder,
    ViewsFolder,
    TypesFolder,
    TypesLoadingFolder,
    SchemaIndexesFolder,
    SchemaIndexesLoadingFolder,
    SchemaForeignKeysFolder,
    SchemaForeignKeysLoadingFolder,
    RoutinesFolder,
    RoutinesLoadingFolder,
    CollectionsFolder,
    MetricsFolder,
    MetricNamespaceFolder,
    MetricLeaf,
    DashboardsFolder,
    DashboardItem,
    RemoteDashboardsFolder,
    RemoteDashboardItem,
    SavedChartsFolder,
    SavedChartItem,
    Table,
    View,
    Collection,
    CollectionChild,
    CollectionChildrenMore,
    CustomType,
    ColumnsFolder,
    IndexesFolder,
    ForeignKeysFolder,
    ConstraintsFolder,
    StorageHintsFolder,
    Column,
    Index,
    ForeignKey,
    Constraint,
    StorageHintItem,
    SchemaIndex,
    SchemaForeignKey,
    Routine,
    DatabaseIndexesFolder,
    CollectionFieldsFolder,
    CollectionField,
    CollectionIndexesFolder,
    CollectionIndex,
    EnumValue,
    BaseType,
    Placeholder,
    DependentsFolder,
    DependentItem,
    ScriptsFolder,
    ScriptFile,
    ScriptsRoot,
    InstanceMetricsFolder,
    InstanceMetricLeaf,
    InstanceInspectorsFolder,
    InstanceInspectorLeaf,
    InstanceOverviewLeaf,
    InstanceFolder,
    RootSection,
    RootSectionItem,
    RootSectionLoadMore,
    SecretStore,
    SecretPath,
    Machine,
    LocalGroup,
}

impl SchemaNodeId {
    pub fn kind(&self) -> SchemaNodeKind {
        match self {
            Self::ConnectionFolder { .. } => SchemaNodeKind::ConnectionFolder,
            Self::Profile { .. } => SchemaNodeKind::Profile,
            Self::DatabasesFolder { .. } => SchemaNodeKind::DatabasesFolder,
            Self::Database { .. } => SchemaNodeKind::Database,
            Self::EmptyDatabasesFolder { .. } => SchemaNodeKind::EmptyDatabasesFolder,
            Self::Loading { .. } => SchemaNodeKind::Loading,
            Self::Schema { .. } => SchemaNodeKind::Schema,
            Self::TablesFolder { .. } => SchemaNodeKind::TablesFolder,
            Self::ViewsFolder { .. } => SchemaNodeKind::ViewsFolder,
            Self::TypesFolder { .. } => SchemaNodeKind::TypesFolder,
            Self::TypesLoadingFolder { .. } => SchemaNodeKind::TypesLoadingFolder,
            Self::SchemaIndexesFolder { .. } => SchemaNodeKind::SchemaIndexesFolder,
            Self::SchemaIndexesLoadingFolder { .. } => SchemaNodeKind::SchemaIndexesLoadingFolder,
            Self::SchemaForeignKeysFolder { .. } => SchemaNodeKind::SchemaForeignKeysFolder,
            Self::SchemaForeignKeysLoadingFolder { .. } => {
                SchemaNodeKind::SchemaForeignKeysLoadingFolder
            }
            Self::RoutinesFolder { .. } => SchemaNodeKind::RoutinesFolder,
            Self::RoutinesLoadingFolder { .. } => SchemaNodeKind::RoutinesLoadingFolder,
            Self::CollectionsFolder { .. } => SchemaNodeKind::CollectionsFolder,
            Self::MetricsFolder { .. } => SchemaNodeKind::MetricsFolder,
            Self::MetricNamespaceFolder { .. } => SchemaNodeKind::MetricNamespaceFolder,
            Self::MetricLeaf { .. } => SchemaNodeKind::MetricLeaf,
            Self::DashboardsFolder { .. } => SchemaNodeKind::DashboardsFolder,
            Self::DashboardItem { .. } => SchemaNodeKind::DashboardItem,
            Self::RemoteDashboardsFolder { .. } => SchemaNodeKind::RemoteDashboardsFolder,
            Self::RemoteDashboardItem { .. } => SchemaNodeKind::RemoteDashboardItem,
            Self::SavedChartsFolder { .. } => SchemaNodeKind::SavedChartsFolder,
            Self::SavedChartItem { .. } => SchemaNodeKind::SavedChartItem,
            Self::Table { .. } => SchemaNodeKind::Table,
            Self::View { .. } => SchemaNodeKind::View,
            Self::Collection { .. } => SchemaNodeKind::Collection,
            Self::CollectionChild { .. } => SchemaNodeKind::CollectionChild,
            Self::CollectionChildrenMore { .. } => SchemaNodeKind::CollectionChildrenMore,
            Self::CustomType { .. } => SchemaNodeKind::CustomType,
            Self::ColumnsFolder { .. } => SchemaNodeKind::ColumnsFolder,
            Self::IndexesFolder { .. } => SchemaNodeKind::IndexesFolder,
            Self::ForeignKeysFolder { .. } => SchemaNodeKind::ForeignKeysFolder,
            Self::ConstraintsFolder { .. } => SchemaNodeKind::ConstraintsFolder,
            Self::StorageHintsFolder { .. } => SchemaNodeKind::StorageHintsFolder,
            Self::Column { .. } => SchemaNodeKind::Column,
            Self::Index { .. } => SchemaNodeKind::Index,
            Self::ForeignKey { .. } => SchemaNodeKind::ForeignKey,
            Self::Constraint { .. } => SchemaNodeKind::Constraint,
            Self::StorageHintItem { .. } => SchemaNodeKind::StorageHintItem,
            Self::SchemaIndex { .. } => SchemaNodeKind::SchemaIndex,
            Self::SchemaForeignKey { .. } => SchemaNodeKind::SchemaForeignKey,
            Self::Routine { .. } => SchemaNodeKind::Routine,
            Self::DatabaseIndexesFolder { .. } => SchemaNodeKind::DatabaseIndexesFolder,
            Self::CollectionFieldsFolder { .. } => SchemaNodeKind::CollectionFieldsFolder,
            Self::CollectionField { .. } => SchemaNodeKind::CollectionField,
            Self::CollectionIndexesFolder { .. } => SchemaNodeKind::CollectionIndexesFolder,
            Self::CollectionIndex { .. } => SchemaNodeKind::CollectionIndex,
            Self::EnumValue { .. } => SchemaNodeKind::EnumValue,
            Self::BaseType { .. } => SchemaNodeKind::BaseType,
            Self::Placeholder { .. } => SchemaNodeKind::Placeholder,
            Self::DependentsFolder { .. } => SchemaNodeKind::DependentsFolder,
            Self::DependentItem { .. } => SchemaNodeKind::DependentItem,
            Self::ScriptsFolder { .. } => SchemaNodeKind::ScriptsFolder,
            Self::ScriptFile { .. } => SchemaNodeKind::ScriptFile,
            Self::ScriptsRoot { .. } => SchemaNodeKind::ScriptsRoot,
            Self::InstanceMetricsFolder { .. } => SchemaNodeKind::InstanceMetricsFolder,
            Self::InstanceMetricLeaf { .. } => SchemaNodeKind::InstanceMetricLeaf,
            Self::InstanceInspectorsFolder { .. } => SchemaNodeKind::InstanceInspectorsFolder,
            Self::InstanceInspectorLeaf { .. } => SchemaNodeKind::InstanceInspectorLeaf,
            Self::InstanceOverviewLeaf { .. } => SchemaNodeKind::InstanceOverviewLeaf,
            Self::InstanceFolder { .. } => SchemaNodeKind::InstanceFolder,
            Self::RootSection { .. } => SchemaNodeKind::RootSection,
            Self::RootSectionItem { .. } => SchemaNodeKind::RootSectionItem,
            Self::RootSectionLoadMore { .. } => SchemaNodeKind::RootSectionLoadMore,
            Self::SecretStore { .. } => SchemaNodeKind::SecretStore,
            Self::SecretPath { .. } => SchemaNodeKind::SecretPath,
            Self::Machine { .. } => SchemaNodeKind::Machine,
            Self::LocalGroup => SchemaNodeKind::LocalGroup,
        }
    }

    pub fn profile_id(&self) -> Option<Uuid> {
        match self {
            Self::ConnectionFolder { .. }
            | Self::ScriptsFolder { .. }
            | Self::ScriptFile { .. }
            | Self::ScriptsRoot { .. }
            | Self::Machine { .. }
            | Self::LocalGroup => None,
            Self::Profile { profile_id, .. }
            | Self::DatabasesFolder { profile_id, .. }
            | Self::Database { profile_id, .. }
            | Self::EmptyDatabasesFolder { profile_id }
            | Self::Loading { profile_id, .. }
            | Self::Schema { profile_id, .. }
            | Self::TablesFolder { profile_id, .. }
            | Self::ViewsFolder { profile_id, .. }
            | Self::TypesFolder { profile_id, .. }
            | Self::TypesLoadingFolder { profile_id, .. }
            | Self::SchemaIndexesFolder { profile_id, .. }
            | Self::SchemaIndexesLoadingFolder { profile_id, .. }
            | Self::SchemaForeignKeysFolder { profile_id, .. }
            | Self::SchemaForeignKeysLoadingFolder { profile_id, .. }
            | Self::RoutinesFolder { profile_id, .. }
            | Self::RoutinesLoadingFolder { profile_id, .. }
            | Self::CollectionsFolder { profile_id, .. }
            | Self::MetricsFolder { profile_id, .. }
            | Self::MetricNamespaceFolder { profile_id, .. }
            | Self::MetricLeaf { profile_id, .. }
            | Self::Table { profile_id, .. }
            | Self::View { profile_id, .. }
            | Self::Collection { profile_id, .. }
            | Self::CollectionChild { profile_id, .. }
            | Self::CollectionChildrenMore { profile_id, .. }
            | Self::CustomType { profile_id, .. }
            | Self::ColumnsFolder { profile_id, .. }
            | Self::IndexesFolder { profile_id, .. }
            | Self::ForeignKeysFolder { profile_id, .. }
            | Self::ConstraintsFolder { profile_id, .. }
            | Self::StorageHintsFolder { profile_id, .. }
            | Self::Column { profile_id, .. }
            | Self::Index { profile_id, .. }
            | Self::ForeignKey { profile_id, .. }
            | Self::Constraint { profile_id, .. }
            | Self::StorageHintItem { profile_id, .. }
            | Self::SchemaIndex { profile_id, .. }
            | Self::SchemaForeignKey { profile_id, .. }
            | Self::Routine { profile_id, .. }
            | Self::DatabaseIndexesFolder { profile_id, .. }
            | Self::CollectionFieldsFolder { profile_id, .. }
            | Self::CollectionField { profile_id, .. }
            | Self::CollectionIndexesFolder { profile_id, .. }
            | Self::CollectionIndex { profile_id, .. }
            | Self::EnumValue { profile_id, .. }
            | Self::BaseType { profile_id, .. }
            | Self::Placeholder { profile_id, .. }
            | Self::DependentsFolder { profile_id, .. }
            | Self::DependentItem { profile_id, .. }
            | Self::DashboardsFolder { profile_id, .. }
            | Self::DashboardItem { profile_id, .. }
            | Self::RemoteDashboardsFolder { profile_id, .. }
            | Self::RemoteDashboardItem { profile_id, .. }
            | Self::SavedChartsFolder { profile_id, .. }
            | Self::SavedChartItem { profile_id, .. }
            | Self::InstanceMetricsFolder { profile_id, .. }
            | Self::InstanceMetricLeaf { profile_id, .. }
            | Self::InstanceInspectorsFolder { profile_id, .. }
            | Self::InstanceInspectorLeaf { profile_id, .. }
            | Self::InstanceOverviewLeaf { profile_id, .. }
            | Self::InstanceFolder { profile_id, .. }
            | Self::RootSection { profile_id, .. }
            | Self::RootSectionItem { profile_id, .. }
            | Self::RootSectionLoadMore { profile_id, .. }
            | Self::SecretStore { profile_id, .. }
            | Self::SecretPath { profile_id, .. } => Some(*profile_id),
        }
    }
}

// Prefix tags used in the pipe-delimited encoding.
// Keep them short to minimize string allocation overhead.
const P_CONN_FOLDER: &str = "CF";
const P_PROFILE: &str = "P";
const P_MACHINE: &str = "MC";
const P_LOCAL_GROUP: &str = "LG";
const P_DATABASES_FOLDER: &str = "DBSF";
const P_DATABASE: &str = "DB";
const P_EMPTY_DATABASES_FOLDER: &str = "EDBF";
const P_LOADING: &str = "LD";
const P_SCHEMA: &str = "S";
const P_TABLES_FOLDER: &str = "TF";
const P_VIEWS_FOLDER: &str = "VF";
const P_TYPES_FOLDER: &str = "YF";
const P_TYPES_LOADING: &str = "YL";
const P_SCHEMA_IDX_FOLDER: &str = "XF";
const P_SCHEMA_IDX_LOADING: &str = "XL";
const P_SCHEMA_FK_FOLDER: &str = "KF";
const P_SCHEMA_FK_LOADING: &str = "KL";
const P_COLLECTIONS_FOLDER: &str = "CF2";
const P_TABLE: &str = "T";
const P_VIEW: &str = "V";
const P_COLLECTION: &str = "C";
const P_COLLECTION_CHILD: &str = "CCH";
const P_COLLECTION_CHILDREN_MORE: &str = "CCM";
const P_CUSTOM_TYPE: &str = "Y";
const P_COLUMNS_FOLDER: &str = "CLF";
const P_INDEXES_FOLDER: &str = "IXF";
const P_FK_FOLDER: &str = "FKF";
const P_CONSTRAINTS_FOLDER: &str = "CSF";
const P_STORAGE_HINTS_FOLDER: &str = "SHF";
const P_COLUMN: &str = "CL";
const P_INDEX: &str = "IX";
const P_FK: &str = "FK";
const P_CONSTRAINT: &str = "CS";
const P_STORAGE_HINT_ITEM: &str = "SHI";
const P_SCHEMA_INDEX: &str = "SX";
const P_SCHEMA_FK: &str = "SK";
const P_DB_IDX_FOLDER: &str = "DIF";
const P_COLL_FIELDS_FOLDER: &str = "CFF";
const P_COLL_FIELD: &str = "CFD";
const P_COLL_IDX_FOLDER: &str = "CIF";
const P_COLL_INDEX: &str = "CI";
const P_ENUM_VALUE: &str = "EV";
const P_BASE_TYPE: &str = "BT";
const P_PLACEHOLDER: &str = "PH";
const P_SCRIPTS_FOLDER: &str = "SCF";
const P_SCRIPT_FILE: &str = "SCR";
const P_SCRIPTS_ROOT: &str = "SCX";
const P_DEPENDENTS_FOLDER: &str = "DEPF";
const P_DEPENDENT_ITEM: &str = "DEP";
const P_ROUTINES_FOLDER: &str = "RTF";
const P_ROUTINES_LOADING: &str = "RTL";
const P_ROUTINE: &str = "RT";
// Metric catalog node prefixes (CloudWatch sidebar tree)
const P_METRICS_FOLDER: &str = "MF";
const P_METRIC_NS_FOLDER: &str = "MNF";
const P_METRIC_LEAF: &str = "ML";
// Instance metrics and inspector sidebar node prefixes.
const P_INST_METRICS_FOLDER: &str = "IMF";
const P_INST_METRIC_LEAF: &str = "IML";
const P_INST_INSPECTORS_FOLDER: &str = "IIF";
const P_INST_INSPECTOR_LEAF: &str = "IIL";
const P_INST_OVERVIEW_LEAF: &str = "IOL";
const P_INST_FOLDER: &str = "INSF";
// Object-storage bucket leaf.
// Driver-declared root section nodes.
const P_ROOT_SECTION: &str = "RSC";
const P_ROOT_SECTION_ITEM: &str = "RSCI";
const P_ROOT_SECTION_MORE: &str = "RSCM";
// Secret-store store and path nodes.
const P_SECRET_STORE: &str = "SST";
const P_SECRET_PATH: &str = "SSP";
// Dashboard and saved-chart sidebar node prefixes.
// Note: P_SCRIPTS_FOLDER already uses "SCF", so we use distinct tags here.
const P_DASHBOARDS_FOLDER: &str = "DBF";
const P_DASHBOARD_ITEM: &str = "DBI";
const P_REMOTE_DASHBOARDS_FOLDER: &str = "RDBF";
const P_REMOTE_DASHBOARD_ITEM: &str = "RDBI";
const P_SAVED_CHARTS_FOLDER: &str = "SCRF";
const P_SAVED_CHART_ITEM: &str = "SCRI";

/// Error returned when parsing a `SchemaNodeId` from a string fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseSchemaNodeIdError {
    pub input: String,
}

impl fmt::Display for ParseSchemaNodeIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid schema node id: {:?}", self.input)
    }
}

impl std::error::Error for ParseSchemaNodeIdError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(id: SchemaNodeId) {
        let s = id.to_string();
        let parsed: SchemaNodeId = s.parse().unwrap_or_else(|e| {
            panic!("Failed to parse {:?}: {}", s, e);
        });
        assert_eq!(id, parsed, "Roundtrip failed for: {}", s);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn test_roundtrip_all_variants() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::ConnectionFolder { node_id: uuid });
        roundtrip(SchemaNodeId::Profile { profile_id: uuid });
        roundtrip(SchemaNodeId::DatabasesFolder { profile_id: uuid });
        roundtrip(SchemaNodeId::EmptyDatabasesFolder { profile_id: uuid });
        roundtrip(SchemaNodeId::Database {
            profile_id: uuid,
            name: "mydb".into(),
        });
        roundtrip(SchemaNodeId::Loading {
            profile_id: uuid,
            database: "mydb".into(),
        });
        roundtrip(SchemaNodeId::Schema {
            profile_id: uuid,
            database: None,
            name: "public".into(),
        });
        roundtrip(SchemaNodeId::TablesFolder {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::ViewsFolder {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::TypesFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::TypesLoadingFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::SchemaIndexesFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::SchemaIndexesLoadingFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::SchemaForeignKeysFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::SchemaForeignKeysLoadingFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::CollectionsFolder {
            profile_id: uuid,
            database: "mydb".into(),
        });
        roundtrip(SchemaNodeId::Table {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
            name: "users".into(),
        });
        roundtrip(SchemaNodeId::Table {
            profile_id: uuid,
            database: Some("miniflux".into()),
            schema: "public".into(),
            name: "entries".into(),
        });
        roundtrip(SchemaNodeId::View {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
            name: "active_users".into(),
        });
        roundtrip(SchemaNodeId::View {
            profile_id: uuid,
            database: Some("miniflux".into()),
            schema: "public".into(),
            name: "active_users".into(),
        });
        roundtrip(SchemaNodeId::Collection {
            profile_id: uuid,
            database: "mydb".into(),
            name: "orders".into(),
        });
        roundtrip(SchemaNodeId::CollectionChild {
            profile_id: uuid,
            database: "logs".into(),
            collection: "/aws/lambda/app".into(),
            child_id: "stream-2026-04-25".into(),
            name: "2026/04/25/[$LATEST]abc".into(),
        });
        roundtrip(SchemaNodeId::CollectionChildrenMore {
            profile_id: uuid,
            database: "logs".into(),
            collection: "/aws/lambda/app".into(),
        });
        roundtrip(SchemaNodeId::CustomType {
            profile_id: uuid,
            schema: "public".into(),
            name: "mood".into(),
        });
        roundtrip(SchemaNodeId::ColumnsFolder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });
        roundtrip(SchemaNodeId::IndexesFolder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });
        roundtrip(SchemaNodeId::ForeignKeysFolder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });
        roundtrip(SchemaNodeId::ConstraintsFolder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });
        roundtrip(SchemaNodeId::StorageHintsFolder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });
        roundtrip(SchemaNodeId::Column {
            profile_id: uuid,
            table: "users".into(),
            name: "email".into(),
        });
        roundtrip(SchemaNodeId::Index {
            profile_id: uuid,
            table: "users".into(),
            name: "idx_email".into(),
        });
        roundtrip(SchemaNodeId::ForeignKey {
            profile_id: uuid,
            table: "orders".into(),
            name: "fk_user_id".into(),
        });
        roundtrip(SchemaNodeId::Constraint {
            profile_id: uuid,
            table: "users".into(),
            name: "users_pkey".into(),
        });
        roundtrip(SchemaNodeId::StorageHintItem {
            profile_id: uuid,
            table: "orders".into(),
            name: "Distribution Key".into(),
        });
        roundtrip(SchemaNodeId::SchemaIndex {
            profile_id: uuid,
            schema: "public".into(),
            name: "idx_users_email".into(),
        });
        roundtrip(SchemaNodeId::SchemaForeignKey {
            profile_id: uuid,
            schema: "public".into(),
            name: "fk_orders_user".into(),
        });
        roundtrip(SchemaNodeId::DatabaseIndexesFolder {
            profile_id: uuid,
            database: "mydb".into(),
        });
        roundtrip(SchemaNodeId::CollectionFieldsFolder {
            profile_id: uuid,
            database: "mydb".into(),
            collection: "orders".into(),
        });
        roundtrip(SchemaNodeId::CollectionField {
            profile_id: uuid,
            collection: "orders".into(),
            name: "email".into(),
        });
        roundtrip(SchemaNodeId::CollectionIndexesFolder {
            profile_id: uuid,
            database: "mydb".into(),
            collection: "orders".into(),
        });
        roundtrip(SchemaNodeId::CollectionIndex {
            profile_id: uuid,
            collection: "orders".into(),
            name: "_id_".into(),
        });
        roundtrip(SchemaNodeId::EnumValue {
            profile_id: uuid,
            schema: "public".into(),
            type_name: "mood".into(),
            value: "happy".into(),
        });
        roundtrip(SchemaNodeId::BaseType {
            profile_id: uuid,
            schema: "public".into(),
            type_name: "positive_int".into(),
        });
        roundtrip(SchemaNodeId::Placeholder {
            profile_id: uuid,
            schema: "public".into(),
            table: "users".into(),
        });

        roundtrip(SchemaNodeId::ScriptsFolder { path: None });
        roundtrip(SchemaNodeId::ScriptsFolder {
            path: Some("/home/user/scripts/migrations".into()),
        });
        roundtrip(SchemaNodeId::ScriptFile {
            path: "/home/user/scripts/query.sql".into(),
        });

        // Routines variants
        roundtrip(SchemaNodeId::RoutinesFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::RoutinesLoadingFolder {
            profile_id: uuid,
            database: "mydb".into(),
            schema: "public".into(),
        });
        roundtrip(SchemaNodeId::Routine {
            profile_id: uuid,
            schema: "public".into(),
            specific_name: "add(integer, integer)".into(),
        });
    }

    #[test]
    fn metric_nodes_round_trip_via_display_and_from_str() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::MetricsFolder {
            profile_id: uuid,
            database: "default".into(),
        });
        roundtrip(SchemaNodeId::MetricNamespaceFolder {
            profile_id: uuid,
            database: "default".into(),
            namespace: "AWS/EC2".into(),
        });
        roundtrip(SchemaNodeId::MetricLeaf {
            profile_id: uuid,
            database: "default".into(),
            namespace: "AWS/EC2".into(),
            metric_name: "CPUUtilization".into(),
        });
    }

    #[test]
    fn schema_and_folder_database_qualifiers_preserve_legacy_ids() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let legacy_schema = SchemaNodeId::Schema {
            profile_id,
            database: None,
            name: "dbo".into(),
        };
        let qualified_schema = SchemaNodeId::Schema {
            profile_id,
            database: Some("analytics".into()),
            name: "dbo".into(),
        };
        let legacy_tables = SchemaNodeId::TablesFolder {
            profile_id,
            database: None,
            schema: "dbo".into(),
        };
        let qualified_tables = SchemaNodeId::TablesFolder {
            profile_id,
            database: Some("analytics".into()),
            schema: "dbo".into(),
        };
        let legacy_views = SchemaNodeId::ViewsFolder {
            profile_id,
            database: None,
            schema: "dbo".into(),
        };
        let qualified_views = SchemaNodeId::ViewsFolder {
            profile_id,
            database: Some("analytics".into()),
            schema: "dbo".into(),
        };

        assert_eq!(legacy_schema.to_string(), format!("S|{profile_id}|dbo"));
        assert_eq!(
            qualified_schema.to_string(),
            format!("S|{profile_id}|dbo|analytics")
        );
        assert_eq!(legacy_tables.to_string(), format!("TF|{profile_id}|dbo"));
        assert_eq!(
            qualified_tables.to_string(),
            format!("TF|{profile_id}|dbo|analytics")
        );
        assert_eq!(legacy_views.to_string(), format!("VF|{profile_id}|dbo"));
        assert_eq!(
            qualified_views.to_string(),
            format!("VF|{profile_id}|dbo|analytics")
        );

        for id in [
            legacy_schema,
            qualified_schema,
            legacy_tables,
            qualified_tables,
            legacy_views,
            qualified_views,
        ] {
            roundtrip(id);
        }
    }

    #[test]
    fn test_routine_display_format() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let id = SchemaNodeId::Routine {
            profile_id: uuid,
            schema: "public".into(),
            specific_name: "add(integer, integer)".into(),
        };
        assert_eq!(
            id.to_string(),
            "RT|12345678-1234-1234-1234-123456789abc|public|add(integer, integer)"
        );
    }

    #[test]
    fn test_script_file_path_with_pipes() {
        roundtrip(SchemaNodeId::ScriptFile {
            path: "/home/user/dir|with|pipes/query.sql".into(),
        });
    }

    #[test]
    fn test_special_characters_in_names() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::Table {
            profile_id: uuid,
            database: None,
            schema: "my_schema".into(),
            name: "user_accounts".into(),
        });

        roundtrip(SchemaNodeId::Database {
            profile_id: uuid,
            name: "my-database-name".into(),
        });
    }

    #[test]
    fn test_kind() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let id = SchemaNodeId::Table {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
            name: "users".into(),
        };
        assert_eq!(id.kind(), SchemaNodeKind::Table);
    }

    #[test]
    fn schema_node_kind_flags_remain_stable_for_representative_nodes() {
        assert!(SchemaNodeKind::ConnectionFolder.needs_click_handler());
        assert!(SchemaNodeKind::ConnectionFolder.is_expandable_folder());
        assert!(SchemaNodeKind::ConnectionFolder.shows_pointer_cursor());

        assert!(SchemaNodeKind::TablesFolder.needs_click_handler());
        assert!(SchemaNodeKind::TablesFolder.is_expandable_folder());
        assert!(!SchemaNodeKind::TablesFolder.shows_pointer_cursor());

        assert!(SchemaNodeKind::ScriptFile.needs_click_handler());
        assert!(!SchemaNodeKind::ScriptFile.is_expandable_folder());
        assert!(SchemaNodeKind::ScriptFile.shows_pointer_cursor());

        assert!(SchemaNodeKind::ScriptsRoot.is_expandable_folder());
        assert!(!SchemaNodeKind::ScriptsRoot.shows_pointer_cursor());

        assert!(!SchemaNodeKind::Column.needs_click_handler());
        assert!(!SchemaNodeKind::Column.is_expandable_folder());
        assert!(!SchemaNodeKind::Column.shows_pointer_cursor());
    }

    #[test]
    fn pipe_preserving_paths_round_trip_for_script_nodes() {
        roundtrip(SchemaNodeId::ScriptsFolder {
            path: Some("/tmp/dbflux|scripts|archive".into()),
        });
        roundtrip(SchemaNodeId::ScriptsRoot {
            path: "/srv/shared|sql".into(),
        });
        roundtrip(SchemaNodeId::ScriptFile {
            path: "/tmp/dbflux|scripts|query.sql".into(),
        });
    }

    #[test]
    fn test_profile_id() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        assert_eq!(
            SchemaNodeId::Table {
                profile_id: uuid,
                database: None,
                schema: "public".into(),
                name: "users".into()
            }
            .profile_id(),
            Some(uuid)
        );

        assert_eq!(
            SchemaNodeId::ConnectionFolder { node_id: uuid }.profile_id(),
            None
        );
    }

    #[test]
    fn test_invalid_parse() {
        assert!("".parse::<SchemaNodeId>().is_err());
        assert!("UNKNOWN|foo".parse::<SchemaNodeId>().is_err());
        assert!("T|not-a-uuid|public|users".parse::<SchemaNodeId>().is_err());
        assert!("T|".parse::<SchemaNodeId>().is_err());
    }

    #[test]
    fn test_display_format() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        let id = SchemaNodeId::Table {
            profile_id: uuid,
            database: None,
            schema: "public".into(),
            name: "users".into(),
        };
        assert_eq!(
            id.to_string(),
            "T|12345678-1234-1234-1234-123456789abc|public|users"
        );

        let id_with_db = SchemaNodeId::Table {
            profile_id: uuid,
            database: Some("miniflux".into()),
            schema: "public".into(),
            name: "entries".into(),
        };
        assert_eq!(
            id_with_db.to_string(),
            "T|12345678-1234-1234-1234-123456789abc|public|entries|miniflux"
        );
    }

    // --- REV 4: Dashboard and SavedChart sidebar node tests ---

    #[test]
    fn test_node_id_dashboards_folder_roundtrip() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        roundtrip(SchemaNodeId::DashboardsFolder { profile_id: uuid });
    }

    #[test]
    fn test_node_id_dashboard_item_roundtrip() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let dashboard_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        roundtrip(SchemaNodeId::DashboardItem {
            profile_id,
            dashboard_id,
        });
    }

    #[test]
    fn test_node_id_remote_dashboards_folder_roundtrip() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        roundtrip(SchemaNodeId::RemoteDashboardsFolder { profile_id: uuid });
    }

    #[test]
    fn test_node_id_remote_dashboard_item_roundtrip() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        roundtrip(SchemaNodeId::RemoteDashboardItem {
            profile_id,
            name: "prod-overview".to_string(),
        });
    }

    #[test]
    fn test_node_id_remote_dashboard_item_name_with_special_chars() {
        // Dashboard names with hyphens/dots/underscores must survive the
        // pipe-delimited encoding (splitn absorbs any trailing content).
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        roundtrip(SchemaNodeId::RemoteDashboardItem {
            profile_id,
            name: "My_Dashboard.v2-final".to_string(),
        });
    }

    #[test]
    fn test_remote_dashboard_item_shows_pointer_and_needs_click() {
        assert!(SchemaNodeKind::RemoteDashboardItem.shows_pointer_cursor());
        assert!(SchemaNodeKind::RemoteDashboardItem.needs_click_handler());
        assert!(SchemaNodeKind::RemoteDashboardsFolder.is_expandable_folder());
    }

    #[test]
    fn test_node_id_saved_charts_folder_roundtrip() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        roundtrip(SchemaNodeId::SavedChartsFolder { profile_id: uuid });
    }

    #[test]
    fn test_node_id_saved_chart_item_roundtrip() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let chart_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        roundtrip(SchemaNodeId::SavedChartItem {
            profile_id,
            chart_id,
        });
    }

    #[test]
    fn test_node_id_dashboards_folder_profile_id_accessor() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        assert_eq!(
            SchemaNodeId::DashboardsFolder { profile_id: uuid }.profile_id(),
            Some(uuid)
        );
    }

    #[test]
    fn test_node_id_dashboard_item_profile_id_accessor() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let dashboard_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        assert_eq!(
            SchemaNodeId::DashboardItem {
                profile_id,
                dashboard_id
            }
            .profile_id(),
            Some(profile_id)
        );
    }

    #[test]
    fn test_node_id_saved_charts_folder_profile_id_accessor() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        assert_eq!(
            SchemaNodeId::SavedChartsFolder { profile_id: uuid }.profile_id(),
            Some(uuid)
        );
    }

    #[test]
    fn test_node_id_saved_chart_item_profile_id_accessor() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let chart_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        assert_eq!(
            SchemaNodeId::SavedChartItem {
                profile_id,
                chart_id
            }
            .profile_id(),
            Some(profile_id)
        );
    }

    #[test]
    fn test_node_id_dashboard_item_display_format() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let dashboard_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let id = SchemaNodeId::DashboardItem {
            profile_id,
            dashboard_id,
        };
        assert_eq!(
            id.to_string(),
            "DBI|12345678-1234-1234-1234-123456789abc|aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        );
    }

    #[test]
    fn test_node_id_saved_chart_item_display_format() {
        let profile_id = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let chart_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let id = SchemaNodeId::SavedChartItem {
            profile_id,
            chart_id,
        };
        assert_eq!(
            id.to_string(),
            "SCRI|12345678-1234-1234-1234-123456789abc|aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        );
    }

    #[test]
    fn instance_metrics_nodes_round_trip_via_display_and_from_str() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::InstanceMetricsFolder { profile_id: uuid });
        roundtrip(SchemaNodeId::InstanceFolder { profile_id: uuid });
        roundtrip(SchemaNodeId::InstanceMetricLeaf {
            profile_id: uuid,
            metric_id: "pg.tx_commit_rate".into(),
        });
        roundtrip(SchemaNodeId::InstanceInspectorsFolder { profile_id: uuid });
        roundtrip(SchemaNodeId::InstanceInspectorLeaf {
            profile_id: uuid,
            metric_id: "pg.activity".into(),
        });
        roundtrip(SchemaNodeId::InstanceOverviewLeaf { profile_id: uuid });
    }

    /// Root section nodes round-trip, including an item id that contains the
    /// `|` separator.
    #[test]
    fn root_section_nodes_round_trip_via_display_and_from_str() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::RootSection {
            profile_id: uuid,
            section_id: "buckets".into(),
        });
        roundtrip(SchemaNodeId::RootSectionItem {
            profile_id: uuid,
            section_id: "buckets".into(),
            item_id: "media.assets.example".into(),
        });
        roundtrip(SchemaNodeId::RootSectionItem {
            profile_id: uuid,
            section_id: "topics".into(),
            item_id: "odd|name".into(),
        });
        roundtrip(SchemaNodeId::RootSectionLoadMore {
            profile_id: uuid,
            section_id: "buckets".into(),
        });
    }

    #[test]
    fn root_section_nodes_carry_their_profile_and_kind() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let item = SchemaNodeId::RootSectionItem {
            profile_id: uuid,
            section_id: "buckets".into(),
            item_id: "logs".into(),
        };

        assert_eq!(item.profile_id(), Some(uuid));
        assert_eq!(item.kind(), SchemaNodeKind::RootSectionItem);
        assert!(SchemaNodeKind::RootSection.is_expandable_folder());
        assert!(!SchemaNodeKind::RootSectionItem.is_expandable_folder());
        assert!(SchemaNodeKind::RootSectionItem.needs_click_handler());
        assert!(SchemaNodeKind::RootSectionLoadMore.needs_click_handler());
        assert!(SchemaNodeKind::RootSectionLoadMore.shows_pointer_cursor());
    }

    #[test]
    fn root_section_item_without_an_item_id_is_rejected() {
        let id = "RSCI|12345678-1234-1234-1234-123456789abc|buckets";

        assert!(id.parse::<SchemaNodeId>().is_err());
    }

    /// Secret-store nodes round-trip, including a path that itself contains
    /// the `|` separator.
    #[test]
    fn secret_store_nodes_round_trip_via_display_and_from_str() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        roundtrip(SchemaNodeId::SecretStore {
            profile_id: uuid,
            store_id: "parameter-store".into(),
        });
        roundtrip(SchemaNodeId::SecretPath {
            profile_id: uuid,
            store_id: "parameter-store".into(),
            path: "/app/prod/".into(),
        });
        roundtrip(SchemaNodeId::SecretPath {
            profile_id: uuid,
            store_id: "parameter-store".into(),
            path: "/odd|name/".into(),
        });
    }

    #[test]
    fn instance_metric_leaf_equality() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        let a = SchemaNodeId::InstanceMetricLeaf {
            profile_id: uuid,
            metric_id: "pg.cache_hit_ratio".to_string(),
        };
        let b = SchemaNodeId::InstanceMetricLeaf {
            profile_id: uuid,
            metric_id: "pg.cache_hit_ratio".to_string(),
        };
        let c = SchemaNodeId::InstanceMetricLeaf {
            profile_id: uuid,
            metric_id: "pg.active_connections".to_string(),
        };

        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn instance_inspector_leaf_equality() {
        let uuid = Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();

        let a = SchemaNodeId::InstanceInspectorLeaf {
            profile_id: uuid,
            metric_id: "pg.activity".to_string(),
        };
        let b = SchemaNodeId::InstanceInspectorLeaf {
            profile_id: uuid,
            metric_id: "pg.activity".to_string(),
        };
        let c = SchemaNodeId::InstanceInspectorLeaf {
            profile_id: uuid,
            metric_id: "pg.top_statements".to_string(),
        };

        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn app_level_nodes_roundtrip_and_belong_to_no_connection() {
        let machine = SchemaNodeId::Machine {
            machine_id: "0b8f4c0e-6d1e-4c53-9a43-5f6f2f0a7a10".into(),
        };
        let group = SchemaNodeId::LocalGroup;

        roundtrip(machine.clone());
        roundtrip(group.clone());

        assert_eq!(
            machine.to_string(),
            "MC|0b8f4c0e-6d1e-4c53-9a43-5f6f2f0a7a10"
        );
        assert_eq!(group.to_string(), "LG");
        assert_eq!(machine.kind(), SchemaNodeKind::Machine);
        assert_eq!(group.kind(), SchemaNodeKind::LocalGroup);
        assert_eq!(machine.profile_id(), None);
        assert_eq!(group.profile_id(), None);
    }

    #[test]
    fn a_machine_id_with_anything_but_letters_digits_and_dashes_is_refused() {
        for bad in ["MC", "MC|", "MC|a|b", "MC|a b", "MC|a/b", "LG|x"] {
            assert!(bad.parse::<SchemaNodeId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn machine_and_group_rows_are_clickable_and_only_the_group_expands() {
        assert!(SchemaNodeKind::Machine.needs_click_handler());
        assert!(SchemaNodeKind::Machine.is_expandable_folder());
        assert!(SchemaNodeKind::Machine.shows_pointer_cursor());

        assert!(SchemaNodeKind::LocalGroup.needs_click_handler());
        assert!(SchemaNodeKind::LocalGroup.is_expandable_folder());
        assert!(!SchemaNodeKind::LocalGroup.shows_pointer_cursor());
    }
}
