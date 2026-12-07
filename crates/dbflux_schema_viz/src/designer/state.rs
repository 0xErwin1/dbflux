use dbflux_core::{
    ColumnInfo, ConstraintInfo, ConstraintKind, ForeignKeyInfo, IdentitySpec, IndexData, TableInfo,
    TableRef,
};

use super::error::DesignError;

#[derive(Debug, Clone)]
pub(super) struct DesignColumn {
    pub(super) info: ColumnInfo,
    /// Name in the `before` snapshot; `None` for a column added in this
    /// changeset. The rename map is derived from it, so a chain `a -> b -> c`
    /// is `a -> c` and renaming back leaves no entry.
    pub(super) original: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) struct DesignTable {
    /// Identity in the `before` snapshot; `None` for a table added here.
    pub(super) origin: Option<TableRef>,
    /// Carries name, schema and every field the designer does not edit.
    pub(super) template: TableInfo,
    pub(super) columns: Vec<DesignColumn>,
    pub(super) primary_key: Vec<String>,
    pub(super) foreign_keys: Vec<ForeignKeyInfo>,
    pub(super) constraints: Vec<ConstraintInfo>,
    pub(super) indexes: Option<IndexData>,
    pub(super) identity: Option<IdentitySpec>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct DesignState {
    pub(super) tables: Vec<DesignTable>,
}

pub(super) fn names_match(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

impl DesignTable {
    pub(super) fn from_snapshot(info: &TableInfo) -> Result<Self, DesignError> {
        let table_ref = TableRef {
            schema: info.schema.clone(),
            name: info.name.clone(),
        };
        let (Some(columns), Some(foreign_keys), Some(constraints)) =
            (&info.columns, &info.foreign_keys, &info.constraints)
        else {
            return Err(DesignError::DetailsNotLoaded { table: table_ref });
        };

        Ok(Self {
            origin: Some(table_ref),
            template: info.clone(),
            primary_key: columns
                .iter()
                .filter(|column| column.is_primary_key)
                .map(|column| column.name.clone())
                .collect(),
            columns: columns
                .iter()
                .map(|column| DesignColumn {
                    original: Some(column.name.clone()),
                    info: column.clone(),
                })
                .collect(),
            foreign_keys: foreign_keys.clone(),
            constraints: constraints.clone(),
            indexes: info.indexes.clone(),
            identity: None,
        })
    }

    pub(super) fn new_table(schema: Option<String>, name: String) -> Self {
        Self {
            origin: None,
            template: TableInfo {
                name,
                schema,
                columns: Some(Vec::new()),
                pseudo_columns: Box::default(),
                indexes: None,
                foreign_keys: Some(Vec::new()),
                constraints: Some(Vec::new()),
                sample_fields: None,
                presentation: Default::default(),
                child_items: None,
                storage_hints: None,
            },
            columns: Vec::new(),
            primary_key: Vec::new(),
            foreign_keys: Vec::new(),
            constraints: Vec::new(),
            indexes: Some(IndexData::Relational(Vec::new())),
            identity: None,
        }
    }

    pub(super) fn table_ref(&self) -> TableRef {
        TableRef {
            schema: self.template.schema.clone(),
            name: self.template.name.clone(),
        }
    }

    pub(super) fn column(&self, name: &str) -> Option<&DesignColumn> {
        self.columns.iter().find(|column| column.info.name == name)
    }

    pub(super) fn column_index(&self, table: &TableRef, name: &str) -> Result<usize, DesignError> {
        self.columns
            .iter()
            .position(|column| column.info.name == name)
            .ok_or_else(|| DesignError::ColumnNotFound {
                table: table.clone(),
                column: name.to_string(),
            })
    }

    pub(super) fn has_column_named(&self, name: &str) -> bool {
        self.columns
            .iter()
            .any(|column| names_match(&column.info.name, name))
    }

    /// Constraint names share one namespace per table, as in every supported
    /// engine.
    pub(super) fn constraint_name_taken(&self, name: &str, ignoring: Option<&str>) -> bool {
        let skipped = |candidate: &str| ignoring == Some(candidate);
        self.foreign_keys
            .iter()
            .map(|foreign_key| foreign_key.name.as_str())
            .chain(self.constraints.iter().map(|c| c.name.as_str()))
            .any(|existing| !skipped(existing) && names_match(existing, name))
    }

    pub(super) fn constraint_position(&self, kind: ConstraintKind, name: &str) -> Option<usize> {
        self.constraints
            .iter()
            .position(|constraint| constraint.kind == kind && constraint.name == name)
    }

    /// Column sets that identify a row: the primary key, unique constraints
    /// and unique indexes.
    pub(super) fn unique_column_sets(&self) -> Vec<Vec<String>> {
        let mut sets = Vec::new();
        if !self.primary_key.is_empty() {
            sets.push(self.primary_key.clone());
        }
        sets.extend(
            self.constraints
                .iter()
                .filter(|constraint| constraint.kind == ConstraintKind::Unique)
                .map(|constraint| constraint.columns.clone()),
        );
        if let Some(IndexData::Relational(indexes)) = &self.indexes {
            sets.extend(
                indexes
                    .iter()
                    .filter(|index| index.is_unique && !index.is_primary)
                    .map(|index| index.columns.clone()),
            );
        }
        sets
    }
}

impl DesignState {
    pub(super) fn from_snapshot(before: &[TableInfo]) -> Result<Self, DesignError> {
        Ok(Self {
            tables: before
                .iter()
                .map(DesignTable::from_snapshot)
                .collect::<Result<_, _>>()?,
        })
    }

    pub(super) fn table_index(&self, table: &TableRef) -> Result<usize, DesignError> {
        self.tables
            .iter()
            .position(|candidate| {
                candidate.template.schema == table.schema && candidate.template.name == table.name
            })
            .ok_or_else(|| DesignError::TableNotFound {
                table: table.clone(),
            })
    }

    pub(super) fn table_mut(&mut self, table: &TableRef) -> Result<&mut DesignTable, DesignError> {
        let index = self.table_index(table)?;
        self.tables
            .get_mut(index)
            .ok_or_else(|| DesignError::TableNotFound {
                table: table.clone(),
            })
    }

    /// Resolves a foreign key target; a missing schema means the schema of
    /// the table that owns the key.
    pub(super) fn referenced_table(
        &self,
        owner_schema: Option<&str>,
        foreign_key: &ForeignKeyInfo,
    ) -> Option<&DesignTable> {
        let schema = foreign_key.referenced_schema.as_deref().or(owner_schema);
        self.tables.iter().find(|candidate| {
            names_match(&candidate.template.name, &foreign_key.referenced_table)
                && match (candidate.template.schema.as_deref(), schema) {
                    (Some(left), Some(right)) => names_match(left, right),
                    (None, None) => true,
                    _ => false,
                }
        })
    }
}
