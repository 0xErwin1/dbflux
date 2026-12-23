//! The tracked collections and the triggers generated from their definitions.

/// One table whose local changes are tracked.
pub(super) struct Collection {
    pub(super) name: &'static str,
    pub(super) table: &'static str,
    pub(super) id_column: &'static str,
    /// A change to any other column is not a change to the record.
    tracked: &'static [&'static str],
    /// Only rows where this column is NULL belong to the collection.
    only_where_null: Option<&'static str>,
}

pub(super) const COLLECTIONS: [Collection; 2] = [
    Collection {
        name: "snippet",
        table: "snp_snippets",
        id_column: "id",
        tracked: &["name", "prefix", "language", "body"],
        only_where_null: Some("builtin_key"),
    },
    Collection {
        name: "saved_sql_query",
        table: "st_saved_queries",
        id_column: "id",
        tracked: &["name", "sql", "is_favorite", "connection_id"],
        only_where_null: None,
    },
];

pub(super) struct Trigger {
    pub(super) name: String,
    /// The statement exactly as SQLite stores it in `sqlite_master`.
    pub(super) sql: String,
}

impl Collection {
    /// The condition selecting the rows that belong to the collection, read
    /// from `row` (`NEW`, `OLD` or the table name).
    pub(super) fn filter(&self, row: &str) -> String {
        match self.only_where_null {
            Some(column) => format!("{row}.{column} IS NULL"),
            None => "TRUE".to_string(),
        }
    }

    pub(super) fn triggers(&self) -> [Trigger; 3] {
        let changed = self
            .tracked
            .iter()
            .map(|column| format!("NEW.{column} IS NOT OLD.{column}"))
            .collect::<Vec<_>>()
            .join(" OR ");

        [
            self.trigger("insert", "NEW", false, &self.filter("NEW")),
            self.trigger(
                "update",
                "NEW",
                false,
                &format!("({changed}) AND {}", self.filter("NEW")),
            ),
            self.trigger("delete", "OLD", true, &self.filter("OLD")),
        ]
    }

    fn trigger(&self, event: &str, row: &str, deleted: bool, condition: &str) -> Trigger {
        let Self {
            name: collection,
            table,
            id_column,
            ..
        } = self;
        let name = format!("syn_{collection}_{event}");
        let operation = event.to_uppercase();
        let deleted = i32::from(deleted);

        let sql = format!(
            "CREATE TRIGGER {name} AFTER {operation} ON {table}
WHEN {condition}
BEGIN
    INSERT INTO syn_records (space_id, collection, record_id, dirty, deleted, change_counter)
    SELECT space_id, '{collection}', {row}.{id_column}, 1, {deleted}, 1
    FROM syn_meta WHERE applying_remote = 0
    ON CONFLICT (space_id, collection, record_id) DO UPDATE
    SET dirty = 1, deleted = excluded.deleted, change_counter = change_counter + 1;
END"
        );

        Trigger { name, sql }
    }
}
