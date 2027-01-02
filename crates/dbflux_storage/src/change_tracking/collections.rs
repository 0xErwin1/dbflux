//! The tracked collections and the triggers generated from their definitions.

/// A collection of synced items.
///
/// A new one raises the `FORMAT` of the tracking tables and names it in its
/// definition: an older build fails on a collection it does not know, and
/// leaves a newer format alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SyncCollection {
    SavedSqlQuery,
    Snippet,
    SshTunnel,
}

impl SyncCollection {
    pub const ALL: [Self; 3] = [Self::SavedSqlQuery, Self::Snippet, Self::SshTunnel];

    /// The kinds of the first format, which share the choice record
    /// `preferences/sync`. Every later kind has a record of its own.
    pub const FIRST: [Self; 2] = [Self::SavedSqlQuery, Self::Snippet];

    /// The collection's name in the protocol and in the state table.
    pub fn name(self) -> &'static str {
        self.definition().name
    }

    pub(super) fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.name() == name)
    }

    pub(super) fn definition(self) -> &'static Collection {
        let [snippet, saved_query, ssh_tunnel] = &COLLECTIONS;
        match self {
            Self::Snippet => snippet,
            Self::SavedSqlQuery => saved_query,
            Self::SshTunnel => ssh_tunnel,
        }
    }
}

/// One table whose local changes are tracked.
pub(super) struct Collection {
    pub(super) name: &'static str,
    pub(super) table: &'static str,
    pub(super) id_column: &'static str,
    /// A change to any other column is not a change to the record.
    tracked: &'static [&'static str],
    /// Only rows where this column is NULL belong to the collection.
    only_where_null: Option<&'static str>,
    /// The first tracking format whose builds know the collection.
    pub(super) format: i64,
}

pub(super) const COLLECTIONS: [Collection; 3] = [
    Collection {
        name: "snippet",
        table: "snp_snippets",
        id_column: "id",
        tracked: &["name", "prefix", "language", "body"],
        only_where_null: Some("builtin_key"),
        format: 2,
    },
    Collection {
        name: "saved_sql_query",
        table: "st_saved_queries",
        id_column: "id",
        tracked: &["name", "sql", "is_favorite"],
        only_where_null: None,
        format: 2,
    },
    // The path of the key, the alias of the SSH configuration and the secret
    // references belong to this desktop, so a change of them is not one.
    Collection {
        name: "ssh_tunnel_profile",
        table: "cfg_ssh_tunnel_profiles",
        id_column: "id",
        tracked: &["name", "host", "port", "user", "auth_method", "save_secret"],
        only_where_null: None,
        format: 4,
    },
];

pub(super) struct Trigger {
    pub(super) name: String,
    /// The statement exactly as SQLite stores it in `sqlite_master`.
    pub(super) sql: String,
}

impl Collection {
    /// Every column the triggers read.
    pub(super) fn columns(&self) -> impl Iterator<Item = &'static str> {
        std::iter::once(self.id_column)
            .chain(self.tracked.iter().copied())
            .chain(self.only_where_null)
    }

    /// The condition selecting the rows that belong to the collection, read
    /// from `row` (`NEW`, `OLD` or the table name).
    pub(super) fn filter(&self, row: &str) -> String {
        match self.only_where_null {
            Some(column) => format!("{row}.{column} IS NULL"),
            None => "TRUE".to_string(),
        }
    }

    pub(super) fn trigger_names(&self) -> impl Iterator<Item = String> {
        ["insert", "update", "delete", "leave"]
            .into_iter()
            .map(|event| format!("syn_{}_{event}", self.name))
    }

    pub(super) fn triggers(&self) -> Vec<Trigger> {
        let changed = self
            .tracked
            .iter()
            .map(|column| format!("NEW.{column} IS NOT OLD.{column}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let (was, is) = (self.filter("OLD"), self.filter("NEW"));

        let mut triggers = vec![
            self.trigger("insert", "INSERT", &is, &self.record("NEW", false)),
            self.trigger(
                "update",
                "UPDATE",
                &format!("({changed} OR NOT ({was})) AND {is}"),
                &self.record("NEW", false),
            ),
            self.trigger("delete", "DELETE", &was, &self.record("OLD", true)),
        ];

        // A row that stops belonging is forgotten, not deleted: a delete mark
        // would remove the item from the other devices. It can come back and
        // count from the start again, so the kind starts a new life.
        if self.only_where_null.is_some() {
            triggers.push(self.trigger(
                "leave",
                "UPDATE",
                &format!("{was} AND NOT ({is})"),
                &self.drop_state("OLD"),
            ));
        }

        triggers
    }

    fn record(&self, row: &str, deleted: bool) -> String {
        let Self {
            name, id_column, ..
        } = self;
        let deleted = i32::from(deleted);

        format!(
            "INSERT INTO syn_records (space_id, collection, record_id, dirty, deleted, change_counter)
    SELECT space_id, '{name}', {row}.{id_column}, 1, {deleted}, 1
    FROM syn_meta WHERE applying_remote = 0
    ON CONFLICT (space_id, collection, record_id) DO UPDATE
    SET dirty = 1, deleted = excluded.deleted, change_counter = change_counter + 1;"
        )
    }

    fn drop_state(&self, row: &str) -> String {
        let Self {
            name, id_column, ..
        } = self;

        format!(
            "DELETE FROM syn_records
    WHERE collection = '{name}' AND record_id = {row}.{id_column}
        AND EXISTS (SELECT 1 FROM syn_meta WHERE applying_remote = 0);
    UPDATE syn_kinds SET life = random()
    WHERE collection = '{name}'
        AND EXISTS (SELECT 1 FROM syn_meta WHERE applying_remote = 0);"
        )
    }

    fn trigger(&self, event: &str, operation: &str, condition: &str, body: &str) -> Trigger {
        let name = format!("syn_{}_{event}", self.name);
        let sql = format!(
            "CREATE TRIGGER {name} AFTER {operation} ON {table}
WHEN {condition}
BEGIN
    {body}
END",
            table = self.table,
        );

        Trigger { name, sql }
    }
}
