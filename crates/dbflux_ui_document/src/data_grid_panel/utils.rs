use super::DataGridPanel;
use dbflux_core::{ColumnMeta, DocumentFilter, QueryResult, Value};
use gpui::{App, Context};

/// Returns `(column_index, column_name)` for every column marked as a primary key.
/// Used by mutations and context-menu handlers to build document filters generically.
pub(super) fn extract_pk_columns(result: &QueryResult) -> Vec<(usize, String)> {
    result
        .columns
        .iter()
        .enumerate()
        .filter(|(_, col)| col.is_primary_key)
        .map(|(idx, col)| (idx, col.name.clone()))
        .collect()
}

/// JSON for a value that can key a document. `None` for null, nested, binary,
/// or a non-finite float, which JSON would turn into `null` and so match the
/// wrong document. Every document key filter goes through this.
pub(super) fn document_key_json(value: &Value) -> Option<serde_json::Value> {
    match value {
        Value::ObjectId(oid) => Some(serde_json::json!({ "$oid": oid })),
        Value::Text(text) => Some(serde_json::json!(text)),
        Value::Int(number) => Some(serde_json::json!(number)),
        Value::Float(number) if number.is_finite() => Some(serde_json::json!(number)),
        Value::Bool(flag) => Some(serde_json::json!(flag)),
        _ => None,
    }
}

/// Filter that keys a document by its `_id` column, read through `value_at`.
/// `None` when the result has no `_id` column or the value cannot key a
/// document.
pub(super) fn document_id_filter(
    columns: &[ColumnMeta],
    value_at: impl FnOnce(usize) -> Option<Value>,
) -> Option<DocumentFilter> {
    let index = columns.iter().position(|column| column.name == "_id")?;
    let id = document_key_json(&value_at(index)?)?;

    Some(DocumentFilter::new(serde_json::json!({ "_id": id })))
}

/// Filter that keys a document row: by every primary-key column when the
/// result marks any, otherwise by `_id`. `None` when any key value is missing
/// or cannot key a document, so no path writes a `null` key.
pub(super) fn document_row_filter(
    columns: &[ColumnMeta],
    value_at: impl Fn(usize) -> Option<Value>,
) -> Option<DocumentFilter> {
    let mut key_columns = columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.is_primary_key)
        .peekable();

    if key_columns.peek().is_none() {
        return document_id_filter(columns, value_at);
    }

    let mut filter = serde_json::Map::new();
    for (index, column) in key_columns {
        let key = document_key_json(&value_at(index)?)?;
        filter.insert(column.name.clone(), key);
    }

    Some(DocumentFilter::new(serde_json::Value::Object(filter)))
}

/// Joins a multi-line query onto one line, collapsing every whitespace run to
/// a single space, so it fits a one-row toolbar label.
pub(super) fn single_line(query: &str) -> String {
    query.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// JSON for a cell of a new or duplicated document. The grid shows an
/// ObjectId as text, and the driver no longer guesses ObjectIds from bare
/// strings outside `_id`, so hex text is sent back as `{"$oid": ...}` when
/// `anchor`, the value of the row the insert was placed after, is that same
/// ObjectId, or, failing an exact match there, when the column holds ObjectIds
/// (the collection Table view's own type label). A duplicate keeps its source
/// type even in a column of mixed types: an anchor holding the same text as a
/// string keeps it a string.
pub(super) fn inserted_value_json(
    value: &Value,
    column: &ColumnMeta,
    anchor: Option<&Value>,
) -> serde_json::Value {
    let object_id_label = super::documents::columns::type_label(&Value::ObjectId(String::new()));
    if let Value::Text(text) = value
        && text.len() == 24
        && text.chars().all(|character| character.is_ascii_hexdigit())
    {
        let is_object_id = match anchor {
            Some(Value::ObjectId(id)) if id == text => true,
            Some(Value::Text(source)) if source == text => false,
            _ => column.type_name == object_id_label,
        };
        if is_object_id {
            return serde_json::json!({ "$oid": text });
        }
    }
    value_to_json(value)
}

pub(super) fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::json!(*i),
        Value::Float(f) => serde_json::json!(*f),
        Value::Text(s) => serde_json::Value::String(s.clone()),
        Value::Bytes(b) => {
            let hex: String = b.iter().map(|byte| format!("{:02x}", byte)).collect();
            serde_json::json!({"$binary": {"hex": hex}})
        }
        Value::Json(j) => serde_json::from_str(j).unwrap_or(serde_json::Value::String(j.clone())),
        Value::Decimal(d) => serde_json::Value::String(d.clone()),
        Value::DateTime(dt) => serde_json::json!({"$date": dt.to_rfc3339()}),
        Value::Date(d) => serde_json::Value::String(d.to_string()),
        Value::Time(t) => serde_json::Value::String(t.to_string()),
        Value::Array(arr) => serde_json::Value::Array(arr.iter().map(value_to_json).collect()),
        Value::Document(doc) => {
            let map: serde_json::Map<String, serde_json::Value> = doc
                .iter()
                .map(|(k, v)| (k.clone(), value_to_json(v)))
                .collect();
            serde_json::Value::Object(map)
        }
        Value::ObjectId(oid) => serde_json::json!({"$oid": oid}),
        Value::Unsupported(type_name) => serde_json::json!({"$unsupported": type_name}),
    }
}

impl DataGridPanel {
    /// Database the connection's `table_details` cache is keyed by for the table
    /// this panel shows.
    ///
    /// The table's own database leads — a table opened from the sidebar carries
    /// it even when the connection recorded no active database, because
    /// connecting leaves `active_database` unset and only clicking the database
    /// node sets it. This is the key the fetch that fills the cache writes with,
    /// so every reader must build it the same way.
    pub(super) fn table_details_database(
        connected: &dbflux_core::ConnectedProfile,
        database: Option<&str>,
    ) -> String {
        database
            .or(connected.active_database.as_deref())
            .unwrap_or("default")
            .to_string()
    }

    /// Cached details of the table this panel shows, keyed exactly as
    /// [`DataGridPanel::table_details_database`] documents.
    ///
    /// Readers that build the key tuple themselves can drift from the writer —
    /// that drift is what left a reopened table read-only — so they read the
    /// entry through here instead.
    pub(super) fn table_details_for<'a>(
        &'a self,
        cx: &'a App,
    ) -> Option<&'a dbflux_core::TableInfo> {
        let (profile_id, table_ref, database) = match &self.source {
            super::DataSource::Table {
                profile_id,
                database,
                table,
                ..
            } => (*profile_id, table, database.as_deref()),
            super::DataSource::Collection { .. } | super::DataSource::QueryResult { .. } => {
                return None;
            }
        };

        let state = self.app_state.read(cx);
        let connected = state.connections().get(&profile_id)?;
        let cache_key = (
            Self::table_details_database(connected, database),
            table_ref.schema.clone(),
            table_ref.name.clone(),
        );
        connected.table_details.get(&cache_key)
    }

    pub(super) fn get_column_default(&self, col: usize, cx: &App) -> Option<String> {
        let col_name = self.result.columns.get(col)?.name.clone();
        let columns = self.table_details_for(cx)?.columns.as_deref()?;

        columns
            .iter()
            .find(|c| c.name == col_name)
            .and_then(|c| c.default_value.clone())
    }

    /// Returns the cached `ColumnInfo` list for the current table, if available.
    pub(super) fn get_column_details(
        &self,
        cx: &Context<Self>,
    ) -> Option<Vec<dbflux_core::ColumnInfo>> {
        self.table_details_for(cx)?.columns.clone()
    }

    /// Returns the set of local column names that are FK source columns for the
    /// current table, using the cached `TableInfo.foreign_keys`.
    pub(super) fn get_fk_column_names(
        &self,
        cx: &Context<Self>,
    ) -> std::collections::HashSet<String> {
        let Some(details) = self.table_details_for(cx) else {
            return std::collections::HashSet::new();
        };

        details
            .foreign_keys
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .flat_map(|fk| fk.columns.iter().cloned())
            .collect()
    }

    pub(super) fn get_all_column_defaults(&self, cx: &Context<Self>) -> Vec<Option<String>> {
        let Some(columns) = self
            .table_details_for(cx)
            .and_then(|d| d.columns.as_deref())
        else {
            return vec![None; self.result.columns.len()];
        };

        // Map result columns to their defaults
        self.result
            .columns
            .iter()
            .map(|col| {
                columns
                    .iter()
                    .find(|c| c.name == col.name)
                    .and_then(|c| c.default_value.clone())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{document_id_filter, document_row_filter, inserted_value_json, single_line};
    use dbflux_core::{ColumnKind, ColumnMeta, Value};

    fn column(name: &str) -> ColumnMeta {
        ColumnMeta {
            name: name.to_string(),
            type_name: String::new(),
            kind: ColumnKind::Unknown,
            nullable: true,
            is_primary_key: false,
        }
    }

    const HEX_ID: &str = "0123456789abcdef01234567";

    /// The column a collection's Table view gives the grid for `name`, built
    /// the way the view builds it.
    fn table_view_column(fields: &[(&str, Value)], name: &str) -> ColumnMeta {
        use crate::data_grid_panel::documents::columns::flatten;
        use std::collections::{BTreeMap, BTreeSet};

        let document: BTreeMap<String, Value> = fields
            .iter()
            .map(|(field, value)| (field.to_string(), value.clone()))
            .collect();
        let order: Vec<String> = fields.iter().map(|(field, _)| field.to_string()).collect();
        let view = flatten(&[Value::Document(document)], &order, &BTreeSet::new(), None);
        let source =
            dbflux_core::QueryResult::json(Vec::new(), Vec::new(), std::time::Duration::ZERO);
        view.to_query_result(&source, &["_id".to_string()])
            .columns
            .into_iter()
            .find(|column| column.name == name)
            .expect("the view has the column")
    }

    fn owner_object_id_column() -> ColumnMeta {
        table_view_column(
            &[
                ("_id", Value::ObjectId("a".repeat(24))),
                ("owner", Value::ObjectId(HEX_ID.to_string())),
            ],
            "owner",
        )
    }

    /// A duplicated row shows an ObjectId as text; inserting it must send an
    /// ObjectId again, not a string.
    /// A column where strings dominate is labelled `str`; a duplicated row
    /// whose own value was an ObjectId keeps it, read from the row it copies.
    #[test]
    fn duplicated_object_id_in_a_mostly_string_column_is_inserted_as_an_object_id() {
        use crate::data_grid_panel::documents::columns::flatten;
        use std::collections::{BTreeMap, BTreeSet};

        let document = |owner: Value| {
            Value::Document(BTreeMap::from([
                ("_id".to_string(), Value::ObjectId("a".repeat(24))),
                ("owner".to_string(), owner),
            ]))
        };
        let documents = [
            document(Value::ObjectId(HEX_ID.to_string())),
            document(Value::Text("alice".into())),
            document(Value::Text("bob".into())),
        ];
        let view = flatten(
            &documents,
            &["_id".to_string(), "owner".to_string()],
            &BTreeSet::new(),
            None,
        );
        let source =
            dbflux_core::QueryResult::json(Vec::new(), Vec::new(), std::time::Duration::ZERO);
        let result = view.to_query_result(&source, &["_id".to_string()]);
        let owner_index = result
            .columns
            .iter()
            .position(|column| column.name == "owner")
            .unwrap();
        assert_eq!(result.columns[owner_index].type_name, "str");

        let anchor = result.rows[0].get(owner_index);
        let json = inserted_value_json(
            &Value::Text(HEX_ID.into()),
            &result.columns[owner_index],
            anchor,
        );
        assert_eq!(json, serde_json::json!({ "$oid": HEX_ID }));

        let typed = inserted_value_json(
            &Value::Text("0123456789abcdef0123ffff".into()),
            &result.columns[owner_index],
            anchor,
        );
        assert_eq!(
            typed,
            serde_json::json!("0123456789abcdef0123ffff"),
            "only the copied ObjectId is restored, not any hex text"
        );
    }

    /// A column where ObjectIds dominate is labelled `oid`; a duplicated row
    /// whose own value was a hex string keeps it a string.
    #[test]
    fn duplicated_hex_string_in_a_mostly_object_id_column_stays_a_string() {
        use crate::data_grid_panel::documents::columns::flatten;
        use std::collections::{BTreeMap, BTreeSet};

        let document = |owner: Value| {
            Value::Document(BTreeMap::from([
                ("_id".to_string(), Value::ObjectId("a".repeat(24))),
                ("owner".to_string(), owner),
            ]))
        };
        let documents = [
            document(Value::Text(HEX_ID.to_string())),
            document(Value::ObjectId("b".repeat(24))),
            document(Value::ObjectId("c".repeat(24))),
        ];
        let view = flatten(
            &documents,
            &["_id".to_string(), "owner".to_string()],
            &BTreeSet::new(),
            None,
        );
        let source =
            dbflux_core::QueryResult::json(Vec::new(), Vec::new(), std::time::Duration::ZERO);
        let result = view.to_query_result(&source, &["_id".to_string()]);
        let owner_index = result
            .columns
            .iter()
            .position(|column| column.name == "owner")
            .unwrap();
        assert_eq!(result.columns[owner_index].type_name, "oid");

        let json = inserted_value_json(
            &Value::Text(HEX_ID.into()),
            &result.columns[owner_index],
            result.rows[0].get(owner_index),
        );

        assert_eq!(json, serde_json::json!(HEX_ID));
    }

    #[test]
    fn duplicated_object_id_field_in_a_collection_table_view_is_inserted_as_an_object_id() {
        let json =
            inserted_value_json(&Value::Text(HEX_ID.into()), &owner_object_id_column(), None);

        assert_eq!(json, serde_json::json!({ "$oid": HEX_ID }));
    }

    #[test]
    fn inserted_hex_text_in_a_text_column_stays_a_string() {
        let reference = table_view_column(
            &[
                ("_id", Value::ObjectId("a".repeat(24))),
                ("ref", Value::Text(HEX_ID.to_string())),
            ],
            "ref",
        );

        let json = inserted_value_json(&Value::Text(HEX_ID.into()), &reference, None);

        assert_eq!(json, serde_json::json!(HEX_ID));
    }

    #[test]
    fn inserted_non_hex_text_in_an_object_id_column_stays_a_string() {
        let json = inserted_value_json(
            &Value::Text("not an id".into()),
            &owner_object_id_column(),
            None,
        );

        assert_eq!(json, serde_json::json!("not an id"));
    }

    #[test]
    fn document_id_filter_keys_a_numeric_id() {
        let columns = [column("name"), column("_id")];
        let row = [Value::Text("first".into()), Value::Int(7)];

        let filter = document_id_filter(&columns, |index| row.get(index).cloned());

        assert_eq!(
            filter.map(|filter| filter.filter),
            Some(serde_json::json!({ "_id": 7 }))
        );
    }

    #[test]
    fn document_id_filter_rejects_a_non_finite_float_id() {
        let columns = [column("_id")];

        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let row = [Value::Float(number)];
            assert!(document_id_filter(&columns, |index| row.get(index).cloned()).is_none());
        }
    }

    #[test]
    fn document_id_filter_needs_an_id_column() {
        let columns = [column("name")];
        let row = [Value::Text("first".into())];

        assert!(document_id_filter(&columns, |index| row.get(index).cloned()).is_none());
    }

    fn key_column(name: &str) -> ColumnMeta {
        ColumnMeta {
            is_primary_key: true,
            ..column(name)
        }
    }

    #[test]
    fn document_row_filter_refuses_a_non_finite_float_primary_key() {
        let columns = [key_column("score"), column("name")];

        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let row = [Value::Float(number), Value::Text("Ada".into())];
            assert!(document_row_filter(&columns, |index| row.get(index).cloned()).is_none());
        }
    }

    #[test]
    fn document_row_filter_refuses_when_any_primary_key_part_cannot_key() {
        let columns = [key_column("tenant"), key_column("score")];
        let row = [Value::Text("acme".into()), Value::Float(f64::NAN)];

        assert!(document_row_filter(&columns, |index| row.get(index).cloned()).is_none());
        assert!(document_row_filter(&columns, |_| None).is_none());
    }

    #[test]
    fn document_row_filter_keys_finite_float_int_and_object_id() {
        let columns = [key_column("score")];

        for (value, expected) in [
            (Value::Float(1.5), serde_json::json!(1.5)),
            (Value::Int(7), serde_json::json!(7)),
            (
                Value::ObjectId("507f1f77bcf86cd799439011".into()),
                serde_json::json!({ "$oid": "507f1f77bcf86cd799439011" }),
            ),
        ] {
            let filter = document_row_filter(&columns, |_| Some(value.clone()));
            assert_eq!(
                filter.map(|filter| filter.filter),
                Some(serde_json::json!({ "score": expected }))
            );
        }
    }

    #[test]
    fn document_row_filter_falls_back_to_id_without_primary_key_metadata() {
        let columns = [column("_id")];
        let row = [Value::Int(3)];

        let filter = document_row_filter(&columns, |index| row.get(index).cloned());

        assert_eq!(
            filter.map(|filter| filter.filter),
            Some(serde_json::json!({ "_id": 3 }))
        );
    }

    #[test]
    fn single_line_collapses_a_multi_line_query() {
        let flux = "from(bucket: \"metrics\")\n  |> range(start: -24h)\n  |> limit(n: 100)";

        assert_eq!(
            single_line(flux),
            "from(bucket: \"metrics\") |> range(start: -24h) |> limit(n: 100)"
        );
    }
}
