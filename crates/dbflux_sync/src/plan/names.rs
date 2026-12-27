//! Two queries with one name in a first sync. It is decided on what the items
//! are once the whole feed is applied, never on one piece of it: by a round
//! before anything of the kind goes up, and by a preview on what it plans.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{RecordContent, SavedQueryContent, TrackedItem};

/// A query of this device that is to go up under the name of a copy.
pub(crate) struct EqualName {
    pub(crate) id: String,
    /// The query of the account that has the name, the first by id.
    pub(crate) account_id: String,
    pub(crate) content: RecordContent,
    pub(crate) name: String,
}

/// The queries the account has no record of that have the exact name of one
/// that came from it, with another text. The caller leaves out those that
/// cannot go up.
///
/// One that already has the name of a copy of such a name was renamed before a
/// cut, or repeats a copy name of the account: it is left as it is.
pub(crate) fn equal_names(items: &[TrackedItem], device_name: &str) -> Vec<EqualName> {
    let queries = items.iter().filter_map(|item| match &item.record.content {
        RecordContent::SavedSqlQuery(query) => Some((item, query)),
        RecordContent::Snippet(_) => None,
    });
    let from_account = |item: &TrackedItem| item.version > 0 && item.digest.is_some();

    let mut names: HashMap<&str, &str> = HashMap::new();
    let mut texts: HashSet<(&str, &str)> = HashSet::new();
    for (item, query) in queries.clone().filter(|(item, _)| from_account(item)) {
        let id = item.record.id.as_str();
        let first = names.entry(query.name.as_str()).or_insert(id);
        *first = (*first).min(id);
        texts.insert((query.name.as_str(), query.sql.as_str()));
    }
    let suffix = format!(" ({device_name})");

    queries
        .filter(|(item, query)| {
            item.version == 0
                && !texts.contains(&(query.name.as_str(), query.sql.as_str()))
                && !query
                    .name
                    .strip_suffix(&suffix)
                    .is_some_and(|base| names.contains_key(base))
        })
        .filter_map(|(item, query)| {
            let account_id = names.get(query.name.as_str())?;
            let name = format!("{}{suffix}", query.name);

            Some(EqualName {
                id: item.record.id.clone(),
                account_id: (*account_id).to_string(),
                content: RecordContent::SavedSqlQuery(SavedQueryContent {
                    name: name.clone(),
                    ..query.clone()
                }),
                name,
            })
        })
        .collect()
}
