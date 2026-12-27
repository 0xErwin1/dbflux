//! Two queries with one name in a first sync. It is decided once, by the
//! preview, which has read the whole feed: a round has no rule for equal names.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{SavedQueryContent, change_tracking::QueryRename};

/// The renames to a copy of this device: each query of `here`, whose record
/// the account does not have, with the exact name of a query of `account` and
/// another text than all those of that name.
pub(crate) fn equal_names<'a>(
    here: impl Iterator<Item = (&'a str, &'a SavedQueryContent)>,
    account: &[SavedQueryContent],
    device_name: &str,
) -> Vec<QueryRename> {
    let mut texts: HashMap<&str, HashSet<&str>> = HashMap::new();
    for query in account {
        texts.entry(&query.name).or_default().insert(&query.sql);
    }

    here.filter(|(_, query)| {
        texts
            .get(query.name.as_str())
            .is_some_and(|texts| !texts.contains(query.sql.as_str()))
    })
    .map(|(id, query)| QueryRename {
        id: id.to_string(),
        from: query.name.clone(),
        to: format!("{} ({device_name})", query.name),
    })
    .collect()
}
