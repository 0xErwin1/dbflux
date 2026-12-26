//! A prefix is unique in its language. It is judged on what the items are once
//! the whole batch is applied.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{RecordContent, RemoteOp, SnippetDraft};

use super::{Notice, items::Planner};

/// A language and a prefix in it.
type Slot = (String, String);

fn slot(snippet: &SnippetDraft) -> Slot {
    (snippet.language.clone(), snippet.prefix.clone())
}

/// Gives every incoming snippet and copy a prefix that no other snippet has,
/// and moves the built-in ones out of the way of the incoming ones.
pub(super) fn resolve<F: FnMut() -> String>(planner: &mut Planner<'_, F>) {
    let snapshot = planner.local.snapshot;
    let here: Vec<(&str, &SnippetDraft)> = snapshot
        .items
        .iter()
        .filter_map(|item| match &item.record.content {
            RecordContent::Snippet(snippet) => Some((item.record.id.as_str(), snippet)),
            RecordContent::SavedSqlQuery(_) => None,
        })
        .collect();
    let built_ins: HashSet<Slot> = snapshot
        .built_ins
        .iter()
        .map(|built_in| (built_in.language.clone(), built_in.prefix.clone()))
        .collect();
    let mut taken = untouched(planner, &here);
    let mut wanted = built_ins.clone();
    wanted.extend(
        planner
            .puts
            .iter()
            .map(|put| &put.content)
            .chain(planner.adds.iter().map(|add| &add.content))
            .filter_map(|content| match content {
                RecordContent::Snippet(snippet) => Some(slot(snippet)),
                RecordContent::SavedSqlQuery(_) => None,
            }),
    );

    // The snippet that holds a prefix here keeps it over the other incoming ones.
    let held: HashMap<&str, Slot> = here
        .iter()
        .map(|(id, snippet)| (*id, slot(snippet)))
        .collect();
    planner.puts.sort_by_cached_key(|put| {
        let holds = match (&put.content, &put.held_by) {
            (RecordContent::Snippet(new), Some(id)) => held.get(id.as_str()) == Some(&slot(new)),
            _ => false,
        };
        (!holds, put.id.clone())
    });

    for put in &mut planner.puts {
        if let RecordContent::Snippet(snippet) = &mut put.content
            && let Some(notice) = claim(&put.id, snippet, &mut taken, &wanted)
        {
            put.upload = true;
            planner.notices.push(notice);
        }
    }
    for add in &mut planner.adds {
        if let RecordContent::Snippet(snippet) = &mut add.content
            && let Some(notice) = claim(&add.id, snippet, &mut taken, &wanted)
        {
            planner.notices.push(notice);
        }
    }

    // Storage checks a built-in's new prefix against what is stored before the
    // batch, so it cannot be one that the batch frees.
    wanted.extend(here.iter().map(|(_, snippet)| slot(snippet)));
    for built_in in &snapshot.built_ins {
        let held = (built_in.language.clone(), built_in.prefix.clone());
        if !taken.contains(&held) {
            continue;
        }
        let to = free(&held, &taken, &wanted);
        taken.insert((held.0, to.clone()));
        planner.operations.push(RemoteOp::RenameBuiltIn {
            id: built_in.id.clone(),
            prefix: to.clone(),
        });
        planner.notices.push(Notice::BuiltInRenamed {
            id: built_in.id.clone(),
            from: held.1,
            to,
        });
    }
}

/// The prefixes of the snippets the batch does not write.
fn untouched<F>(planner: &Planner<'_, F>, here: &[(&str, &SnippetDraft)]) -> HashSet<Slot> {
    let written: HashSet<&str> = planner
        .puts
        .iter()
        .flat_map(|put| [Some(put.id.as_str()), put.held_by.as_deref()])
        .flatten()
        .chain(
            planner
                .operations
                .iter()
                .filter_map(|operation| match operation {
                    RemoteOp::Delete { id, .. } => Some(id.as_str()),
                    _ => None,
                }),
        )
        .collect();

    here.iter()
        .filter(|(id, _)| !written.contains(id))
        .map(|(_, snippet)| slot(snippet))
        .collect()
}

/// Takes the prefix of `snippet`, or the first free one after it.
fn claim(
    id: &str,
    snippet: &mut SnippetDraft,
    taken: &mut HashSet<Slot>,
    wanted: &HashSet<Slot>,
) -> Option<Notice> {
    if taken.insert(slot(snippet)) {
        return None;
    }

    let to = free(&slot(snippet), taken, wanted);
    let from = std::mem::replace(&mut snippet.prefix, to.clone());
    taken.insert(slot(snippet));

    Some(Notice::PrefixRenamed {
        id: id.to_string(),
        from,
        to,
    })
}

/// The first of `p-2`, `p-3`... that is in neither set.
fn free((language, prefix): &Slot, taken: &HashSet<Slot>, wanted: &HashSet<Slot>) -> String {
    let mut number: u64 = 2;
    loop {
        let candidate = (language.clone(), format!("{prefix}-{number}"));
        if !taken.contains(&candidate) && !wanted.contains(&candidate) {
            return candidate.1;
        }
        number += 1;
    }
}
