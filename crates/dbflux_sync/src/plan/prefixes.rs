//! A prefix is unique in its language. It is judged on what the items are once
//! the whole batch is applied.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{RecordContent, RemoteOp, SnippetDraft, SyncCollection};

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
            RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => None,
        })
        .collect();
    let built_ins: HashSet<Slot> = snapshot
        .built_ins
        .iter()
        .map(|built_in| (built_in.language.clone(), built_in.prefix.clone()))
        .collect();
    let mut slots = Slots {
        taken: untouched(planner, &here),
        wanted: built_ins,
        next: HashMap::new(),
    };
    slots.wanted.extend(
        planner
            .puts
            .iter()
            .map(|put| &put.content)
            .chain(planner.adds.iter().map(|add| &add.content))
            .filter_map(|content| match content {
                RecordContent::Snippet(snippet) => Some(slot(snippet)),
                RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => None,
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
            && let Some(notice) = slots.claim(&put.id, snippet)
        {
            put.upload = true;
            planner.notices.push(notice);
        }
    }
    for add in &mut planner.adds {
        if let RecordContent::Snippet(snippet) = &mut add.content
            && let Some(notice) = slots.claim(&add.id, snippet)
        {
            planner.notices.push(notice);
        }
    }

    // Storage checks a built-in's new prefix against what is stored before the
    // batch, so it cannot be one that the batch frees.
    slots
        .wanted
        .extend(here.iter().map(|(_, snippet)| slot(snippet)));
    for built_in in &snapshot.built_ins {
        let held = (built_in.language.clone(), built_in.prefix.clone());
        if !slots.taken.contains(&held) {
            continue;
        }
        let to = slots.free(&held);
        slots.taken.insert((held.0.clone(), to.clone()));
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
        .filter(|put| matches!(put.content, RecordContent::Snippet(_)))
        .flat_map(|put| [Some(put.id.as_str()), put.held_by.as_deref()])
        .flatten()
        .chain(
            planner
                .operations
                .iter()
                .filter_map(|operation| match operation {
                    RemoteOp::Delete {
                        collection: SyncCollection::Snippet,
                        id,
                        ..
                    } => Some(id.as_str()),
                    _ => None,
                }),
        )
        .collect();

    here.iter()
        .filter(|(id, _)| !written.contains(id))
        .map(|(_, snippet)| slot(snippet))
        .collect()
}

/// The prefixes in use once the batch is applied, as far as it is known.
struct Slots {
    taken: HashSet<Slot>,
    /// What a new suffix has to avoid too.
    wanted: HashSet<Slot>,
    /// The first suffix not yet tried of each prefix: the sets only grow.
    next: HashMap<Slot, u64>,
}

impl Slots {
    /// Takes the prefix of `snippet`, or the first free one after it.
    fn claim(&mut self, id: &str, snippet: &mut SnippetDraft) -> Option<Notice> {
        let held = slot(snippet);
        if self.taken.insert(held.clone()) {
            return None;
        }

        let to = self.free(&held);
        let from = std::mem::replace(&mut snippet.prefix, to.clone());
        self.taken.insert(slot(snippet));

        Some(Notice::PrefixRenamed {
            id: id.to_string(),
            from,
            to,
        })
    }

    /// The first of `p-2`, `p-3`... that is in neither set.
    fn free(&mut self, held: &Slot) -> String {
        let number = self.next.entry(held.clone()).or_insert(2);
        loop {
            let candidate = (held.0.clone(), format!("{}-{number}", held.1));
            *number += 1;
            if !self.taken.contains(&candidate) && !self.wanted.contains(&candidate) {
                return candidate.1;
            }
        }
    }
}
