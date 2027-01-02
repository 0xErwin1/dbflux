//! One descriptor for each kind of synced items.
//!
//! A kind is the [`Kind`] implementation of the content of its items: the
//! collection that names it, the body of its records, what this device keeps
//! out of it, how two of its items are equal, what one is called on screen,
//! what a conflict between two devices does, and the records of other kinds
//! its items name by id, which may be missing here. A kind that is added
//! writes one implementation here and nothing else: every path asks the kind
//! of an item by its collection or by its content, and no path reaches a kind
//! by an else, so a collection that no kind names is refused as unknown and
//! the body of one kind is never read as another's.

use std::borrow::Cow;

use dbflux_storage::{
    RecordContent, SavedQueryContent, Snapshot, SnippetDraft, SshTunnelAuth, SshTunnelContent,
    SyncCollection,
};
use serde::{Deserialize, Serialize};

use crate::body::strict;
use crate::refs::Ref;

/// Everything one kind of synced items says about itself, written by the
/// content of its items.
pub(crate) trait Kind {
    /// The collection that names this kind: its id. It is what the test of
    /// coverage reads, so a kind of storage without a descriptor is caught.
    #[cfg(test)]
    const COLLECTION: SyncCollection;

    /// The body of a record of this kind, read and checked: `None` for bytes
    /// that are not a body of this kind that storage keeps as it is.
    fn read(bytes: &[u8]) -> Option<RecordContent>;

    /// The body of an item of this kind, as a record holds it.
    fn encoded(&self) -> Result<Vec<u8>, serde_json::Error>;

    /// Whether this device keeps a record of this kind out of the sync: what
    /// is kept out is refused as not understood.
    fn kept_out(id: &str, snapshot: &Snapshot) -> bool;

    /// The fields two items of this kind with other ids are equal by.
    fn equal_by(&self) -> Vec<String>;

    /// What an item of this kind is called on screen.
    fn called(&self) -> &str;

    /// What a conflict between two devices does to the local copy: the name it
    /// carries from then on.
    fn conflicting_name(&mut self, device: &str) -> String;

    /// The records of other kinds this item names by id. They may be missing
    /// on this desktop — the record has not arrived — and the item is kept
    /// with them: an id that may not resolve is stored and read as it is,
    /// never a link that has to be there, so a body that names one is never
    /// refused for it and no write is aborted or cascaded by it. What an item
    /// names is asked here, like every rule of a kind; the kinds of today
    /// name none.
    fn names(&self) -> Vec<Ref>;
}

impl Kind for SavedQueryContent {
    #[cfg(test)]
    const COLLECTION: SyncCollection = SyncCollection::SavedSqlQuery;

    fn read(bytes: &[u8]) -> Option<RecordContent> {
        strict(bytes).map(|query: SavedQueryBody<'static>| {
            RecordContent::SavedSqlQuery(Self {
                name: query.name.into_owned(),
                sql: query.sql.into_owned(),
                is_favorite: query.is_favorite,
                created_at: query.created_at.into_owned(),
            })
        })
    }

    fn encoded(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&SavedQueryBody {
            name: Cow::Borrowed(&self.name),
            sql: Cow::Borrowed(&self.sql),
            is_favorite: self.is_favorite,
            created_at: Cow::Borrowed(&self.created_at),
        })
    }

    /// No record of a saved query is kept out of the sync.
    fn kept_out(_id: &str, _snapshot: &Snapshot) -> bool {
        false
    }

    /// Two saved queries with other ids are equal by their name and their
    /// text; their connection, folder, favorite mark and date are not them.
    fn equal_by(&self) -> Vec<String> {
        vec![self.name.clone(), self.sql.clone()]
    }

    fn called(&self) -> &str {
        &self.name
    }

    fn conflicting_name(&mut self, device: &str) -> String {
        self.name = format!("{} ({device})", self.name);
        self.name.clone()
    }

    /// A saved query names no record of another kind.
    fn names(&self) -> Vec<Ref> {
        Vec::new()
    }
}

impl Kind for SnippetDraft {
    #[cfg(test)]
    const COLLECTION: SyncCollection = SyncCollection::Snippet;

    /// Only what storage keeps unchanged is a body of this kind: a prefix
    /// that begins with a control character is refused too, because storage
    /// parks prefixes under one while it applies a batch.
    fn read(bytes: &[u8]) -> Option<RecordContent> {
        strict(bytes).and_then(|snippet: SnippetBody<'static>| {
            let draft = Self {
                name: snippet.name.into_owned(),
                prefix: snippet.prefix.into_owned(),
                language: snippet.language.into_owned(),
                body: snippet.body.into_owned(),
            };
            let storable = draft.validate().is_ok_and(|stored| stored == draft)
                && !draft.prefix.starts_with(char::is_control);

            storable.then_some(RecordContent::Snippet(draft))
        })
    }

    fn encoded(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&SnippetBody {
            name: Cow::Borrowed(&self.name),
            prefix: Cow::Borrowed(&self.prefix),
            language: Cow::Borrowed(&self.language),
            body: Cow::Borrowed(&self.body),
        })
    }

    /// A built-in snippet is kept out of the sync: it never goes up or down,
    /// so no record is one.
    fn kept_out(id: &str, snapshot: &Snapshot) -> bool {
        snapshot.built_ins.iter().any(|built_in| built_in.id == id)
    }

    /// Two snippets with other ids are equal by their name, prefix, language
    /// and body.
    fn equal_by(&self) -> Vec<String> {
        vec![
            self.name.clone(),
            self.prefix.clone(),
            self.language.clone(),
            self.body.clone(),
        ]
    }

    fn called(&self) -> &str {
        &self.name
    }

    fn conflicting_name(&mut self, device: &str) -> String {
        self.name = format!("{} ({device})", self.name);
        self.name.clone()
    }

    /// A snippet names no record of another kind.
    fn names(&self) -> Vec<Ref> {
        Vec::new()
    }
}

impl Kind for SshTunnelContent {
    #[cfg(test)]
    const COLLECTION: SyncCollection = SyncCollection::SshTunnel;

    /// A method of a newer build is not a body of this kind: read as another
    /// one, this desktop would send it back changed.
    fn read(bytes: &[u8]) -> Option<RecordContent> {
        strict(bytes).and_then(|tunnel: SshTunnelBody<'static>| {
            Some(RecordContent::SshTunnel(Self {
                name: tunnel.name.into_owned(),
                host: tunnel.host.into_owned(),
                port: tunnel.port,
                user: tunnel.user.into_owned(),
                auth: SshTunnelAuth::from_name(&tunnel.auth_method)?,
                save_secret: tunnel.save_secret,
            }))
        })
    }

    fn encoded(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&SshTunnelBody {
            name: Cow::Borrowed(&self.name),
            host: Cow::Borrowed(&self.host),
            port: self.port,
            user: Cow::Borrowed(&self.user),
            auth_method: Cow::Borrowed(self.auth.as_str()),
            save_secret: self.save_secret,
        })
    }

    /// No record of a tunnel is kept out of the sync.
    fn kept_out(_id: &str, _snapshot: &Snapshot) -> bool {
        false
    }

    /// Two tunnels with other ids are equal when they have the same name and
    /// go to the same place as the same user with the same method. Whether the
    /// secret is kept is a preference and not part of it.
    fn equal_by(&self) -> Vec<String> {
        vec![
            self.name.clone(),
            self.host.clone(),
            self.port.to_string(),
            self.user.clone(),
            self.auth.as_str().to_string(),
        ]
    }

    fn called(&self) -> &str {
        &self.name
    }

    fn conflicting_name(&mut self, device: &str) -> String {
        self.name = format!("{} ({device})", self.name);
        self.name.clone()
    }

    /// A tunnel names no record of another kind.
    fn names(&self) -> Vec<Ref> {
        Vec::new()
    }
}

/// The kind a collection names, `None` when none does.
pub(crate) fn of(collection: &str) -> Option<SyncCollection> {
    SyncCollection::ALL
        .into_iter()
        .find(|kind| kind.name() == collection)
}

/// The body of a record of the kind a collection names, read and checked:
/// `None` when no kind names the collection or the bytes are not a body of it.
pub(crate) fn read(collection: &str, bytes: &[u8]) -> Option<RecordContent> {
    match of(collection)? {
        SyncCollection::SavedSqlQuery => SavedQueryContent::read(bytes),
        SyncCollection::Snippet => SnippetDraft::read(bytes),
        SyncCollection::SshTunnel => SshTunnelContent::read(bytes),
    }
}

/// Whether this device keeps a record of the kind a collection names out of
/// the sync. A collection no kind names is kept out, as one that is refused.
pub(crate) fn kept_out(collection: &str, id: &str, snapshot: &Snapshot) -> bool {
    match of(collection) {
        Some(SyncCollection::SavedSqlQuery) => SavedQueryContent::kept_out(id, snapshot),
        Some(SyncCollection::Snippet) => SnippetDraft::kept_out(id, snapshot),
        Some(SyncCollection::SshTunnel) => SshTunnelContent::kept_out(id, snapshot),
        None => true,
    }
}

/// The fields two items with other ids are equal by, of the kind of the
/// content.
pub(crate) fn equal_by(content: &RecordContent) -> Vec<String> {
    match content {
        RecordContent::SavedSqlQuery(query) => query.equal_by(),
        RecordContent::Snippet(snippet) => snippet.equal_by(),
        RecordContent::SshTunnel(tunnel) => tunnel.equal_by(),
    }
}

/// What an item is called on screen, of the kind of the content.
pub(crate) fn called(content: &RecordContent) -> &str {
    match content {
        RecordContent::SavedSqlQuery(query) => query.called(),
        RecordContent::Snippet(snippet) => snippet.called(),
        RecordContent::SshTunnel(tunnel) => tunnel.called(),
    }
}

/// The body of an item as a record holds it, of the kind of the content.
pub(crate) fn encoded(content: &RecordContent) -> Result<Vec<u8>, serde_json::Error> {
    match content {
        RecordContent::SavedSqlQuery(query) => query.encoded(),
        RecordContent::Snippet(snippet) => snippet.encoded(),
        RecordContent::SshTunnel(tunnel) => tunnel.encoded(),
    }
}

/// What a conflict between two devices does to the local copy, of the kind of
/// the content: the name it carries from then on.
pub(crate) fn conflicting_name(content: &mut RecordContent, device: &str) -> String {
    match content {
        RecordContent::SavedSqlQuery(query) => query.conflicting_name(device),
        RecordContent::Snippet(snippet) => snippet.conflicting_name(device),
        RecordContent::SshTunnel(tunnel) => tunnel.conflicting_name(device),
    }
}

/// The records of other kinds an item names by id, of the kind of the
/// content: ids that may not resolve here.
pub(crate) fn names(content: &RecordContent) -> Vec<Ref> {
    match content {
        RecordContent::SavedSqlQuery(query) => query.names(),
        RecordContent::Snippet(snippet) => snippet.names(),
        RecordContent::SshTunnel(tunnel) => tunnel.names(),
    }
}

/// The body of a record of a saved query.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedQueryBody<'a> {
    name: Cow<'a, str>,
    sql: Cow<'a, str>,
    is_favorite: bool,
    created_at: Cow<'a, str>,
}

/// The body of a record of a snippet.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnippetBody<'a> {
    name: Cow<'a, str>,
    prefix: Cow<'a, str>,
    language: Cow<'a, str>,
    body: Cow<'a, str>,
}

/// The body of a record of an SSH tunnel.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SshTunnelBody<'a> {
    name: Cow<'a, str>,
    host: Cow<'a, str>,
    port: u16,
    user: Cow<'a, str>,
    auth_method: Cow<'a, str>,
    save_secret: bool,
}

#[cfg(test)]
mod tests;
