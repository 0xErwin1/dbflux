//! Which changes of a store may run at the same time.
//!
//! A change claims the keys it touches for as long as its store call lasts: a
//! copy, a deletion and an empty create through a [`Reservation`], an upload
//! through its committing transfer. A claim that another excludes is refused
//! before anything reaches the store, so the two cannot end in an order nobody
//! asked for.
//!
//! The bucket and key alone name an object: two profiles may reach one bucket
//! through other addresses and credentials.

use std::sync::Arc;

use dbflux_core::DbError;
use uuid::Uuid;

use super::{ObjectTransfers, State, lock, still_finishing};
use crate::object_store::ObjectStoreRequest;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    /// The source of a copy.
    Read,
    Write,
    Remove,
}

/// The claims of one change.
pub(super) type Claims = Vec<Claim>;

pub(super) struct Claim {
    bucket: String,
    /// A key, or the prefix of the keys when `prefix` is set.
    name: String,
    prefix: bool,
    change: Change,
}

impl Claim {
    fn new(bucket: &str, name: &str, change: Change) -> Self {
        Self {
            bucket: bucket.to_string(),
            name: name.to_string(),
            prefix: false,
            change,
        }
    }

    pub(super) fn write(bucket: &str, name: &str) -> Self {
        Self::new(bucket, name, Change::Write)
    }

    /// Two claims on one key exclude each other unless neither writes it:
    /// removals end the same in either order, and so do two copies from it.
    fn excludes(&self, other: &Claim) -> bool {
        let covers =
            |all: &Claim, one: &Claim| all.prefix && one.name.starts_with(all.name.as_str());
        let overlaps = self.bucket == other.bucket
            && (self.name == other.name || covers(self, other) || covers(other, self));

        overlaps && (self.change == Change::Write || other.change == Change::Write)
    }
}

/// What the request claims while its store call runs.
fn claims_of(request: &ObjectStoreRequest) -> Claims {
    use ObjectStoreRequest as Request;

    match request {
        Request::Copy {
            bucket,
            source_key,
            target_key,
        } => vec![
            Claim::new(bucket, source_key, Change::Read),
            Claim::write(bucket, target_key),
        ],
        Request::CreateEmpty { bucket, key, .. } => vec![Claim::write(bucket, key)],
        Request::Delete { bucket, key } => vec![Claim::new(bucket, key, Change::Remove)],
        Request::DeletePrefix { bucket, prefix } => vec![Claim {
            prefix: true,
            ..Claim::new(bucket, prefix, Change::Remove)
        }],
        _ => Vec::new(),
    }
}

impl State {
    /// The key or prefix, among the writes being committed and the reserved
    /// changes, that excludes `claim`.
    pub(super) fn in_the_way(&self, claim: &Claim) -> Option<String> {
        let committing = self
            .transfers
            .values()
            .filter(|transfer| transfer.committing())
            .map(|transfer| Claim::write(&transfer.subject.bucket, &transfer.subject.key));
        let held = committing
            .filter(|held| held.excludes(claim))
            .map(|held| held.name);

        held.chain(
            self.reserved
                .values()
                .flatten()
                .filter(|held| held.excludes(claim))
                .map(|held| held.name.clone()),
        )
        .next()
    }

    /// Refuses `claim` when something under way excludes it.
    #[allow(clippy::result_large_err)]
    pub(super) fn free_for(&self, claim: &Claim) -> Result<(), DbError> {
        match self.in_the_way(claim) {
            Some(name) => Err(still_finishing(&claim.bucket, &name)),
            None => Ok(()),
        }
    }
}

/// The claims of one change, given back when this is dropped.
pub struct Reservation {
    transfers: Arc<ObjectTransfers>,
    id: Uuid,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        lock(&self.transfers.state).reserved.remove(&self.id);
    }
}

impl ObjectTransfers {
    /// Claims what `request` changes, or refuses it while an earlier change of
    /// the same keys is under way. The caller keeps the reservation until its
    /// store call has returned. `None` for a request that claims nothing.
    #[allow(clippy::result_large_err)]
    pub fn reserve(
        self: &Arc<Self>,
        request: &ObjectStoreRequest,
    ) -> Result<Option<Reservation>, DbError> {
        let claims = claims_of(request);
        if claims.is_empty() {
            return Ok(None);
        }

        let mut state = lock(&self.state);
        // A store call of one key may still be going, and nothing new starts.
        if state.stopped {
            return Err(DbError::query_failed(
                "the server is stopping, so nothing was started".to_string(),
            ));
        }
        for claim in &claims {
            state.free_for(claim)?;
        }
        let id = Uuid::new_v4();
        state.reserved.insert(id, claims);

        Ok(Some(Reservation {
            transfers: Arc::clone(self),
            id,
        }))
    }
}
