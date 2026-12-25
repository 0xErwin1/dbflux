//! Envelopes, checked against the verified feed before anything opens them.

use std::collections::BTreeSet;

use dbflux_sync_protocol::{RecordEnvelope, RecordId, SpaceId};
use dbflux_sync_verify::Error;

use super::Replica;
use crate::{copy::CopyStore, error::ApiError, session::Session};

/// Ids one request may name.
pub(crate) const IDS_PER_REQUEST: usize = 256;

/// Why a record has no usable envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unusable {
    /// The server did not give it.
    Withheld,
    /// Written since the last pull: pull again.
    Newer,
    Refused(Error),
}

#[derive(Debug, Clone, Default)]
pub struct Envelopes {
    /// Each is the version the verified feed knows. Not opened.
    pub accepted: Vec<RecordEnvelope>,
    pub unusable: Vec<(RecordId, Unusable)>,
}

impl<S: CopyStore> Replica<S> {
    /// The current envelopes of records of one space. One that does not pass is
    /// reported under its record id, and the others go on.
    pub fn envelopes(
        &mut self,
        session: &mut Session,
        space_id: SpaceId,
        record_ids: &[RecordId],
    ) -> Result<Envelopes, ApiError> {
        let mut pending: BTreeSet<RecordId> = record_ids.iter().copied().collect();
        let mut result = Envelopes::default();

        while !pending.is_empty() {
            let batch: Vec<_> = pending.iter().take(IDS_PER_REQUEST).copied().collect();
            let answer = self.envelope_answer(session, space_id, &batch)?;

            for envelope in &answer.accepted {
                pending.remove(&envelope.record_id);
            }
            for (record_id, _) in &answer.unusable {
                pending.remove(record_id);
            }
            result.accepted.extend(answer.accepted);
            result.unusable.extend(answer.unusable);
        }

        Ok(result)
    }

    /// One answer of the server about at most [`IDS_PER_REQUEST`] records. It
    /// holds what fits in one answer, so a record it does not mention is in
    /// neither list, unless it mentions none of them.
    pub(crate) fn envelope_answer(
        &mut self,
        session: &mut Session,
        space_id: SpaceId,
        record_ids: &[RecordId],
    ) -> Result<Envelopes, ApiError> {
        let mut pending: BTreeSet<RecordId> = record_ids.iter().copied().collect();
        let mut result = Envelopes::default();
        let (Some(space), Some(identity)) =
            (self.held.spaces.get_mut(&space_id), &self.held.identity)
        else {
            result.unusable = pending
                .into_iter()
                .map(|record_id| {
                    let unknown = Error::UnknownRecord { record_id };
                    (record_id, Unusable::Refused(unknown))
                })
                .collect();
            return Ok(result);
        };
        let asked = pending.len();

        for envelope in session.read_envelopes(space_id, record_ids)? {
            let record_id = envelope.record_id;

            if !pending.remove(&record_id) {
                continue;
            }

            match space
                .feed
                .verify_envelope(&envelope, &space.chain, identity)
            {
                Ok(()) => result.accepted.push(envelope),
                Err(error) => result.unusable.push((record_id, unusable(error))),
            }
        }

        // An answer with nothing asked for ends the batch: the server has no
        // more of it to give.
        if pending.len() == asked {
            result.unusable.extend(
                pending
                    .into_iter()
                    .map(|record_id| (record_id, Unusable::Withheld)),
            );
        }

        Ok(result)
    }
}

fn unusable(error: Error) -> Unusable {
    match error {
        Error::WrongRecordVersion {
            expected, found, ..
        } if found > expected => Unusable::Newer,
        refused => Unusable::Refused(refused),
    }
}
