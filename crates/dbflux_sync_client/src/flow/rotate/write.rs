//! The writes of a rotation: a new key, a commit of records sealed again, and
//! an old key retired.

use dbflux_sync_crypto::{
    AuditKey, DeviceKeys, OpenedRecord, RecordCipher, RecordsKey, SpaceKey, WrapRecipient,
};
use dbflux_sync_protocol::{
    CommitPush, DeviceId, Hash, Head, KeyId, KeyPurpose, RecordEnvelope, RecordId, RecordRef,
    SpaceId, SpaceOp, UnsignedCommit,
};
use dbflux_sync_verify::IdentityChain;
use sha2::{Digest, Sha256};

use super::{
    super::{
        Member,
        build::{Wrapper, author, now_ms, space_entry},
        wrap::Held,
    },
    FlowError, ROUNDS, RecordAt,
    plan::{Aside, Seen, Step},
};
use crate::{
    client::PUSH_ENVELOPES,
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault},
    replica::{Replica, Unusable},
    session::Session,
};

/// A push of at most this many bytes that did not arrive is not made smaller:
/// its size is not what stopped it, and each commit takes a place of the space
/// for ever.
const SMALL_PUSH: usize = 128 * 1024;

/// A write the server took, and the heads of its space before it.
pub(super) struct Wrote {
    space_id: SpaceId,
    heads: (Head, Head),
}

impl Wrote {
    fn to<S: CopyStore>(replica: &Replica<S>, space_id: SpaceId) -> Option<Self> {
        let heads = heads(replica, space_id)?;

        Some(Self { space_id, heads })
    }

    /// Whether the space moved since, as it must have.
    pub(super) fn shows<S: CopyStore>(&self, replica: &Replica<S>) -> bool {
        heads(replica, self.space_id) != Some(self.heads)
    }
}

/// What the last pull read, to tell whether a later one read more.
pub(in crate::flow) fn all_heads<S: CopyStore>(
    replica: &Replica<S>,
) -> (Option<Head>, Vec<Option<(Head, Head)>>) {
    let spaces = replica
        .space_ids()
        .map(|space_id| heads(replica, space_id))
        .collect();

    (replica.identity().map(IdentityChain::head), spaces)
}

fn heads<S: CopyStore>(replica: &Replica<S>, space_id: SpaceId) -> Option<(Head, Head)> {
    replica
        .space(&space_id)
        .map(|(chain, feed)| (chain.head(), feed.head()))
}

pub(super) struct Writer<'a> {
    pub(super) member: Member,
    pub(super) keys: &'a DeviceKeys,
    pub(super) held: &'a Held,
    /// The device whose revocation is saved: it gets no new key.
    pub(super) revoking: Option<DeviceId>,
}

impl Writer<'_> {
    pub(super) fn take<S: CopyStore>(
        &self,
        step: Step,
        replica: &mut Replica<S>,
        session: &mut Session,
        seen: &mut Seen,
    ) -> Result<Option<Wrote>, FlowError> {
        match step {
            Step::Introduce(space_id, purpose) => {
                self.introduce(space_id, purpose, replica, session, seen)
            }
            Step::Rewrite(space_id, target, record_ids) => {
                self.rewrite(space_id, target, &record_ids, replica, session, seen)
            }
            Step::Retire(space_id, key_id) => self.retire(space_id, key_id, replica, session, seen),
        }
    }

    /// A new key and its wraps to recovery and to every active device.
    fn introduce<S: CopyStore>(
        &self,
        space_id: SpaceId,
        purpose: KeyPurpose,
        replica: &Replica<S>,
        session: &mut Session,
        seen: &mut Seen,
    ) -> Result<Option<Wrote>, FlowError> {
        // A server that keeps back the wraps of new keys would get one for ever.
        let times = seen.introduced.entry((space_id, purpose.id())).or_default();
        *times += 1;
        if *times > ROUNDS {
            return Err(ApiError::Server(ServerFault::Unexpected).into());
        }

        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let (space, _) = replica.space(&space_id).ok_or(FlowError::NotMember)?;
        let key = match purpose {
            KeyPurpose::Audit => SpaceKey::Audit(AuditKey::generate()?),
            _ => SpaceKey::Records(RecordsKey::generate()?),
        };
        let writer = Wrapper {
            keys: self.keys,
            sender: author(identity, self.member.device_id),
        };
        let op = SpaceOp::IntroduceKey {
            key_id: key.key_id(),
            purpose,
            commitment: key.commitment(&space_id)?,
        };
        let entry = space_entry(
            self.keys,
            &space_id,
            writer.sender.clone(),
            space.head(),
            op,
        )?;
        // Its wraps name the chain that has it.
        let mut next = space.clone();
        next.extend(std::slice::from_ref(&entry), identity)?;

        let account_id = identity.account_id();
        let recovery = WrapRecipient::Recovery {
            account_id,
            kem_public: identity.recovery_kem_public(),
        };
        let revoking = self.revoking;
        let devices = identity
            .active_devices()
            .filter(|device| Some(device.device_id) != revoking)
            .map(|device| WrapRecipient::Device { account_id, device });
        let wraps = [recovery]
            .into_iter()
            .chain(devices)
            .map(|recipient| writer.wrap(&next, &key, recipient))
            .collect::<Result<Vec<_>, _>>()?;

        let wrote = Wrote::to(replica, space_id);
        session.append_space_entry(space_id, &entry, &wraps)?;

        Ok(wrote)
    }

    /// One commit with as many of the records as one answer and one push take.
    fn rewrite<S: CopyStore>(
        &self,
        space_id: SpaceId,
        target: KeyId,
        record_ids: &[RecordId],
        replica: &mut Replica<S>,
        session: &mut Session,
        seen: &mut Seen,
    ) -> Result<Option<Wrote>, FlowError> {
        let answer = replica.envelope_answer(session, space_id, record_ids)?;
        let (space, feed) = replica.space(&space_id).ok_or(FlowError::NotMember)?;
        let at = |record_id| RecordAt {
            space_id,
            record_id,
        };
        let version =
            |record_id: &RecordId| feed.record(record_id).map_or(0, |state| state.version);

        for (record_id, why) in &answer.unusable {
            match why {
                Unusable::Newer => seen.newer(at(*record_id), version(record_id)),
                Unusable::Withheld | Unusable::Refused(_) => {
                    seen.set_aside(at(*record_id), version(record_id), Aside::Withheld);
                }
            }
        }

        let most = seen.most.unwrap_or(PUSH_ENVELOPES);
        let mut records = Vec::new();
        let mut size = 0;
        for envelope in &answer.accepted {
            let Some(sealed) = self.sealed_again(replica, space_id, target, envelope)? else {
                seen.set_aside(at(envelope.record_id), envelope.version, Aside::Unopened);
                continue;
            };
            let length = serde_json::to_vec(&sealed)
                .map_err(|_| ApiError::Request)?
                .len()
                + 1;
            if size + length > most && !records.is_empty() {
                break;
            }
            size += length;
            records.push(sealed);
        }
        if records.is_empty() {
            return Ok(None);
        }

        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let refs = records
            .iter()
            .map(|envelope| {
                let input = envelope.hash_input(&space_id)?;
                Ok(RecordRef {
                    record_id: envelope.record_id,
                    version: envelope.version,
                    envelope_hash: Hash::new(Sha256::digest(input).into()),
                })
            })
            .collect::<Result<Vec<_>, FlowError>>()?;
        let unsigned = UnsignedCommit {
            seq: feed.head().seq.saturating_add(1),
            prev: feed.head().hash,
            author: author(identity, self.member.device_id),
            space_seq: space.head().seq,
            space_head: space.head().hash,
            created_at_ms: now_ms(),
            records: refs,
        };
        let signature = self.keys.sign(&unsigned.signature_input(&space_id)?);
        let push = CommitPush {
            commit: unsigned.with_signature(signature),
            records,
        };

        let wrote = Wrote::to(replica, space_id);

        match session.push(space_id, &push) {
            Ok(()) => Ok(wrote),
            // A slow link sends less at a time: the next pull says what arrived.
            Err(ApiError::Network(_)) if push.records.len() > 1 && size > SMALL_PUSH => {
                seen.most = Some(size / 2);
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The next version of an accepted record under `target`, with the same
    /// header and body. `None` if it does not open.
    fn sealed_again<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        space_id: SpaceId,
        target: KeyId,
        envelope: &RecordEnvelope,
    ) -> Result<Option<RecordEnvelope>, FlowError> {
        let Some(opened) = self.open(space_id, envelope)? else {
            return Ok(None);
        };
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let cipher = self.cipher(space_id, target)?.ok_or(FlowError::KeysGone)?;
        let unsigned = cipher.reseal(
            &opened,
            envelope.version.saturating_add(1),
            identity.account_id(),
            self.member.device_id,
        )?;
        let signature = self.keys.sign(&unsigned.signature_input(&space_id)?);

        Ok(Some(unsigned.with_signature(signature)))
    }

    fn open(
        &self,
        space_id: SpaceId,
        envelope: &RecordEnvelope,
    ) -> Result<Option<OpenedRecord>, FlowError> {
        let cipher = self.cipher(space_id, envelope.key_id)?;

        Ok(cipher.and_then(|cipher| cipher.open(envelope).ok()))
    }

    fn cipher(&self, space_id: SpaceId, key_id: KeyId) -> Result<Option<RecordCipher>, FlowError> {
        let keys = self
            .held
            .opened
            .get(&space_id)
            .map_or(&[][..], Vec::as_slice);
        let records = keys.iter().find_map(|key| match key {
            SpaceKey::Records(records) if records.key_id() == key_id => Some(records),
            _ => None,
        });
        let ids = keys.iter().find_map(|key| match key {
            SpaceKey::RecordIds(ids) => Some(ids),
            _ => None,
        });

        match (records, ids) {
            (Some(records), Some(ids)) => Ok(Some(RecordCipher::new(space_id, records, ids)?)),
            _ => Ok(None),
        }
    }

    fn retire<S: CopyStore>(
        &self,
        space_id: SpaceId,
        key_id: KeyId,
        replica: &Replica<S>,
        session: &mut Session,
        seen: &mut Seen,
    ) -> Result<Option<Wrote>, FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let (space, feed) = replica.space(&space_id).ok_or(FlowError::NotMember)?;
        let entry = space_entry(
            self.keys,
            &space_id,
            author(identity, self.member.device_id),
            space.head(),
            SpaceOp::RetireKey { key_id },
        )?;
        let wrote = Wrote::to(replica, space_id);

        match session.append_space_entry(space_id, &entry, &[]) {
            Ok(()) => Ok(wrote),
            Err(ApiError::Refused(Refusal::KeyInUse { records_left, .. })) => {
                seen.refused_retiring((space_id, key_id), records_left, feed.head());
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }
}
