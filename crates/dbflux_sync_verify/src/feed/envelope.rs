//! Acceptance of a record envelope against the commits applied.

use dbflux_sync_protocol::RecordEnvelope;

use super::{AppliedCommit, Feed, RecordState, malformed};
use crate::{
    IdentityChain, SpaceChain, crypto,
    error::{Error, Subject},
};

impl Feed {
    /// Whether `envelope` is the version this feed knows of its record. An
    /// accepted one only makes the feed remember the chains it relied on; after a
    /// rejection, or while the envelope is withheld, the state is as before.
    ///
    /// The applied commits must still satisfy every cutoff `identity` knows, and
    /// reach it. Errors name the `seq` of the commit that wrote the record.
    pub fn verify_envelope(
        &mut self,
        envelope: &RecordEnvelope,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        self.check_bound(space, identity)?;
        self.check_against_cutoffs(&[], space, identity)?;

        let record_id = envelope.record_id;
        let unknown = Error::UnknownRecord { record_id };
        let state = self.record(&record_id).ok_or(unknown.clone())?;
        let commit = self.commit_at(state.commit_seq, &[]).ok_or(unknown)?;

        self.check_envelope(envelope, state, commit, space, identity)?;
        self.rely_on(space, identity);

        Ok(())
    }

    pub(super) fn check_envelope(
        &self,
        envelope: &RecordEnvelope,
        state: RecordState,
        commit: &AppliedCommit,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let seq = commit.seq;
        let record_id = envelope.record_id;
        let malformed = malformed(Subject::Record, seq);
        envelope.validate().map_err(&malformed)?;

        if envelope.version != state.version {
            return Err(Error::WrongRecordVersion {
                seq,
                record_id,
                expected: state.version,
                found: envelope.version,
            });
        }

        let input = envelope.hash_input(&self.space_id).map_err(&malformed)?;

        if crypto::sha256(&input) != state.envelope_hash {
            return Err(Error::EnvelopeHashMismatch { seq, record_id });
        }

        let device_id = commit.author.device_id;

        if envelope.account_id != commit.author.account_id || envelope.device_id != device_id {
            return Err(Error::RecordWriterMismatch { seq, record_id });
        }

        let input = envelope
            .signature_input(&self.space_id)
            .map_err(&malformed)?;
        let signed = identity
            .sign_public(&device_id)
            .is_some_and(|public| crypto::verify(&public, &input, &envelope.signature));

        if !signed {
            return Err(Error::BadSignature {
                subject: Subject::Record,
                seq,
            });
        }

        let key_id = envelope.key_id;

        if space.newest_records_key(commit.space_seq) != Some(key_id) {
            return Err(Error::RecordKeyNotUsable {
                seq,
                record_id,
                key_id,
            });
        }

        Ok(())
    }
}
