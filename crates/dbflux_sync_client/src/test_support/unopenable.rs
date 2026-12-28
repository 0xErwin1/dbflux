//! A record that passes the feed and does not open.

use dbflux_sync_protocol::{
    Ciphertext, CommitPush, Hash, RecordId, RecordRef, UnsignedCommit, UnsignedRecordEnvelope,
};
use sha2::{Digest, Sha256};

use super::{Machine, World};
use crate::flow::build::author;

impl World {
    /// Writes `record_id` once more, by the device of `writer`, so that it
    /// passes the feed and does not open.
    pub fn write_unopenable(&self, writer: &Machine, record_id: RecordId) {
        let keys = writer.keys(self);
        let device_id = writer.member(self).device_id;
        let space_id = self.space_of();
        let mut state = self.state();
        let identity = state.identity.clone();
        let account_id = state.account_id;
        let space = state.spaces.get_mut(&space_id).unwrap();
        let held = space.envelopes[&record_id].clone();
        let mut ciphertext = held.ciphertext.as_bytes().to_vec();
        ciphertext[0] ^= 1;
        let unsigned = UnsignedRecordEnvelope {
            suite: held.suite,
            record_id,
            version: held.version + 1,
            key_id: held.key_id,
            deleted: held.deleted,
            account_id,
            device_id,
            nonce: held.nonce,
            ciphertext: Ciphertext::new(ciphertext),
        };
        let signature = keys.sign(&unsigned.signature_input(&space_id).unwrap());
        let envelope = unsigned.with_signature(signature);
        let chain = space.chain.head();
        let feed = space.feed.head();
        let commit = UnsignedCommit {
            seq: feed.seq + 1,
            prev: feed.hash,
            author: author(&identity, device_id),
            space_seq: chain.seq,
            space_head: chain.hash,
            created_at_ms: 0,
            records: vec![RecordRef {
                record_id,
                version: envelope.version,
                envelope_hash: Hash::new(
                    Sha256::digest(envelope.hash_input(&space_id).unwrap()).into(),
                ),
            }],
        };
        let signature = keys.sign(&commit.signature_input(&space_id).unwrap());
        let push = CommitPush {
            commit: commit.with_signature(signature),
            records: vec![envelope],
        };
        space
            .feed
            .apply_push(&push, &space.chain, &identity)
            .unwrap();
        for envelope in &push.records {
            space.envelopes.insert(envelope.record_id, envelope.clone());
        }
        space.log.push(push);
    }
}
