//! What the feed brought, opened.

use std::{collections::BTreeSet, fmt};

use dbflux_sync_protocol::{DeviceId, RecordHeader, RecordId};
use zeroize::Zeroizing;

use super::Records;
use crate::{
    copy::CopyStore,
    flow::{FlowError, wrap::Held},
    replica::{Envelopes, IDS_PER_REQUEST, Replica, Unusable},
    session::Session,
};

/// The current version of a record, opened.
pub struct Record {
    pub record_id: RecordId,
    pub header: RecordHeader,
    /// `None` for a deleted record.
    pub body: Option<Zeroizing<Vec<u8>>>,
    pub version: u64,
    /// The device that wrote this version. A rotation writes one too.
    pub written_by: DeviceId,
    /// By that device's clock, informational only.
    pub written_at_ms: i64,
}

impl fmt::Debug for Record {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Record")
            .field("record_id", &self.record_id)
            .field("version", &self.version)
            .field("deleted", &self.body.is_none())
            .finish_non_exhaustive()
    }
}

/// Why the current version of a record is not used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Why {
    /// The server did not give it.
    Withheld,
    /// Another device wrote the record after this call pulled: call again. A
    /// server that keeps saying so does not give the version its feed shows.
    WrittenMeanwhile,
    /// It breaks a rule of the feed.
    Refused(dbflux_sync_verify::Error),
    /// It passes the feed and breaks a rule of a record.
    DoesNotOpen,
    /// This device has no key that opens it.
    KeyNotHeld,
}

impl From<Unusable> for Why {
    fn from(unusable: Unusable) -> Self {
        match unusable {
            Unusable::Withheld => Self::Withheld,
            Unusable::Newer => Self::WrittenMeanwhile,
            Unusable::Refused(error) => Self::Refused(error),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unread {
    pub record_id: RecordId,
    pub why: Why,
}

/// One piece of what changed.
#[derive(Debug)]
pub struct Read {
    pub records: Vec<Record>,
    pub unread: Vec<Unread>,
    /// The position to save with them.
    pub position: u64,
    /// Whether the feed goes on after `position`.
    pub more: bool,
}

impl Records {
    /// What changed after position `after`, one piece of it: what one answer of
    /// the server holds.
    pub fn read<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        after: u64,
    ) -> Result<Read, FlowError> {
        let keys = self.host.member_keys(self.member)?;
        let held = self.pulled(&keys, replica, session)?;
        let (_, feed) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let head = feed.head().seq;
        // Every record at the commit that wrote its current version, in order.
        let mut due: Vec<(u64, RecordId)> = replica
            .record_ids(&self.space_id)
            .filter_map(|record_id| {
                let state = feed.record(&record_id)?;
                (state.commit_seq > after).then_some((state.commit_seq, record_id))
            })
            .collect();
        due.sort_unstable();

        let (envelopes, position) = self.piece(replica, session, &due, head)?;
        let mut read = Read {
            records: Vec::new(),
            unread: Vec::new(),
            position,
            more: position < head,
        };
        self.opened(replica, &held, envelopes, position, &mut read)?;

        Ok(read)
    }

    /// The current versions of records that could not be used before.
    pub fn again<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        record_ids: &[RecordId],
    ) -> Result<(Vec<Record>, Vec<Unread>), FlowError> {
        let keys = self.host.member_keys(self.member)?;
        let held = self.pulled(&keys, replica, session)?;
        let envelopes = replica.envelopes(session, self.space_id, record_ids)?;
        let mut read = Read {
            records: Vec::new(),
            unread: Vec::new(),
            position: 0,
            more: false,
        };
        self.opened(replica, &held, envelopes, u64::MAX, &mut read)?;

        Ok((read.records, read.unread))
    }

    /// Envelopes for the first records of `due`, and the position they reach:
    /// the last commit up to which every record of `due` was answered. The
    /// first commit is always whole.
    fn piece<S: CopyStore>(
        &self,
        replica: &mut Replica<S>,
        session: &mut Session,
        due: &[(u64, RecordId)],
        head: u64,
    ) -> Result<(Envelopes, u64), FlowError> {
        let mut pending: Vec<RecordId> = due
            .iter()
            .take(IDS_PER_REQUEST)
            .map(|(_, record_id)| *record_id)
            .collect();
        let mut answered = BTreeSet::new();
        let mut envelopes = Envelopes::default();
        let next_unanswered = |answered: &BTreeSet<RecordId>| {
            due.iter()
                .find(|(_, record_id)| !answered.contains(record_id))
                .map(|(seq, _)| *seq)
        };

        while !pending.is_empty() {
            let answer = replica.envelope_answer(session, self.space_id, &pending)?;
            answered.extend(answer.accepted.iter().map(|envelope| envelope.record_id));
            answered.extend(answer.unusable.iter().map(|(record_id, _)| *record_id));
            pending.retain(|record_id| !answered.contains(record_id));
            envelopes.accepted.extend(answer.accepted);
            envelopes.unusable.extend(answer.unusable);

            let first = due.first().map(|(seq, _)| *seq);
            if next_unanswered(&answered) != first {
                break;
            }
        }

        let position = next_unanswered(&answered).map_or(head, |seq| seq.saturating_sub(1));

        Ok((envelopes, position))
    }

    /// Opens the envelopes of records written up to `position`.
    fn opened<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        held: &Held,
        envelopes: Envelopes,
        position: u64,
        read: &mut Read,
    ) -> Result<(), FlowError> {
        let (_, feed) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let written = |record_id: &RecordId| feed.record(record_id).map(|state| state.commit_seq);
        let within = |record_id: &RecordId| written(record_id).is_none_or(|seq| seq <= position);

        for (record_id, why) in envelopes.unusable {
            if within(&record_id) {
                let why = why.into();
                read.unread.push(Unread { record_id, why });
            }
        }
        for envelope in envelopes.accepted {
            let record_id = envelope.record_id;
            if !within(&record_id) {
                continue;
            }
            let Some(cipher) = held.cipher(self.space_id, envelope.key_id)? else {
                let why = Why::KeyNotHeld;
                read.unread.push(Unread { record_id, why });
                continue;
            };
            let Ok(opened) = cipher.open(&envelope) else {
                let why = Why::DoesNotOpen;
                read.unread.push(Unread { record_id, why });
                continue;
            };
            let written_at_ms = written(&record_id)
                .and_then(|seq| replica.written_at(&self.space_id, seq))
                .unwrap_or(0);
            read.records.push(Record {
                record_id,
                header: opened.header,
                body: (!envelope.deleted).then_some(opened.body),
                version: envelope.version,
                written_by: envelope.device_id,
                written_at_ms,
            });
        }

        Ok(())
    }
}
