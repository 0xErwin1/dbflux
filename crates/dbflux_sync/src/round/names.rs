//! The names of the devices: one record of `device_info` for each, under its
//! device id. No kind of items, so the choice of kinds does not apply to them.

use std::collections::BTreeMap;

use dbflux_sync_client::{
    ApiError, CopyStore, FlowError, Refusal, Replica, Session,
    records::{Change, Record, Records, Why},
};
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem, RecordId};

use super::{Engine, RoundError, again_for_keys, header};
use crate::body::{DEVICE_INFO, DeviceInfo, PREFERENCES, PREFERENCES_ID};

/// What one version of a name record said.
pub(super) struct SeenName {
    version: u64,
    /// `None` if it gives no name.
    info: Option<DeviceInfo>,
}

/// The record id of the account's choice and those of the names, with one pull.
pub(super) fn find_records<S: CopyStore>(
    records: &mut Records,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<(RecordId, BTreeMap<DeviceId, RecordId>), FlowError> {
    let choice = header(PREFERENCES, PREFERENCES_ID)?;

    again_for_keys(|| {
        records.record_ids_with_devices(replica, session, &choice, |device_id| {
            header(DEVICE_INFO, &device_id.to_string())
        })
    })
}

impl Engine {
    /// Writes the name of this device, unless the account has it already. Safe
    /// to repeat. In a full space, or if the server asks to try later or
    /// another commit came first, nothing is written and that is no error: a
    /// later call writes it. One of a newer format is left as it is.
    pub fn name_device<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        name: &DeviceName,
        system: DeviceSystem,
    ) -> Result<(), RoundError> {
        match self.write_name(replica, session, name, system) {
            Err(RoundError::Flow(FlowError::Api(
                ApiError::Wait { .. }
                | ApiError::PullFirst { .. }
                | ApiError::Refused(Refusal::SpaceFull),
            ))) => Ok(()),
            written => written,
        }
    }

    /// What the name records of the devices the account has had say, revoked
    /// ones too. A device without a usable record is not in it. Any device of
    /// the account can write any of them.
    pub fn device_names<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<BTreeMap<DeviceId, DeviceInfo>, RoundError> {
        let (_, ids) = find_records(&mut self.records, replica, session)?;
        self.name_ids = ids;

        self.names_of_round(replica, session)
    }

    /// As [`Engine::device_names`], for the devices that the last round or call
    /// found, from what `replica` pulled since: it asks the server nothing
    /// while no name record changed.
    pub fn names_of_round<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<BTreeMap<DeviceId, DeviceInfo>, RoundError> {
        let wanted: Vec<(DeviceId, RecordId)> = self
            .name_ids
            .iter()
            .map(|(device_id, record_id)| (*device_id, *record_id))
            .collect();
        self.read_names(replica, session, &wanted)?;

        Ok(wanted
            .iter()
            .filter_map(|(device_id, record_id)| {
                let seen = self.names.get(record_id)?;
                // A request for another name may have pulled a newer version.
                if seen.version != self.version_of(replica, *record_id) {
                    return None;
                }
                Some((*device_id, seen.info.clone()?))
            })
            .collect())
    }

    /// Whether the account is known to give `device` no name: no record of it
    /// was written, or the current one says none. `false` also while the
    /// current one was not read, when a name that [`Engine::device_names`]
    /// leaves out may well be there.
    pub fn has_no_name<S: CopyStore>(&self, replica: &Replica<S>, device: DeviceId) -> bool {
        let Some(&record_id) = self.name_ids.get(&device) else {
            return false;
        };
        let version = self.version_of(replica, record_id);

        version == 0
            || self
                .names
                .get(&record_id)
                .is_some_and(|seen| seen.version == version && seen.info.is_none())
    }

    fn write_name<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        name: &DeviceName,
        system: DeviceSystem,
    ) -> Result<(), RoundError> {
        let own = self.records.device_id();
        let (_, ids) = find_records(&mut self.records, replica, session)?;
        let record_id = *ids.get(&own).ok_or(FlowError::NotMember)?;
        self.name_ids = ids;
        self.read_names(replica, session, &[(own, record_id)])?;
        let wanted = DeviceInfo {
            name: name.clone(),
            system,
        };
        let base = self.version_of(replica, record_id);
        let answered = self
            .names
            .get(&record_id)
            .filter(|seen| seen.version == base);
        // A record that the server did not answer is not known to differ.
        if base > 0 && answered.is_none_or(|seen| seen.info.as_ref() == Some(&wanted)) {
            return Ok(());
        }

        let changes = [Change {
            header: header(DEVICE_INFO, &own.to_string())?,
            body: Some(wanted.encode()?),
            base,
        }];
        let prepared = again_for_keys(|| self.records.prepare(replica, session, &changes))?;
        // What it refuses is for a later call, or is not to be written over.
        if let Some(commit) = prepared.commit {
            self.records.send(commit, replica, session)?;
        }

        Ok(())
    }

    /// Asks, in one request, for the name records that have another version
    /// than the one read last.
    fn read_names<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        wanted: &[(DeviceId, RecordId)],
    ) -> Result<(), RoundError> {
        let mut changed = BTreeMap::new();
        for &(device_id, record_id) in wanted {
            let version = self.version_of(replica, record_id);
            let seen = self.names.get(&record_id);
            if version > 0 && seen.is_none_or(|seen| seen.version != version) {
                self.names.remove(&record_id);
                changed.insert(record_id, (device_id, version));
            }
        }
        if changed.is_empty() {
            return Ok(());
        }

        let ids: Vec<RecordId> = changed.keys().copied().collect();
        let (records, unread) = again_for_keys(|| self.records.again(replica, session, &ids))?;
        for record in records {
            if let Some(&(device_id, _)) = changed.get(&record.record_id) {
                let seen = SeenName {
                    version: record.version,
                    info: said_by(&record, device_id),
                };
                self.names.insert(record.record_id, seen);
            }
        }
        // What does not open stays so. Anything else is asked for again.
        for one in unread {
            if one.why == Why::DoesNotOpen
                && let Some(&(_, version)) = changed.get(&one.record_id)
            {
                let seen = SeenName {
                    version,
                    info: None,
                };
                self.names.insert(one.record_id, seen);
            }
        }

        Ok(())
    }

    /// The version the feed of the last pull has of a record, 0 for none.
    fn version_of<S: CopyStore>(&self, replica: &Replica<S>, record_id: RecordId) -> u64 {
        replica
            .space(&self.space_id)
            .and_then(|(_, feed)| feed.record(&record_id))
            .map_or(0, |state| state.version)
    }
}

fn said_by(record: &Record, device_id: DeviceId) -> Option<DeviceInfo> {
    let header = &record.header;
    let theirs = header.collection.as_str() == DEVICE_INFO
        && header.local_id.as_str() == device_id.to_string();
    let body = record.body.as_ref().filter(|_| theirs)?;

    DeviceInfo::decode(header.format, body)
}
