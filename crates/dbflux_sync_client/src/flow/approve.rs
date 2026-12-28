//! An active device adds a new one.
//!
//! [`start`] takes the code the person typed. It gives [`CompareRequest`], whose
//! device code the person compares before anything is added, or, when a reply is
//! already kept, [`Adding`] at once. [`close`] ends the approval.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_crypto::{CheckCode, DeviceKeys, EnrollmentKeys, WrapRecipient};
use dbflux_sync_protocol::{
    DeviceEntry, DeviceId, DeviceName, DeviceSystem, EnrollmentCode, EnrollmentReply,
    EnrollmentRequest, KeyId, RequestId, SealedEnrollment, Signer, SpaceHeads, SpaceId,
};

use super::{
    ApprovalRecord, FlowError, Host, KeyFault, LostKey, Member, Notice, Saved,
    build::{Wrapper, add_device, author, identity_entry},
    keys::{Opener, Wraps, open_keys},
    pull,
};
use crate::{
    client::IdentityAppend,
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault},
    replica::Replica,
    session::Session,
};

/// How often a step is tried again when another device wrote in between.
const ROUNDS: usize = 3;

/// Where an approval starts with a code.
#[derive(Debug)]
pub enum Approve {
    /// The person compares the device codes first.
    Compare(CompareRequest),
    /// The reply of this code is kept: it is sent again as it is.
    Resend(Adding),
}

/// Fetches and opens what the code names. While the approval of another code is
/// saved, it gives [`FlowError::ApprovalPending`]: [`close`] ends that one.
pub fn start(host: Host, session: &mut Session, code: &str) -> Result<Approve, FlowError> {
    let saved = host.saved()?;
    let member = saved.staying()?;
    Host::require_own_session(member, session)?;
    let code = EnrollmentCode::parse(code)?;
    let enrollment = EnrollmentKeys::from_code(&code)?;
    let request_id = enrollment.request_id();
    let ended = saved.approvals_ended;
    let held = saved.approval;
    if held
        .as_ref()
        .is_some_and(|approval| approval.request_id != request_id)
    {
        return Err(FlowError::ApprovalPending);
    }

    if held
        .as_ref()
        .is_some_and(|approval| approval.reply.is_some())
    {
        return Ok(Approve::Resend(Adding {
            host,
            member,
            enrollment,
            device: None,
            ended,
        }));
    }

    let sealed = match session.enrollment_request(request_id) {
        Err(ApiError::Refused(Refusal::NotFound)) => {
            // Without a kept reply the repeat needs the request.
            let Some(approval) = held else {
                return Err(FlowError::NoRequest);
            };
            let device_id = approval.device.device_id;
            let notice = Notice::ApprovalExpired {
                account_id: member.account_id,
                device_id,
            };
            end(&host, member, request_id, device_id, Some(notice))?;

            return Err(FlowError::Expired {
                added: Some(device_id),
            });
        }
        sealed => sealed?,
    };
    let request = enrollment
        .open_request(&sealed)
        .map_err(|_| FlowError::NotThisCode)?;
    let check_code = CheckCode::of_request(&request)?;

    Ok(Approve::Compare(CompareRequest {
        host,
        member,
        enrollment,
        request,
        check_code,
        ended,
    }))
}

/// A request that opened. Nothing was added.
pub struct CompareRequest {
    host: Host,
    member: Member,
    enrollment: EnrollmentKeys,
    request: EnrollmentRequest,
    check_code: CheckCode,
    ended: u64,
}

impl CompareRequest {
    /// What the other side says it is called.
    pub fn name(&self) -> &DeviceName {
        &self.request.name
    }

    /// What the other side says it runs on.
    pub fn system(&self) -> DeviceSystem {
        self.request.system
    }

    /// The device code, to compare with the one the new device shows.
    pub fn check_code(&self) -> &CheckCode {
        &self.check_code
    }

    /// The person says both devices show the same code: this device, and no
    /// other, is added.
    pub fn codes_match(self) -> Adding {
        Adding {
            host: self.host,
            member: self.member,
            enrollment: self.enrollment,
            device: Some(self.request.device),
            ended: self.ended,
        }
    }

    /// The request is not the new device's. Gives the device an earlier run of
    /// this approval may have added, to revoke. An approval that was started
    /// after this one ended stays.
    pub fn codes_differ(self) -> Result<Option<DeviceId>, FlowError> {
        let request_id = self.enrollment.request_id();
        let end = |saved: &mut Saved| {
            if saved.approvals_ended != self.ended {
                return None;
            }
            saved.end_approval(|approval| approval.request_id == request_id)
        };
        // Nothing is saved when there is nothing to end, so that a failing
        // store does not ask the person to try again for no reason.
        if end(&mut self.host.saved_for(self.member)?).is_none() {
            return Ok(None);
        }
        let mut device = None;
        self.host.update_member(self.member, |saved| {
            device = end(saved);
            Ok(())
        })?;

        Ok(device)
    }
}

/// Ends the approval: after the person closed the account code, or gave up.
/// Gives the device it was about.
pub fn close(host: &Host) -> Result<Option<DeviceId>, FlowError> {
    let saved = host.saved()?;
    if saved.approval().is_none() {
        return Ok(None);
    }
    let mut ended = None;
    host.update_member(saved.staying()?, |state| {
        ended = state.end_approval(|_| true);
        Ok(())
    })?;

    Ok(ended)
}

/// The person did not decide to revoke `device` meanwhile.
fn not_revoking(saved: &Saved, device: &DeviceEntry) -> Result<(), FlowError> {
    match &saved.revocation {
        Some(held) if held.target == device.device_id || held.then.contains(&device.device_id) => {
            Err(FlowError::RevocationPending)
        }
        _ => Ok(()),
    }
}

/// Ends the approval of `request_id` about `device_id`. One of another request
/// or about another device that was saved meanwhile stays. `notice` is saved
/// either way: it is about this one.
fn end(
    host: &Host,
    member: Member,
    request_id: RequestId,
    device_id: DeviceId,
    notice: Option<Notice>,
) -> Result<(), FlowError> {
    host.update_member(member, |saved| {
        saved.end_approval(|approval| {
            approval.request_id == request_id && approval.device.device_id == device_id
        });
        if let Some(notice) = notice {
            saved.tell(notice);
        }
        Ok(())
    })
}

/// What the person sees once the reply is stored.
#[derive(Debug)]
pub struct Added {
    /// The account code of the reply that was sent.
    pub check_code: CheckCode,
    pub device_id: DeviceId,
    /// Keys the new device did not get.
    pub unopened: Vec<LostKey>,
}

/// The device codes were confirmed: the device is added and given the keys.
pub struct Adding {
    host: Host,
    member: Member,
    enrollment: EnrollmentKeys,
    /// `None` when only the kept reply is sent again.
    device: Option<DeviceEntry>,
    /// [`Saved::approvals_ended`] when this value was started.
    ended: u64,
}

impl Adding {
    /// After an error, run it again, or start over with the same code. After
    /// [`StoreError::Changed`](crate::StoreError::Changed) from the copy,
    /// `replica` is behind its store: open it again first.
    pub fn run<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Added, FlowError> {
        let request_id = self.enrollment.request_id();
        let saved = self.host.saved_for(self.member)?;
        Host::require_own(self.member, replica, session)?;
        let held = saved.approval.clone();
        if held
            .as_ref()
            .is_some_and(|approval| approval.request_id != request_id)
        {
            return Err(FlowError::ApprovalPending);
        }
        if let Some(device) = &self.device {
            not_revoking(&saved, device)?;
        }
        self.require_open(&saved)?;
        if let Some(approval) = &held
            && self
                .device
                .as_ref()
                .is_some_and(|confirmed| *confirmed != approval.device)
        {
            // The confirmed device may have been added by a request that got
            // no answer.
            pull(replica, session)?;
            return Err(self.stop_for(replica, &approval.device));
        }

        if let Some(ApprovalRecord {
            reply: Some(reply),
            device,
            unopened,
            ..
        }) = &held
        {
            return self.send(session, device.device_id, reply, unopened.clone());
        }

        let device = self.device.clone().ok_or(FlowError::NoRequest)?;
        pull(replica, session)?;
        self.refuse_a_reply(replica, &device)?;

        let mut record = ApprovalRecord {
            request_id,
            device: device.clone(),
            reply: None,
            unopened: Vec::new(),
        };
        if let Some(other) = self.start_record(&record)? {
            return Err(self.stop_for(replica, &other));
        }

        let keys = self.host.member_keys(self.member)?;
        self.add(replica, session, &keys, &device)?;
        record.unopened = self.pass_keys(replica, session, &keys, &device)?;

        record.reply = Some(self.enrollment.seal_reply(&reply_of(replica)?)?);
        let kept = self.keep_reply(record)?;
        if kept.device != device {
            return Err(self.stop_for(replica, &kept.device));
        }
        let reply = kept.reply.ok_or(FlowError::InProgress)?;

        self.send(session, kept.device.device_id, &reply, kept.unopened)
    }

    /// No approval ended since this value was started: not its own, which it
    /// would take up again, and so none.
    fn require_open(&self, saved: &Saved) -> Result<(), FlowError> {
        if saved.approvals_ended != self.ended {
            return Err(FlowError::ApprovalStopped);
        }

        Ok(())
    }

    /// Saved before the device is added. A reply that another window kept for
    /// the same request stays. If the approval of this request is about another
    /// device, nothing changes and it gives that one.
    fn start_record(&self, record: &ApprovalRecord) -> Result<Option<DeviceEntry>, FlowError> {
        let mut other = None;
        self.host.update_member(self.member, |saved| {
            not_revoking(saved, &record.device)?;
            self.require_open(saved)?;
            match &saved.approval {
                Some(held) if held.request_id != record.request_id => {
                    return Err(FlowError::ApprovalPending);
                }
                Some(held) if held.device != record.device => other = Some(held.device.clone()),
                Some(held) if held.reply.is_some() => {}
                _ => saved.approval = Some(record.clone()),
            }
            Ok(())
        })?;

        Ok(other)
    }

    /// Keeps the reply before it is sent, and gives the record whose reply is to
    /// be sent: the first one kept for this request. A record about another
    /// device stays as it is, and is what it gives.
    fn keep_reply(&self, record: ApprovalRecord) -> Result<ApprovalRecord, FlowError> {
        let mut kept = record.clone();
        self.host.update_member(self.member, |saved| {
            match &mut saved.approval {
                Some(held) if held.request_id == record.request_id => {
                    if held.reply.is_none() && held.device == record.device {
                        *held = record;
                    }
                    kept = held.clone();
                }
                // It was closed meanwhile.
                _ => return Err(FlowError::ApprovalStopped),
            }
            Ok(())
        })?;

        Ok(kept)
    }

    /// Any reply the server holds is someone else's, unless it is the one this
    /// device has kept meanwhile.
    fn refuse_a_reply<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        device: &DeviceEntry,
    ) -> Result<(), FlowError> {
        let request_id = self.enrollment.request_id();
        let theirs = match self.host.client.enrollment_reply(request_id) {
            Err(ApiError::Refused(Refusal::NotFound)) => return Ok(()),
            theirs => theirs?,
        };
        let own = self.host.saved()?.approval.is_some_and(|held| {
            held.request_id == request_id && held.reply.as_ref() == Some(&theirs)
        });
        if own {
            return Ok(());
        }

        Err(self.answered_by_other(replica, device))
    }

    /// Stops because the approval of this code is about `other`, not about the
    /// device that was confirmed: two devices used the code. `other` is named
    /// whether or not the chain has it, as its addition may still arrive, and
    /// the confirmed one too if the chain has it.
    fn stop_for<S: CopyStore>(&self, replica: &Replica<S>, other: &DeviceEntry) -> FlowError {
        let also = self
            .device
            .as_ref()
            .filter(|mine| *mine != other)
            .and_then(|mine| {
                let identity = replica.identity()?;
                identity.device_entry(&mine.device_id)?;
                Some(mine.device_id)
            });

        let notice = Notice::AnsweredByOther {
            account_id: self.member.account_id,
            device_id: other.device_id,
            also,
        };
        let request_id = self.enrollment.request_id();
        match end(
            &self.host,
            self.member,
            request_id,
            other.device_id,
            Some(notice),
        ) {
            Ok(()) => FlowError::AnsweredByOther {
                added: Some(other.device_id),
                also,
            },
            Err(error) => error,
        }
    }

    /// Ends the approval of this code and names `device` if the chain has it.
    fn answered_by_other<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        device: &DeviceEntry,
    ) -> FlowError {
        let added = replica
            .identity()
            .and_then(|identity| identity.device_entry(&device.device_id))
            .map(|_| device.device_id);

        let notice = added.map(|device_id| Notice::AnsweredByOther {
            account_id: self.member.account_id,
            device_id,
            also: None,
        });
        let request_id = self.enrollment.request_id();
        match end(
            &self.host,
            self.member,
            request_id,
            device.device_id,
            notice,
        ) {
            Ok(()) => FlowError::AnsweredByOther { added, also: None },
            Err(error) => error,
        }
    }

    /// Appends `add_device` with exactly the confirmed entry, unless the chain
    /// already has it.
    fn add<S: CopyStore>(
        &self,
        replica: &mut Replica<S>,
        session: &mut Session,
        keys: &DeviceKeys,
        device: &DeviceEntry,
    ) -> Result<(), FlowError> {
        for round in 0..=ROUNDS {
            let identity = replica.identity().ok_or(FlowError::NotMember)?;

            match identity.device_entry(&device.device_id) {
                Some(held)
                    if held == device && identity.revocation(&device.device_id).is_none() =>
                {
                    return Ok(());
                }
                Some(_) => return Err(FlowError::DeviceRefused),
                None if round == ROUNDS => break,
                None => {}
            }

            let signer = Signer::Device {
                device_id: self.member.device_id,
            };
            let entry = identity_entry(
                &self.member.account_id,
                identity.head(),
                signer,
                add_device(device),
                |input| keys.sign(input),
            )?;
            // Keys no chain accepts are refused here, before the server is asked.
            identity.clone().extend(&entry)?;

            match session.append_identity(&IdentityAppend {
                entry: &entry,
                key_wraps: &[],
                abandoned_keys: &[],
            }) {
                Ok(()) | Err(ApiError::PullFirst { .. }) => pull(replica, session)?,
                Err(error) => return Err(error.into()),
            }
        }

        Err(ApiError::Server(ServerFault::Unexpected).into())
    }

    /// Wraps every key that is not retired to the new device, also one that
    /// another device introduced in the meantime.
    fn pass_keys<S: CopyStore>(
        &self,
        replica: &mut Replica<S>,
        session: &mut Session,
        keys: &DeviceKeys,
        device: &DeviceEntry,
    ) -> Result<Vec<LostKey>, FlowError> {
        let mut passed: BTreeMap<SpaceId, BTreeSet<KeyId>> = BTreeMap::new();
        let mut lost = Vec::new();

        for round in 1..=ROUNDS {
            let mut held = Wraps::new();
            for space_id in replica.space_ids() {
                held.insert(space_id, session.key_wraps(space_id)?);
            }
            let (wraps, unopened) = self.wrap_missing(replica, &held, &passed, keys, device)?;
            lost = unopened;
            if wraps.is_empty() {
                return Ok(lost);
            }

            not_revoking(&self.host.saved_for(self.member)?, device)?;
            for (space_id, wraps) in wraps {
                match session.put_key_wraps(space_id, &wraps) {
                    Ok(()) => passed
                        .entry(space_id)
                        .or_default()
                        .extend(wraps.iter().map(|wrap| wrap.key_id)),
                    // A key was retired meanwhile: the next round sees it.
                    Err(ApiError::Refused(Refusal::Rejected)) if round < ROUNDS => {}
                    Err(error) => return Err(error.into()),
                }
            }
            pull(replica, session)?;
        }

        let late = not_passed(replica, &passed, &lost);
        lost.extend(late);

        Ok(lost)
    }

    fn wrap_missing<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        held: &Wraps,
        passed: &BTreeMap<SpaceId, BTreeSet<KeyId>>,
        keys: &DeviceKeys,
        device: &DeviceEntry,
    ) -> Result<(Wraps, Vec<LostKey>), FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let writer = Wrapper {
            keys,
            sender: author(identity, self.member.device_id),
        };
        let opener = Opener::Device(self.member.device_id, keys);
        let none = BTreeSet::new();
        let mut wraps = Wraps::new();
        let mut lost = Vec::new();

        for (space_id, held) in held {
            let Some((space, _)) = replica.space(space_id) else {
                continue;
            };
            let skip = passed.get(space_id).unwrap_or(&none);
            let (opened, unopened) = open_keys(held, space, identity, &opener, skip);
            lost.extend(unopened);

            for key in &opened {
                let recipient = WrapRecipient::Device {
                    account_id: self.member.account_id,
                    device,
                };
                let wrap = writer.wrap(space, key, recipient)?;
                wraps.entry(*space_id).or_default().push(wrap);
            }
        }

        Ok((wraps, lost))
    }

    /// Sends the kept reply and gives its account code once the server has it.
    fn send(
        &self,
        session: &mut Session,
        device_id: DeviceId,
        reply: &SealedEnrollment,
        unopened: Vec<LostKey>,
    ) -> Result<Added, FlowError> {
        match session.put_enrollment_reply(reply) {
            Ok(()) => {}
            Err(ApiError::Refused(Refusal::AlreadyExists)) => {
                if self.host.client.enrollment_reply(reply.request_id)? != *reply {
                    let notice = Notice::AnsweredByOther {
                        account_id: self.member.account_id,
                        device_id,
                        also: None,
                    };
                    end(
                        &self.host,
                        self.member,
                        reply.request_id,
                        device_id,
                        Some(notice),
                    )?;
                    return Err(FlowError::AnsweredByOther {
                        added: Some(device_id),
                        also: None,
                    });
                }
            }
            Err(ApiError::Refused(Refusal::NotFound)) => {
                let notice = Notice::ApprovalExpired {
                    account_id: self.member.account_id,
                    device_id,
                };
                end(
                    &self.host,
                    self.member,
                    reply.request_id,
                    device_id,
                    Some(notice),
                )?;
                return Err(FlowError::Expired {
                    added: Some(device_id),
                });
            }
            Err(error) => return Err(error.into()),
        }
        let check_code = CheckCode::of_reply(&self.enrollment.open_reply(reply)?)?;

        Ok(Added {
            check_code,
            device_id,
            unopened,
        })
    }
}

/// The keys that appeared after the last round and so were not wrapped.
fn not_passed<S: CopyStore>(
    replica: &Replica<S>,
    passed: &BTreeMap<SpaceId, BTreeSet<KeyId>>,
    lost: &[LostKey],
) -> Vec<LostKey> {
    let mut late = Vec::new();

    for space_id in replica.space_ids() {
        let Some((space, _)) = replica.space(&space_id) else {
            continue;
        };
        for (key_id, _) in space.unretired_keys() {
            let told = passed
                .get(&space_id)
                .is_some_and(|keys| keys.contains(&key_id))
                || lost.iter().any(|key| key.key_id == key_id);
            if !told {
                late.push(LostKey {
                    space_id,
                    key_id,
                    fault: KeyFault::NotPassed,
                });
            }
        }
    }

    late
}

/// Every space of the account at the heads this device has verified.
fn reply_of<S: CopyStore>(replica: &Replica<S>) -> Result<EnrollmentReply, FlowError> {
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let spaces = replica
        .space_ids()
        .filter_map(|space_id| {
            replica.space(&space_id).map(|(chain, feed)| SpaceHeads {
                space_id,
                space_head: chain.head(),
                feed_head: feed.head(),
            })
        })
        .collect();

    Ok(EnrollmentReply {
        account_id: identity.account_id(),
        identity_head: identity.head(),
        spaces,
    })
}

opaque_debug!(CompareRequest, Adding);
