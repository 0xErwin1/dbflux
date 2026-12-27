//! A new device that another one approves.
//!
//! [`start`] gives a [`JoinRequest`]: it is sent, its codes are shown, and it is
//! polled until a reply comes. [`CompareReply`] holds that reply and its account
//! code. Only the person's confirmation gives [`Finishing`], which uses it.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dbflux_sync_crypto::{CheckCode, DeviceKeys, EnrollmentKeys, generate_enrollment_code};
use dbflux_sync_protocol::{
    DeviceEntry, DeviceId, DeviceName, DeviceSystem, EnrollmentCode, EnrollmentReply,
    EnrollmentRequest, SealedEnrollment,
};
use dbflux_sync_verify::Error as VerifyError;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{Enrolling, FlowError, Host, Member, Notice, Running};
use crate::{
    copy::CopyStore,
    error::{ApiError, Refusal},
    replica::{Anchor, AnchorError, PullError, Pulled, Replica},
};

/// How often the reply is asked for, at most.
pub const POLL_EVERY: Duration = Duration::from_secs(2);
/// How long a code is waited for.
pub const CODE_LIFETIME: Duration = Duration::from_secs(600);

/// Makes the keys and the code of a new attempt. Nothing is sent yet.
pub fn start(
    host: Host,
    name: DeviceName,
    system: DeviceSystem,
    now: Instant,
    copy: &impl CopyStore,
) -> Result<JoinRequest, FlowError> {
    drop_left_over(&host, copy)?;
    host.require_free()?;

    let keys = DeviceKeys::generate()?;
    let device_id = DeviceId::new(Uuid::new_v4());
    let device = keys.entry(device_id);
    let code = generate_enrollment_code()?;
    let enrollment = EnrollmentKeys::from_code(&code)?;
    let sealed = enrollment.seal_request(&EnrollmentRequest {
        device: device.clone(),
        name,
        system,
    })?;
    let check_code = CheckCode::of_new_device(&keys, device_id)?;

    let running = Running::claim(device_id).ok_or(FlowError::InProgress)?;

    host.begin(Enrolling::Joining {
        device_id,
        shown: false,
    })?;
    let key = host.joining_key(device_id);
    if let Err(error) = host.keep_keys(&key, &keys) {
        // If this fails too, the record stays and the next start drops it.
        host.forget(&key, copy, None)?;
        return Err(error);
    }

    Ok(JoinRequest {
        host,
        device,
        code,
        enrollment,
        sealed,
        check_code,
        made: now,
        next_poll: now,
        sent: false,
        _running: Arc::new(running),
    })
}

/// A join that nothing runs any more has lost its code: it is dropped before
/// another one starts.
fn drop_left_over(host: &Host, copy: &impl CopyStore) -> Result<(), FlowError> {
    if let Some(Enrolling::Joining { device_id, shown }) = host.saved()?.enrolling
        && let Some(_running) = Running::claim(device_id)
    {
        let notice = shown.then_some(Notice::JoinDropped {
            account_id: None,
            device_id,
        });
        drop_unconfirmed(host, device_id, copy, notice)?;
    }

    Ok(())
}

/// Drops a join whose codes were not confirmed, if the saved one is still that:
/// it is read again here, where nothing else finishes or drops it. It gives
/// [`FlowError::InProgress`] otherwise, and at once while another call does.
pub(super) fn drop_unconfirmed(
    host: &Host,
    device_id: DeviceId,
    copy: &impl CopyStore,
    notice: Option<Notice>,
) -> Result<(), FlowError> {
    let _step = Running::claim_step(device_id).ok_or(FlowError::InProgress)?;

    match host.saved()?.enrolling {
        Some(Enrolling::Joining {
            device_id: held, ..
        }) if held == device_id => host.forget(&host.joining_key(device_id), copy, notice),
        _ => Err(FlowError::InProgress),
    }
}

/// A request and the code the person carries to the other device.
pub struct JoinRequest {
    host: Host,
    device: DeviceEntry,
    code: EnrollmentCode,
    enrollment: EnrollmentKeys,
    sealed: SealedEnrollment,
    check_code: CheckCode,
    made: Instant,
    next_poll: Instant,
    sent: bool,
    _running: Arc<Running>,
}

/// What a poll found.
#[derive(Debug)]
pub enum Poll {
    /// No reply yet. Poll again after `retry_in`.
    Waiting {
        retry_in: Duration,
        expires_in: Duration,
    },
    Answered(Box<CompareReply>),
}

impl JoinRequest {
    /// Leaves the request with the server. After an error of the network, send
    /// it again: it is the same.
    pub fn send(&mut self, now: Instant) -> Result<(), FlowError> {
        self.expires_in(now)?;
        let key = self.host.joining_key(self.device.device_id);
        self.host.keys_of(&key, &self.device)?;

        match self.host.client.put_enrollment_request(&self.sealed) {
            Ok(()) => {}
            Err(ApiError::Refused(Refusal::AlreadyExists)) => return Err(FlowError::CodeTaken),
            Err(error) => return Err(error.into()),
        }
        // Saved before the codes are given.
        self.host.advance(Enrolling::Joining {
            device_id: self.device.device_id,
            shown: true,
        })?;
        self.sent = true;

        Ok(())
    }

    /// The enrollment code and the device check code, to show. `None` until the
    /// server has stored the request. The first is a secret.
    pub fn codes(&self) -> Option<(Zeroizing<String>, CheckCode)> {
        self.sent
            .then(|| (self.code.to_code_string(), self.check_code.clone()))
    }

    /// Asks for the reply, if it is time to: it does not wait.
    pub fn poll(&mut self, now: Instant) -> Result<Poll, FlowError> {
        if !self.sent {
            return Err(FlowError::NoRequest);
        }
        let expires_in = self.expires_in(now)?;
        let early = self.next_poll.saturating_duration_since(now);
        if !early.is_zero() {
            return Ok(Poll::Waiting {
                retry_in: early,
                expires_in,
            });
        }

        let mut wait = POLL_EVERY;
        match self.host.client.enrollment_reply(self.sealed.request_id) {
            Ok(sealed) => return self.answered(&sealed),
            Err(ApiError::Refused(Refusal::NotFound)) => {}
            Err(ApiError::Wait { retry_after, .. }) => {
                wait = retry_after.map_or(wait, |asked| asked.max(wait));
            }
            Err(error) => {
                self.next_poll = now + wait;
                return Err(error.into());
            }
        }
        self.next_poll = now + wait;

        Ok(Poll::Waiting {
            retry_in: wait,
            expires_in,
        })
    }

    fn expires_in(&self, now: Instant) -> Result<Duration, FlowError> {
        let left = CODE_LIFETIME.saturating_sub(now.saturating_duration_since(self.made));

        if left.is_zero() {
            return Err(FlowError::Expired { added: None });
        }

        Ok(left)
    }

    fn answered(&self, sealed: &SealedEnrollment) -> Result<Poll, FlowError> {
        let reply = self
            .enrollment
            .open_reply(sealed)
            .map_err(|_| FlowError::ReplyRefused)?;
        let code = CheckCode::of_reply(&reply).map_err(|_| FlowError::ReplyRefused)?;

        Ok(Poll::Answered(Box::new(CompareReply {
            host: self.host.clone(),
            device: self.device.clone(),
            reply,
            code,
            _running: Arc::clone(&self._running),
        })))
    }

    /// The person stops. Drops everything made here. A join that was confirmed
    /// meanwhile, or is not there any more, is left as it is:
    /// [`FlowError::InProgress`]. It never waits for a [`Finishing::run`].
    ///
    /// Gives this device. If the request was sent, the person may already have
    /// approved it on another device, so a [`Notice::JoinDropped`] is left.
    pub fn cancel(self, copy: &impl CopyStore) -> Result<DeviceId, FlowError> {
        let device_id = self.device.device_id;
        let notice = self.sent.then_some(Notice::JoinDropped {
            account_id: None,
            device_id,
        });
        drop_unconfirmed(&self.host, device_id, copy, notice)?;

        Ok(device_id)
    }

    /// As [`JoinRequest::cancel`], for a request that ended by itself, as with
    /// a code that expired: no notice is left, although another device may have
    /// approved it while this one could not reach the server.
    pub fn discard(self, copy: &impl CopyStore) -> Result<DeviceId, FlowError> {
        let device_id = self.device.device_id;
        drop_unconfirmed(&self.host, device_id, copy, None)?;

        Ok(device_id)
    }
}

/// A reply that opened. Nothing of it is used, and nothing was fetched.
pub struct CompareReply {
    host: Host,
    device: DeviceEntry,
    reply: EnrollmentReply,
    code: CheckCode,
    _running: Arc<Running>,
}

impl CompareReply {
    /// The account code, to compare with the one the other device shows.
    pub fn check_code(&self) -> &CheckCode {
        &self.code
    }

    /// The person says both devices show the same code.
    pub fn codes_match(self) -> Finishing {
        let member = Member {
            account_id: self.reply.account_id,
            device_id: self.device.device_id,
        };

        Finishing {
            host: self.host,
            member,
            reply: self.reply,
            _running: self._running,
        }
    }

    /// They differ, or the person stops: everything made here is dropped, as
    /// [`JoinRequest::cancel`] does and with the same errors. The other device
    /// had added this one before it replied, so a [`Notice::JoinDropped`] is
    /// left.
    pub fn codes_differ(self, copy: &impl CopyStore) -> Result<(), FlowError> {
        let device_id = self.device.device_id;
        let notice = Notice::JoinDropped {
            account_id: None,
            device_id,
        };

        drop_unconfirmed(&self.host, device_id, copy, Some(notice))
    }
}

/// The account was confirmed: its keys are filed and the first pull is made.
pub struct Finishing {
    host: Host,
    member: Member,
    reply: EnrollmentReply,
    _running: Arc<Running>,
}

impl Finishing {
    pub(crate) fn resumed(
        host: Host,
        member: Member,
        reply: EnrollmentReply,
        running: Running,
    ) -> Self {
        Self {
            host,
            member,
            reply,
            _running: Arc::new(running),
        }
    }

    /// Pulls the account into `copy`, with the confirmed reply as anchor. After
    /// an error of the network or the keyring, run it again. It gives
    /// [`FlowError::InProgress`] at once while another value of this join is
    /// finishing or dropping it.
    pub fn run<S: CopyStore + Clone>(
        &mut self,
        copy: &S,
    ) -> Result<(Member, Replica<S>), FlowError> {
        let _step = Running::claim_step(self.member.device_id).ok_or(FlowError::InProgress)?;
        let keys = self.file_keys()?;
        let device = keys.entry(self.member.device_id);
        let mut session = self.host.device_session(self.member, keys);
        let anchor = Anchor::joined(self.reply.clone());
        let mut replica =
            Replica::open(self.member.account_id, device, Some(anchor), copy.clone())?;

        let mut pulled = replica.pull(&mut session);
        // A chain that still ends before the reply after fetching again fails.
        if matches!(
            pulled,
            Err(PullError::Anchor(AnchorError::ReplyNotReached(_)))
        ) {
            pulled = replica.pull(&mut session);
        }
        let refused = match pulled {
            Ok(Pulled::Synced) => None,
            Ok(Pulled::Revoked(_))
            | Err(PullError::Anchor(AnchorError::Reply(VerifyError::JoinDeviceRevoked {
                ..
            }))) => Some(FlowError::RevokedWhileJoining),
            // The account of the reply does not take this device.
            Err(
                PullError::Anchor(AnchorError::Reply(_) | AnchorError::ReplyNotReached(_))
                | PullError::Api(ApiError::LoginFailed),
            ) => Some(FlowError::ReplyRefused),
            Err(error) => return Err(error.into()),
        };
        if let Some(refused) = refused {
            self.host
                .forget(&self.host.key_of(self.member), copy, None)?;
            return Err(refused);
        }
        self.host.finish(self.member, None)?;

        Ok((self.member, replica))
    }

    /// The person stops, for a pull that keeps failing: the keys and the flow
    /// are dropped. The other device still lists this one until it revokes it,
    /// which a [`Notice::JoinDropped`] says. While another value of this join
    /// runs, it gives [`FlowError::InProgress`] at once.
    pub fn cancel(self, copy: &impl CopyStore) -> Result<(), FlowError> {
        let _step = Running::claim_step(self.member.device_id).ok_or(FlowError::InProgress)?;
        self.host
            .drop_keys(&self.host.joining_key(self.member.device_id))?;
        let notice = Notice::JoinDropped {
            account_id: Some(self.member.account_id),
            device_id: self.member.device_id,
        };

        self.host
            .forget(&self.host.key_of(self.member), copy, Some(notice))
    }

    /// Saves the reply, then moves the keys to the entry that names the account.
    fn file_keys(&self) -> Result<DeviceKeys, FlowError> {
        let joined = Enrolling::Joined {
            member: self.member,
            reply: self.reply.clone(),
        };
        self.host.advance(joined)?;

        let key = self.host.key_of(self.member);
        let joining = self.host.joining_key(self.member.device_id);
        let keys = match self.host.keys(&key) {
            Err(FlowError::KeysGone) => {
                let keys = self.host.keys(&joining)?;
                self.host.keep_keys(&key, &keys)?;
                keys
            }
            held => held?,
        };
        self.host.drop_keys(&joining)?;

        Ok(keys)
    }
}

opaque_debug!(JoinRequest, CompareReply, Finishing);
