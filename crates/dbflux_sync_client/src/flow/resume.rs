//! What the next start does with what was saved.

use dbflux_sync_protocol::DeviceId;

use crate::copy::CopyStore;

use super::{
    Enrolling, FlowError, Host, Member, Notice, Running,
    create::Creating,
    join::{Finishing, drop_unconfirmed},
    leave,
    recover::Recovering,
};

#[derive(Debug)]
pub enum Resumed {
    /// No account and no flow.
    Nothing,
    /// A flow of this process is at work: go on with that value.
    Running,
    Member(Member),
    Create(Box<Creating>),
    /// A join whose codes were confirmed.
    Join(Box<Finishing>),
    /// A join that was cut before that: its code is gone, so it was dropped.
    /// The other device may have added it: it is revoked there.
    JoinDropped {
        device_id: DeviceId,
    },
    Recover(Box<Recovering>),
}

/// Call it at start. An approval that was interrupted is not here: see
/// [`Saved::approval`](super::Saved::approval), and neither is what the person
/// was not yet shown: see [`Saved::notices`](super::Saved::notices).
///
/// It drops what cannot go on, so only one process at a time may run it, or any
/// flow, on the same store. That is for the application to make sure. Inside a
/// process it leaves alone a flow whose value still lives.
pub fn resume<S: CopyStore>(host: Host, copy: &S) -> Result<Resumed, FlowError> {
    let saved = host.saved()?;
    if saved.leaving
        && let Some(member) = saved.member
    {
        leave::delete(&host, member, copy)?;
        return Ok(Resumed::Nothing);
    }
    let Some(found) = saved.enrolling.map(|flow| flow.device_id()) else {
        return at_rest(&host);
    };
    let Some(running) = Running::claim(found) else {
        return Ok(Resumed::Running);
    };
    // Read again: the value that held it may have gone on until just now.
    let Some(enrolling) = host.saved()?.enrolling else {
        return at_rest(&host);
    };
    if enrolling.device_id() != found {
        return Err(FlowError::InProgress);
    }

    match enrolling {
        Enrolling::Creating(record) => {
            let member = record.member();
            if !record.sent && host.keys_are_gone(member)? {
                host.forget(&host.key_of(member), copy, None)?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Create(Box::new(Creating::resumed(
                host, *record, running,
            ))))
        }
        Enrolling::Joining { device_id, shown } => {
            let notice = shown.then_some(Notice::JoinDropped {
                account_id: None,
                device_id,
            });
            drop_unconfirmed(&host, device_id, copy, notice)?;

            Ok(Resumed::JoinDropped { device_id })
        }
        Enrolling::Joined { member, reply } => Ok(Resumed::Join(Box::new(Finishing::resumed(
            host, member, reply, running,
        )))),
        Enrolling::Recovering(record) => {
            let member = record.member();
            if record.entry.is_none() && host.keys_are_gone(member)? {
                host.forget(&host.key_of(member), copy, None)?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Recover(Box::new(Recovering::resumed(
                host, *record, running,
            ))))
        }
    }
}

/// What a store without a flow holds.
fn at_rest(host: &Host) -> Result<Resumed, FlowError> {
    let member = host.saved()?.member;

    Ok(member.map_or(Resumed::Nothing, Resumed::Member))
}
