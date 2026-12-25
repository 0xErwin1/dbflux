//! What the next start does with what was saved.

use dbflux_sync_protocol::DeviceId;

use crate::copy::CopyStore;

use super::{
    Enrolling, FlowError, Host, Member, Running,
    create::Creating,
    join::{Finishing, drop_unconfirmed},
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
/// [`Saved::approval`](super::Saved::approval).
///
/// It drops what cannot go on, so only one process at a time may run it, or any
/// flow, on the same store. That is for the application to make sure. Inside a
/// process it leaves alone a flow whose value still lives.
pub fn resume<S: CopyStore>(host: Host, copy: &S) -> Result<Resumed, FlowError> {
    let saved = host.saved()?;
    let Some(enrolling) = saved.enrolling else {
        return Ok(saved.member.map_or(Resumed::Nothing, Resumed::Member));
    };
    let Some(running) = Running::claim(enrolling.device_id()) else {
        return Ok(Resumed::Running);
    };

    match enrolling {
        Enrolling::Creating(record) => {
            let member = record.member();
            if !record.sent && host.keys_are_gone(member)? {
                host.forget(&host.key_of(member), copy)?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Create(Box::new(Creating::resumed(
                host, *record, running,
            ))))
        }
        Enrolling::Joining { device_id } => {
            drop_unconfirmed(&host, device_id, copy)?;

            Ok(Resumed::JoinDropped { device_id })
        }
        Enrolling::Joined { member, reply } => Ok(Resumed::Join(Box::new(Finishing::resumed(
            host, member, reply, running,
        )))),
        Enrolling::Recovering(record) => {
            let member = record.member();
            if record.entry.is_none() && host.keys_are_gone(member)? {
                host.forget(&host.key_of(member), copy)?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Recover(Box::new(Recovering::resumed(
                host, *record, running,
            ))))
        }
    }
}
