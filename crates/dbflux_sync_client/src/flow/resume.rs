//! What the next start does with what was saved.

use dbflux_sync_protocol::DeviceId;

use super::{
    Enrolling, FlowError, Host, Member, create::Creating, join::Finishing, recover::Recovering,
};

#[derive(Debug)]
pub enum Resumed {
    /// No account and no flow.
    Nothing,
    Member(Member),
    Create(Box<Creating>),
    /// A join whose codes were confirmed.
    Join(Finishing),
    /// A join that was cut before that: its code is gone, so it was dropped.
    /// The other device may have added it: it is revoked there.
    JoinDropped {
        device_id: DeviceId,
    },
    Recover(Box<Recovering>),
}

/// Call it at start. An approval that was interrupted is not here: see
/// [`Saved::approval`](super::Saved::approval).
pub fn resume(host: Host) -> Result<Resumed, FlowError> {
    let saved = host.saved()?;
    let Some(enrolling) = saved.enrolling else {
        return Ok(saved.member.map_or(Resumed::Nothing, Resumed::Member));
    };

    match enrolling {
        Enrolling::Creating(record) => {
            let member = record.member();
            if !record.sent && keys_are_gone(&host, member)? {
                host.forget(&host.key_of(member))?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Create(Box::new(Creating::resumed(host, *record))))
        }
        Enrolling::Joining { device_id } => {
            host.forget(&host.joining_key(device_id))?;

            Ok(Resumed::JoinDropped { device_id })
        }
        Enrolling::Joined { member, reply } => {
            Ok(Resumed::Join(Finishing::resumed(host, member, reply)))
        }
        Enrolling::Recovering(record) => {
            let member = record.member();
            if record.entry.is_none() && keys_are_gone(&host, member)? {
                host.forget(&host.key_of(member))?;
                return Ok(Resumed::Nothing);
            }

            Ok(Resumed::Recover(Box::new(Recovering::resumed(
                host, *record,
            ))))
        }
    }
}

/// A locked or missing keyring is an error, and nothing is dropped then.
fn keys_are_gone(host: &Host, member: Member) -> Result<bool, FlowError> {
    match host.keys(&host.key_of(member)) {
        Ok(_) => Ok(false),
        Err(FlowError::KeysGone) => Ok(true),
        Err(error) => Err(error),
    }
}
