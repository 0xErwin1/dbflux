//! What the flows keep between starts.

use dbflux_sync_protocol::{DeviceId, DeviceName, Origin, RequestId};
use serde::{Deserialize, Serialize};

use super::{
    ApprovalRecord, Enrolling, FlowError, Member, Notice, StoredName, change, revoke, rotate,
};

/// An [`Origin`] as text, read back through its own checks.
mod stored_origin {
    use dbflux_sync_protocol::Origin;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(
        origin: &Option<Origin>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        origin.as_ref().map(Origin::as_str).serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Origin>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(Origin::new)
            .transpose()
            .map_err(D::Error::custom)
    }
}

/// Everything the flows keep between starts. It is public or sealed data only,
/// and an application stores it as it is, for example as JSON.
///
/// A field added to it, or to a record inside it, needs a default
/// (`#[serde(default)]`): devices hold states without it, and a state that does
/// not read stops their sync.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    /// The release channel that wrote it, `None` while it holds nothing.
    pub(crate) channel: Option<String>,
    /// The server of the account or of the flow, `None` while there is neither.
    #[serde(default, with = "stored_origin")]
    pub(crate) origin: Option<Origin>,
    pub(crate) member: Option<Member>,
    pub(crate) enrolling: Option<Enrolling>,
    pub(crate) approval: Option<ApprovalRecord>,
    /// Counts the approvals that ended, so that a value made before one of them
    /// did takes none up again.
    pub(crate) approvals_ended: u64,
    pub(crate) change: Option<change::ChangeRecord>,
    /// Changes closed before their outcome: see [`change`].
    pub(crate) stopped: Vec<change::ChangeRecord>,
    /// The rotation that is due or under way: see [`rotate`].
    pub(crate) rotation: Option<rotate::RotationRecord>,
    /// The revocation that is not in the chain yet: see [`revoke`].
    pub(crate) revocation: Option<revoke::RevocationRecord>,
    /// This device is deleting what it has of the account: see [`leave`].
    pub(crate) leaving: bool,
    /// What the person was not yet shown: see [`Saved::notices`].
    pub(crate) notices: Vec<Notice>,
    /// Those of [`Saved::notices`] that the leaving under way added, which
    /// cancelling it takes back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) told_leaving: Vec<Notice>,
    /// The name the person typed for this device, while the flow that makes it
    /// part of an account is unfinished.
    #[serde(default)]
    pub(crate) device_name: Option<StoredName>,
}

impl Saved {
    pub fn member(&self) -> Option<Member> {
        self.member
    }

    /// Whether there is an account or a flow, which notices alone are not.
    pub(super) fn holds(&self) -> bool {
        self.member.is_some()
            || self.enrolling.is_some()
            || self.approval.is_some()
            || self.change.is_some()
            || !self.stopped.is_empty()
            || self.rotation.is_some()
            || self.revocation.is_some()
            || self.leaving
    }

    /// An account or a flow on no server, which no build with flows writes:
    /// nothing goes on from it, see [`Host::saved`].
    pub fn lacks_origin(&self) -> bool {
        self.holds() && self.origin.is_none()
    }

    /// The unfinished flow that makes this device part of an account, if one is
    /// saved.
    pub fn enrolment(&self) -> Option<Enrolment> {
        self.enrolling.as_ref().map(|flow| match flow {
            Enrolling::Creating(_) => Enrolment::Creating,
            Enrolling::Joining { .. } | Enrolling::Joined { .. } => Enrolment::Joining,
            Enrolling::Recovering(_) => Enrolment::Recovering,
        })
    }

    /// The name the person typed for this device in the form of the flow that
    /// is unfinished, see [`Host::with_device_name`].
    pub fn device_name(&self) -> Option<&DeviceName> {
        self.device_name.as_ref().map(StoredName::name)
    }

    /// The server the saved account or flow is on.
    pub fn origin(&self) -> Option<&Origin> {
        self.origin.as_ref()
    }

    /// The member, unless this device is leaving the account: then no flow of
    /// a member goes on.
    pub(crate) fn staying(&self) -> Result<Member, FlowError> {
        if self.leaving {
            return Err(FlowError::Leaving);
        }

        self.member.ok_or(FlowError::NotMember)
    }

    /// A value of a flow outlives the account it was made for.
    pub(super) fn require(&self, member: Member) -> Result<(), FlowError> {
        if self.staying()? != member {
            return Err(FlowError::NotMember);
        }

        Ok(())
    }

    /// Gives the device of the approval it ended.
    pub(crate) fn end_approval(
        &mut self,
        ends: impl FnOnce(&ApprovalRecord) -> bool,
    ) -> Option<DeviceId> {
        let ended = self.approval.take_if(|approval| ends(approval))?;
        self.approvals_ended += 1;

        Some(ended.device.device_id)
    }

    /// The request of an approval that was not finished, and the device it may
    /// have added. It goes on when the person enters the code again.
    pub fn approval(&self) -> Option<(RequestId, DeviceId)> {
        self.approval
            .as_ref()
            .map(|approval| (approval.request_id, approval.device.device_id))
    }
}

/// What kind of flow that makes this device part of an account is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enrolment {
    Creating,
    Joining,
    Recovering,
}
