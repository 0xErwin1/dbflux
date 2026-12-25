//! Bodies of the API that are not messages of the protocol.

use dbflux_sync_protocol::{
    AccountId, Challenge, DeviceId, Head, IdentityEntry, KeyWrap, RecordEnvelope, SpaceEntry,
    SpaceHeads, SpaceId,
};
use serde::{Deserialize, Serialize};

use crate::error::SpaceKeys;

/// The body of `POST /v1/accounts`.
#[derive(Serialize)]
pub struct NewAccount<'a> {
    pub invite: &'a str,
    pub email: &'a str,
    pub account_id: AccountId,
    pub genesis: &'a IdentityEntry,
    pub space_id: SpaceId,
    pub space_entries: &'a [SpaceEntry],
    pub key_wraps: &'a [KeyWrap],
}

/// Whom a challenge is asked for.
#[derive(Serialize)]
pub enum ChallengeFor<'a> {
    #[serde(rename = "account_id")]
    Account(AccountId),
    #[serde(rename = "email")]
    Email(&'a str),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Challenged {
    pub account_id: AccountId,
    pub challenge: Challenge,
}

/// The wraps to a new recovery key of one space.
#[derive(Serialize)]
pub struct SpaceWraps<'a> {
    pub space_id: SpaceId,
    pub key_wraps: &'a [KeyWrap],
}

/// The body of `POST /v1/identity`.
#[derive(Serialize)]
pub struct IdentityAppend<'a> {
    pub entry: &'a IdentityEntry,
    /// Only with `set_recovery`.
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub key_wraps: &'a [SpaceWraps<'a>],
    /// Only with `revoke_device` or `set_recovery`: see the API, data is lost.
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub abandoned_keys: &'a [SpaceKeys],
}

/// An active device and when it last logged in, by the server's word.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Device {
    pub device_id: DeviceId,
    pub last_seen_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Heads {
    pub identity_head: Head,
    pub spaces: Vec<SpaceHeads>,
}

#[derive(Serialize)]
pub(crate) struct InviteCheck<'a> {
    pub(crate) invite: &'a str,
    pub(crate) email: &'a str,
}

#[derive(Serialize)]
pub(crate) struct SpaceAppend<'a> {
    pub(crate) entry: &'a SpaceEntry,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub(crate) key_wraps: &'a [KeyWrap],
}

#[derive(Serialize)]
pub(crate) struct WrapsBody<'a> {
    pub(crate) key_wraps: &'a [KeyWrap],
}

#[derive(Serialize)]
pub(crate) struct ReadEnvelopes<'a> {
    pub(crate) record_ids: &'a [dbflux_sync_protocol::RecordId],
}

macro_rules! answer {
    ($name:ident, $field:ident: $type:ty) => {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        pub(crate) struct $name {
            pub(crate) $field: $type,
        }
    };
}

answer!(Created, account_id: AccountId);
answer!(IdentityPage, entries: Vec<IdentityEntry>);
answer!(SpacePage, entries: Vec<SpaceEntry>);
answer!(CommitPage, commits: Vec<dbflux_sync_protocol::Commit>);
answer!(Devices, devices: Vec<Device>);
answer!(Wraps, key_wraps: Vec<KeyWrap>);
answer!(Records, records: Vec<RecordEnvelope>);
