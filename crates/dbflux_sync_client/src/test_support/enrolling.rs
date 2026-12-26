//! The routes by which an account and its devices come to be, as the API of the
//! server describes them.

use std::collections::BTreeMap;

use dbflux_sync_protocol::{
    AccountId, Head, IdentityEntry, IdentityOp, KeyId, KeyRecipient, KeyWrap, RequestId,
    SealedEnrollment, SpaceEntry, SpaceId, SpaceOp,
};
use dbflux_sync_verify::{Feed, IdentityChain, LoginSigner, Reader, SpaceChain, verify_key_wrap};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Reply, Request, State, honest::ServerSpace};

pub(crate) const INVITE: &str = "DBF-7Q2M-XKLD";

/// How many wraps one answer holds.
const WRAPS_PAGE: usize = 1000;

/// A list may not name one key, recipient and sender twice.
fn repeats(wraps: &[KeyWrap]) -> bool {
    wraps.iter().enumerate().any(|(at, wrap)| {
        wraps[..at].iter().any(|other| {
            other.key_id == wrap.key_id
                && other.recipient == wrap.recipient
                && other.sender.device_id == wrap.sender.device_id
        })
    })
}

#[derive(Clone, Default)]
pub(crate) struct Enrolling {
    /// No account was created yet.
    pub(crate) unborn: bool,
    email: String,
    /// What the account was created with: the same again answers as before.
    created_with: Option<(String, IdentityEntry)>,
    pub(crate) wraps: BTreeMap<SpaceId, Vec<KeyWrap>>,
    pub(crate) requests: BTreeMap<RequestId, SealedEnrollment>,
    pub(crate) replies: BTreeMap<RequestId, SealedEnrollment>,
}

fn field<T: serde::de::DeserializeOwned>(body: &Value, name: &str) -> T {
    serde_json::from_value(body[name].clone()).unwrap()
}

fn rejected() -> Reply {
    Reply::error(422, "rejected")
}

fn done() -> Reply {
    Reply::new(204, "")
}

fn request_id(text: &str) -> RequestId {
    RequestId::new(Uuid::parse_str(text).unwrap())
}

impl State {
    pub(super) fn challenged_account(&self, body: &Value) -> AccountId {
        match body.get("email") {
            None => field(body, "account_id"),
            Some(email) if email == self.enrolling.email.as_str() && !self.enrolling.unborn => {
                self.account_id
            }
            Some(_) => AccountId::new(Uuid::from_u128(0x0bad_0000_0000_4000_8000_0000_0000_0001)),
        }
    }

    /// The routes that need no session.
    pub(super) fn answer_open(&mut self, request: &Request) -> Option<Reply> {
        match (request.method.as_str(), request.segments().as_slice()) {
            ("POST", ["v1", "invites", "check"]) => Some(self.check_invite(request)),
            ("POST", ["v1", "accounts"]) => Some(self.create_account(request)),
            ("PUT", ["v1", "enrollments", id, "request"]) => {
                let sealed: SealedEnrollment = serde_json::from_slice(&request.body).unwrap();
                Some(match self.enrolling.requests.get(&request_id(id)) {
                    Some(held) if *held == sealed => done(),
                    Some(_) => Reply::error(409, "already_exists"),
                    None => {
                        self.enrolling.requests.insert(request_id(id), sealed);
                        done()
                    }
                })
            }
            ("GET", ["v1", "enrollments", id, "reply"]) => {
                Some(held_message(self.enrolling.replies.get(&request_id(id))))
            }
            _ => None,
        }
    }

    pub(super) fn answer_enrollment(&mut self, request: &Request, signer: LoginSigner) -> Reply {
        if !matches!(signer, LoginSigner::ActiveDevice(_)) {
            return Reply::error(403, "not_allowed");
        }

        match (request.method.as_str(), request.segments().as_slice()) {
            ("GET", ["v1", "enrollments", id, "request"]) => {
                held_message(self.enrolling.requests.get(&request_id(id)))
            }
            ("PUT", ["v1", "enrollments", id, "reply"]) => {
                let id = request_id(id);
                let sealed: SealedEnrollment = serde_json::from_slice(&request.body).unwrap();
                if !self.enrolling.requests.contains_key(&id) {
                    return Reply::error(404, "not_found");
                }
                match self.enrolling.replies.get(&id) {
                    Some(held) if *held == sealed => done(),
                    Some(_) => Reply::error(409, "already_exists"),
                    None => {
                        self.enrolling.replies.insert(id, sealed);
                        done()
                    }
                }
            }
            _ => Reply::error(404, "not_found"),
        }
    }

    fn refusal(&self, invite: &str, email: &str) -> Option<Reply> {
        if invite != INVITE {
            Some(Reply::error(403, "invite_invalid"))
        } else if !self.enrolling.unborn && email == self.enrolling.email {
            Some(Reply::error(409, "already_exists"))
        } else {
            None
        }
    }

    fn check_invite(&self, request: &Request) -> Reply {
        let body = request.json();
        let invite: String = field(&body, "invite");
        let email: String = field(&body, "email");

        self.refusal(&invite, &email).unwrap_or_else(done)
    }

    fn create_account(&mut self, request: &Request) -> Reply {
        let body = request.json();
        let invite: String = field(&body, "invite");
        let genesis: IdentityEntry = field(&body, "genesis");
        let account_id: AccountId = field(&body, "account_id");
        let created = Reply::new(
            201,
            serde_json::to_vec(&json!({ "account_id": account_id })).unwrap(),
        );

        if self.enrolling.created_with == Some((invite.clone(), genesis.clone())) {
            return created;
        }
        if let Some(refused) = self.refusal(&invite, &field::<String>(&body, "email")) {
            return refused;
        }
        if !self.enrolling.unborn {
            return Reply::error(403, "invite_invalid");
        }

        let space_id: SpaceId = field(&body, "space_id");
        let entries: Vec<SpaceEntry> = field(&body, "space_entries");
        let wraps: Vec<KeyWrap> = field(&body, "key_wraps");
        let Ok(identity) = IdentityChain::genesis(account_id, &genesis) else {
            return rejected();
        };
        let Ok(chain) = SpaceChain::open(space_id, &entries, &identity) else {
            return rejected();
        };
        let all_recovery = wraps
            .iter()
            .all(|wrap| verify_key_wrap(wrap, &chain, &identity, Reader::Recovery).is_ok());
        if entries.len() != 3 || wraps.len() != 2 || !all_recovery {
            return rejected();
        }

        self.account_id = account_id;
        self.identity = identity;
        self.entries = vec![genesis.clone()];
        let space = ServerSpace {
            feed: Feed::new(&chain),
            chain,
            entries,
            log: Vec::new(),
            envelopes: BTreeMap::new(),
            records_key: 0,
        };
        self.spaces = BTreeMap::from([(space_id, space)]);
        self.enrolling.wraps = BTreeMap::from([(space_id, wraps)]);
        self.enrolling.email = field(&body, "email");
        self.enrolling.created_with = Some((invite, genesis));
        self.enrolling.unborn = false;

        created
    }

    pub(super) fn append_space(
        &mut self,
        request: &Request,
        space_id: SpaceId,
        device: dbflux_sync_protocol::DeviceId,
    ) -> Reply {
        let body = request.json();
        let entry: SpaceEntry = field(&body, "entry");
        let wraps: Vec<KeyWrap> = match body.get("key_wraps") {
            Some(_) => field(&body, "key_wraps"),
            None => Vec::new(),
        };
        let Some(space) = self.spaces.get_mut(&space_id) else {
            return Reply::error(404, "not_found");
        };
        if space.entries.contains(&entry) {
            return done();
        }
        if entry.author.device_id != device {
            return Reply::error(403, "not_allowed");
        }

        let mut chain = space.chain.clone();
        match chain.extend(std::slice::from_ref(&entry), &self.identity) {
            Ok(()) => {}
            Err(dbflux_sync_verify::Error::NotNext { .. }) => {
                return Reply::new(
                    409,
                    serde_json::to_vec(&json!({"error": "head_moved", "head": chain.head()}))
                        .unwrap(),
                );
            }
            Err(_) => return rejected(),
        }

        if let SpaceOp::RetireKey { key_id } = entry.op {
            let under: Vec<_> = space
                .envelopes
                .values()
                .filter(|envelope| envelope.key_id == key_id)
                .map(|envelope| envelope.record_id)
                .collect();
            if !under.is_empty() {
                let body = json!({
                    "error": "key_in_use",
                    "records_left": under.len(),
                    "record_ids": &under[..under.len().min(20)],
                });
                return Reply::new(422, serde_json::to_vec(&body).unwrap());
            }
        }

        let introduced = match entry.op {
            SpaceOp::IntroduceKey { key_id, .. } => Some(key_id),
            _ => None,
        };
        if wraps.iter().any(|wrap| introduced != Some(wrap.key_id)) {
            return rejected();
        }

        let to_recovery = wraps
            .iter()
            .any(|wrap| matches!(wrap.recipient, KeyRecipient::Recovery { .. }));
        if matches!(entry.op, SpaceOp::IntroduceKey { .. }) && !to_recovery {
            return Reply::new(
                422,
                r#"{"error":"recovery_keys_missing","missing_keys":[]}"#,
            );
        }
        if repeats(&wraps)
            || !wraps
                .iter()
                .all(|wrap| accepts(wrap, &chain, &self.identity))
        {
            return rejected();
        }

        space.chain = chain;
        space.entries.push(entry);
        self.store_wraps(space_id, wraps);
        done()
    }

    pub(super) fn put_wraps(
        &mut self,
        request: &Request,
        space_id: SpaceId,
        device: dbflux_sync_protocol::DeviceId,
    ) -> Reply {
        let wraps: Vec<KeyWrap> = field(&request.json(), "key_wraps");
        let chain = &self.spaces[&space_id].chain;

        if wraps.iter().any(|wrap| wrap.sender.device_id != device) {
            return Reply::error(403, "not_allowed");
        }
        if repeats(&wraps)
            || !wraps
                .iter()
                .all(|wrap| accepts(wrap, chain, &self.identity))
        {
            return rejected();
        }
        // Wraps to recovery and to the sender itself count against no quota.
        let to_devices = wraps.iter().any(|wrap| {
            matches!(wrap.recipient, KeyRecipient::Device { device_id, .. } if device_id != device)
        });
        if to_devices && self.limits.wraps_spent {
            return Reply::error(429, "too_many_requests").header("Retry-After", "3000");
        }

        self.store_wraps(space_id, wraps);
        done()
    }

    /// What `POST /v1/identity` asks of `set_recovery` and `revoke_device`:
    /// every key that is not retired keeps a wrap to recovery from a device
    /// that stays, or is given up. Wraps come with `set_recovery` only. Gives
    /// the wraps to store.
    pub(super) fn recovery_wraps(
        &self,
        body: &Value,
        entry: &IdentityEntry,
        device: dbflux_sync_protocol::DeviceId,
    ) -> Result<Vec<(SpaceId, Vec<KeyWrap>)>, Reply> {
        let lists: Vec<Value> = match body.get("key_wraps") {
            Some(_) => field(body, "key_wraps"),
            None => Vec::new(),
        };
        let abandoned: Vec<crate::SpaceKeys> = match body.get("abandoned_keys") {
            Some(_) => field(body, "abandoned_keys"),
            None => Vec::new(),
        };
        match entry.op {
            IdentityOp::SetRecovery { .. } => {}
            IdentityOp::RevokeDevice { .. } if lists.is_empty() => {}
            _ if lists.is_empty() && abandoned.is_empty() => return Ok(Vec::new()),
            _ => return Err(rejected()),
        }

        let mut next = self.identity.clone();
        next.extend(entry).map_err(|error| match error {
            dbflux_sync_verify::Error::NotNext { .. } => moved_identity(self.identity.head()),
            _ => rejected(),
        })?;

        let mut sent: Vec<(SpaceId, Vec<KeyWrap>)> = Vec::new();
        for list in &lists {
            let space_id: SpaceId = field(list, "space_id");
            let wraps: Vec<KeyWrap> = field(list, "key_wraps");
            let Some(space) = self.spaces.get(&space_id) else {
                return Err(Reply::error(404, "not_found"));
            };
            if wraps.iter().any(|wrap| wrap.sender.device_id != device) {
                return Err(Reply::error(403, "not_allowed"));
            }
            let repeated = repeats(&wraps);
            let accepted = wraps
                .iter()
                .all(|wrap| verify_key_wrap(wrap, &space.chain, &next, Reader::Recovery).is_ok());
            if repeated || !accepted || sent.iter().any(|(held, _)| *held == space_id) {
                return Err(rejected());
            }
            sent.push((space_id, wraps));
        }

        let covered = |space_id: &SpaceId, key_id: &KeyId| {
            let stored = self.enrolling.wraps.get(space_id).into_iter().flatten();
            let new = sent
                .iter()
                .filter(|(held, _)| held == space_id)
                .flat_map(|(_, wraps)| wraps);

            stored.chain(new).any(|wrap| {
                wrap.key_id == *key_id
                    && next.revocation(&wrap.sender.device_id).is_none()
                    && matches!(wrap.recipient, KeyRecipient::Recovery { recovery_kem_public, .. }
                        if recovery_kem_public == next.recovery_kem_public())
            })
        };
        for space in &abandoned {
            let Some(held) = self.spaces.get(&space.space_id) else {
                return Err(Reply::error(404, "not_found"));
            };
            let unretired = held.chain.unretired_keys();
            let habit = space.key_ids.iter().any(|key_id| {
                !unretired.iter().any(|(id, _)| id == key_id) || covered(&space.space_id, key_id)
            });
            if habit {
                return Err(rejected());
            }
        }

        let missing: Vec<crate::SpaceKeys> = self
            .spaces
            .iter()
            .filter_map(|(space_id, space)| {
                let key_ids: Vec<KeyId> = space
                    .chain
                    .unretired_keys()
                    .into_iter()
                    .map(|(key_id, _)| key_id)
                    .filter(|key_id| !covered(space_id, key_id))
                    .filter(|key_id| {
                        !abandoned.iter().any(|given| {
                            given.space_id == *space_id && given.key_ids.contains(key_id)
                        })
                    })
                    .collect();

                (!key_ids.is_empty()).then_some(crate::SpaceKeys {
                    space_id: *space_id,
                    key_ids,
                })
            })
            .collect();
        if !missing.is_empty() {
            let body = json!({"error": "recovery_keys_missing", "missing_keys": missing});
            return Err(Reply::new(422, serde_json::to_vec(&body).unwrap()));
        }

        Ok(sent)
    }

    /// The wraps a revoked device sent, and those addressed to it.
    pub(super) fn delete_wraps_of(&mut self, device_id: dbflux_sync_protocol::DeviceId) {
        for held in self.enrolling.wraps.values_mut() {
            held.retain(|wrap| {
                wrap.sender.device_id != device_id
                    && !matches!(wrap.recipient, KeyRecipient::Device { device_id: to, .. }
                        if to == device_id)
            });
        }
    }

    /// One wrap per key, recipient and sender: the first stored stays. A key
    /// and recipient hold those of at most 32 senders.
    pub(crate) fn store_wraps(&mut self, space_id: SpaceId, wraps: Vec<KeyWrap>) {
        let held = self.enrolling.wraps.entry(space_id).or_default();

        for wrap in wraps {
            let same: Vec<_> = held
                .iter()
                .filter(|other| other.key_id == wrap.key_id && other.recipient == wrap.recipient)
                .collect();
            let stored = same
                .iter()
                .any(|other| other.sender.device_id == wrap.sender.device_id);
            if !stored && same.len() < 32 {
                held.push(wrap);
            }
        }
    }

    /// A page of the wraps for `signer`, after the key and sender of `query`.
    pub(super) fn wraps_for(&self, space: &str, query: &str, signer: LoginSigner) -> Reply {
        let space_id = SpaceId::new(Uuid::parse_str(space).unwrap());
        let Some(held) = self.spaces.get(&space_id) else {
            return Reply::error(404, "not_found");
        };
        let mut wraps: Vec<&KeyWrap> = self
            .enrolling
            .wraps
            .get(&space_id)
            .into_iter()
            .flatten()
            .filter(|wrap| match (&wrap.recipient, signer) {
                (KeyRecipient::Device { device_id, .. }, LoginSigner::ActiveDevice(reader)) => {
                    *device_id == reader
                }
                (
                    KeyRecipient::Recovery {
                        recovery_kem_public,
                        ..
                    },
                    LoginSigner::Recovery(_),
                ) => *recovery_kem_public == self.identity.recovery_kem_public(),
                _ => false,
            })
            .filter(|wrap| {
                self.identity.revocation(&wrap.sender.device_id).is_none()
                    && held
                        .chain
                        .unretired_keys()
                        .iter()
                        .any(|(key_id, _)| *key_id == wrap.key_id)
            })
            .collect();

        let at = |wrap: &KeyWrap| (wrap.key_id.to_string(), wrap.sender.device_id.to_string());
        wraps.sort_by_key(|wrap| at(wrap));
        if let Some((key_id, device_id)) = query
            .strip_prefix("after=")
            .and_then(|cursor| cursor.split_once(':'))
        {
            let after = (key_id.to_owned(), device_id.to_owned());
            wraps.retain(|wrap| at(wrap) > after);
        }
        wraps.truncate(WRAPS_PAGE);

        Reply::json(json!({ "key_wraps": wraps }))
    }
}

fn moved_identity(head: Head) -> Reply {
    let body = json!({"error": "head_moved", "head": head});

    Reply::new(409, serde_json::to_vec(&body).unwrap())
}

fn held_message(message: Option<&SealedEnrollment>) -> Reply {
    match message {
        Some(message) => Reply::json(serde_json::to_value(message).unwrap()),
        None => Reply::error(404, "not_found"),
    }
}

/// A wrap the server takes for its own recipient, an active one.
fn accepts(wrap: &KeyWrap, chain: &SpaceChain, identity: &IdentityChain) -> bool {
    let reader = match wrap.recipient {
        KeyRecipient::Device { device_id, .. } => {
            if identity.revocation(&device_id).is_some() {
                return false;
            }
            Reader::Device(device_id)
        }
        KeyRecipient::Recovery { .. } => Reader::Recovery,
    };

    verify_key_wrap(wrap, chain, identity, reader).is_ok()
}
