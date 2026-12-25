use dbflux_sync_protocol::{
    Commit, CommitPush, IdentityEntry, KeyWrap, RecordEnvelope, RecordId, RequestId,
    SealedEnrollment, SpaceEntry, SpaceId,
};
use reqwest::Method;

use super::Session;
use crate::{
    client::*,
    error::{ApiError, ServerFault},
};

/// A space at every limit of a server has 32 pages of wraps for one reader: 32
/// senders for each of 1 000 keys.
const MAX_WRAP_PAGES: usize = 100;

impl Session {
    fn get<T: serde::de::DeserializeOwned>(
        &mut self,
        path: String,
        limit: usize,
    ) -> Result<T, ApiError> {
        self.call(|client, token| {
            client.send(
                Call::new(Method::GET, path.clone())
                    .token(token)
                    .limit(limit),
            )
        })
    }

    fn write(
        &mut self,
        method: Method,
        path: String,
        body: &impl serde::Serialize,
    ) -> Result<(), ApiError> {
        self.call(|client, token| {
            client.send_empty(
                Call::new(method.clone(), path.clone())
                    .token(token)
                    .body(body)?,
            )
        })
    }

    /// Ends the session, if there is one.
    pub fn end(&mut self) -> Result<(), ApiError> {
        let Some(token) = self.token.take() else {
            return Ok(());
        };
        let call = Call::new(Method::DELETE, "/v1/sessions/current").token(&token);

        self.client.send_empty(call)
    }

    pub fn heads(&mut self) -> Result<Heads, ApiError> {
        self.get("/v1/heads".to_owned(), HEADS)
    }

    /// One page of the identity chain: the entries after `after`.
    pub fn identity_entries(&mut self, after: u64) -> Result<Vec<IdentityEntry>, ApiError> {
        self.get::<IdentityPage>(format!("/v1/identity?after={after}"), IDENTITY_PAGE)
            .map(|page| page.entries)
    }

    pub fn append_identity(&mut self, append: &IdentityAppend<'_>) -> Result<(), ApiError> {
        self.write(Method::POST, "/v1/identity".to_owned(), append)
    }

    pub fn devices(&mut self) -> Result<Vec<Device>, ApiError> {
        self.get::<Devices>("/v1/devices".to_owned(), DEVICES)
            .map(|answer| answer.devices)
    }

    pub fn enrollment_request(
        &mut self,
        request_id: RequestId,
    ) -> Result<SealedEnrollment, ApiError> {
        self.get(format!("/v1/enrollments/{request_id}/request"), SMALL)
    }

    pub fn put_enrollment_reply(&mut self, reply: &SealedEnrollment) -> Result<(), ApiError> {
        let path = format!("/v1/enrollments/{}/reply", reply.request_id);
        self.write(Method::PUT, path, reply)
    }

    pub fn space_entries(
        &mut self,
        space_id: SpaceId,
        after: u64,
    ) -> Result<Vec<SpaceEntry>, ApiError> {
        let path = format!("/v1/spaces/{space_id}/entries?after={after}");
        self.get::<SpacePage>(path, SPACE_PAGE)
            .map(|page| page.entries)
    }

    /// `key_wraps` only with `introduce_key`.
    pub fn append_space_entry(
        &mut self,
        space_id: SpaceId,
        entry: &SpaceEntry,
        key_wraps: &[KeyWrap],
    ) -> Result<(), ApiError> {
        let path = format!("/v1/spaces/{space_id}/entries");
        self.write(Method::POST, path, &SpaceAppend { entry, key_wraps })
    }

    /// The wraps addressed to whoever signed the login, not verified. Every
    /// page is read, up to a bound that no honest server reaches.
    pub fn key_wraps(&mut self, space_id: SpaceId) -> Result<Vec<KeyWrap>, ApiError> {
        let mut wraps = Vec::new();
        let mut last = None;

        for _ in 0..MAX_WRAP_PAGES {
            let cursor = last
                .map(|(key_id, device_id)| format!("?after={key_id}:{device_id}"))
                .unwrap_or_default();
            let path = format!("/v1/spaces/{space_id}/key-wraps{cursor}");
            let page = self.get::<Wraps>(path, KEY_WRAPS)?.key_wraps;
            if page.is_empty() {
                return Ok(wraps);
            }

            // A page ends further on, so that no server keeps the reader going
            // in circles.
            let end = page.last().map(|wrap| (wrap.key_id, wrap.sender.device_id));
            if page.len() > WRAPS_PAGE_ITEMS || end <= last {
                return Err(ApiError::Server(ServerFault::Unexpected));
            }
            last = end;
            // No reader accepts the others, and only these have a bounded size.
            wraps.extend(page.into_iter().filter(|wrap| wrap.validate().is_ok()));
        }

        Err(ApiError::Server(ServerFault::AnswerTooLarge))
    }

    pub fn put_key_wraps(
        &mut self,
        space_id: SpaceId,
        key_wraps: &[KeyWrap],
    ) -> Result<(), ApiError> {
        let path = format!("/v1/spaces/{space_id}/key-wraps");
        self.write(Method::POST, path, &WrapsBody { key_wraps })
    }

    /// One page of the record feed: the commits after `after`.
    pub fn commits(&mut self, space_id: SpaceId, after: u64) -> Result<Vec<Commit>, ApiError> {
        let path = format!("/v1/spaces/{space_id}/commits?after={after}");
        self.get::<CommitPage>(path, COMMIT_PAGE)
            .map(|page| page.commits)
    }

    pub fn push(&mut self, space_id: SpaceId, push: &CommitPush) -> Result<(), ApiError> {
        let path = format!("/v1/spaces/{space_id}/commits");
        self.write(Method::POST, path, push)
    }

    /// Envelopes as the server holds them, not verified: see
    /// [`Replica::envelopes`](crate::Replica::envelopes). At most 256 ids.
    pub fn read_envelopes(
        &mut self,
        space_id: SpaceId,
        record_ids: &[RecordId],
    ) -> Result<Vec<RecordEnvelope>, ApiError> {
        let path = format!("/v1/spaces/{space_id}/envelopes/read");
        let body = ReadEnvelopes { record_ids };

        self.call(|client, token| {
            let call = Call::new(Method::POST, path.clone())
                .token(token)
                .limit(ENVELOPES);
            client.send::<Records>(call.body(&body)?)
        })
        .map(|answer| answer.records)
    }
}
