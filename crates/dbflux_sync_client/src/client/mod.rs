//! The transport and the routes that need no session.

mod limits;
mod token;
mod transport;
mod wire;

#[cfg(test)]
mod tests;

use dbflux_sync_protocol::{AccountId, Login, RequestId, SealedEnrollment};
use reqwest::Method;
use serde::Deserialize;
use zeroize::Zeroizing;

use crate::error::ApiError;

pub(crate) use limits::*;
pub(crate) use token::Token;
pub(crate) use transport::Call;
pub use transport::Client;
pub(crate) use wire::*;
pub use wire::{ChallengeFor, Challenged, Device, Heads, IdentityAppend, NewAccount, SpaceWraps};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionAnswer {
    token: String,
    #[serde(rename = "expires_at_ms")]
    _expires_at_ms: i64,
}

impl Client {
    /// Whether the server would create the account now.
    pub fn check_invite(&self, invite: &str, email: &str) -> Result<(), ApiError> {
        let body = InviteCheck { invite, email };
        self.send_empty(Call::new(Method::POST, "/v1/invites/check").body(&body)?)
    }

    pub fn create_account(&self, account: &NewAccount<'_>) -> Result<AccountId, ApiError> {
        let call = Call::new(Method::POST, "/v1/accounts").body(account)?;
        self.send::<Created>(call.limit(SMALL))
            .map(|created| created.account_id)
    }

    pub fn challenge(&self, whom: &ChallengeFor<'_>) -> Result<Challenged, ApiError> {
        let call = Call::new(Method::POST, "/v1/challenges").body(whom)?;
        self.send(call.limit(SMALL))
    }

    pub(crate) fn log_in(&self, login: &Login) -> Result<Token, ApiError> {
        let call = Call::new(Method::POST, "/v1/sessions").body(login)?;
        self.send::<SessionAnswer>(call.limit(SMALL))
            .map(|answer| Token(Zeroizing::new(answer.token)))
    }

    pub fn put_enrollment_request(&self, request: &SealedEnrollment) -> Result<(), ApiError> {
        let path = format!("/v1/enrollments/{}/request", request.request_id);
        self.send_empty(Call::new(Method::PUT, path).body(request)?)
    }

    pub fn enrollment_reply(&self, request_id: RequestId) -> Result<SealedEnrollment, ApiError> {
        let path = format!("/v1/enrollments/{request_id}/reply");
        self.send(Call::new(Method::GET, path).limit(ENROLLMENT_REPLY))
    }
}
