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

use crate::error::{ApiError, ServerFault};

pub(crate) use limits::*;
pub(crate) use token::Token;
pub use transport::Client;
pub(crate) use transport::{Call, read};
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
        let created = self.send::<Created>(call.limit(SMALL))?;

        if created.account_id != account.account_id {
            return Err(ApiError::Server(ServerFault::Unexpected));
        }

        Ok(created.account_id)
    }

    pub fn challenge(&self, whom: &ChallengeFor<'_>) -> Result<Challenged, ApiError> {
        let call = Call::new(Method::POST, "/v1/challenges").body(whom)?;
        self.send(call.limit(SMALL))
    }

    pub(crate) fn log_in(&self, login: &Login) -> Result<Token, ApiError> {
        let call = Call::new(Method::POST, "/v1/sessions").body(login)?;
        let answer = self.send::<SessionAnswer>(call.limit(SMALL))?;

        Token::parse(answer.token).ok_or(ApiError::Server(ServerFault::Unexpected))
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
