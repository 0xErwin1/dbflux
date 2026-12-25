//! Signing in, and signing in again when a session ended.

use dbflux_sync_protocol::{Signer, UnsignedLogin};

use super::{Session, SignerKeys};
use crate::{
    client::{ChallengeFor, Client, Token},
    error::{ApiError, ServerFault},
};

impl Session {
    /// A challenge can lapse or be spent, so a refused login is tried once more
    /// with a new one.
    pub fn sign_in(&mut self) -> Result<(), ApiError> {
        self.token = None;
        let token = match self.log_in_once() {
            Err(ApiError::LoginFailed) => self.log_in_once(),
            other => other,
        }?;
        self.token = Some(token);

        Ok(())
    }

    fn log_in_once(&self) -> Result<Token, ApiError> {
        let challenged = self
            .client
            .challenge(&ChallengeFor::Account(self.account_id))?;

        if challenged.account_id != self.account_id {
            return Err(ApiError::Server(ServerFault::Unexpected));
        }

        let signer = match &self.signer {
            SignerKeys::Device { device_id, .. } => Signer::Device {
                device_id: *device_id,
            },
            SignerKeys::Recovery(_) => Signer::Recovery,
        };
        let unsigned = UnsignedLogin {
            account_id: self.account_id,
            signer,
            challenge: challenged.challenge,
        };
        let input = unsigned
            .signature_input(self.client.origin())
            .map_err(|_| ApiError::Request)?;
        let signature = match &self.signer {
            SignerKeys::Device { keys, .. } => keys.sign(&input),
            SignerKeys::Recovery(keys) => keys.sign(&input),
        };

        self.client.log_in(&unsigned.with_signature(signature))
    }

    /// Runs one request, with at most one new login, so that no server can make
    /// a client go round.
    pub(super) fn call<T>(
        &mut self,
        run: impl Fn(&Client, &Token) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let signed_in_now = self.token.is_none();
        let mut result = self.run_signed_in(&run);

        if !signed_in_now && matches!(result, Err(ApiError::SessionEnded)) {
            self.token = None;
            result = self.run_signed_in(&run);
        }

        if matches!(result, Err(ApiError::SessionEnded)) {
            self.token = None;
        }

        result
    }

    fn run_signed_in<T>(
        &mut self,
        run: &impl Fn(&Client, &Token) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        if self.token.is_none() {
            self.sign_in()?;
        }

        let token = self.token.as_ref().ok_or(ApiError::SessionEnded)?;
        run(&self.client, token)
    }
}
