//! The check codes of an enrollment (README "Check codes").

use std::fmt;

use dbflux_sync_protocol::{
    DeviceId, EnrollmentReply, EnrollmentRequest, enrollment::check_code_text,
};
use sha2::{Digest, Sha256};

use crate::{device::DeviceKeys, error::Error};

/// A code the person reads on two devices and compares. It is not a secret.
///
/// It has no equality on purpose: only the person compares two of them.
#[derive(Debug, Clone)]
pub struct CheckCode(String);

impl CheckCode {
    /// The device code, on the active device: of the request it opened.
    pub fn of_request(request: &EnrollmentRequest) -> Result<Self, Error> {
        Self::of(&request.device.check_input()?)
    }

    /// The device code, on the new device: of the keys it generated.
    pub fn of_new_device(keys: &DeviceKeys, device_id: DeviceId) -> Result<Self, Error> {
        Self::of(&keys.entry(device_id).check_input()?)
    }

    /// The account code: of the reply the active device stored, and of the one
    /// the new device opened. A reply that is not valid has none.
    pub fn of_reply(reply: &EnrollmentReply) -> Result<Self, Error> {
        // What is wrong with it would name something inside the sealed message.
        let input = reply.check_input().map_err(|_| Error::EnrollmentMessage)?;

        Self::of(&input)
    }

    fn of(input: &[u8]) -> Result<Self, Error> {
        let digest: [u8; 32] = Sha256::digest(input).into();
        let prefix = digest.first_chunk().ok_or(Error::Derivation)?;

        Ok(Self(check_code_text(prefix)))
    }
}

impl fmt::Display for CheckCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests;
