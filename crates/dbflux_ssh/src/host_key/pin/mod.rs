//! The pinned host key a caller supplies as a connection setting.
//!
//! A pin is the `SHA256:<base64>` fingerprint `ssh-keygen -lf` prints. It is
//! validated where the setting is read, so a malformed value refuses the
//! connection with the setting's name instead of surfacing later as a host-key
//! mismatch against a fingerprint nobody can match.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;

use super::normalize_fingerprint;

const FINGERPRINT_PREFIX: &str = "SHA256:";
const DIGEST_LENGTH: usize = 32;

/// A pin setting whose value is not an SSH host-key fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidHostKeyPin {
    /// The connection setting that carried the value.
    pub key: String,
    /// The value, as written.
    pub value: String,
}

impl std::fmt::Display for InvalidHostKeyPin {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "the connection setting '{}' must be an SSH host-key fingerprint in the form \
             SHA256:<43 base64 characters>, as printed by `ssh-keygen -lf`, but it is '{}'",
            self.key, self.value
        )
    }
}

impl std::error::Error for InvalidHostKeyPin {}

/// Validates the value of the pin setting `key` and returns the pin in its
/// canonical `SHA256:<base64-nopad>` form.
///
/// Surrounding whitespace and a lowercase `sha256:` prefix are tolerated, as
/// they are when the pin is compared. The payload must be the unpadded
/// standard-alphabet base64 of a 32-byte digest, in its canonical spelling,
/// because the pin is later compared as an exact string.
pub fn parse_host_key_pin(key: &str, value: &str) -> Result<String, InvalidHostKeyPin> {
    let invalid = || InvalidHostKeyPin {
        key: key.to_string(),
        value: value.to_string(),
    };

    let normalized = normalize_fingerprint(value);
    let payload = normalized
        .strip_prefix(FINGERPRINT_PREFIX)
        .ok_or_else(invalid)?;
    let digest = STANDARD_NO_PAD.decode(payload).map_err(|_| invalid())?;

    if digest.len() != DIGEST_LENGTH || STANDARD_NO_PAD.encode(&digest) != payload {
        return Err(invalid());
    }

    Ok(normalized)
}

#[cfg(test)]
mod tests;
