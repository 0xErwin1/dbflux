use std::fmt;

use zeroize::Zeroizing;

/// A session token. It stays in memory and travels only as a sensitive header.
#[derive(Clone)]
pub(crate) struct Token(pub(crate) Zeroizing<String>);

impl fmt::Debug for Token {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Token(redacted)")
    }
}
