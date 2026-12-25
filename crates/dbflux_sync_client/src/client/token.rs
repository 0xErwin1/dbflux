use std::fmt;

use zeroize::Zeroizing;

/// A session token. It stays in memory and travels only as a sensitive header.
#[derive(Clone)]
pub(crate) struct Token(pub(crate) Zeroizing<String>);

impl Token {
    /// A token is visible ASCII: anything else is not kept, or every later
    /// request would fail on it.
    pub(crate) fn parse(text: String) -> Option<Self> {
        let text = Zeroizing::new(text);
        let valid = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_graphic());

        valid.then(|| Self(text))
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Token(redacted)")
    }
}
