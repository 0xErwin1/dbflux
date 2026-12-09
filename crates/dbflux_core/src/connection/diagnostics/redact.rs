use crate::redact_uri_credentials;

pub(super) const REDACTED: &str = "[REDACTED]";

/// Identifier fragments that mark a `key=value` pair as secret.
const SECRET_KEY_FRAGMENTS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "private_key",
    "credential",
];

/// Removes credentials from free text: URI passwords and secret parameters
/// (via `redact_uri_credentials`), then bare `key=value` pairs whose key names
/// a secret. Values may be quoted.
pub fn redact_text(text: &str) -> String {
    let (without_uri_secrets, _) = redact_uri_credentials(text, REDACTED);

    redact_key_values(&without_uri_secrets)
}

fn is_key_character(character: char) -> bool {
    character.is_alphanumeric() || matches!(character, '_' | '-' | '.')
}

fn is_secret_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();

    SECRET_KEY_FRAGMENTS
        .iter()
        .any(|fragment| key.contains(fragment))
}

fn value_end(value: &str) -> usize {
    match value.chars().next() {
        Some(quote @ ('"' | '\'')) => value[1..]
            .find(quote)
            .map_or(value.len(), |length| length + 2),
        _ => value
            .find(|character: char| character.is_whitespace() || matches!(character, '&' | ';'))
            .unwrap_or(value.len()),
    }
}

fn redact_key_values(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;

    while let Some(offset) = text[cursor..].find('=') {
        let equals = cursor + offset;
        let key_start = text[cursor..equals]
            .char_indices()
            .rev()
            .take_while(|(_, character)| is_key_character(*character))
            .last()
            .map_or(equals, |(index, _)| cursor + index);
        let value_start = equals + 1;
        let length = value_end(&text[value_start..]);

        output.push_str(&text[cursor..value_start]);

        if length > 0 && is_secret_key(&text[key_start..equals]) {
            output.push_str(REDACTED);
        } else {
            output.push_str(&text[value_start..value_start + length]);
        }

        cursor = value_start + length;
    }

    output.push_str(&text[cursor..]);
    output
}
