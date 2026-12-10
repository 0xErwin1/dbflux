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

fn is_horizontal_space(character: char) -> bool {
    matches!(character, ' ' | '\t')
}

/// Length of the quoted value at the start of `value`, including both quotes.
/// A backslash escapes the next character and a doubled quote stays inside
/// the value; an unterminated quote runs to the end.
fn quoted_end(value: &str, quote: char) -> usize {
    let mut characters = value.char_indices().skip(1).peekable();

    while let Some((index, character)) = characters.next() {
        if character == '\\' {
            characters.next();
        } else if character == quote {
            if matches!(characters.peek(), Some((_, next)) if *next == quote) {
                characters.next();
            } else {
                return index + quote.len_utf8();
            }
        }
    }

    value.len()
}

fn value_end(value: &str) -> usize {
    match value.chars().next() {
        Some(quote @ ('"' | '\'')) => quoted_end(value, quote),
        _ => value
            .find(|character: char| character.is_whitespace() || matches!(character, '&' | ';'))
            .unwrap_or(value.len()),
    }
}

/// Redacts `key=value` and `key: value` pairs whose key names a secret.
/// Whitespace may surround the separator, and quoted values that are kept are
/// scanned again for nested pairs.
fn redact_key_values(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut search = 0;

    while let Some(offset) = text[search..].find(['=', ':']) {
        let separator = search + offset;
        let is_equals = text[separator..].starts_with('=');
        let key_end = text[..separator]
            .trim_end_matches(is_horizontal_space)
            .len();
        let key_start = text[cursor..key_end.max(cursor)]
            .char_indices()
            .rev()
            .take_while(|(_, character)| is_key_character(*character))
            .last()
            .map_or(key_end, |(index, _)| cursor + index);
        let is_secret = key_start < key_end && is_secret_key(&text[key_start..key_end]);

        if !is_secret && !is_equals {
            search = separator + 1;
            continue;
        }

        let after_separator = separator + 1;
        let value_start = after_separator
            + text[after_separator..]
                .find(|character: char| !is_horizontal_space(character))
                .unwrap_or(text.len() - after_separator);
        let length = value_end(&text[value_start..]);
        let value = &text[value_start..value_start + length];

        output.push_str(&text[cursor..value_start]);

        if length > 0 && is_secret {
            output.push_str(REDACTED);
        } else if let Some(quote @ ('"' | '\'')) = value.chars().next() {
            let closed = value.len() > 1
                && quoted_end(value, quote) == value.len()
                && value.ends_with(quote);
            let inner_end = if closed { value.len() - 1 } else { value.len() };

            output.push(quote);
            output.push_str(&redact_key_values(&value[1..inner_end]));
            output.push_str(&value[inner_end..]);
        } else {
            output.push_str(value);
        }

        cursor = value_start + length;
        search = cursor;
    }

    output.push_str(&text[cursor..]);
    output
}
