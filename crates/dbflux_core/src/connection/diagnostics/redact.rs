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

    redact_bearer_tokens(&redact_key_values(&without_uri_secrets))
}

/// Authentication schemes that make an `Authorization` value a credential.
const AUTHORIZATION_SCHEMES: &[&str] = &["bearer", "basic", "digest", "negotiate", "ntlm"];

fn is_authorization_key(key: &str) -> bool {
    key.to_ascii_lowercase().ends_with("authorization")
}

fn is_token_character(character: char) -> bool {
    character.is_ascii_alphanumeric()
        || matches!(character, '-' | '.' | '_' | '~' | '+' | '/' | '=')
}

/// Whether `value` (an `Authorization` value, quote already skipped) starts
/// with an authentication scheme followed by its credentials.
fn starts_with_scheme(value: &str) -> bool {
    let value = value.trim_start_matches(['"', '\'']);
    let scheme_end = value
        .find(|character: char| !character.is_ascii_alphabetic())
        .unwrap_or(value.len());

    AUTHORIZATION_SCHEMES.contains(&value[..scheme_end].to_ascii_lowercase().as_str())
        && value[scheme_end..].starts_with(is_horizontal_space)
        && !value[scheme_end..].trim_start().is_empty()
}

/// A bare word after `Bearer` is taken as a token when it has a digit or a
/// token punctuation character, or is long; plain short words ("of" in
/// "bearer of bad news") are prose.
fn looks_like_token(word: &str) -> bool {
    word.chars().any(|character| {
        character.is_ascii_digit() || matches!(character, '-' | '.' | '_' | '~' | '+' | '/' | '=')
    }) || word.len() >= 20
}

/// Redacts the credential in a bare `Bearer <token>`.
fn redact_bearer_tokens(text: &str) -> String {
    let lowercase = text.to_ascii_lowercase();
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut search = 0;

    while let Some(offset) = lowercase[search..].find("bearer") {
        let word_start = search + offset;
        let word_end = word_start + "bearer".len();
        search = word_end;

        let starts_word = text[..word_start]
            .chars()
            .next_back()
            .is_none_or(|character| !character.is_alphanumeric());
        let after_spaces = text[word_end..].trim_start_matches(is_horizontal_space);
        let token_start = text.len() - after_spaces.len();

        if !starts_word || token_start == word_end {
            continue;
        }

        let token_length = after_spaces
            .find(|character: char| !is_token_character(character))
            .unwrap_or(after_spaces.len());
        let token = &after_spaces[..token_length];

        if looks_like_token(token) && !token.eq_ignore_ascii_case(REDACTED) {
            output.push_str(&text[cursor..token_start]);
            output.push_str(REDACTED);
            cursor = token_start + token_length;
            search = cursor;
        }
    }

    output.push_str(&text[cursor..]);
    output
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

/// Whether `text` begins a `key=` pair, which is what makes a `&` a separator
/// instead of part of a value.
fn starts_pair(text: &str) -> bool {
    let key_length = text
        .find(|character: char| !is_key_character(character))
        .unwrap_or(text.len());

    key_length > 0 && text[key_length..].starts_with('=')
}

/// Where an unquoted value ends is a guess: whitespace and `;` end it, and a
/// `&` ends it only before a new `key=` pair.
fn value_end(value: &str) -> usize {
    match value.chars().next() {
        Some(quote @ ('"' | '\'')) => quoted_end(value, quote),
        _ => value
            .char_indices()
            .find(|(index, character)| {
                character.is_whitespace()
                    || *character == ';'
                    || (*character == '&' && starts_pair(&value[index + 1..]))
            })
            .map_or(value.len(), |(index, _)| index),
    }
}

/// An `Authorization` credential runs to the end of its line when unquoted,
/// because the scheme and the token are separated by a space.
fn authorization_end(value: &str) -> usize {
    match value.chars().next() {
        Some(quote @ ('"' | '\'')) => quoted_end(value, quote),
        _ => value.find(['\r', '\n']).unwrap_or(value.len()),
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
        let before_separator = text[..separator].trim_end_matches(is_horizontal_space);
        let key_end = before_separator
            .strip_suffix(['"', '\''])
            .unwrap_or(before_separator)
            .len();
        let key_start = text[cursor..key_end.max(cursor)]
            .char_indices()
            .rev()
            .take_while(|(_, character)| is_key_character(*character))
            .last()
            .map_or(key_end, |(index, _)| cursor + index);
        let key = &text[key_start..key_end];
        let after_separator = separator + 1;
        let value_start = after_separator
            + text[after_separator..]
                .find(|character: char| !is_horizontal_space(character))
                .unwrap_or(text.len() - after_separator);
        let is_authorization = key_start < key_end
            && is_authorization_key(key)
            && starts_with_scheme(&text[value_start..]);
        let is_secret = is_authorization || (key_start < key_end && is_secret_key(key));

        if !is_secret && !is_equals {
            search = separator + 1;
            continue;
        }

        let length = if is_authorization {
            authorization_end(&text[value_start..])
        } else {
            value_end(&text[value_start..])
        };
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
