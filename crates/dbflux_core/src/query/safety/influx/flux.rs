use dbflux_policy::ExecutionClassification;

use super::{FLUX_RULES, Token, rate_both_readings};

/// Packages that only compute on data already in the query. Any other import
/// can write (`experimental`, `influxdata/influxdb`, `sql`, `kafka`, ...) or
/// reach another host (`http`, `socket`, ...), so it is refused.
const PURE_IMPORTS: &[&str] = &[
    "array",
    "date",
    "dict",
    "influxdata/influxdb/schema",
    "interpolate",
    "json",
    "math",
    "regexp",
    "strings",
    "timezone",
    "types",
];

/// Names that are refused wherever they appear, even without an import.
const REFUSED_WORDS: &[&str] = &[
    "experimental",
    "http",
    "kafka",
    "mqtt",
    "socket",
    "sql",
    "to",
];

/// Strings refused inside `[...]`, which reaches a member by a computed name.
const REFUSED_MEMBERS: &[&str] = &[
    "delete",
    "experimental",
    "http",
    "kafka",
    "mqtt",
    "socket",
    "sql",
    "to",
];

/// Rates Flux. It is a read only when it holds a `from(` source and none of:
/// `to` under any spelling the lexer can see, an import outside
/// [`PURE_IMPORTS`], a `host:` argument, string interpolation, or a member
/// reached through anything but a plain string or number.
pub(crate) fn classify_flux(query: &str) -> ExecutionClassification {
    if query.trim().is_empty() {
        return ExecutionClassification::Metadata;
    }

    rate_both_readings(
        query,
        FLUX_RULES,
        ExecutionClassification::Write,
        classify_tokens,
    )
}

fn classify_tokens(tokens: &[Token]) -> ExecutionClassification {
    if tokens.is_empty() {
        return ExecutionClassification::Metadata;
    }

    if calls_delete(tokens) {
        return ExecutionClassification::Destructive;
    }

    let has_source = tokens.windows(2).any(
        |pair| matches!(pair, [name, open] if name.word() == Some("from") && open.is_symbol('(')),
    );

    let is_pure = has_source
        && !tokens.iter().any(is_refused_token)
        && !has_host_argument(tokens)
        && imports_are_pure(tokens)
        && member_access_is_plain(tokens);

    if is_pure {
        ExecutionClassification::Read
    } else {
        ExecutionClassification::Write
    }
}

fn calls_delete(tokens: &[Token]) -> bool {
    tokens.windows(2).any(
        |pair| matches!(pair, [name, open] if name.word() == Some("delete") && open.is_symbol('(')),
    )
}

fn is_refused_token(token: &Token) -> bool {
    match token {
        Token::Word(word) => REFUSED_WORDS.contains(&word.as_str()),
        Token::Text(content) => content.contains("${"),
        _ => false,
    }
}

/// A quoted label is an argument name too (`"host": ...`). An escaped label
/// may spell `host` in a way not decoded here, so it is refused as well.
fn has_host_argument(tokens: &[Token]) -> bool {
    tokens.windows(2).any(|pair| match pair {
        [Token::Word(name), colon] => name == "host" && colon.is_symbol(':'),
        [Token::Text(label), colon] => {
            colon.is_symbol(':') && (label.contains('\\') || label.to_lowercase() == "host")
        }
        _ => false,
    })
}

/// Every `import` must name one of [`PURE_IMPORTS`], optionally behind an
/// alias.
fn imports_are_pure(tokens: &[Token]) -> bool {
    tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| token.word() == Some("import"))
        .all(|(index, _)| {
            let path = match (tokens.get(index + 1), tokens.get(index + 2)) {
                (Some(Token::Text(path)), _) => path,
                (Some(Token::Word(_)), Some(Token::Text(path))) => path,
                _ => return false,
            };

            PURE_IMPORTS.contains(&path.as_str())
        })
}

/// A `[` that follows a name or a closing bracket reaches a member, as in
/// `r["_value"]`. Only a lone string (not on [`REFUSED_MEMBERS`], no escapes)
/// or number is allowed inside, so the member name cannot be computed.
fn member_access_is_plain(tokens: &[Token]) -> bool {
    tokens.iter().enumerate().all(|(index, token)| {
        let follows_name = index
            .checked_sub(1)
            .and_then(|before| tokens.get(before))
            .is_some_and(|before| {
                matches!(before, Token::Word(_) | Token::Text(_))
                    || before.is_symbol(')')
                    || before.is_symbol(']')
            });

        if !token.is_symbol('[') || !follows_name {
            return true;
        }

        match (tokens.get(index + 1), tokens.get(index + 2)) {
            (Some(Token::Text(member)), Some(close)) if close.is_symbol(']') => {
                !member.contains('\\') && !REFUSED_MEMBERS.contains(&member.to_lowercase().as_str())
            }
            (Some(Token::Number), Some(close)) => close.is_symbol(']'),
            _ => false,
        }
    })
}
