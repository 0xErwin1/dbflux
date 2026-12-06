use std::collections::BTreeMap;

/// Walks `expression` and lets `on_identifier` replace column-like tokens.
///
/// String literals, numbers and function names are never identifiers, so a
/// column called `total` is not found inside `'total'`, `subtotal` or
/// `total(...)`. Quoted identifiers (`"x"`, `` `x` ``, `[x]`) are passed with
/// `quoted = true` and keep their delimiters.
fn scan(expression: &str, mut on_identifier: impl FnMut(&str, bool) -> Option<String>) -> String {
    let chars: Vec<char> = expression.chars().collect();
    let mut output = String::with_capacity(expression.len());
    let mut index = 0;

    while let Some(&current) = chars.get(index) {
        match current {
            '\'' => {
                let end = string_literal_end(&chars, index);
                output.extend(chars.get(index..end).unwrap_or(&[]));
                index = end;
            }
            '"' | '`' | '[' => {
                let close = if current == '[' { ']' } else { current };
                let end = chars
                    .iter()
                    .skip(index + 1)
                    .position(|&candidate| candidate == close)
                    .map(|offset| index + 1 + offset);
                match end {
                    Some(end) => {
                        let name: String =
                            chars.get(index + 1..end).unwrap_or(&[]).iter().collect();
                        output.push(current);
                        output.push_str(&on_identifier(&name, true).unwrap_or(name));
                        output.push(close);
                        index = end + 1;
                    }
                    None => {
                        output.push(current);
                        index += 1;
                    }
                }
            }
            _ if current.is_alphabetic() || current == '_' => {
                let end = run_end(&chars, index, |c| {
                    c.is_alphanumeric() || c == '_' || c == '$'
                });
                let name: String = chars.get(index..end).unwrap_or(&[]).iter().collect();
                let is_call = chars
                    .iter()
                    .skip(end)
                    .find(|c| !c.is_whitespace())
                    .is_some_and(|&c| c == '(');
                let replacement = if is_call {
                    None
                } else {
                    on_identifier(&name, false)
                };
                output.push_str(&replacement.unwrap_or(name));
                index = end;
            }
            _ if current.is_ascii_digit() => {
                let end = run_end(&chars, index, |c| c.is_alphanumeric() || c == '.');
                output.extend(chars.get(index..end).unwrap_or(&[]));
                index = end;
            }
            _ => {
                output.push(current);
                index += 1;
            }
        }
    }

    output
}

fn run_end(chars: &[char], start: usize, accepts: impl Fn(char) -> bool) -> usize {
    let length = chars
        .iter()
        .skip(start)
        .take_while(|&&candidate| accepts(candidate))
        .count();
    start + length.max(1)
}

fn string_literal_end(chars: &[char], start: usize) -> usize {
    let mut index = start + 1;
    while let Some(&current) = chars.get(index) {
        if current == '\'' {
            if chars.get(index + 1) == Some(&'\'') {
                index += 2;
                continue;
            }
            return index + 1;
        }
        index += 1;
    }
    chars.len()
}

/// Replaces every reference to a key of `renames` with its new name, all at
/// once, so swapping two names works.
pub(super) fn rewrite_identifiers(expression: &str, renames: &BTreeMap<String, String>) -> String {
    scan(expression, |name, quoted| {
        let target = if quoted {
            renames.get(name)
        } else {
            renames
                .iter()
                .find(|(from, _)| from.eq_ignore_ascii_case(name))
                .map(|(_, to)| to)
        }?;
        Some(if quoted || is_plain_identifier(target) {
            target.clone()
        } else {
            format!("\"{target}\"")
        })
    })
}

pub(super) fn mentions_identifier(expression: &str, column: &str) -> bool {
    let mut found = false;
    scan(expression, |name, quoted| {
        found |= if quoted {
            name == column
        } else {
            name.eq_ignore_ascii_case(column)
        };
        None
    });
    found
}

fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_alphabetic() || first == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_' || c == '$')
}
