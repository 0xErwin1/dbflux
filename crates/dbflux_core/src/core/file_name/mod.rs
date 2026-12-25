//! Turning a name that came from outside (an object key, a table name) into a
//! single file name component. The rules of every platform apply everywhere,
//! because a file written on one is often read on another.

/// `name` as one file name component: path separators, `:` and control
/// characters become `_`, trailing dots and spaces are dropped, and a Windows
/// device name gets a `_` prefix. `fallback` stands in when nothing is left.
pub fn safe_file_name(name: &str, fallback: &str) -> String {
    let replaced: String = name
        .chars()
        .map(|character| match character {
            '/' | '\\' | ':' => '_',
            character if character.is_control() => '_',
            character => character,
        })
        .collect();

    let trimmed = replaced.trim_end_matches(['.', ' ']);

    if trimmed.is_empty() {
        fallback.to_string()
    } else if is_windows_device(trimmed) {
        format!("_{trimmed}")
    } else {
        trimmed.to_string()
    }
}

/// [`safe_file_name`] for a file that is handed to another program, which may
/// pass the name through a shell: shell metacharacters become `_` as well.
pub fn safe_launch_file_name(name: &str, fallback: &str) -> String {
    let without_metacharacters =
        name.replace(['&', '|', '<', '>', '^', '%', '!', '"', '`', '$', ';'], "_");

    safe_file_name(&without_metacharacters, fallback)
}

/// Whether Windows takes `name` for a device, which it does whatever extension
/// follows it.
pub fn is_windows_device(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or(name)
        .trim_end_matches(' ')
        .to_ascii_uppercase();

    if matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) {
        return true;
    }

    stem.strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
        .is_some_and(|port| {
            let mut characters = port.chars();

            matches!(
                (characters.next(), characters.next()),
                (Some('0'..='9' | '\u{b9}' | '\u{b2}' | '\u{b3}'), None)
            )
        })
}

#[cfg(test)]
mod tests;
