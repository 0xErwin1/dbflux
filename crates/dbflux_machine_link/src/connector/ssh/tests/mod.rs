use super::*;

mod process;

fn pair(name: &str, value: &str) -> (OsString, OsString) {
    (OsString::from(name), OsString::from(value))
}

#[test]
fn only_the_allowlisted_variables_reach_ssh() {
    let passed = bridge_environment([
        pair("PATH", "/bin"),
        pair("HOME", "/home/me"),
        pair("SSH_AUTH_SOCK", "/run/agent"),
        pair("SSH_ASKPASS", "/tmp/evil"),
        pair("LD_PRELOAD", "/tmp/evil.so"),
        pair("DISPLAY", ":0"),
        pair("LC_ALL", "es_ES.UTF-8"),
    ]);

    let names: Vec<String> = passed
        .iter()
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["PATH", "HOME", "SSH_AUTH_SOCK"]);
}

#[test]
fn windows_variable_names_match_regardless_of_case_and_unix_ones_exactly() {
    let allowed = ["PATH", "SystemRoot"];

    assert!(is_allowed("Path", &allowed, true));
    assert!(is_allowed("SYSTEMROOT", &allowed, true));
    assert!(!is_allowed("Path", &allowed, false));
    assert!(is_allowed("PATH", &allowed, false));
    assert!(!is_allowed("PATHEXT", &allowed, true));
}

#[test]
fn stderr_keeps_the_last_bytes_once_the_limit_is_passed() {
    let mut buffer = Vec::new();

    push_tail(&mut buffer, b"first line\n", 16);
    push_tail(&mut buffer, b"the final diagnostic", 16);

    assert_eq!(buffer, b"final diagnostic");
}

#[test]
fn stderr_below_the_limit_is_kept_whole() {
    let mut buffer = Vec::new();

    push_tail(&mut buffer, b"abc", 16);
    push_tail(&mut buffer, b"def", 16);

    assert_eq!(buffer, b"abcdef");
}
