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
