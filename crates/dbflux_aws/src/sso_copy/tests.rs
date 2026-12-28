use super::*;
use crate::config::CachedAwsConfig;

fn appended_to(previous: &str, written: &str) -> Vec<u8> {
    written
        .strip_prefix(previous)
        .expect("an append")
        .as_bytes()
        .to_vec()
}

#[test]
fn an_undo_keeps_what_another_program_wrote_meanwhile() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let previous = "[default]\nregion = eu-west-1\n";
    let written = format!("{previous}\n[profile dev]\nregion = us-east-1\n");
    fs::write(&path, format!("{written}[profile other]\n")).expect("an outside edit");

    ConfigUndo {
        path: path.clone(),
        created: false,
        appended: appended_to(previous, &written),
    }
    .undo()
    .expect("undone");

    assert_eq!(
        fs::read_to_string(&path).expect("the config"),
        format!("{previous}[profile other]\n")
    );
}

#[test]
fn a_session_profile_is_reflected_with_its_registration_scopes() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    fs::write(
        &path,
        "[sso-session corp]\nsso_registration_scopes = sso:account:access\n",
    )
    .expect("seed");
    let mut cache = CachedAwsConfig::new_with_paths(path, directory.path().join("credentials"));

    assert_eq!(
        cache.profiles()[0].sso_registration_scopes.as_deref(),
        Some("sso:account:access")
    );
}

#[test]
fn an_undo_that_would_orphan_an_outside_line_says_the_section_remains() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let previous = "[default]\nregion = eu-west-1";
    let written = format!("{previous}\n\n[profile dev]\nregion = us-east-1\n");
    let edited = format!("{written}output = json\n");
    fs::write(&path, &edited).expect("an outside edit");

    let failure = ConfigUndo {
        path: path.clone(),
        created: false,
        appended: appended_to(previous, &written),
    }
    .undo()
    .expect_err("the section cannot be removed");

    assert!(failure.to_string().contains("remain"), "{failure}");
    assert_eq!(fs::read_to_string(&path).expect("the config"), edited);
}

#[test]
fn an_undo_keeps_an_outside_section_on_its_own_line() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let previous = "[default]\nregion = eu-west-1";
    let written = format!("{previous}\n\n[profile dev]\nregion = us-east-1\n");
    fs::write(&path, format!("{written}[profile other]\n")).expect("an outside edit");

    ConfigUndo {
        path: path.clone(),
        created: false,
        appended: appended_to(previous, &written),
    }
    .undo()
    .expect("undone");

    assert_eq!(
        fs::read_to_string(&path).expect("the config"),
        format!("{previous}\n[profile other]\n")
    );
}

#[cfg(unix)]
#[test]
fn a_file_of_another_user_or_group_is_not_replaced() {
    use std::os::unix::fs::MetadataExt;

    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    fs::write(&path, "# mine\n").expect("seed");
    let metadata = fs::metadata(&path).expect("metadata");
    let (user, group) = (metadata.uid(), metadata.gid());

    for owner in [(user + 1, group), (user, group + 1)] {
        let failure = crate::config::replace_owned_by(&path, "replaced\n", Some(owner), None)
            .expect_err("the owner would change");
        assert!(
            failure.to_string().contains("another user or group"),
            "{failure}"
        );
        crate::config::check_replaceable(&path, Some(owner)).expect_err("refused before a write");
    }
    assert_eq!(fs::read_to_string(&path).expect("the config"), "# mine\n");
    assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);

    crate::config::replace_owned_by(&path, "replaced\n", Some((user, group)), None)
        .expect("the owner stays");
    assert_eq!(fs::read_to_string(&path).expect("the config"), "replaced\n");
}

const SECTIONS: &str = "[profile dev]\nregion = us-east-1\n";

/// A config read as `read` that another program turned into `now` before the
/// sections are appended.
fn append_after_an_outside_edit(read: &str, now: &str) -> (io::Result<ConfigUndo>, String) {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    fs::write(&path, now).expect("the outside edit");
    let appended = append_sections(&path, &path, Some(read), SECTIONS);
    let content = fs::read_to_string(&path).expect("the config");
    (appended, content)
}

#[test]
fn an_edit_between_the_read_and_the_write_is_kept() {
    let read = "[default]\nregion = eu-west-1\n";
    let now = "[default]\nregion = ap-south-1\n[profile theirs]\n";

    let (appended, content) = append_after_an_outside_edit(read, now);

    appended.expect("appended");
    assert_eq!(content, format!("{now}\n{SECTIONS}"));
}

#[test]
fn the_sections_never_join_a_line_added_meanwhile() {
    let now = "[default]\nregion = eu-west-1\noutput = json";

    let (appended, content) = append_after_an_outside_edit("[default]\nregion = eu-west-1\n", now);

    appended.expect("appended");
    assert_eq!(content, format!("{now}\n{SECTIONS}"));
}

#[test]
fn a_config_that_appeared_meanwhile_is_not_touched() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    fs::write(&path, "# theirs\n").expect("the outside write");

    append_sections(&path, &path, None, SECTIONS).expect_err("it was not there when read");

    assert_eq!(fs::read_to_string(&path).expect("the config"), "# theirs\n");
}

#[test]
fn a_section_another_program_added_too_is_not_accepted() {
    for header in ["[profile dev]", "[profile dev ]", "[Profile dev] # theirs"] {
        let current = format!("{header}\noutput = json\n\n{SECTIONS}");

        assert!(!added_once(&current, SECTIONS), "{header}");
    }
    assert!(added_once(&format!("[default]\n\n{SECTIONS}"), SECTIONS));
}

#[test]
fn a_restore_never_writes_over_a_change_made_after_its_read() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let now = "[default]\n[profile theirs]\n";
    fs::write(&path, now).expect("the outside edit");

    let truncated = truncate_if_unchanged(&path, b"[default]\n[profile dev]\n", 10)
        .expect_err("the file changed");
    assert!(truncated.to_string().contains("remain"), "{truncated}");
    assert_eq!(fs::read_to_string(&path).expect("the config"), now);

    let replaced =
        crate::config::replace_without_backup(&path, "replaced\n", b"[default]\n[profile dev]\n")
            .expect_err("the file changed");
    assert!(replaced.to_string().contains("remain"), "{replaced}");
    assert_eq!(fs::read_to_string(&path).expect("the config"), now);
    assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);
}

#[test]
fn an_undo_removes_a_file_only_the_write_made() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let made = append_sections(&path, &path, None, SECTIONS).expect("made");
    made.undo().expect("undone");
    assert!(!path.exists());

    fs::write(&path, "").expect("an empty config");
    let appended = append_sections(&path, &path, Some(""), SECTIONS).expect("appended");
    appended.undo().expect("undone");
    assert_eq!(fs::read_to_string(&path).expect("the config"), "");
}

#[test]
fn an_undo_reports_an_added_section_whose_header_was_only_respelled() {
    for header in [
        "[profile dev ]",
        "[profile  dev]",
        "[Profile dev]",
        "[profile dev] # theirs",
    ] {
        let directory = tempfile::tempdir().expect("a directory");
        let path = directory.path().join("config");
        let previous = "[default]\n";
        let written = format!("{previous}\n{SECTIONS}");
        let edited = written.replace("[profile dev]", header);
        fs::write(&path, &edited).expect("an outside edit");

        let failure = ConfigUndo {
            path: path.clone(),
            created: false,
            appended: appended_to(previous, &written),
        }
        .undo()
        .expect_err(header);

        assert!(failure.to_string().contains("remain"), "{failure}");
        assert_eq!(fs::read_to_string(&path).expect("the config"), edited);
    }
}

/// The profile list falls back for such a file; a copy must not.
#[test]
fn a_config_the_sdk_cannot_read_takes_no_copy() {
    const CHILD: &str = "DBFLUX_TEST_UNREADABLE_CONFIG";
    const CONFIG: &str = "[default]\n  region = us-east-1\n";
    if std::env::var_os(CHILD).is_some() {
        let fields = [
            ("sso_start_url", "https://example.awsapps.com/start"),
            ("sso_region", "us-east-1"),
            ("sso_account_id", "111111111111"),
            ("sso_role_name", "Admin"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let spec = SsoProfileSpec::from_fields("dev", &fields.into()).expect("fields");

        let refused = place_sso_profile(&spec).map(|_| ()).expect_err("refused");
        assert!(refused.contains("cannot be read"), "{refused}");
        return;
    }
    let home = tempfile::tempdir().expect("a directory");
    let path = home.path().join(".aws/config");
    fs::create_dir(home.path().join(".aws")).expect("the directory");
    fs::write(&path, CONFIG).expect("seed");

    let output = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            "--exact",
            "sso_copy::tests::a_config_the_sdk_cannot_read_takes_no_copy",
        ])
        .env_remove("AWS_CONFIG_FILE")
        .env_remove("AWS_SHARED_CREDENTIALS_FILE")
        .env("HOME", home.path())
        .env("USERPROFILE", home.path())
        .env(CHILD, "1")
        .output()
        .expect("run the child");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}"
    );
    assert_eq!(fs::read_to_string(&path).expect("the config"), CONFIG);
    assert_eq!(
        fs::read_dir(home.path().join(".aws"))
            .expect("list")
            .count(),
        1
    );
}

#[cfg(unix)]
const PARTIAL_WRITE_DIRECTORY: &str = "DBFLUX_TEST_PARTIAL_WRITE";

/// The child runs under a file size limit, so its one write stops part way.
#[cfg(unix)]
#[test]
fn a_partial_write_is_taken_back() {
    let seed = "[default]\nregion = eu-west-1\n";
    if let Some(directory) = std::env::var_os(PARTIAL_WRITE_DIRECTORY) {
        let path = Path::new(&directory).join("config");
        let sections = format!("[profile dev]\nregion = {}\n", "x".repeat(16_384));
        append_sections(&path, &path, Some(seed), &sections).expect_err("the limit");
        return;
    }
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    fs::write(&path, seed).expect("seed");

    let output = std::process::Command::new("bash")
        .args(["-c", "trap '' XFSZ; ulimit -f 4; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().expect("this test binary"))
        .args(["--exact", "sso_copy::tests::a_partial_write_is_taken_back"])
        .env(PARTIAL_WRITE_DIRECTORY, directory.path())
        .output()
        .expect("run under the limit");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}"
    );
    assert_eq!(fs::read_to_string(&path).expect("the config"), seed);
    assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);
}
