use super::*;
use crate::config::CachedAwsConfig;

#[test]
fn an_undo_keeps_what_another_program_wrote_meanwhile() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("config");
    let previous = "[default]\nregion = eu-west-1\n";
    let written = format!("{previous}\n[profile dev]\nregion = us-east-1\n");
    fs::write(&path, format!("{written}[profile other]\n")).expect("an outside edit");

    ConfigUndo {
        path: path.clone(),
        previous: Some(previous.to_string()),
        written,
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
        previous: Some(previous.to_string()),
        written: written.clone(),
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
        previous: Some(previous.to_string()),
        written,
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
        let failure = crate::config::replace_owned_by(&path, "replaced\n", Some(owner))
            .expect_err("the owner would change");
        assert!(
            failure.to_string().contains("another user or group"),
            "{failure}"
        );
    }
    assert_eq!(fs::read_to_string(&path).expect("the config"), "# mine\n");
    assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);

    crate::config::replace_owned_by(&path, "replaced\n", Some((user, group)))
        .expect("the owner stays");
    assert_eq!(fs::read_to_string(&path).expect("the config"), "replaced\n");
}
