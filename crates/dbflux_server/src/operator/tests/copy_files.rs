//! The files a profile names by path travel as content (C5): the copy keeps
//! the content in the store, the profile keeps a store reference and no path
//! of the desktop, and a path the operator deliberately names on the server
//! is accepted only when the server can trust the file.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use dbflux_core::{
    CarriedFileKind, ConnectionProfile, DbConfig, SshAuthMethod, SshTunnelConfig, ValueRef,
};
use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

use crate::daemon::carried::local_path::DaemonDirectories;
use crate::operator::copy::{normalize_copied_profile, normalize_with_inline_access};
use crate::operator::inline_access::InlineAccess;
use crate::store::STORE_PROVIDER_ID;

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n";
const PRIVATE_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEplanted\n-----END PRIVATE KEY-----\n";
const SSH_KEY: &str = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaHBsYW50ZWQ=\n-----END OPENSSH PRIVATE KEY-----\n";

fn secret(kind: CarriedFileKind, value: &str) -> OperatorSecret {
    OperatorSecret {
        field: kind.secret_name().to_string(),
        value: SecretValue::new(value),
    }
}

fn tunnel(key_path: Option<&str>) -> SshTunnelConfig {
    SshTunnelConfig {
        host: "bastion.example.com".to_string(),
        port: 22,
        user: "op".to_string(),
        auth_method: SshAuthMethod::PrivateKey {
            key_path: key_path.map(PathBuf::from),
        },
        ssh_config_host: None,
    }
}

fn postgres_with_desktop_files() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
    for (kind, path) in [
        (CarriedFileKind::TlsRootCa, "/desktop/pki/root"),
        (CarriedFileKind::TlsClientCert, "/desktop/pki/client-cert"),
        (CarriedFileKind::TlsClientKey, "/desktop/pki/client-secret"),
    ] {
        assert!(
            profile
                .config
                .set_carried_file_path(kind, Some(path.to_string()))
        );
    }
    profile
}

fn mysql_with_desktop_files() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_mysql());
    assert!(profile.config.set_carried_file_path(
        CarriedFileKind::TlsRootCa,
        Some("/desktop/pki/root".to_string())
    ));
    profile
}

fn reason(result: Result<crate::operator::copy::NormalizedCopy, String>) -> String {
    match result {
        Ok(_) => panic!("expected the copy to be refused"),
        Err(reason) => reason,
    }
}

#[test]
fn each_tls_path_field_carries_its_content_and_the_stored_profile_has_no_desktop_path() {
    let normalized = normalize_copied_profile(
        postgres_with_desktop_files(),
        vec![
            secret(CarriedFileKind::TlsRootCa, CERTIFICATE),
            secret(CarriedFileKind::TlsClientCert, CERTIFICATE),
            secret(CarriedFileKind::TlsClientKey, PRIVATE_KEY),
        ],
        None,
    )
    .expect("content for every named file is accepted");

    for kind in [
        CarriedFileKind::TlsRootCa,
        CarriedFileKind::TlsClientCert,
        CarriedFileKind::TlsClientKey,
    ] {
        assert_eq!(
            normalized.profile.config.carried_file_path(kind),
            None,
            "{kind:?} keeps no path of the desktop"
        );
        let reference = normalized
            .profile
            .value_refs
            .get(kind.secret_name())
            .unwrap_or_else(|| panic!("{kind:?} keeps a store reference"));
        match reference {
            ValueRef::Secret {
                provider, locator, ..
            } => {
                assert_eq!(provider, STORE_PROVIDER_ID);
                assert_eq!(
                    locator,
                    &format!("{}/{}", normalized.profile.id, kind.secret_name())
                );
            }
            other => panic!("expected a store reference, got {other:?}"),
        }
        assert!(
            normalized
                .store_entries
                .iter()
                .any(|entry| entry.name == kind.secret_name()),
            "{kind:?} is written to the store"
        );
    }
}

#[test]
fn the_mysql_root_ca_travels_the_same_way() {
    let normalized = normalize_copied_profile(
        mysql_with_desktop_files(),
        vec![secret(CarriedFileKind::TlsRootCa, CERTIFICATE)],
        None,
    )
    .expect("accepted");

    assert_eq!(
        normalized
            .profile
            .config
            .carried_file_path(CarriedFileKind::TlsRootCa),
        None
    );
    assert!(normalized.profile.value_refs.contains_key("tls_root_ca"));
}

#[test]
fn an_ssh_private_key_travels_as_content_and_its_path_is_dropped() {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
    profile
        .config
        .assign_ssh_tunnel(Some(tunnel(Some("/desktop/ssh/identity"))), None);

    let normalized = normalize_copied_profile(
        profile,
        vec![secret(CarriedFileKind::SshPrivateKey, SSH_KEY)],
        None,
    )
    .expect("the key's content is accepted");

    let tunnel = normalized
        .profile
        .config
        .ssh_tunnel()
        .expect("inline tunnel");
    assert_eq!(tunnel.private_key_path(), None);
    assert!(
        normalized
            .profile
            .value_refs
            .contains_key("ssh_private_key")
    );
    assert!(
        normalized
            .store_entries
            .iter()
            .any(|entry| entry.name == "ssh_private_key")
    );
}

#[test]
fn a_desktop_path_without_content_is_refused_naming_the_field_and_how_to_fix_it() {
    let reason = reason(normalize_copied_profile(
        mysql_with_desktop_files(),
        vec![],
        None,
    ));

    assert!(reason.contains("tls_root_ca"), "{reason}");
    assert!(reason.contains("/desktop/pki/root"), "{reason}");
    assert!(reason.contains("does not exist on this server"), "{reason}");
}

#[test]
fn an_ssh_key_path_without_content_is_refused_like_a_tls_path() {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
    profile
        .config
        .assign_ssh_tunnel(Some(tunnel(Some("/desktop/ssh/identity"))), None);

    let reason = reason(normalize_copied_profile(profile, vec![], None));

    assert!(reason.contains("ssh_private_key"), "{reason}");
    assert!(reason.contains("does not exist on this server"), "{reason}");
}

#[test]
fn a_relative_or_home_relative_path_is_refused_as_a_path_of_the_desktop() {
    for path in ["certs/root", "~/certs/root"] {
        let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
        profile
            .config
            .set_carried_file_path(CarriedFileKind::TlsRootCa, Some(path.to_string()));

        let reason = reason(normalize_copied_profile(profile, vec![], None));

        assert!(reason.contains("not an absolute path"), "{path}: {reason}");
    }
}

#[test]
fn content_that_is_not_pem_text_is_refused_and_never_echoed() {
    let planted = "planted-not-pem-7731";
    let reason = reason(normalize_copied_profile(
        mysql_with_desktop_files(),
        vec![secret(CarriedFileKind::TlsRootCa, planted)],
        None,
    ));

    assert!(reason.contains("tls_root_ca"), "{reason}");
    assert!(reason.contains("PEM"), "{reason}");
    assert!(!reason.contains(planted), "{reason}");
}

#[test]
fn an_empty_file_is_refused() {
    let reason = reason(normalize_copied_profile(
        mysql_with_desktop_files(),
        vec![secret(CarriedFileKind::TlsRootCa, "")],
        None,
    ));

    assert!(reason.contains("tls_root_ca"), "{reason}");
}

#[test]
fn content_for_a_file_the_profile_has_no_place_for_is_refused() {
    let key_for_password_tunnel = {
        let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
        let mut password_tunnel = tunnel(None);
        password_tunnel.auth_method = SshAuthMethod::Password;
        profile
            .config
            .assign_ssh_tunnel(Some(password_tunnel), None);
        normalize_copied_profile(
            profile,
            vec![
                secret(CarriedFileKind::SshPrivateKey, SSH_KEY),
                OperatorSecret {
                    field: "ssh_secret".to_string(),
                    value: SecretValue::new("pw"),
                },
            ],
            None,
        )
    };
    assert!(
        reason(key_for_password_tunnel).contains("ssh_private_key"),
        "a key for a password tunnel binds to nothing"
    );

    let key_without_tunnel = normalize_copied_profile(
        ConnectionProfile::new("copied", DbConfig::default_postgres()),
        vec![secret(CarriedFileKind::SshPrivateKey, SSH_KEY)],
        None,
    );
    assert!(reason(key_without_tunnel).contains("ssh_private_key"));
}

#[test]
fn content_over_the_stores_limit_is_refused_before_anything_is_written() {
    let big = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        "A".repeat(dbflux_core::MAX_CARRIED_FILE_BYTES)
    );
    let reason = reason(normalize_copied_profile(
        mysql_with_desktop_files(),
        vec![secret(CarriedFileKind::TlsRootCa, &big)],
        None,
    ));

    assert!(reason.contains("tls_root_ca"), "{reason}");
    assert!(reason.contains("bytes"), "{reason}");
}

// --- a path the operator deliberately names on the server ---------------------

struct ServerFiles {
    directory: tempfile::TempDir,
}

impl ServerFiles {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("scratch directory");
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
            .expect("private directory");
        Self { directory }
    }

    fn file(&self, name: &str, mode: u32) -> PathBuf {
        let path = self.directory.path().join(name);
        std::fs::write(&path, CERTIFICATE).expect("write the file");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
            .expect("set the mode");
        path
    }
}

fn naming(kind: CarriedFileKind, path: &Path) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
    assert!(
        profile
            .config
            .set_carried_file_path(kind, Some(path.to_str().expect("utf-8 path").to_string()))
    );
    profile
}

#[test]
fn a_server_local_path_owned_by_the_daemon_and_not_writable_by_others_is_kept() {
    let files = ServerFiles::new();
    let root = files.file("root-ca", 0o644);

    let normalized =
        normalize_copied_profile(naming(CarriedFileKind::TlsRootCa, &root), vec![], None)
            .expect("a file the daemon trusts is accepted");

    assert_eq!(
        normalized
            .profile
            .config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .as_deref(),
        root.to_str()
    );
    assert!(normalized.store_entries.is_empty());
    assert!(!normalized.profile.value_refs.contains_key("tls_root_ca"));
}

#[test]
fn a_server_local_path_writable_by_others_is_refused() {
    let files = ServerFiles::new();
    for mode in [0o666, 0o664, 0o646] {
        let root = files.file(&format!("root-ca-{mode:o}"), mode);

        let reason = reason(normalize_copied_profile(
            naming(CarriedFileKind::TlsRootCa, &root),
            vec![],
            None,
        ));

        assert!(reason.contains("writable by"), "{mode:o}: {reason}");
        assert!(reason.contains("tls_root_ca"), "{mode:o}: {reason}");
    }
}

#[test]
fn a_server_local_private_key_readable_by_others_is_refused() {
    let files = ServerFiles::new();
    for mode in [0o644, 0o640, 0o604] {
        let key = files.file(&format!("client-{mode:o}"), mode);

        let reason = reason(normalize_copied_profile(
            naming(CarriedFileKind::TlsClientKey, &key),
            vec![],
            None,
        ));

        assert!(reason.contains("readable by"), "{mode:o}: {reason}");
    }
    let private = files.file("client-private", 0o600);
    normalize_copied_profile(
        naming(CarriedFileKind::TlsClientKey, &private),
        vec![],
        None,
    )
    .expect("a private key only its owner can read is accepted");
}

#[test]
fn a_server_local_path_owned_by_someone_else_is_refused() {
    let files = ServerFiles::new();
    let root = files.file("root-ca", 0o644);
    let daemon_uid = dbflux_ipc::daemon_socket::current_uid();

    let reason = crate::daemon::carried::local_path::validate_server_local_as(
        daemon_uid.wrapping_add(4242),
        &Default::default(),
        CarriedFileKind::TlsRootCa,
        root.to_str().expect("utf-8 path"),
    )
    .expect_err("a file of another user is not trusted");

    assert!(reason.contains("is owned by uid"), "{reason}");
}

#[test]
fn a_server_local_file_inside_a_directory_others_can_write_is_refused() {
    let files = ServerFiles::new();
    let root = files.file("root-ca", 0o644);
    std::fs::set_permissions(
        files.directory.path(),
        std::fs::Permissions::from_mode(0o777),
    )
    .expect("open the directory");

    let reason = reason(normalize_copied_profile(
        naming(CarriedFileKind::TlsRootCa, &root),
        vec![],
        None,
    ));

    assert!(reason.contains("is below"), "{reason}");
    assert!(reason.contains("could be replaced"), "{reason}");
}

#[test]
fn a_server_local_path_that_is_a_directory_is_refused() {
    let files = ServerFiles::new();
    let reason = reason(normalize_copied_profile(
        naming(CarriedFileKind::TlsRootCa, files.directory.path()),
        vec![],
        None,
    ));

    assert!(reason.contains("not a regular file"), "{reason}");
}

fn refusal_for(
    path: &Path,
    directories: &DaemonDirectories,
) -> Result<(), crate::operator::inline_access::CopyRefusal> {
    normalize_with_inline_access(
        naming(CarriedFileKind::TlsRootCa, path),
        vec![],
        None,
        InlineAccess::default(),
        directories,
    )
    .map(|_| ())
}

fn directory(parent: &Path, name: &str, mode: u32) -> PathBuf {
    let path = parent.join(name);
    std::fs::create_dir(&path).expect("create the directory");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("set the mode");
    path
}

fn certificate_in(directory: &Path) -> PathBuf {
    let path = directory.join("root-ca");
    std::fs::write(&path, CERTIFICATE).expect("write the file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("set the mode");
    path
}

#[test]
fn a_directory_others_can_write_anywhere_above_the_file_is_refused_by_name() {
    let files = ServerFiles::new();
    for (name, mode) in [("open", 0o777), ("group", 0o770), ("own-sticky", 0o1777)] {
        let open = directory(files.directory.path(), name, mode);
        let file = certificate_in(&directory(&open, "private", 0o700));

        let refusal = refusal_for(&file, &DaemonDirectories::default())
            .expect_err("an ancestor others can write is not trusted");

        let named = std::fs::canonicalize(&open).expect("resolve");
        assert!(
            refusal.reason.contains(&format!("'{}'", named.display())),
            "{name}: {}",
            refusal.reason
        );
        assert_eq!(
            refusal.file_kind,
            Some(CarriedFileKind::TlsRootCa),
            "{name}"
        );
    }
}

#[test]
fn a_file_below_a_sticky_directory_of_root_is_accepted() {
    let shared = std::fs::metadata("/tmp").expect("inspect /tmp");
    assert_eq!((shared.uid(), shared.mode() & 0o7777), (0, 0o1777));
    let scratch = tempfile::tempdir_in("/tmp").expect("scratch directory");
    let file = certificate_in(scratch.path());

    refusal_for(&file, &DaemonDirectories::default()).expect("others cannot replace the entry");
}

#[test]
fn a_file_in_a_daemon_directory_is_refused_also_through_a_symlink() {
    let files = ServerFiles::new();
    let own = directory(files.directory.path(), "carried", 0o700);
    let file = certificate_in(&directory(&own, "session", 0o700));
    let link = files.directory.path().join("link");
    std::os::unix::fs::symlink(&file, &link).expect("symlink the file");
    let alias = files.directory.path().join("alias");
    std::os::unix::fs::symlink(&own, &alias).expect("symlink the directory");

    for directories in [own.clone(), alias] {
        let directories = DaemonDirectories::new(vec![directories]);
        for named in [&file, &link] {
            let refusal = refusal_for(named, &directories).expect_err("the daemon's own file");

            assert!(
                refusal.reason.contains("own directories"),
                "{}",
                refusal.reason
            );
            assert_eq!(refusal.file_kind, Some(CarriedFileKind::TlsRootCa));
        }
    }

    let sibling = directory(files.directory.path(), "carried-other", 0o700);
    refusal_for(
        &certificate_in(&sibling),
        &DaemonDirectories::new(vec![own]),
    )
    .expect("a directory that only shares a name prefix");
}

#[test]
fn the_daemons_directories_include_the_store_the_carried_files_and_its_data() {
    let files = ServerFiles::new();
    let store = directory(files.directory.path(), "store", 0o700);
    let carried = directory(files.directory.path(), "carried", 0o700);
    let directories = DaemonDirectories::of_daemon(&store.join("store.db"), &carried, None);

    for own in [&store, &carried] {
        let refusal = refusal_for(&certificate_in(own), &directories)
            .expect_err("a file of the daemon's own directory");
        assert!(
            refusal.reason.contains("own directories"),
            "{}",
            refusal.reason
        );
    }
    let data = dirs::data_dir().expect("a data directory").join("dbflux");
    assert!(directories.contains(&data.join("dbflux.db")));
}

#[test]
fn a_sql_server_desktop_root_ca_path_without_content_is_refused() {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_sqlserver());
    profile.config = {
        let mut config = profile.config.clone();
        if let DbConfig::SqlServer {
            ssl_root_cert_path, ..
        } = &mut config
        {
            *ssl_root_cert_path = Some("/desktop/pki/root".to_string());
        }
        config
    };

    let reason = reason(normalize_copied_profile(profile, vec![], None));

    assert!(reason.contains("tls_root_ca"), "{reason}");
    assert!(reason.contains("does not exist on this server"), "{reason}");
}
