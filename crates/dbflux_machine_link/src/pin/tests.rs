#![cfg(unix)]

use std::os::unix::fs::{PermissionsExt, symlink};

use super::*;
use crate::host_key::blob_for_tests;
use crate::test_support::{FakeKeyring, new_pin_store, sample_machine};

fn key(byte: u8) -> HostKey {
    HostKey::from_base64(&blob_for_tests([byte; 32])).expect("valid key")
}

struct Fixture {
    _directory: tempfile::TempDir,
    store: PinStore,
    keyring: Arc<FakeKeyring>,
    machine: MachineRecord,
}

fn pinned() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let store = new_pin_store(directory.path().join("pins"), keyring.clone());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write the pin");
    let machine = machine.with_pin(key(1).fingerprint());
    Fixture {
        _directory: directory,
        store,
        keyring,
        machine,
    }
}

fn mode_of(path: &Path) -> u32 {
    fs::metadata(path).expect("metadata").permissions().mode() & 0o7777
}

#[test]
fn a_written_pin_is_private_and_verifies() {
    let fixture = pinned();

    let verified = fixture.store.verify(&fixture.machine).expect("verifies");
    let path = verified.path();

    assert_eq!(mode_of(path), 0o600);
    assert_eq!(mode_of(path.parent().expect("directory")), 0o700);
    let contents = fs::read_to_string(path).expect("read");
    assert_eq!(
        contents,
        format!("vps.example.com ssh-ed25519 {}\n", key(1).to_base64())
    );
}

#[test]
fn the_keyring_holds_the_digest_of_the_file() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());

    let stored = fixture
        .keyring
        .entry("machine-link-pin:machine-1")
        .expect("integrity copy");

    assert_eq!(stored, digest_of(&fs::read(path).expect("read")));
}

#[test]
fn a_file_changed_behind_the_keyring_refuses_to_connect() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    let attacker_line = format!("vps.example.com ssh-ed25519 {}\n", key(9).to_base64());
    fs::write(&path, attacker_line).expect("tamper");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert_eq!(problem, PinProblem::KeyringMismatch);
}

#[test]
fn a_keyring_copy_changed_behind_the_file_refuses_to_connect() {
    let fixture = pinned();
    fixture
        .keyring
        .overwrite("machine-link-pin:machine-1", "0000");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert_eq!(problem, PinProblem::KeyringMismatch);
}

#[test]
fn a_missing_keyring_copy_refuses_to_connect() {
    let fixture = pinned();
    fixture.keyring.remove("machine-link-pin:machine-1");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert_eq!(problem, PinProblem::KeyringEntryMissing);
}

#[test]
fn an_unavailable_keyring_refuses_to_connect() {
    let fixture = pinned();
    fixture.keyring.set_unavailable(true);

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert_eq!(problem, PinProblem::KeyringUnavailable);
}

#[test]
fn a_pin_file_that_others_can_read_is_refused() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("chmod");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileInsecure(_)),
        "{problem:?}"
    );
}

#[test]
fn a_pin_directory_that_others_can_enter_is_refused() {
    let fixture = pinned();
    let directory = fixture
        .store
        .pin_path(fixture.machine.id())
        .parent()
        .expect("directory")
        .to_path_buf();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o755)).expect("chmod");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileInsecure(_)),
        "{problem:?}"
    );
}

#[test]
fn a_symlinked_pin_file_is_refused() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    let real = path.with_extension("real");
    fs::rename(&path, &real).expect("move");
    symlink(&real, &path).expect("symlink");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileInsecure(_)),
        "{problem:?}"
    );
}

#[test]
fn a_machine_without_a_pin_file_is_not_enrolled() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = new_pin_store(directory.path().join("pins"), FakeKeyring::new());

    let problem = store.verify(&sample_machine()).expect_err("refused");

    assert_eq!(problem, PinProblem::NotEnrolled);
}

#[test]
fn a_pin_for_another_key_than_the_recorded_fingerprint_is_refused() {
    let fixture = pinned();
    let machine = fixture.machine.clone().with_pin(key(2).fingerprint());

    let problem = fixture.store.verify(&machine).expect_err("refused");

    assert_eq!(problem, PinProblem::RecordDisagrees);
}

#[test]
fn a_pin_file_with_two_keys_is_malformed() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    let two = format!(
        "vps.example.com ssh-ed25519 {}\nvps.example.com ssh-ed25519 {}\n",
        key(1).to_base64(),
        key(2).to_base64()
    );
    fs::write(&path, &two).expect("write");
    fixture
        .keyring
        .overwrite("machine-link-pin:machine-1", &digest_of(two.as_bytes()));

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileMalformed(_)),
        "{problem:?}"
    );
}

#[test]
fn writing_without_a_keyring_leaves_no_file() {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    keyring.set_unavailable(true);
    let store = new_pin_store(directory.path().join("pins"), keyring);
    let machine = sample_machine();

    let error = store.write(&machine, &key(1)).expect_err("refused");

    assert_eq!(error, PinWriteError::KeyringUnavailable);
    assert!(!store.pin_path(machine.id()).exists());
}

#[test]
fn a_keyring_that_refuses_the_copy_leaves_no_file() {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    keyring.set_refuse_writes(true);
    let store = new_pin_store(directory.path().join("pins"), keyring.clone());
    let machine = sample_machine();

    let error = store.write(&machine, &key(1)).expect_err("refused");

    assert!(matches!(error, PinWriteError::Keyring(_)), "{error:?}");
    assert!(!store.pin_path(machine.id()).exists());
    assert_eq!(keyring.len(), 0);
}

#[test]
fn an_existing_pin_is_never_replaced() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    let before = fs::read(&path).expect("read");

    let error = fixture
        .store
        .write(&fixture.machine, &key(2))
        .expect_err("refused");

    assert_eq!(error, PinWriteError::Exists);
    assert_eq!(fs::read(&path).expect("read"), before);
}

#[test]
fn removing_a_pin_drops_the_file_and_the_keyring_copy() {
    let fixture = pinned();

    fixture.store.remove("machine-1").expect("remove");

    assert!(!fixture.store.pin_path("machine-1").exists());
    assert_eq!(fixture.keyring.entry("machine-link-pin:machine-1"), None);
    fixture
        .store
        .remove("machine-1")
        .expect("removing twice is fine");
}

#[test]
fn a_non_default_port_pins_under_the_bracketed_pattern() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = new_pin_store(directory.path().join("pins"), FakeKeyring::new());
    let mut fields = crate::test_support::sample_fields();
    fields.port = 2222;
    let machine = MachineRecord::restore(
        "machine-2".to_string(),
        fields,
        None,
        crate::record::EnrollmentState::Unenrolled,
    )
    .expect("valid");

    store.write(&machine, &key(3)).expect("write");

    let contents = fs::read_to_string(store.pin_path("machine-2")).expect("read");
    assert!(contents.starts_with("[vps.example.com]:2222 ssh-ed25519 "));
}

#[test]
fn a_symlinked_pin_directory_is_refused() {
    let fixture = pinned();
    let directory = fixture
        .store
        .pin_path(fixture.machine.id())
        .parent()
        .expect("directory")
        .to_path_buf();
    let real = directory.with_extension("real");
    fs::rename(&directory, &real).expect("move");
    symlink(&real, &directory).expect("symlink");

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileInsecure(_)),
        "{problem:?}"
    );
}

#[test]
fn a_record_restored_with_another_host_is_refused() {
    let fixture = pinned();
    let mut fields = crate::test_support::sample_fields();
    fields.host = "attacker.example.com".to_string();
    let redirected = MachineRecord::restore(
        fixture.machine.id().to_string(),
        fields,
        fixture.machine.pinned_fingerprint().map(str::to_string),
        crate::record::EnrollmentState::Pinned,
    )
    .expect("valid");

    let problem = fixture.store.verify(&redirected).expect_err("refused");

    assert!(
        matches!(problem, PinProblem::FileMalformed(_)),
        "{problem:?}"
    );
}

#[test]
fn a_keyring_that_goes_away_after_pinning_refuses_to_connect() {
    let fixture = pinned();
    assert!(fixture.store.verify(&fixture.machine).is_ok());
    fixture.keyring.set_unavailable(true);

    let problem = fixture.store.verify(&fixture.machine).expect_err("refused");

    assert_eq!(problem, PinProblem::KeyringUnavailable);
}

#[test]
fn a_pin_directory_under_a_parent_others_can_write_to_is_refused() {
    let directory = tempfile::tempdir().expect("temp dir");
    let parent = directory.path().join("shared");
    let store = new_pin_store(parent.join("pins"), FakeKeyring::new());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());
    assert!(store.verify(&machine).is_ok(), "private parents pass");
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o777)).expect("chmod");

    let problem = store.verify(&machine).expect_err("refused");

    assert!(
        matches!(&problem, PinProblem::FileInsecure(reason) if reason.contains("shared")),
        "{problem:?}"
    );
}

#[test]
fn ssh_reads_the_verified_bytes_even_when_the_stored_pin_changes_after_the_check() {
    let fixture = pinned();
    let stored = fixture.store.pin_path(fixture.machine.id());
    let verified_bytes = fs::read(&stored).expect("read");
    let verified = fixture.store.verify(&fixture.machine).expect("verifies");

    let attacker_line = format!("vps.example.com ssh-ed25519 {}\n", key(9).to_base64());
    fs::write(&stored, attacker_line).expect("swap the stored pin after the check");

    assert_ne!(verified.path(), stored, "ssh never reopens the stored path");
    assert_eq!(fs::read(verified.path()).expect("read"), verified_bytes);
}

#[test]
fn the_handed_over_file_is_private_unique_per_verification_and_removed_on_drop() {
    let fixture = pinned();

    let first = fixture.store.verify(&fixture.machine).expect("verifies");
    let second = fixture.store.verify(&fixture.machine).expect("verifies");

    assert_ne!(first.path(), second.path());
    let first_path = first.path().to_path_buf();
    let first_directory = first_path.parent().expect("directory").to_path_buf();
    assert_eq!(mode_of(&first_path), 0o600);
    assert_eq!(mode_of(&first_directory), 0o700);
    drop(first);
    assert!(!first_path.exists());
    assert!(!first_directory.exists());
    assert!(second.path().exists(), "another connection's copy stays");
}

#[test]
fn a_pin_directory_openssh_would_misread_is_refused_when_the_store_is_created() {
    for directory in [
        "/data/%d/pins",
        "/data/${HOME}/pins",
        "/data/\"pins",
        "/data/pins\nUserKnownHostsFile /etc/passwd",
        "relative/pins",
    ] {
        let error = PinStore::new(PathBuf::from(directory), FakeKeyring::new())
            .err()
            .unwrap_or_else(|| panic!("{directory} should be refused"));

        assert_eq!(error.what, "pin directory", "{directory}");
    }
}

#[test]
fn a_pin_directory_with_a_space_works() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = new_pin_store(
        directory.path().join("Application Support/dbflux/pins"),
        FakeKeyring::new(),
    );
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());

    let verified = store.verify(&machine).expect("verifies");

    assert!(
        verified
            .path()
            .to_string_lossy()
            .contains("Application Support")
    );
}

#[test]
fn a_pin_directory_reached_through_a_symlinked_parent_checks_the_real_ancestors() {
    let directory = tempfile::tempdir().expect("temp dir");
    let open = directory.path().join("open");
    let inner = open.join("inner");
    fs::create_dir_all(&inner).expect("dirs");
    fs::set_permissions(&inner, fs::Permissions::from_mode(0o700)).expect("chmod");
    let link = directory.path().join("link");
    symlink(&inner, &link).expect("symlink");
    let store = new_pin_store(link.join("pins"), FakeKeyring::new());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());
    assert!(store.verify(&machine).is_ok(), "private ancestors pass");
    fs::set_permissions(&open, fs::Permissions::from_mode(0o777)).expect("chmod");

    let problem = store.verify(&machine).expect_err("refused");

    assert!(
        matches!(&problem, PinProblem::FileInsecure(reason) if reason.contains(open.to_str().expect("utf-8 path"))),
        "{problem:?}"
    );
}

#[test]
fn creating_the_store_removes_run_directories_a_crash_left_behind() {
    let fixture = pinned();
    let pins = fixture.store.pin_path(fixture.machine.id());
    let pins = pins.parent().expect("directory").to_path_buf();
    let stale = pins.join("run-00000000-0000-0000-0000-000000000000");
    fs::create_dir(&stale).expect("stale directory");
    fs::write(stale.join("known_hosts"), "old key").expect("stale file");
    let unrelated = pins.join("keep-me");
    fs::create_dir(&unrelated).expect("unrelated directory");

    let store = PinStore::new(pins.clone(), fixture.keyring.clone()).expect("store");

    assert!(!stale.exists(), "the stale copy is removed");
    assert!(unrelated.exists(), "only run-* directories are removed");
    assert!(
        store.verify(&fixture.machine).is_ok(),
        "the stored pin is untouched"
    );
}

#[test]
fn a_second_store_keeps_the_copy_an_open_attempt_still_reads() {
    let fixture = pinned();
    let pins = fixture.store.pin_path(fixture.machine.id());
    let pins = pins.parent().expect("directory").to_path_buf();
    let verified = fixture.store.verify(&fixture.machine).expect("verifies");

    let second = PinStore::new(pins.clone(), fixture.keyring.clone()).expect("store");

    assert!(
        verified.path().exists(),
        "another process must not take away the key `ssh` is about to read"
    );
    assert!(second.verify(&fixture.machine).is_ok());

    let copy = verified.path().to_path_buf();
    drop(verified);
    assert!(!copy.exists(), "the copy still goes away with its attempt");
}

#[test]
fn two_stores_over_one_directory_exclude_each_other() {
    let fixture = pinned();
    let pins = fixture.store.pin_path(fixture.machine.id());
    let pins = pins.parent().expect("directory").to_path_buf();
    let second = PinStore::new(pins, fixture.keyring.clone()).expect("store");
    let held = fixture.store.exclusive().expect("lock");
    let (sender, receiver) = std::sync::mpsc::channel();

    let waiting = std::thread::spawn(move || {
        let _held = second.exclusive().expect("lock");
        sender.send(()).expect("the test is listening");
    });

    assert!(
        receiver
            .recv_timeout(std::time::Duration::from_millis(300))
            .is_err(),
        "the second store waits for the first"
    );
    drop(held);
    receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the second store goes on once the first is done");
    waiting.join().expect("the waiting thread ends");
}

#[test]
fn a_directory_holding_the_symlink_to_the_pin_directory_is_checked_too() {
    let directory = tempfile::tempdir().expect("temp dir");
    let loose = directory.path().join("loose");
    let private = directory.path().join("private");
    fs::create_dir_all(&loose).expect("dirs");
    fs::create_dir_all(&private).expect("dirs");
    fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).expect("chmod");
    symlink(&private, loose.join("link")).expect("symlink");
    let store = new_pin_store(loose.join("link").join("pins"), FakeKeyring::new());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());
    assert!(store.verify(&machine).is_ok(), "private ancestors pass");
    fs::set_permissions(&loose, fs::Permissions::from_mode(0o777)).expect("chmod");

    let problem = store.verify(&machine).expect_err("refused");

    assert!(
        matches!(&problem, PinProblem::FileInsecure(reason) if reason.contains(loose.to_str().expect("utf-8 path"))),
        "{problem:?}"
    );
}

#[test]
fn a_symlink_chain_through_a_group_writable_directory_is_refused() {
    let directory = tempfile::tempdir().expect("temp dir");
    let shared = directory.path().join("shared");
    let trusted = directory.path().join("trusted");
    let real = directory.path().join("real");
    for dir in [&shared, &trusted, &real] {
        fs::create_dir(dir).expect("dir");
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("chmod");
    }
    symlink(&real, shared.join("inner")).expect("symlink");
    symlink(shared.join("inner"), trusted.join("first")).expect("symlink");
    let store = new_pin_store(trusted.join("first").join("pins"), FakeKeyring::new());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());
    assert!(store.verify(&machine).is_ok(), "private directories pass");
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o770)).expect("chmod");

    let problem = store.verify(&machine).expect_err("refused");

    assert!(
        matches!(&problem, PinProblem::FileInsecure(reason) if reason.contains(shared.to_str().expect("utf-8 path"))),
        "{problem:?}"
    );
}

#[test]
fn a_symlink_target_that_is_group_writable_is_refused() {
    let directory = tempfile::tempdir().expect("temp dir");
    let trusted = directory.path().join("trusted");
    let shared = directory.path().join("shared");
    fs::create_dir_all(shared.join("inner")).expect("dirs");
    fs::create_dir(&trusted).expect("dir");
    fs::set_permissions(&trusted, fs::Permissions::from_mode(0o700)).expect("chmod");
    fs::set_permissions(shared.join("inner"), fs::Permissions::from_mode(0o700)).expect("chmod");
    symlink(shared.join("inner"), trusted.join("first")).expect("symlink");
    let store = new_pin_store(trusted.join("first").join("pins"), FakeKeyring::new());
    let machine = sample_machine();
    store.write(&machine, &key(1)).expect("write");
    let machine = machine.with_pin(key(1).fingerprint());
    fs::set_permissions(shared.join("inner"), fs::Permissions::from_mode(0o770)).expect("chmod");

    let problem = store.verify(&machine).expect_err("refused");

    assert!(
        matches!(&problem, PinProblem::FileInsecure(reason) if reason.contains("inner")),
        "{problem:?}"
    );
}

#[test]
fn a_symlink_loop_in_the_pin_path_is_refused() {
    let directory = tempfile::tempdir().expect("temp dir");
    symlink(directory.path().join("b"), directory.path().join("a")).expect("symlink");
    symlink(directory.path().join("a"), directory.path().join("b")).expect("symlink");

    let result = super::platform::check_ancestors(&directory.path().join("a").join("pins"));

    assert!(result.is_err());
}

#[test]
fn enrollment_is_refused_up_front_under_a_parent_others_can_write_to() {
    let directory = tempfile::tempdir().expect("temp dir");
    let shared = directory.path().join("shared");
    fs::create_dir(&shared).expect("dir");
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o777)).expect("chmod");
    let keyring = FakeKeyring::new();
    let store = new_pin_store(shared.join("pins"), keyring.clone());
    let machine = sample_machine();

    let error = store.write(&machine, &key(1)).expect_err("refused");

    assert!(matches!(error, PinWriteError::Io(_)), "{error:?}");
    assert!(!store.pin_path(machine.id()).exists());
    assert_eq!(keyring.len(), 0);
}

#[test]
fn publishing_a_pin_never_replaces_one_that_appeared_meanwhile() {
    let fixture = pinned();
    let path = fixture.store.pin_path(fixture.machine.id());
    let before = fs::read(&path).expect("read");

    let error = write_private_file(&path, b"another key\n").expect_err("refused");

    assert_eq!(error, PinWriteError::Exists);
    assert_eq!(fs::read(&path).expect("read"), before);
    let leftovers: Vec<_> = fs::read_dir(path.parent().expect("directory"))
        .expect("list")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[test]
fn a_symlinked_pin_directory_is_not_cleaned_through_the_link() {
    let directory = tempfile::tempdir().expect("temp dir");
    let target = directory.path().join("target");
    let stale = target.join("run-00000000-0000-0000-0000-000000000000");
    fs::create_dir_all(&stale).expect("dirs");
    let link = directory.path().join("pins");
    symlink(&target, &link).expect("symlink");

    let _store = PinStore::new(link, FakeKeyring::new()).expect("store");

    assert!(stale.exists(), "nothing behind the link is removed");
}

#[test]
fn a_symlink_owned_by_another_user_is_refused() {
    let link = std::path::Path::new("/shared/pins");

    let refused = super::platform::check_link_owner(link, 4242, 1000).expect_err("refused");

    assert!(refused.contains("/shared/pins"), "{refused}");
    assert!(refused.contains("owned by another user"), "{refused}");
}

#[test]
fn a_symlink_owned_by_the_user_or_root_is_followed() {
    let link = std::path::Path::new("/shared/pins");

    assert!(super::platform::check_link_owner(link, 1000, 1000).is_ok());
    assert!(super::platform::check_link_owner(link, 0, 1000).is_ok());
}
