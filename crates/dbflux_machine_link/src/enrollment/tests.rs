#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::host_key::blob_for_tests;
use crate::record::MachineRecord;
use crate::test_support::{FakeKeyring, MemoryStore, new_pin_store, sample_fields, sample_machine};

fn key(byte: u8) -> HostKey {
    HostKey::from_base64(&blob_for_tests([byte; 32])).expect("valid key")
}

struct FakeScanner {
    outcome: Result<HostKey, ScanError>,
    scans: AtomicUsize,
}

impl FakeScanner {
    fn presenting(key: HostKey) -> Self {
        Self {
            outcome: Ok(key),
            scans: AtomicUsize::new(0),
        }
    }

    fn failing(error: ScanError) -> Self {
        Self {
            outcome: Err(error),
            scans: AtomicUsize::new(0),
        }
    }

    fn scans(&self) -> usize {
        self.scans.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl HostKeyScanner for FakeScanner {
    async fn scan(&self, _host: &str, _port: u16) -> Result<HostKey, ScanError> {
        self.scans.fetch_add(1, Ordering::SeqCst);
        self.outcome.clone()
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    store: Arc<MemoryStore>,
    keyring: Arc<FakeKeyring>,
    pins: Arc<PinStore>,
    machine: MachineRecord,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        let store = MemoryStore::new();
        let keyring = FakeKeyring::new();
        let pins = Arc::new(new_pin_store(
            directory.path().join("pins"),
            keyring.clone(),
        ));
        let machine = sample_machine();
        store.upsert(&machine).expect("insert");
        Self {
            _directory: directory,
            store,
            keyring,
            pins,
            machine,
        }
    }

    async fn begin(&self, scanner: &FakeScanner) -> Result<PendingEnrollment, EnrollmentError> {
        let machine = self
            .store
            .get(self.machine.id())
            .expect("get")
            .expect("present");
        PendingEnrollment::begin(machine, scanner, self.store.clone(), self.pins.clone()).await
    }

    fn pin_file_exists(&self) -> bool {
        self.pins.pin_path(self.machine.id()).exists()
    }

    fn stored(&self) -> MachineRecord {
        self.store
            .get(self.machine.id())
            .expect("get")
            .expect("present")
    }

    fn assert_nothing_written(&self) {
        assert!(!self.pin_file_exists(), "no pin file");
        assert_eq!(self.keyring.len(), 0, "no keyring copy");
        let stored = self.stored();
        assert_eq!(stored.enrollment(), EnrollmentState::Unenrolled);
        assert_eq!(stored.pinned_fingerprint(), None);
    }
}

#[tokio::test]
async fn beginning_an_enrollment_presents_the_fingerprint_and_writes_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));

    let pending = fixture.begin(&scanner).await.expect("begin");

    assert_eq!(pending.fingerprint(), key(1).fingerprint());
    fixture.assert_nothing_written();
}

#[tokio::test]
async fn dropping_a_pending_enrollment_without_confirming_writes_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));

    let pending = fixture.begin(&scanner).await.expect("begin");
    drop(pending);

    fixture.assert_nothing_written();
}

#[tokio::test]
async fn confirming_the_presented_fingerprint_writes_the_pin_everywhere() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();

    let machine = pending.confirm(&shown).await.expect("confirm");

    assert_eq!(machine.enrollment(), EnrollmentState::Pinned);
    assert_eq!(machine.pinned_fingerprint(), Some(shown.as_str()));
    assert_eq!(fixture.stored(), machine);
    let path = fixture.pins.pin_path(machine.id());
    assert_eq!(
        fs::metadata(&path).expect("metadata").permissions().mode() & 0o7777,
        0o600
    );
    assert_eq!(fixture.keyring.len(), 1);
    fixture.pins.verify(&machine).expect("the new pin verifies");
}

#[tokio::test]
async fn a_confirmation_that_tolerates_case_and_whitespace_still_matches() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let typed = format!(
        "  {}  ",
        pending.fingerprint().replacen("SHA256:", "sha256:", 1)
    );

    pending.confirm(&typed).await.expect("confirm");

    assert!(fixture.pin_file_exists());
}

#[tokio::test]
async fn the_whole_line_ssh_keygen_printed_confirms_by_its_fingerprint() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let typed = format!("256 {} root@vps (ED25519)\n", pending.fingerprint());

    pending.confirm(&typed).await.expect("confirm");

    assert!(fixture.pin_file_exists());
}

#[tokio::test]
async fn a_whole_line_with_another_fingerprint_is_still_refused() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let typed = format!("256 {} root@vps (ED25519)", key(2).fingerprint());

    let error = pending.confirm(&typed).await.expect_err("another key");

    assert!(
        matches!(
            error,
            EnrollmentError::NotConfirmed(ConfirmationProblem::Differs)
        ),
        "{error:?}"
    );
    fixture.assert_nothing_written();
}

#[tokio::test]
async fn a_different_fingerprint_is_refused_and_writes_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");

    let error = pending
        .confirm(&key(2).fingerprint())
        .await
        .expect_err("a different key is not what was shown");

    assert!(
        matches!(
            error,
            EnrollmentError::NotConfirmed(ConfirmationProblem::Differs)
        ),
        "{error:?}"
    );
    fixture.assert_nothing_written();
}

#[tokio::test]
async fn something_that_is_not_a_fingerprint_is_refused_and_writes_nothing() {
    for typed in ["", "yes", "ok", "SHA256:short", "MD5:aa:bb"] {
        let fixture = Fixture::new();
        let scanner = FakeScanner::presenting(key(1));
        let pending = fixture.begin(&scanner).await.expect("begin");

        let error = pending.confirm(typed).await.expect_err(typed);

        assert!(
            matches!(
                error,
                EnrollmentError::NotConfirmed(ConfirmationProblem::NotAFingerprint)
            ),
            "{typed}"
        );
        fixture.assert_nothing_written();
    }
}

#[tokio::test]
async fn a_failed_scan_writes_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::failing(ScanError::TimedOut);

    let error = fixture.begin(&scanner).await.err().expect("scan fails");

    assert_eq!(error, EnrollmentError::Scan(ScanError::TimedOut));
    fixture.assert_nothing_written();
}

#[tokio::test]
async fn an_enrolled_machine_is_not_scanned_again() {
    let fixture = Fixture::new();
    let first = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&first).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    let second = FakeScanner::presenting(key(2));

    let error = fixture.begin(&second).await.err().expect("refused");

    assert_eq!(error, EnrollmentError::AlreadyEnrolled);
    assert_eq!(second.scans(), 0);
}

#[tokio::test]
async fn a_machine_edited_after_the_scan_is_not_pinned() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    let mut fields = sample_fields();
    fields.host = "other.example.com".to_string();
    let edited = MachineRecord::restore(
        fixture.machine.id().to_string(),
        fields,
        None,
        EnrollmentState::Unenrolled,
    )
    .expect("valid");
    fixture.store.upsert(&edited).expect("edit");

    let error = pending.confirm(&shown).await.expect_err("stale");

    assert_eq!(error, EnrollmentError::Stale);
    assert!(!fixture.pin_file_exists());
    assert_eq!(fixture.keyring.len(), 0);
}

#[tokio::test]
async fn a_machine_removed_after_the_scan_is_not_pinned() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.store.delete(fixture.machine.id()).expect("delete");

    let error = pending.confirm(&shown).await.expect_err("gone");

    assert_eq!(error, EnrollmentError::UnknownMachine);
    assert!(!fixture.pin_file_exists());
    assert_eq!(fixture.keyring.len(), 0);
}

#[tokio::test]
async fn a_record_that_fails_to_save_rolls_the_pin_back() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.store.fail_record_pin(true);

    let error = pending.confirm(&shown).await.expect_err("store fails");

    assert!(matches!(error, EnrollmentError::Store(_)), "{error:?}");
    fixture.assert_nothing_written();
}

#[tokio::test]
async fn a_keyring_that_refuses_the_copy_pins_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.keyring.set_refuse_writes(true);

    let error = pending.confirm(&shown).await.expect_err("keyring refuses");

    assert!(matches!(error, EnrollmentError::Pin(_)), "{error:?}");
    fixture.assert_nothing_written();
}

#[test]
fn keyscan_output_yields_the_ed25519_key_and_skips_comments_and_other_types() {
    let wanted = key(5);
    let output = format!(
        "# vps.example.com:22 SSH-2.0-OpenSSH_9.6\n\
         vps.example.com ssh-rsa AAAAB3NzaC1yc2E\n\
         vps.example.com ssh-ed25519 {}\n",
        wanted.to_base64()
    );

    assert_eq!(parse_keyscan_output(&output), Ok(wanted));
}

#[test]
fn keyscan_output_without_a_usable_ed25519_key_is_refused() {
    for output in [
        "# only a comment\n",
        "vps ssh-rsa AAAAB3NzaC1yc2E\n",
        "vps ssh-ed25519 !!!notbase64\n",
        "vps ssh-ed25519\n",
    ] {
        assert_eq!(
            parse_keyscan_output(output),
            Err(ScanError::NoEd25519Key),
            "{output:?}"
        );
    }
}

#[test]
fn keyscan_output_with_nothing_in_it_means_nothing_answered() {
    for output in ["", "\n", "  \n\n"] {
        assert_eq!(
            parse_keyscan_output(output),
            Err(ScanError::Unreachable),
            "{output:?}"
        );
    }
}

#[test]
fn a_server_that_answers_without_an_ed25519_key_is_not_unreachable() {
    assert_eq!(
        parse_keyscan_output("# 192.0.2.1:22 SSH-2.0-OpenSSH_9.6\n"),
        Err(ScanError::NoEd25519Key)
    );
}

/// Runs the production scanner against a stand-in `ssh-keyscan` that prints
/// `stdout` and exits with `status`.
async fn scan_with_fake_keyscan(stdout: &str, status: i32) -> Result<HostKey, ScanError> {
    scan_with_fake_keyscan_streams(stdout, "", status).await
}

/// Like [`scan_with_fake_keyscan`], and prints `stderr` as well.
async fn scan_with_fake_keyscan_streams(
    stdout: &str,
    stderr: &str,
    status: i32,
) -> Result<HostKey, ScanError> {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("a temp dir");
    let program = directory.path().join("ssh-keyscan");
    std::fs::write(
        &program,
        format!(
            "#!/bin/sh\ncat <<'EOF'\n{stdout}EOF\ncat >&2 <<'EOF'\n{stderr}EOF\nexit {status}\n"
        ),
    )
    .expect("write the stand-in");
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .expect("make it executable");

    KeyscanProcess { program }.scan("203.0.113.42", 22).await
}

#[tokio::test]
async fn a_host_with_nothing_listening_is_unreachable_not_a_missing_key() {
    // `ssh-keyscan` exits 1 with empty output when the connection is refused.
    assert_eq!(
        scan_with_fake_keyscan("", 1).await,
        Err(ScanError::Unreachable)
    );
}

#[tokio::test]
async fn a_host_that_answers_without_an_ed25519_key_is_a_missing_key() {
    // Exit 1 as well, but the banner comment proves something answered.
    assert_eq!(
        scan_with_fake_keyscan("# 203.0.113.42:22 SSH-2.0-OpenSSH_9.6\n", 1).await,
        Err(ScanError::NoEd25519Key)
    );
}

#[tokio::test]
async fn a_banner_printed_on_stderr_by_an_older_keyscan_is_a_missing_key() {
    // Before OpenSSH 9.8 `ssh-keyscan` wrote the server banner to stderr.
    assert_eq!(
        scan_with_fake_keyscan_streams("", "# 203.0.113.42:22 SSH-2.0-OpenSSH_9.6\n", 1).await,
        Err(ScanError::NoEd25519Key)
    );
}

#[tokio::test]
async fn a_refused_connection_reported_on_stderr_is_still_unreachable() {
    assert_eq!(
        scan_with_fake_keyscan_streams("", "ssh_connect: Connection refused\n", 1).await,
        Err(ScanError::Unreachable)
    );
}

/// A machine that has never been stored: the key is fetched for a validated
/// record and nothing exists until the matching confirmation.
struct NewFixture {
    _directory: tempfile::TempDir,
    store: Arc<MemoryStore>,
    keyring: Arc<FakeKeyring>,
    pins: Arc<PinStore>,
    machine: MachineRecord,
}

impl NewFixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        let keyring = FakeKeyring::new();
        let pins = Arc::new(new_pin_store(
            directory.path().join("pins"),
            keyring.clone(),
        ));
        Self {
            _directory: directory,
            store: MemoryStore::new(),
            keyring,
            pins,
            machine: MachineRecord::new(sample_fields()).expect("valid"),
        }
    }

    async fn begin(&self, scanner: &FakeScanner) -> Result<PendingEnrollment, EnrollmentError> {
        PendingEnrollment::begin_new(
            self.machine.clone(),
            scanner,
            self.store.clone(),
            self.pins.clone(),
        )
        .await
    }

    fn assert_nothing_exists(&self) {
        assert!(
            !self.pins.pin_path(self.machine.id()).exists(),
            "no pin file"
        );
        assert_eq!(self.keyring.len(), 0, "no keyring copy");
        assert!(self.store.list().expect("list").is_empty(), "no record");
    }
}

#[tokio::test]
async fn a_new_machine_is_scanned_without_storing_anything() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));

    let pending = fixture.begin(&scanner).await.expect("begin");

    assert_eq!(pending.fingerprint(), key(1).fingerprint());
    assert_eq!(scanner.scans(), 1);
    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn dropping_a_new_machines_enrollment_leaves_nothing() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));

    drop(fixture.begin(&scanner).await.expect("begin"));

    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn a_failed_scan_of_a_new_machine_leaves_nothing() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::failing(ScanError::TimedOut);

    let error = fixture.begin(&scanner).await.err().expect("scan fails");

    assert_eq!(error, EnrollmentError::Scan(ScanError::TimedOut));
    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn confirming_a_new_machine_stores_the_record_and_the_pin_together() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();

    let machine = pending.confirm(&shown).await.expect("confirm");

    assert_eq!(machine.id(), fixture.machine.id());
    assert_eq!(machine.enrollment(), EnrollmentState::Pinned);
    assert_eq!(machine.pinned_fingerprint(), Some(shown.as_str()));
    assert_eq!(fixture.store.list().expect("list"), vec![machine.clone()]);
    assert_eq!(fixture.keyring.len(), 1);
    fixture.pins.verify(&machine).expect("the pin verifies");
}

#[tokio::test]
async fn a_different_fingerprint_for_a_new_machine_leaves_nothing() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");

    let error = pending
        .confirm(&key(2).fingerprint())
        .await
        .expect_err("differs");

    assert_eq!(
        error,
        EnrollmentError::NotConfirmed(ConfirmationProblem::Differs)
    );
    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn a_new_machine_that_appeared_after_the_scan_is_not_overwritten() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture
        .store
        .upsert(&fixture.machine)
        .expect("a racing save");

    let error = pending.confirm(&shown).await.expect_err("taken");

    assert_eq!(error, EnrollmentError::Stale);
    assert!(!fixture.pins.pin_path(fixture.machine.id()).exists());
    assert_eq!(fixture.keyring.len(), 0);
}

#[tokio::test]
async fn a_new_machine_whose_record_fails_to_save_rolls_the_pin_back() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.store.fail_upsert(true);

    let error = pending.confirm(&shown).await.expect_err("store fails");

    assert!(matches!(error, EnrollmentError::Store(_)), "{error:?}");
    fixture.store.fail_upsert(false);
    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn a_keyring_that_refuses_the_copy_stores_no_new_machine() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.keyring.set_refuse_writes(true);

    let error = pending.confirm(&shown).await.expect_err("keyring refuses");

    assert!(matches!(error, EnrollmentError::Pin(_)), "{error:?}");
    fixture.assert_nothing_exists();
}

#[tokio::test]
async fn a_failed_pin_cleanup_is_reported_with_the_store_failure() {
    let fixture = NewFixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");
    let shown = pending.fingerprint().to_string();
    fixture.store.fail_upsert(true);
    fixture.keyring.set_refuse_deletes(true);

    let error = pending.confirm(&shown).await.expect_err("store fails");

    let EnrollmentError::Store(store_error) = error else {
        panic!("expected a store error, got {error:?}");
    };
    assert!(
        store_error.0.contains("disk full") && store_error.0.contains("keyring locked"),
        "the cleanup failure travels with the store failure: {store_error:?}"
    );
}
