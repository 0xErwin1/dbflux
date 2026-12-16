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
async fn a_different_fingerprint_is_refused_and_writes_nothing() {
    let fixture = Fixture::new();
    let scanner = FakeScanner::presenting(key(1));
    let pending = fixture.begin(&scanner).await.expect("begin");

    let error = pending
        .confirm(&key(2).fingerprint())
        .await
        .expect_err("a different key is not what was shown");

    assert!(
        matches!(error, EnrollmentError::NotConfirmed(_)),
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

        assert!(matches!(error, EnrollmentError::NotConfirmed(_)), "{typed}");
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
        "",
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
