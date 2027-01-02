use async_trait::async_trait;

use super::*;
use crate::enrollment::ScanError;
use crate::host_key::{HostKey, blob_for_tests};
use crate::test_support::{FakeKeyring, MemoryStore, new_pin_store, sample_fields};

struct FixedScanner(HostKey);

#[async_trait]
impl HostKeyScanner for FixedScanner {
    async fn scan(&self, _host: &str, _port: u16) -> Result<HostKey, ScanError> {
        Ok(self.0.clone())
    }
}

struct NeverConnects;

#[async_trait]
impl Connector for NeverConnects {
    async fn open(
        &self,
        _machine: &MachineRecord,
        _pin_file: &std::path::Path,
    ) -> Result<crate::connector::Transport, String> {
        Err("not in this test".to_string())
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    store: Arc<MemoryStore>,
    keyring: Arc<FakeKeyring>,
    links: MachineLinks,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let key = HostKey::from_base64(&blob_for_tests([4; 32])).expect("key");
    let store = MemoryStore::new();
    let links = MachineLinks::new(
        store.clone(),
        Arc::new(new_pin_store(
            directory.path().join("pins"),
            keyring.clone(),
        )),
        Arc::new(FixedScanner(key)),
        Arc::new(NeverConnects),
        Arc::new(TokioClock),
        LinkConfig::default(),
    );
    Fixture {
        _directory: directory,
        store,
        keyring,
        links,
    }
}

#[test]
fn an_added_machine_is_listed_unenrolled() {
    let fixture = fixture();

    let machine = fixture.links.add_machine(sample_fields()).expect("add");

    assert_eq!(machine.enrollment(), EnrollmentState::Unenrolled);
    assert_eq!(fixture.links.list().expect("list"), vec![machine]);
}

#[test]
fn an_invalid_machine_is_not_stored() {
    let fixture = fixture();
    let mut fields = sample_fields();
    fields.host = "-oProxyCommand=evil".to_string();

    let error = fixture.links.add_machine(fields).expect_err("invalid");

    assert!(matches!(error, LinksError::Invalid(_)), "{error:?}");
    assert_eq!(fixture.links.list().expect("list"), Vec::new());
}

#[tokio::test]
async fn a_new_machine_is_enrolled_without_being_stored_first() {
    let fixture = fixture();

    let pending = fixture
        .links
        .begin_new_enrollment(sample_fields())
        .await
        .expect("begin");

    assert_eq!(fixture.links.list().expect("list"), Vec::new());
    let shown = pending.fingerprint().to_string();
    let machine = pending.confirm(&shown).await.expect("confirm");
    assert_eq!(fixture.links.list().expect("list"), vec![machine]);
}

#[tokio::test]
async fn an_invalid_new_machine_is_refused_before_anything_is_scanned() {
    let fixture = fixture();
    let mut fields = sample_fields();
    fields.host = "-oProxyCommand=evil".to_string();

    let error = fixture
        .links
        .begin_new_enrollment(fields)
        .await
        .err()
        .expect("invalid");

    assert!(matches!(error, LinksError::Invalid(_)), "{error:?}");
    assert_eq!(fixture.links.list().expect("list"), Vec::new());
}

#[tokio::test]
async fn an_unenrolled_machine_cannot_connect() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");

    let error = fixture.links.connect(machine.id()).err().expect("refused");

    assert_eq!(error, LinksError::NotEnrolled);
}

#[tokio::test]
async fn an_unknown_machine_cannot_be_enrolled_or_connected() {
    let fixture = fixture();

    assert_eq!(
        fixture.links.begin_enrollment("ghost").await.err(),
        Some(LinksError::UnknownMachine)
    );
    assert_eq!(
        fixture.links.connect("ghost").err(),
        Some(LinksError::UnknownMachine)
    );
}

#[tokio::test]
async fn enrolling_then_unlinking_leaves_no_pin_behind() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    let enrolled = pending.confirm(&shown).await.expect("confirm");
    assert_eq!(enrolled.enrollment(), EnrollmentState::Pinned);
    assert_eq!(fixture.keyring.len(), 1);

    assert!(fixture.links.unlink(machine.id()).expect("unlink"));

    assert_eq!(fixture.keyring.len(), 0);
    assert_eq!(fixture.links.list().expect("list"), Vec::new());
}

#[tokio::test]
async fn retrying_an_interrupted_unlink_drops_the_pin_it_had_moved_aside() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    let aside = fixture
        .links
        .pins
        .set_aside(machine.id())
        .expect("set aside")
        .expect("a pin file");
    assert!(aside.exists());

    assert!(fixture.links.unlink(machine.id()).expect("unlink"));

    assert!(!aside.exists(), "the pin moved aside is gone too");
    assert_eq!(fixture.links.list().expect("list"), Vec::new());
}

#[tokio::test]
async fn unlinking_still_forgets_the_machine_when_the_keyring_refuses_the_delete() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    fixture.keyring.set_refuse_deletes(true);

    let unlinked = fixture.links.unlink(machine.id()).expect("unlink succeeds");

    assert!(unlinked);
    assert_eq!(fixture.links.list().expect("list"), Vec::new());
    assert!(
        !fixture.links.pins.pin_path(machine.id()).exists(),
        "the pin file is gone with the record"
    );
    assert!(
        !fixture.links.unlink(machine.id()).expect("again"),
        "a second unlink finds nothing to do instead of failing"
    );
}

#[tokio::test]
async fn an_enrolled_machine_connects_and_reports_why_it_cannot() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");

    let link = fixture.links.connect(machine.id()).expect("connect");
    let mut state = link.subscribe();
    state
        .wait_for(|state| matches!(state, crate::LinkState::Unreachable { .. }))
        .await
        .expect("the link reports unreachable");

    link.shutdown().await;
}

async fn enrolled(fixture: &Fixture) -> MachineRecord {
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    machine
}

#[tokio::test]
async fn a_machine_has_one_supervised_link_until_it_stops() {
    let fixture = fixture();
    let machine = enrolled(&fixture).await;

    let first = fixture.links.connect(machine.id()).expect("connect");
    let second = fixture.links.connect(machine.id());
    assert_eq!(second.err(), Some(LinksError::AlreadyConnected));

    first.shutdown().await;
    let again = fixture.links.connect(machine.id()).expect("connect again");
    again.shutdown().await;
}

#[tokio::test]
async fn unlinking_waits_for_an_enrollment_commit_in_flight() {
    let fixture = fixture();
    let machine = enrolled(&fixture).await;
    let pins = fixture.links.pins.clone();
    let guard = pins.exclusive().expect("lock");
    let links = Arc::new(fixture.links);
    let unlinking = {
        let links = links.clone();
        let id = machine.id().to_string();
        std::thread::spawn(move || links.unlink(&id))
    };

    std::thread::sleep(std::time::Duration::from_millis(150));
    assert!(
        !unlinking.is_finished(),
        "unlink holds off while a commit runs"
    );

    drop(guard);
    assert!(unlinking.join().expect("thread").expect("unlink"));
}

#[test]
fn a_machine_without_a_pin_directory_can_be_unlinked() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");

    assert_eq!(fixture.links.unlink(machine.id()), Ok(true));

    assert_eq!(fixture.links.list().expect("list"), Vec::new());
}

#[tokio::test]
async fn a_record_that_cannot_be_deleted_keeps_its_pin_file() {
    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    let before = std::fs::read(fixture.links.pins.pin_path(machine.id())).expect("pin file");
    fixture.store.fail_delete(true);

    let error = fixture.links.unlink(machine.id()).expect_err("store fails");

    assert!(matches!(error, LinksError::Store(_)), "{error:?}");
    let after = std::fs::read(fixture.links.pins.pin_path(machine.id())).expect("pin restored");
    assert_eq!(after, before);
    fixture.store.fail_delete(false);
    assert!(fixture.links.unlink(machine.id()).expect("retry"));
}

#[cfg(unix)]
async fn enrolled_pin_path(fixture: &Fixture) -> (String, std::path::PathBuf) {
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let pending = fixture
        .links
        .begin_enrollment(machine.id())
        .await
        .expect("begin");
    let shown = pending.fingerprint().to_string();
    pending.confirm(&shown).await.expect("confirm");
    let path = fixture.links.pins.pin_path(machine.id());
    (machine.id().to_string(), path)
}

#[cfg(unix)]
#[tokio::test]
async fn a_pin_nobody_can_read_is_still_unlinked() {
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = fixture();
    let (id, path) = enrolled_pin_path(&fixture).await;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");

    let unlinked = fixture
        .links
        .unlink(&id)
        .expect("an unreadable pin unlinks");

    assert!(unlinked);
    assert!(!path.exists(), "the pin file is gone");
    assert!(fixture.links.list().expect("list").is_empty());
}

#[cfg(unix)]
#[test]
fn a_pin_that_is_a_fifo_is_unlinked_without_blocking_on_a_reader() {
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = fixture();
    let machine = fixture.links.add_machine(sample_fields()).expect("add");
    let path = fixture.links.pins.pin_path(machine.id());
    std::fs::create_dir_all(path.parent().expect("a directory")).expect("pin directory");
    let made = std::process::Command::new("mkfifo")
        .arg(&path)
        .status()
        .expect("mkfifo runs");
    assert!(made.success());

    let links = Arc::new(fixture.links);
    let id = machine.id().to_string();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(links.unlink(&id)).ok());

    let outcome = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("unlink returns instead of waiting for a writer");
    assert!(outcome.expect("unlinked"));
    assert!(!path.exists());
}
