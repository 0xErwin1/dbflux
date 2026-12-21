use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{DbError, SecretStore};
use dbflux_machine_link::{DEFAULT_REMOTE_SOCKET, LinksError, NewMachine};
use dbflux_storage::bootstrap::StorageRuntime;

use super::MachinesHost;

#[derive(Default)]
pub(super) struct MemoryKeyring(Mutex<HashMap<String, String>>);

impl MemoryKeyring {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SecretStore for MemoryKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .entries()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        use dbflux_core::secrecy::ExposeSecret as _;
        self.entries()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.entries().remove(secret_ref);
        Ok(())
    }
}

struct Fixture {
    // The host drops first, then the runtime closes its SQLite files before
    // the directory holding them is removed.
    host: MachinesHost,
    _runtime: StorageRuntime,
    _directory: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let runtime = StorageRuntime::for_path(directory.path().join("dbflux.db")).expect("runtime");
    let host =
        MachinesHost::production(runtime.dbflux_db_path(), Arc::new(MemoryKeyring::default()))
            .expect("host");
    Fixture {
        host,
        _runtime: runtime,
        _directory: directory,
    }
}

fn machine(name: &str) -> NewMachine {
    NewMachine {
        display_name: name.to_string(),
        host: "203.0.113.42".to_string(),
        port: 22,
        user: "dbflux-operator".to_string(),
        identity_file: None,
        remote_socket_path: DEFAULT_REMOTE_SOCKET.to_string(),
    }
}

#[test]
fn an_added_machine_is_listed_unenrolled_and_has_no_link() {
    let fixture = fixture();

    let added = fixture
        .host
        .add_machine(machine("vps-agents"))
        .expect("add");
    let listed = fixture.host.machines().expect("list");

    assert_eq!(listed, vec![added.clone()]);
    assert!(added.pinned_fingerprint().is_none());
    assert_eq!(fixture.host.link_state(added.id()), None);
}

#[test]
fn a_machine_without_a_pin_cannot_connect_and_starts_no_link() {
    let fixture = fixture();
    let added = fixture
        .host
        .add_machine(machine("vps-agents"))
        .expect("add");

    let failures = fixture.host.start_links(std::slice::from_ref(&added));

    assert!(failures.is_empty(), "an unenrolled machine is skipped");
    assert_eq!(
        fixture.host.connect(added.id()),
        Err(LinksError::NotEnrolled)
    );
    assert_eq!(fixture.host.link_state(added.id()), None);
}

#[test]
fn an_invalid_machine_is_refused_and_not_saved() {
    let fixture = fixture();
    let mut invalid = machine("vps-agents");
    invalid.host = "-oProxyCommand=x".to_string();

    assert!(matches!(
        fixture.host.add_machine(invalid),
        Err(LinksError::Invalid(_))
    ));
    assert!(fixture.host.machines().expect("list").is_empty());
}

#[test]
fn unlinking_removes_the_record() {
    let fixture = fixture();
    let added = fixture
        .host
        .add_machine(machine("vps-agents"))
        .expect("add");

    assert_eq!(fixture.host.unlink(added.id()), Ok(true));

    assert!(fixture.host.machines().expect("list").is_empty());
    assert_eq!(fixture.host.unlink(added.id()), Ok(false));
}

#[test]
fn the_pins_live_beside_the_database() {
    let directory = tempfile::tempdir().expect("temp dir");
    let database = directory.path().join("dbflux.db");

    let host = MachinesHost::production(&database, Arc::new(MemoryKeyring::default()));

    assert!(host.is_ok());
}

#[test]
fn reconnecting_a_machine_without_a_pin_is_refused() {
    let fixture = fixture();
    let added = fixture
        .host
        .add_machine(machine("vps-agents"))
        .expect("add");

    assert_eq!(
        fixture.host.reconnect(added.id()),
        Err(LinksError::NotEnrolled)
    );
}

#[test]
fn unlinking_waits_for_a_link_operation_in_flight() {
    let fixture = fixture();
    let added = fixture
        .host
        .add_machine(machine("vps-agents"))
        .expect("add");

    std::thread::scope(|scope| {
        let in_flight = fixture.host.lifecycle();
        let unlinking = scope.spawn(|| fixture.host.unlink(added.id()));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(
            !unlinking.is_finished(),
            "unlink holds off while a reconnect or connect runs"
        );
        drop(in_flight);
        assert_eq!(unlinking.join().expect("thread"), Ok(true));
    });
}

#[cfg(unix)]
#[test]
fn a_failed_unlink_keeps_a_machine_that_was_stopped_on_purpose_stopped() {
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = fixture();
    let added = fixture.host.add_machine(machine("vps")).expect("add");
    let pins = fixture._directory.path().join("machine-pins");
    std::fs::create_dir_all(&pins).expect("pin directory");
    std::fs::write(pins.join(format!("{}.known_hosts", added.id())), b"pin").expect("pin");
    let (_sender, state) = tokio::sync::watch::channel(dbflux_machine_link::LinkState::Stopped);
    fixture.host.live().insert(
        added.id().to_string(),
        super::LiveLink { link: None, state },
    );
    std::fs::set_permissions(&pins, std::fs::Permissions::from_mode(0o500)).expect("lock");

    let result = fixture.host.unlink(added.id());

    std::fs::set_permissions(&pins, std::fs::Permissions::from_mode(0o700)).expect("unlock");
    assert!(
        result.is_err(),
        "the pin cannot be moved in a locked directory"
    );
    assert!(
        fixture.host.live().contains_key(added.id()),
        "the stopped entry stays, so a refresh does not start the machine"
    );
    assert_eq!(
        fixture.host.link_state(added.id()),
        Some(dbflux_machine_link::LinkState::Stopped)
    );
}

#[tokio::test]
async fn a_request_for_a_machine_with_no_link_is_not_connected() {
    let fixture = fixture();

    let reply = fixture
        .host
        .request(
            "no-such-machine",
            dbflux_ipc::daemon_socket::OperatorOp::ListProfiles,
        )
        .await
        .expect("the request task runs");

    assert_eq!(
        reply.unwrap_err(),
        dbflux_machine_link::LinkError::NotConnected
    );
}
