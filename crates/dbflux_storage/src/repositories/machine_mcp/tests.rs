use super::*;
use crate::migrations::MigrationRegistry;
use crate::repositories::linked_machines::{LinkedMachineDto, LinkedMachinesRepository};
use crate::sqlite::open_database;

struct Fixture {
    machines: LinkedMachinesRepository,
    permissions: MachineMcpRepository,
    path: std::path::PathBuf,
    _directory: tempfile::TempDir,
}

/// A migrated database that links the machines `m1` and `m2`.
fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("dbflux.db");
    let conn = open_database(&path).expect("open the database");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");
    drop(conn);

    let machines = LinkedMachinesRepository::open_at(&path).expect("open the machines");
    for id in ["m1", "m2"] {
        machines.upsert(&machine(id)).expect("link a machine");
    }

    Fixture {
        machines,
        permissions: MachineMcpRepository::open_at(&path).expect("open the permissions"),
        path,
        _directory: directory,
    }
}

fn machine(id: &str) -> LinkedMachineDto {
    LinkedMachineDto {
        id: id.to_string(),
        display_name: id.to_string(),
        host: "vps.example.com".to_string(),
        port: 22,
        user: "operator".to_string(),
        identity_file: None,
        remote_socket_path: "/run/dbflux/operator.sock".to_string(),
        pinned_fingerprint: None,
        enrollment: "unenrolled".to_string(),
    }
}

fn binding(client: &str, roles: &[&str], policies: &[&str]) -> ConnectionMcpPolicyBinding {
    let owned = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect();
    ConnectionMcpPolicyBinding {
        actor_id: client.to_string(),
        role_ids: owned(roles),
        policy_ids: owned(policies),
    }
}

fn governance(enabled: bool, bindings: Vec<ConnectionMcpPolicyBinding>) -> ConnectionMcpGovernance {
    ConnectionMcpGovernance {
        enabled,
        policy_bindings: bindings,
    }
}

#[test]
fn a_connection_nobody_saved_allows_no_client_when_mcp_is_on_by_default() {
    let fixture = fixture();
    let conn = open_database(&fixture.path).expect("open the database");
    conn.execute(
        "INSERT INTO cfg_governance_settings (id, mcp_enabled_by_default) VALUES (1, 1)
         ON CONFLICT(id) DO UPDATE SET mcp_enabled_by_default = 1",
        [],
    )
    .expect("turn MCP on by default");

    assert_eq!(fixture.permissions.get("m1", "c1").expect("read"), None);
    assert_eq!(
        fixture
            .permissions
            .allowed_clients("m1", "c1")
            .expect("read"),
        Vec::new()
    );
}

#[test]
fn saved_permissions_come_back_as_they_were_and_only_for_their_connection() {
    let fixture = fixture();
    let saved = governance(
        true,
        vec![
            binding("zed", &["reader", "auditor"], &["p2", "p1"]),
            binding("claude", &[], &["reader"]),
        ],
    );

    fixture
        .permissions
        .set("m1", "c1", Some(&saved))
        .expect("save");

    let read = |machine, connection| {
        fixture
            .permissions
            .get(machine, connection)
            .expect("read the permissions")
    };
    assert_eq!(read("m1", "c1"), Some(saved.clone()));
    assert_eq!(read("m1", "c2"), None);
    assert_eq!(read("m2", "c1"), None, "the same id on another machine");
    assert_eq!(
        fixture
            .permissions
            .allowed_clients("m1", "c1")
            .expect("read"),
        saved.policy_bindings
    );
}

#[test]
fn a_connection_turned_off_keeps_its_clients_and_allows_none() {
    let fixture = fixture();
    let saved = governance(false, vec![binding("claude", &["reader"], &[])]);

    fixture
        .permissions
        .set("m1", "c1", Some(&saved))
        .expect("save");

    assert_eq!(
        fixture.permissions.get("m1", "c1").expect("read"),
        Some(saved)
    );
    assert_eq!(
        fixture
            .permissions
            .allowed_clients("m1", "c1")
            .expect("read"),
        Vec::new()
    );
}

#[test]
fn saving_again_replaces_what_was_there_and_saving_nothing_deletes_it() {
    let fixture = fixture();
    let first = governance(
        true,
        vec![
            binding("claude", &["admin"], &["p1"]),
            binding("zed", &["admin"], &[]),
        ],
    );
    let second = governance(true, vec![binding("claude", &["reader"], &[])]);

    fixture
        .permissions
        .set("m1", "c1", Some(&first))
        .expect("save");
    fixture
        .permissions
        .set("m1", "c1", Some(&second))
        .expect("save again");
    assert_eq!(
        fixture.permissions.get("m1", "c1").expect("read"),
        Some(second)
    );

    fixture.permissions.set("m1", "c1", None).expect("delete");
    assert_eq!(fixture.permissions.get("m1", "c1").expect("read"), None);
}

#[test]
fn a_save_that_fails_leaves_the_earlier_permissions() {
    let fixture = fixture();
    let saved = governance(true, vec![binding("claude", &["reader"], &[])]);
    fixture
        .permissions
        .set("m1", "c1", Some(&saved))
        .expect("save");

    let repeated = governance(
        true,
        vec![
            binding("claude", &["admin"], &[]),
            binding("claude", &[], &[]),
        ],
    );
    fixture
        .permissions
        .set("m1", "c1", Some(&repeated))
        .expect_err("one client twice has no single meaning");

    assert_eq!(
        fixture.permissions.get("m1", "c1").expect("read"),
        Some(saved)
    );
}

#[test]
fn unlinking_a_machine_deletes_its_permissions_and_no_others() {
    let fixture = fixture();
    let saved = governance(true, vec![binding("claude", &["reader"], &["p1"])]);
    for id in ["m1", "m2"] {
        fixture
            .permissions
            .set(id, "c1", Some(&saved))
            .expect("save");
    }

    fixture.machines.delete("m1").expect("unlink");
    fixture.machines.upsert(&machine("m1")).expect("link again");

    assert_eq!(fixture.permissions.get("m1", "c1").expect("read"), None);
    assert_eq!(
        fixture.permissions.get("m2", "c1").expect("read"),
        Some(saved)
    );
}

#[test]
fn a_machine_that_is_not_linked_takes_no_permissions() {
    let fixture = fixture();
    let saved = governance(true, vec![binding("claude", &["reader"], &[])]);

    fixture
        .permissions
        .set("gone", "c1", Some(&saved))
        .expect_err("the machine is not linked");

    assert_eq!(fixture.permissions.get("gone", "c1").expect("read"), None);
}
