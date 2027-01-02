use crate::migrations::MigrationRegistry;
use crate::repositories::linked_machines::LinkedMachinesRepository;
use crate::repositories::machine_mcp::MachineMcpRepository;
use crate::sqlite::open_database;

/// A database that already links a machine keeps it, and none of its
/// connections is open to an AI client after the upgrade.
#[test]
fn machine_mcp_migration_keeps_the_linked_machines_and_allows_nothing() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("dbflux.db");

    let conn = open_database(&path).expect("open the database");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migration chain must establish the fixture");
    conn.execute_batch(
        "DROP TABLE cfg_machine_mcp_grants;
         DROP TABLE cfg_machine_mcp_clients;
         DROP TABLE cfg_machine_mcp_connections;
         DELETE FROM sys_migrations WHERE name = '063_cfg_machine_mcp';
         INSERT INTO cfg_linked_machines
             (id, display_name, host, user, remote_socket_path, enrollment, position)
             VALUES ('m1', 'vps', 'vps.example.com', 'operator', '/run/s.sock', 'pinned', 0);",
    )
    .expect("a populated pre-063 database");

    for _ in 0..2 {
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("the upgrade must run, and a second run must change nothing");
    }
    drop(conn);

    let machines = LinkedMachinesRepository::open_at(&path)
        .expect("open the machines")
        .list()
        .expect("list the machines");
    assert_eq!(machines.len(), 1);
    assert_eq!(machines[0].id, "m1");

    let permissions = MachineMcpRepository::open_at(&path).expect("open the permissions");
    assert_eq!(permissions.get("m1", "c1").expect("read"), None);
}
