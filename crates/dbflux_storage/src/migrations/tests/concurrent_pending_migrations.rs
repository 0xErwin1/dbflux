use rusqlite::{Connection, Transaction};

use crate::migrations::{Migration, MigrationError, MigrationRegistry};

struct CreatesTable(&'static str);

impl Migration for CreatesTable {
    fn name(&self) -> &str {
        self.0
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(&format!("CREATE TABLE {} (id INTEGER)", self.0))?;
        Ok(())
    }
}

fn registry() -> MigrationRegistry {
    let mut registry = MigrationRegistry {
        migrations: Vec::new(),
    };
    registry.register(CreatesTable("first"));
    registry.register(CreatesTable("second"));
    registry.register(CreatesTable("third"));
    registry
}

#[test]
fn a_migration_another_process_recorded_after_the_pending_list_was_read_is_skipped() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");
    let registry = registry();

    let waiting = Connection::open(&path).unwrap();
    let stale_pending = registry.get_pending(&waiting).unwrap();
    assert_eq!(stale_pending.len(), 3);

    let other_process = Connection::open(&path).unwrap();
    registry.run_all(&other_process).unwrap();

    registry
        .apply_remaining(&waiting, stale_pending)
        .expect("the migrations the other process applied are not run again");

    let recorded: i64 = waiting
        .query_row("SELECT COUNT(*) FROM sys_migrations", [], |row| row.get(0))
        .unwrap();
    assert_eq!(recorded, 3);
}

#[test]
fn migrations_nobody_recorded_yet_still_run_in_order() {
    let directory = tempfile::tempdir().unwrap();
    let connection = Connection::open(directory.path().join("dbflux.db")).unwrap();
    let registry = registry();

    registry.run_all(&connection).unwrap();

    let names: Vec<String> = connection
        .prepare("SELECT name FROM sys_migrations ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(names, ["first", "second", "third"]);
}
