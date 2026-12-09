use std::sync::Arc;

use super::*;
use crate::migrations::MigrationRegistry;
use crate::sqlite::open_database;

fn migrated(directory: &tempfile::TempDir) -> (EnvironmentsRepository, OwnedConnection) {
    let conn = open_database(&directory.path().join("dbflux.db")).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    #[allow(clippy::arc_with_non_send_sync)]
    let conn = Arc::new(conn);
    (EnvironmentsRepository::new(conn.clone()), conn)
}

fn custom(id: &str, name: &str, rule: &str) -> EnvironmentDto {
    EnvironmentDto {
        id: id.to_string(),
        name: Some(name.to_string()),
        tone: "success".to_string(),
        rule: rule.to_string(),
        built_in: false,
    }
}

fn built_in(id: &str, tone: &str) -> EnvironmentDto {
    EnvironmentDto {
        id: id.to_string(),
        name: None,
        tone: tone.to_string(),
        rule: "none".to_string(),
        built_in: true,
    }
}

#[test]
fn fresh_database_seeds_built_in_environments_without_rules() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, _conn) = migrated(&directory);

    assert_eq!(
        repository.list().expect("list"),
        vec![
            built_in("development", "info"),
            built_in("staging", "warning"),
            built_in("production", "danger"),
        ]
    );
}

#[test]
fn custom_environments_follow_built_ins_in_insertion_order() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, _conn) = migrated(&directory);

    repository
        .upsert(&custom("b-id", "QA", "warn_only"))
        .expect("insert");
    repository
        .upsert(&custom("a-id", "Demo", "none"))
        .expect("insert");

    let ids: Vec<String> = repository
        .list()
        .expect("list")
        .into_iter()
        .map(|environment| environment.id)
        .collect();
    assert_eq!(
        ids,
        ["development", "staging", "production", "b-id", "a-id"]
    );
}

#[test]
fn upsert_updates_rule_of_a_built_in_without_changing_its_flag() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, _conn) = migrated(&directory);

    let mut production = built_in("production", "danger");
    production.rule = "block_destructive".to_string();
    production.built_in = false;
    repository.upsert(&production).expect("update");

    let stored = repository
        .list()
        .expect("list")
        .into_iter()
        .find(|environment| environment.id == "production")
        .expect("production row");
    assert_eq!(stored.rule, "block_destructive");
    assert!(stored.built_in);
}

#[test]
fn outcome_after_a_lost_delete_reports_the_current_row() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, conn) = migrated(&directory);
    repository
        .upsert(&custom("qa-id", "QA", "none"))
        .expect("insert");
    for profile in ["p1", "p2"] {
        conn.execute(
            "INSERT INTO cfg_connection_profiles (id, name, custom_environment_id) VALUES (?1, ?1, 'qa-id')",
            [profile],
        )
        .expect("profile");
    }

    assert_eq!(
        repository
            .delete_outcome_after_race("qa-id")
            .expect("outcome"),
        EnvironmentDeleteOutcome::Kept(KeptReason::AssignedToProfiles(2))
    );
    assert_eq!(
        repository
            .delete_outcome_after_race("gone-id")
            .expect("outcome"),
        EnvironmentDeleteOutcome::NotFound
    );
}

#[test]
fn built_in_environments_are_never_deleted() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, _conn) = migrated(&directory);

    assert_eq!(
        repository.delete_custom("production").expect("delete"),
        EnvironmentDeleteOutcome::Kept(KeptReason::BuiltIn)
    );
    assert_eq!(repository.list().expect("list").len(), 3);
}

#[test]
fn custom_environment_assigned_to_a_profile_is_kept() {
    let directory = tempfile::tempdir().expect("temp dir");
    let (repository, conn) = migrated(&directory);
    repository
        .upsert(&custom("qa-id", "QA", "read_only"))
        .expect("insert");
    conn.execute(
        "INSERT INTO cfg_connection_profiles (id, name, custom_environment_id) VALUES ('p1', 'P1', 'qa-id')",
        [],
    )
    .expect("profile");

    assert_eq!(
        repository.delete_custom("qa-id").expect("delete"),
        EnvironmentDeleteOutcome::Kept(KeptReason::AssignedToProfiles(1))
    );
    assert_eq!(repository.list().expect("list").len(), 4);

    conn.execute(
        "UPDATE cfg_connection_profiles SET custom_environment_id = NULL",
        [],
    )
    .expect("unassign");
    assert_eq!(
        repository.delete_custom("qa-id").expect("delete"),
        EnvironmentDeleteOutcome::Deleted
    );
    assert_eq!(
        repository.delete_custom("qa-id").expect("delete"),
        EnvironmentDeleteOutcome::NotFound
    );
    assert_eq!(repository.list().expect("list").len(), 3);
}
