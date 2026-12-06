#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use super::*;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;

fn manager_and_runtime() -> (SnippetManager, StorageRuntime) {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let repositories = runtime.shared_repositories().expect("repositories");
    let mut manager = SnippetManager::new(Arc::new(repositories.snippets));
    manager.load().expect("the cache loads");
    (manager, runtime)
}

fn draft(prefix: &str, language: &str) -> SnippetDraft {
    SnippetDraft {
        name: format!("Snippet {prefix}"),
        prefix: prefix.to_string(),
        language: language.to_string(),
        body: "SELECT $0".to_string(),
    }
}

#[test]
fn the_built_ins_are_listed_per_language() {
    let manager = manager_and_runtime().0;

    assert_eq!(manager.snippets_for_language("sql").len(), 6);
    assert!(manager.snippets_for_language("mongodb").is_empty());
    assert_eq!(manager.all().len(), 6);
}

#[test]
fn create_update_and_delete_refresh_the_cache() {
    let mut manager = manager_and_runtime().0;
    assert_eq!(manager.all().len(), 6);

    let created = manager.create(&draft("top", "sql")).unwrap();
    assert_eq!(manager.snippets_for_language("sql").len(), 7);

    manager.update(&created.id, &draft("topn", "sql")).unwrap();
    assert!(
        manager
            .snippets_for_language("sql")
            .iter()
            .any(|snippet| snippet.prefix == "topn")
    );

    assert!(manager.delete(&created.id).unwrap());
    assert_eq!(manager.all().len(), 6);
}

#[test]
fn a_failed_write_leaves_the_cache_untouched() {
    let mut manager = manager_and_runtime().0;
    let before = manager.all();

    assert!(matches!(
        manager.create(&draft("sel", "sql")),
        Err(SnippetError::DuplicatePrefix { .. })
    ));
    assert!(matches!(
        manager.create(&draft(" ", "sql")),
        Err(SnippetError::EmptyPrefix)
    ));
    assert!(matches!(
        manager.update("missing", &draft("x", "sql")),
        Err(SnippetError::NotFound(_))
    ));

    assert_eq!(manager.all(), before);
    assert_eq!(manager.snippets_for_language("sql").len(), 6);
}

#[test]
fn a_committed_write_succeeds_when_the_cache_cannot_be_reloaded() {
    let (mut manager, runtime) = manager_and_runtime();

    test_support::execute_batch(
        &runtime,
        "INSERT INTO snp_snippets
                 (id, name, prefix, language, body, builtin_key, created_at, updated_at)
             VALUES ('bad', 'bad', 'bad', 'sql', 'x', NULL, 1, 'not a timestamp')",
    )
    .unwrap();
    assert!(manager.repo.list_all().is_err());

    let created = manager.create(&draft("top", "sql")).unwrap();
    assert_eq!(created.prefix, "top");
    assert!(
        manager.all().is_empty() && manager.needs_warm_up(),
        "the cache reads empty and the next read request asks the repository again"
    );
}

#[test]
fn a_cold_cache_reads_empty() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let repositories = runtime.shared_repositories().expect("repositories");
    let manager = SnippetManager::new(Arc::new(repositories.snippets));

    assert!(manager.all().is_empty());
    assert!(manager.snippets_for_language("sql").is_empty());
    assert!(!manager.is_loaded());
}

#[test]
fn a_list_from_an_earlier_operation_never_replaces_a_later_one() {
    let mut manager = manager_and_runtime().0;
    let kept = manager.all();
    let earlier = manager.next_operation().sequence;
    let later = manager.next_operation().sequence;

    assert!(manager.apply_rows(later, kept.clone()));
    assert!(!manager.apply_rows(earlier, Vec::new()));
    assert!(!manager.mark_unloaded(earlier));

    assert_eq!(manager.all(), kept);
    assert!(manager.is_loaded());
}
