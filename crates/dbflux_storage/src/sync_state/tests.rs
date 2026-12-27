use std::{
    cell::{Cell, RefCell},
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
    rc::Rc,
};

use rusqlite::trace::{TraceEvent, TraceEventCodes};

use super::*;
use crate::{SyncCollection, bootstrap::StorageRuntime, test_support};

struct Fixture {
    state: SyncState,
    lock: SyncLock,
    /// Last, so that the connections are closed when it removes its directory.
    runtime: StorageRuntime,
}

impl Fixture {
    fn new() -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        let lock = runtime.try_sync_lock().expect("lock").expect("free");
        let state = lock.state().expect("state");

        Self {
            state,
            lock,
            runtime,
        }
    }

    fn sql(&self, sql: &str) {
        test_support::execute_batch(&self.runtime, sql).expect("sql");
    }

    fn count(&self, sql: &str) -> i64 {
        test_support::query_i64(&self.runtime, sql, &[]).expect("count")
    }

    fn tables(&self) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name IN ('syn_store', 'syn_store_messages')",
        )
    }

    fn append(&self, base: &[(&str, u64)], added: &[(&str, &[&str])]) -> bool {
        self.state
            .append_messages(&counts(base), &lists(added))
            .expect("append")
    }

    fn messages(&self) -> Vec<(String, u64, String)> {
        messages(&self.state).expect("read")
    }

    fn save(&self, text: Option<&str>) {
        save(&self.state, text).expect("save")
    }

    fn flow(&self) -> Option<String> {
        self.state.flow_state().expect("flow state")
    }
}

fn counts(base: &[(&str, u64)]) -> BTreeMap<String, u64> {
    base.iter()
        .map(|(list, count)| ((*list).to_owned(), *count))
        .collect()
}

fn lists(added: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    added
        .iter()
        .map(|(list, bodies)| {
            let bodies = bodies.iter().map(|body| (*body).to_owned()).collect();
            ((*list).to_owned(), bodies)
        })
        .collect()
}

fn messages(state: &SyncState) -> Result<Vec<(String, u64, String)>, StorageError> {
    let mut read = Vec::new();
    let taken = state.read_messages(|list, place, body| {
        read.push((list.to_owned(), place, body.to_owned()));
        Ok::<_, std::convert::Infallible>(())
    })?;
    let Ok(()) = taken;
    Ok(read)
}

fn save(state: &SyncState, text: Option<&str>) -> Result<(), StorageError> {
    let accepted =
        state.replace_flow_state(|_| Ok::<_, std::convert::Infallible>(text.map(str::to_owned)))?;
    let Ok(()) = accepted;
    Ok(())
}

fn row(list: &str, place: u64, body: &str) -> (String, u64, String) {
    (list.to_owned(), place, body.to_owned())
}

#[test]
fn nothing_is_created_until_something_is_saved() {
    let fixture = Fixture::new();

    assert_eq!(fixture.messages(), Vec::new());
    assert_eq!(fixture.flow(), None);
    assert_eq!(fixture.tables(), 0);
    assert!(fixture.append(&[], &[]));
    assert!(fixture.append(&[("a", 0)], &[("a", &[])]));
    assert_eq!(fixture.tables(), 0);
    assert!(!fixture.append(&[("a", 1)], &[("a", &["x"])]));
    assert_eq!(fixture.tables(), 0);
    fixture.state.clear_messages().expect("clear");
    fixture.save(None);
    assert_eq!(fixture.tables(), 0);
}

#[test]
fn what_a_newer_build_saved_is_neither_read_nor_changed() {
    let fixture = Fixture::new();
    assert!(fixture.append(&[], &[("a", &["x"])]));
    fixture.save(Some("flow"));
    fixture.sql("UPDATE syn_store SET format = 2");

    let state = &fixture.state;
    let results = [
        messages(state).map(drop),
        state.flow_state().map(drop),
        state
            .append_messages(&counts(&[("a", 1)]), &lists(&[("a", &["y"])]))
            .map(drop),
        state
            .append_messages(&counts(&[("a", 1)]), &lists(&[]))
            .map(drop),
        state.clear_messages(),
        save(state, None),
        save(state, Some("other")),
    ];

    for result in results {
        assert!(
            matches!(result, Err(StorageError::SyncStateNewerFormat { found: 2 })),
            "{result:?}"
        );
    }
    assert_eq!(fixture.count("SELECT COUNT(*) FROM syn_store_messages"), 1);
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_store WHERE flow_state = 'flow' AND format = 2"),
        1
    );
}

#[test]
fn a_list_grows_in_order_from_the_length_it_has() {
    let fixture = Fixture::new();

    assert!(fixture.append(&[], &[("b", &["b1"]), ("a", &["a1", "a2"])]));
    assert!(fixture.append(&[("a", 2), ("b", 1)], &[("a", &["a3"]), ("c", &["c1"])]));

    assert_eq!(
        fixture.messages(),
        [
            row("a", 1, "a1"),
            row("a", 2, "a2"),
            row("a", 3, "a3"),
            row("b", 1, "b1"),
            row("c", 1, "c1"),
        ]
    );
}

#[test]
fn an_append_from_other_lengths_writes_nothing() {
    let fixture = Fixture::new();
    assert!(fixture.append(&[], &[("a", &["a1"]), ("b", &["b1"])]));
    let held = fixture.messages();

    for base in [
        &[][..],
        &[("a", 1)],
        &[("a", 1), ("b", 1), ("c", 1)],
        &[("a", 2), ("b", 1)],
        &[("a", 1), ("c", 1)],
    ] {
        assert!(!fixture.append(base, &[("a", &["new"])]), "{base:?}");
        assert!(!fixture.append(base, &[]), "{base:?}");
    }

    assert_eq!(fixture.messages(), held);
    assert!(fixture.append(&[("a", 1), ("b", 1), ("c", 0)], &[]));
}

#[test]
fn an_append_that_fails_part_way_stores_none_of_it() {
    let fixture = Fixture::new();
    assert!(fixture.append(&[], &[("a", &["a1"])]));
    fixture.sql(
        "CREATE TRIGGER fail BEFORE INSERT ON syn_store_messages WHEN NEW.body = 'boom'
         BEGIN SELECT RAISE(ABORT, 'boom'); END",
    );

    let result = fixture.state.append_messages(
        &counts(&[("a", 1)]),
        &lists(&[("a", &["a2"]), ("b", &["boom"])]),
    );

    assert!(result.is_err());
    assert_eq!(fixture.messages(), [row("a", 1, "a1")]);
}

#[test]
fn a_message_that_is_not_text_is_told_by_its_place() {
    let fixture = Fixture::new();
    assert!(fixture.append(&[], &[("a", &["a1", "secret"])]));
    fixture.sql("UPDATE syn_store_messages SET body = CAST(body AS BLOB) WHERE place = 2");

    let error = messages(&fixture.state).expect_err("not text");

    assert_eq!(
        error.to_string(),
        "storage data error: message 2 of a is not text"
    );
}

#[test]
fn an_error_of_the_taker_ends_the_reading() {
    let fixture = Fixture::new();
    assert!(fixture.append(&[], &[("a", &["a1", "a2"])]));
    let mut taken = 0;

    let result = fixture.state.read_messages(|_, place, _| {
        taken += 1;
        Err(place)
    });

    assert_eq!(result.expect("read"), Err(1));
    assert_eq!(taken, 1);
}

#[test]
fn the_comparison_is_given_what_is_saved_and_can_refuse() {
    let fixture = Fixture::new();

    let refused = fixture.state.replace_flow_state(|stored| {
        assert_eq!(stored, None);
        Err::<Option<String>, _>("no")
    });
    assert_eq!(refused.expect("storage"), Err("no"));
    assert_eq!(fixture.tables(), 0);

    fixture.save(Some("one"));
    let refused = fixture.state.replace_flow_state(|stored| {
        assert_eq!(stored, Some("one"));
        Err::<Option<String>, _>("no")
    });

    assert_eq!(refused.expect("storage"), Err("no"));
    assert_eq!(fixture.flow().as_deref(), Some("one"));
    fixture.save(Some("two"));
    assert_eq!(fixture.flow().as_deref(), Some("two"));
}

#[test]
fn the_tables_go_with_the_last_thing_saved_in_them() {
    let fixture = Fixture::new();
    let tracking = fixture.runtime.change_tracking().expect("tracking");
    tracking
        .enable("space", SyncCollection::Snippet, 0)
        .expect("enable");
    let tracked = "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('syn_meta', 'syn_records')";

    assert!(fixture.append(&[], &[("a", &["a1"])]));
    fixture.save(Some("flow"));

    fixture.state.clear_messages().expect("clear");
    assert_eq!(fixture.flow().as_deref(), Some("flow"));
    assert_eq!(fixture.messages(), Vec::new());

    assert!(fixture.append(&[], &[("a", &["a1"])]));
    fixture.save(None);
    assert_eq!(fixture.flow(), None);
    assert_eq!(fixture.messages(), [row("a", 1, "a1")]);

    fixture.state.clear_messages().expect("clear");
    assert_eq!(fixture.tables(), 0);
    assert_eq!(fixture.count(tracked), 2);
}

#[test]
fn turning_tracking_off_leaves_what_the_client_saved() {
    let fixture = Fixture::new();
    let tracking = fixture.runtime.change_tracking().expect("tracking");
    tracking
        .enable("space", SyncCollection::Snippet, 0)
        .expect("enable");
    fixture.save(Some("flow"));

    tracking.disable(SyncCollection::Snippet).expect("disable");

    assert_eq!(fixture.flow().as_deref(), Some("flow"));
}

#[test]
fn a_commit_of_sync_waits_for_the_disk_and_the_others_keep_their_setting() {
    let fixture = Fixture::new();
    let pragma = |conn: &Connection, name: &str| -> i64 {
        conn.pragma_query_value(None, name, |row| row.get(0))
            .expect("pragma")
    };

    assert_eq!(pragma(&fixture.state.conn, "synchronous"), 2, "FULL");
    assert_eq!(pragma(&fixture.state.conn, "fullfsync"), 1);
    let other = fixture.runtime.open_dbflux_db().expect("other");
    assert_eq!(pragma(&other, "synchronous"), 1, "NORMAL");
    assert_eq!(pragma(&other, "fullfsync"), 0);
}

#[test]
fn one_holder_has_the_lock_until_it_and_its_states_are_dropped() {
    let Fixture {
        state,
        lock,
        runtime,
    } = Fixture::new();
    let second = lock.state().expect("second state");
    let other = StorageRuntime::for_path(runtime.dbflux_db_path().to_path_buf())
        .expect("another runtime on the database");
    let taken = || other.try_sync_lock().expect("try").is_none();

    assert!(runtime.try_sync_lock().expect("try").is_none());
    assert!(taken());
    drop(lock);
    assert!(taken());
    drop(state);
    assert!(taken());
    drop(second);
    assert!(!taken());
}

#[cfg(unix)]
#[test]
fn the_lock_is_a_private_file_beside_the_database_under_any_of_its_names() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let db = fixture.runtime.dbflux_db_path();
    let mut name = db.as_os_str().to_owned();
    name.push(".sync-lock");
    let mode = std::fs::metadata(name)
        .expect("lock file")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);

    let link = db.with_file_name("link.db");
    std::os::unix::fs::symlink(db, &link).expect("link");
    let other_name = StorageRuntime::for_path(link).expect("runtime");

    assert!(other_name.try_sync_lock().expect("try").is_none());
}

#[cfg(unix)]
#[test]
fn a_database_that_was_moved_is_an_error_and_not_a_new_one() {
    let Fixture {
        state,
        lock,
        runtime,
    } = Fixture::new();
    drop(state);
    let path = runtime.dbflux_db_path();
    std::fs::rename(path, path.with_file_name("moved.db")).expect("move");

    assert!(lock.state().is_err());
    assert!(!path.exists());
}

#[cfg(unix)]
#[test]
fn a_link_pointed_elsewhere_does_not_move_what_the_lock_opens() {
    let first = StorageRuntime::in_memory().expect("first");
    let second = StorageRuntime::in_memory().expect("second");
    let link = first.dbflux_db_path().with_file_name("link.db");
    std::os::unix::fs::symlink(first.dbflux_db_path(), &link).expect("link");
    let through_link = StorageRuntime::for_path(link.clone()).expect("runtime");
    let lock = through_link.try_sync_lock().expect("try").expect("free");

    std::fs::remove_file(&link).expect("unlink");
    std::os::unix::fs::symlink(second.dbflux_db_path(), &link).expect("relink");
    save(&lock.state().expect("state"), Some("flow")).expect("save");

    let saved = "SELECT COUNT(*) FROM sqlite_master WHERE name = 'syn_store'";
    assert_eq!(
        test_support::query_i64(&first, saved, &[]).expect("first"),
        1
    );
    assert_eq!(
        test_support::query_i64(&second, saved, &[]).expect("second"),
        0
    );
}

#[test]
fn a_saved_state_that_is_not_text_is_told_without_its_content() {
    let fixture = Fixture::new();
    fixture.save(Some("secret"));
    fixture.sql("UPDATE syn_store SET flow_state = CAST(flow_state AS BLOB)");

    let error = fixture.state.flow_state().expect_err("not text");

    assert_eq!(
        error.to_string(),
        "storage data error: the saved state of sync is not text"
    );
}

const HELD: &str = "sync lock held";

/// The other process of the tests below. One gives it the database on its
/// input, one gives it nothing. Ignored, so that a normal run does not wait on
/// its own input.
#[test]
#[ignore = "run by the tests of the lock that need a child process"]
fn hold_the_lock_for_another_process() {
    let mut path = String::new();
    std::io::stdin().read_line(&mut path).expect("path");
    if path.trim_end().is_empty() {
        return;
    }
    let runtime = StorageRuntime::for_path(path.trim_end().into()).expect("runtime");
    let _lock = runtime.try_sync_lock().expect("try").expect("free");
    println!("{HELD}");

    // Until the other side closes the pipe or kills this process.
    std::io::stdin()
        .read_line(&mut String::new())
        .expect("stdin");
}

#[test]
fn the_lock_is_free_after_its_last_holder_though_a_child_has_the_file() {
    let Fixture {
        state,
        lock,
        runtime,
    } = Fixture::new();
    let copy = lock.copy_of_the_file().expect("copy");
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "--ignored"])
        .arg("sync_state::tests::hold_the_lock_for_another_process")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::from(copy))
        .spawn()
        .expect("child");

    drop(lock);
    assert!(runtime.try_sync_lock().expect("try").is_none());
    drop(state);
    let free = runtime.try_sync_lock().expect("try").is_some();

    assert!(
        child.try_wait().expect("child").is_none(),
        "the child ended"
    );
    drop(child.stdin.take());
    child.wait().expect("wait");
    assert!(free);
}

#[test]
fn the_lock_of_a_killed_process_is_free() {
    let Fixture {
        state,
        lock,
        runtime,
    } = Fixture::new();
    drop((state, lock));

    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "--nocapture", "--ignored"])
        .arg("sync_state::tests::hold_the_lock_for_another_process")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("child");
    let mut input = child.stdin.take().expect("stdin");
    writeln!(input, "{}", runtime.dbflux_db_path().display()).expect("send the path");
    let output = BufReader::new(child.stdout.take().expect("stdout"));
    let held = output
        .lines()
        .map(|line| line.expect("line"))
        .any(|line| line.contains(HELD));
    assert!(held, "the child ended without the lock");

    assert!(runtime.try_sync_lock().expect("try").is_none());

    child.kill().expect("kill");
    child.wait().expect("wait");
    assert!(runtime.try_sync_lock().expect("try").is_some());
}

thread_local! {
    static INTRUDE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    static STATEMENTS_BEFORE: Cell<u32> = const { Cell::new(0) };
}

fn intrude_when_due(_: TraceEvent<'_>) {
    if let Some(left) = STATEMENTS_BEFORE.get().checked_sub(1) {
        STATEMENTS_BEFORE.set(left);
    } else if let Some(intrude) = INTRUDE.take() {
        intrude();
    }
}

/// Runs `write` with `intrude` just before its statement number `statements`.
/// `None` once `write` issues no such statement.
fn interleaved<T, U: 'static>(
    state: &mut SyncState,
    statements: u32,
    intrude: impl FnOnce() -> U + 'static,
    write: impl FnOnce(&SyncState) -> T,
) -> Option<(T, U)> {
    // SQLite swallows a panic of the callback, so the result is looked at here.
    let intruded = Rc::new(RefCell::new(None));
    let result = intruded.clone();
    STATEMENTS_BEFORE.set(statements);
    INTRUDE.set(Some(Box::new(move || {
        *result.borrow_mut() = Some(intrude());
    })));
    state
        .conn
        .trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(intrude_when_due))
        .expect("trace");
    let written = write(state);
    state
        .conn
        .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
        .expect("untrace");

    INTRUDE.set(None);
    let intruded = intruded.borrow_mut().take();
    intruded.map(|intruded| (written, intruded))
}

/// A connection of another process, which does not wait for a writer.
fn other_process(fixture: &Fixture) -> SyncState {
    let other = fixture.lock.state().expect("other");
    other
        .conn
        .busy_timeout(std::time::Duration::ZERO)
        .expect("no wait");
    other
}

#[test]
fn two_appends_from_one_base_never_both_store() {
    let mut fixture = Fixture::new();
    let append = |state: &SyncState, body: &str| {
        state.append_messages(&counts(&[("a", 1)]), &lists(&[("a", &[body])]))
    };

    for statements in 0.. {
        fixture.state.clear_messages().expect("clear");
        assert!(fixture.append(&[], &[("a", &["a1"])]));
        let other = other_process(&fixture);

        let Some((first, second)) = interleaved(
            &mut fixture.state,
            statements,
            move || append(&other, "second"),
            |state| append(state, "first"),
        ) else {
            assert!(statements > 1, "no statement was interleaved");
            break;
        };

        let first = first.unwrap_or_else(|error| panic!("at {statements}: {error}"));
        assert_eq!(
            first,
            !matches!(second, Ok(true)),
            "at {statements}: {second:?}"
        );
        assert_eq!(fixture.messages().len(), 2, "at {statements}");
    }
}

#[test]
fn two_saves_from_one_base_never_both_store() {
    let mut fixture = Fixture::new();
    let swap = |state: &SyncState, next: &str| {
        state.replace_flow_state(|stored| {
            (stored == Some("base"))
                .then(|| Some(next.to_owned()))
                .ok_or("changed")
        })
    };

    for statements in 0.. {
        fixture.save(Some("base"));
        let other = other_process(&fixture);

        let Some((first, second)) = interleaved(
            &mut fixture.state,
            statements,
            move || swap(&other, "second"),
            |state| swap(state, "first"),
        ) else {
            assert!(statements > 1, "no statement was interleaved");
            break;
        };

        let first = first.unwrap_or_else(|error| panic!("at {statements}: {error}"));
        let second_stored = matches!(second, Ok(Ok(())));
        assert_eq!(first.is_ok(), !second_stored, "at {statements}: {second:?}");
        let expected = if second_stored { "second" } else { "first" };
        assert_eq!(fixture.flow().as_deref(), Some(expected), "at {statements}");
    }
}

#[test]
fn the_messages_are_read_at_one_moment() {
    let mut fixture = Fixture::new();

    for statements in 0.. {
        fixture.state.clear_messages().expect("clear");
        assert!(fixture.append(&[], &[("a", &["a1"]), ("b", &["b1"])]));
        let before = fixture.messages();
        let other = other_process(&fixture);

        let Some((read, cleared)) = interleaved(
            &mut fixture.state,
            statements,
            move || other.clear_messages(),
            messages,
        ) else {
            assert!(statements > 1, "no statement was interleaved");
            break;
        };

        // A reader never holds a writer back.
        cleared.expect("clear");
        let read = read.unwrap_or_else(|error| panic!("at {statements}: {error}"));
        assert!(
            read == before || read.is_empty(),
            "at {statements}: {read:?}"
        );
    }
}

#[test]
fn the_flow_state_is_read_at_one_moment() {
    let mut fixture = Fixture::new();

    for statements in 0.. {
        fixture.save(Some("flow"));
        let other = other_process(&fixture);

        let Some((read, removed)) = interleaved(
            &mut fixture.state,
            statements,
            move || save(&other, None),
            SyncState::flow_state,
        ) else {
            assert!(statements > 0, "no statement was interleaved");
            break;
        };

        removed.expect("remove");
        let read = read.unwrap_or_else(|error| panic!("at {statements}: {error}"));
        assert!(
            matches!(read.as_deref(), None | Some("flow")),
            "at {statements}: {read:?}"
        );
    }
}

#[test]
fn whether_sync_saved_anything_is_known_without_the_lock() {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    let lock_file = {
        let mut name = runtime.dbflux_db_path().as_os_str().to_owned();
        name.push(".sync-lock");
        std::path::PathBuf::from(name)
    };

    assert!(!runtime.has_sync_state().expect("asked"));
    assert!(!lock_file.exists(), "asking takes no lock");

    let lock = runtime.try_sync_lock().expect("lock").expect("free");
    let state = lock.state().expect("state");
    save(&state, Some("flow")).expect("save");
    assert!(runtime.has_sync_state().expect("asked while it is held"));

    save(&state, None).expect("forget");
    assert!(!runtime.has_sync_state().expect("asked"));
}

#[test]
fn a_saved_state_of_a_newer_build_is_there_too() {
    let fixture = Fixture::new();
    fixture.save(Some("flow"));
    fixture.sql("UPDATE syn_store SET format = 2");

    assert!(fixture.runtime.has_sync_state().expect("asked"));
}
