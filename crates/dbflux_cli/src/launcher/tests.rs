use super::*;
use std::cell::{Cell, RefCell};

fn opened_path(message: &IpcMessage) -> PathBuf {
    match message {
        IpcMessage::OpenScript { path } => path.clone(),
        other => panic!("expected OpenScript, got {other:?}"),
    }
}

#[test]
fn relative_path_resolves_against_current_directory() {
    let message = open_script_message(Path::new("does-not-exist-yet.sql")).expect("absolute path");
    let expected = std::env::current_dir()
        .expect("current dir")
        .join("does-not-exist-yet.sql");
    assert_eq!(opened_path(&message), expected);
}

#[test]
fn every_path_is_opened_in_the_running_instance() {
    let sent = RefCell::new(Vec::new());
    let spawned = Cell::new(false);
    let paths = [PathBuf::from("first.sql"), PathBuf::from("second.sql")];

    let code = open_all(
        &paths,
        |message, _timeout| {
            sent.borrow_mut().push(opened_path(&message));
            Ok(())
        },
        || {
            spawned.set(true);
            Ok(())
        },
    );

    assert_eq!(code, 0);
    assert!(!spawned.get());
    let sent = sent.into_inner();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].ends_with("first.sql"));
    assert!(sent[1].ends_with("second.sql"));
}

#[test]
fn spawns_gui_when_no_instance_answers_then_opens_every_path() {
    let sent = RefCell::new(Vec::new());
    let spawned = Cell::new(false);
    let paths = [PathBuf::from("first.sql"), PathBuf::from("second.sql")];

    let code = open_all(
        &paths,
        |message, _timeout| {
            if !spawned.get() {
                return Err(io::Error::other("no instance"));
            }
            sent.borrow_mut().push(opened_path(&message));
            Ok(())
        },
        || {
            spawned.set(true);
            Ok(())
        },
    );

    assert_eq!(code, 0);
    assert!(spawned.get());
    assert_eq!(sent.into_inner().len(), 2);
}

#[test]
fn failed_open_of_one_path_still_opens_the_rest() {
    let sent = RefCell::new(Vec::new());
    let paths = [
        PathBuf::from("first.sql"),
        PathBuf::from("second.sql"),
        PathBuf::from("third.sql"),
    ];

    let code = open_all(
        &paths,
        |message, _timeout| {
            let path = opened_path(&message);
            if path.ends_with("second.sql") {
                return Err(io::Error::other("denied"));
            }
            sent.borrow_mut().push(path);
            Ok(())
        },
        || Ok(()),
    );

    assert_eq!(code, 1);
    let sent = sent.into_inner();
    assert_eq!(sent.len(), 2);
    assert!(sent[1].ends_with("third.sql"));
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "no answer")
}

#[test]
fn unresponsive_instance_is_reported_without_spawning_another_gui() {
    let sends = Cell::new(0);
    let spawned = Cell::new(false);
    let paths = [PathBuf::from("first.sql"), PathBuf::from("second.sql")];

    let code = open_all(
        &paths,
        |_, _timeout| {
            sends.set(sends.get() + 1);
            Err(timed_out())
        },
        || {
            spawned.set(true);
            Ok(())
        },
    );

    assert_eq!(code, 1);
    assert!(!spawned.get());
    assert_eq!(sends.get(), 1);
}

#[test]
fn retries_stop_when_the_spawned_instance_does_not_answer() {
    let sends = Cell::new(0);
    let spawned = Cell::new(false);

    let code = open_all(
        &[PathBuf::from("first.sql")],
        |_, _timeout| {
            sends.set(sends.get() + 1);
            if spawned.get() {
                Err(timed_out())
            } else {
                Err(io::Error::new(io::ErrorKind::ConnectionRefused, "none"))
            }
        },
        || {
            spawned.set(true);
            Ok(())
        },
    );

    assert_eq!(code, 1);
    assert!(spawned.get());
    assert_eq!(sends.get(), 2);
}

#[test]
fn instance_that_stops_answering_midway_skips_the_remaining_paths() {
    let sends = Cell::new(0);
    let paths = [
        PathBuf::from("first.sql"),
        PathBuf::from("second.sql"),
        PathBuf::from("third.sql"),
    ];

    let code = open_all(
        &paths,
        |_, _timeout| {
            sends.set(sends.get() + 1);
            if sends.get() == 1 {
                Ok(())
            } else {
                Err(timed_out())
            }
        },
        || Ok(()),
    );

    assert_eq!(code, 1);
    assert_eq!(sends.get(), 2);
}

#[test]
fn focus_of_running_instance_exits_successfully() {
    assert_eq!(focus_or_start_with(|| Ok(())), Dispatch::Exit(0));
}

#[test]
fn missing_instance_starts_the_gui() {
    let refused = || Err(io::Error::new(io::ErrorKind::ConnectionRefused, "none"));
    assert_eq!(focus_or_start_with(refused), Dispatch::RunGui);
}

#[test]
fn unresponsive_instance_is_not_replaced_by_a_new_gui() {
    assert_eq!(focus_or_start_with(|| Err(timed_out())), Dispatch::Exit(1));
}

#[test]
fn request_after_spawn_waits_for_the_new_instance_to_start() {
    let timeouts = RefCell::new(Vec::new());
    let spawned = Cell::new(false);
    let paths = [PathBuf::from("first.sql"), PathBuf::from("second.sql")];

    let code = open_all(
        &paths,
        |_, timeout| {
            timeouts.borrow_mut().push(timeout);
            if spawned.get() {
                Ok(())
            } else {
                Err(io::Error::new(io::ErrorKind::ConnectionRefused, "none"))
            }
        },
        || {
            spawned.set(true);
            Ok(())
        },
    );

    assert_eq!(code, 0);
    assert_eq!(
        timeouts.into_inner(),
        [
            APP_CONTROL_TIMEOUT,
            APP_CONTROL_STARTUP_TIMEOUT,
            APP_CONTROL_TIMEOUT
        ]
    );
}
