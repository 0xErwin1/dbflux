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
        |message| {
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
        |message| {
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
        |message| {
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
