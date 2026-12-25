use std::io::Read;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use interprocess::local_socket::traits::Listener;
use interprocess::local_socket::{ListenerNonblockingMode, ListenerOptions, Name};

use super::{ServerOwner, connect_verified};
use crate::daemon_socket::current_uid;

/// An owner no connection made by this test process can match.
pub(crate) fn another_user() -> ServerOwner {
    ServerOwner::uid(current_uid().wrapping_add(1))
}

/// Accepts every connection on `name` and reports how many bytes each one sent
/// first; zero means it was closed with nothing written.
pub(crate) fn recording_listener(name: Name<'_>) -> mpsc::Receiver<usize> {
    let listener = ListenerOptions::new()
        .name(name)
        .nonblocking(ListenerNonblockingMode::Neither)
        .create_sync()
        .expect("bind test listener");
    let (sender, receiver) = mpsc::channel();

    thread::spawn(move || {
        while let Ok(mut stream) = listener.accept() {
            let sender = sender.clone();
            thread::spawn(move || {
                let mut buffer = [0u8; 4096];
                let read = stream.read(&mut buffer).unwrap_or(0);
                sender.send(read).ok();
            });
        }
    });

    receiver
}

/// Bytes sent by each of the next `connections` connections.
pub(crate) fn received(listener: &mpsc::Receiver<usize>, connections: usize) -> Vec<usize> {
    (0..connections)
        .map(|_| {
            listener
                .recv_timeout(Duration::from_secs(10))
                .expect("connection was reported")
        })
        .collect()
}

fn socket_name(label: &str) -> Name<'static> {
    crate::socket::driver_socket_name(&format!("peer-{label}-{}", std::process::id()))
        .expect("socket name")
}

#[test]
fn a_server_owned_by_this_user_is_connected() {
    let listener = recording_listener(socket_name("same"));

    let stream = connect_verified(socket_name("same"), ServerOwner::CURRENT_USER);
    assert!(stream.is_ok());
    drop(stream);

    assert_eq!(received(&listener, 1), [0]);
}

#[test]
fn a_server_owned_by_another_user_is_refused_with_a_clear_error() {
    let listener = recording_listener(socket_name("other"));

    let error = connect_verified(socket_name("other"), another_user())
        .expect_err("another user's server must be refused");

    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(
        error.to_string().contains("belongs to another user"),
        "{error}"
    );
    assert_eq!(received(&listener, 1), [0]);
}

/// Without a uid map, this process and any other user both read as 65534.
#[cfg(target_os = "linux")]
#[test]
fn an_unmapped_uid_never_matches() {
    use super::owner_mismatch;

    assert_eq!(owner_mismatch(1000, 1000), None);
    assert!(owner_mismatch(65_534, 65_534).is_some());
}
