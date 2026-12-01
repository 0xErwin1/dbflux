#![allow(clippy::expect_used, clippy::unwrap_used)]

use super::{OffRuntimeDrop, with_inline_drops};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

struct DropProbe(mpsc::Sender<(thread::ThreadId, bool)>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0
            .send((
                thread::current().id(),
                tokio::runtime::Handle::try_current().is_ok(),
            ))
            .expect("receiver is alive");
    }
}

#[test]
fn drops_off_the_calling_thread_outside_runtime() {
    let (sender, receiver) = mpsc::channel();
    drop(OffRuntimeDrop::new(DropProbe(sender)));
    let (thread_id, in_runtime) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(thread_id, thread::current().id());
    assert!(!in_runtime);
}

#[test]
fn drops_inline_inside_an_inline_drop_scope() {
    let (sender, receiver) = mpsc::channel();
    with_inline_drops(|| drop(OffRuntimeDrop::new(DropProbe(sender))));
    assert_eq!(
        receiver.try_recv().unwrap(),
        (thread::current().id(), false)
    );
}

#[test]
fn inline_drop_scope_ends_with_its_closure() {
    with_inline_drops(|| {});
    let (sender, receiver) = mpsc::channel();
    drop(OffRuntimeDrop::new(DropProbe(sender)));
    let (thread_id, _) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(thread_id, thread::current().id());
}

#[tokio::test]
async fn inline_drop_scope_still_leaves_the_runtime() {
    let (sender, receiver) = mpsc::channel();
    with_inline_drops(|| drop(OffRuntimeDrop::new(DropProbe(sender))));
    let (thread_id, in_runtime) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(thread_id, thread::current().id());
    assert!(!in_runtime);
}

#[tokio::test]
async fn last_shared_owner_drops_off_runtime() {
    let (sender, receiver) = mpsc::channel();
    let owner = Arc::new(OffRuntimeDrop::new(DropProbe(sender)));
    let last_owner = Arc::clone(&owner);
    drop(owner);
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    tokio::spawn(async move { drop(last_owner) }).await.unwrap();
    let (thread_id, in_runtime) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(thread_id, thread::current().id());
    assert!(!in_runtime);
}

#[test]
fn nested_inline_drop_scope_restores_outer_scope() {
    with_inline_drops(|| {
        with_inline_drops(|| {});
        let (sender, receiver) = mpsc::channel();
        drop(OffRuntimeDrop::new(DropProbe(sender)));
        assert_eq!(receiver.try_recv().unwrap().0, thread::current().id());
    });
}

#[test]
fn inline_drop_scope_is_cleared_after_panic() {
    let unwound = std::panic::catch_unwind(|| with_inline_drops(|| panic!("scope body panicked")));
    assert!(unwound.is_err());
    let (sender, receiver) = mpsc::channel();
    drop(OffRuntimeDrop::new(DropProbe(sender)));
    let (thread_id, _) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(thread_id, thread::current().id());
}
