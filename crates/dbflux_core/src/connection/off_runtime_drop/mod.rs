use std::cell::Cell;
use std::mem::{self, ManuallyDrop};
use std::ops::{Deref, DerefMut};
use std::{sync::mpsc, thread};

thread_local! {
    static INLINE_DROPS: Cell<bool> = const { Cell::new(false) };
}

/// Lets `OffRuntimeDrop` values released inside `body` close on this thread.
///
/// Only a dedicated teardown thread should use it: its caller waits for the
/// thread to finish and relies on the resource being closed by then. Anywhere
/// else, including the UI thread, a destructor that blocks on the network must
/// not run inline.
pub(crate) fn with_inline_drops<R>(body: impl FnOnce() -> R) -> R {
    struct Restore(bool);

    impl Drop for Restore {
        fn drop(&mut self) {
            INLINE_DROPS.with(|inline| inline.set(self.0));
        }
    }

    let _restore = Restore(INLINE_DROPS.with(|inline| inline.replace(true)));
    body()
}

fn drops_inline_here() -> bool {
    tokio::runtime::Handle::try_current().is_err() && INLINE_DROPS.with(Cell::get)
}

/// Owns a blocking resource whose destructor must not run on the thread that
/// releases it: neither a Tokio worker nor the UI thread. It closes on a
/// dedicated thread, except inside `with_inline_drops`.
pub struct OffRuntimeDrop<T: Send + 'static>(ManuallyDrop<T>);

impl<T: Send + 'static> OffRuntimeDrop<T> {
    pub fn new(value: T) -> Self {
        Self(ManuallyDrop::new(value))
    }
}

impl<T: Send + 'static> Deref for OffRuntimeDrop<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Send + 'static> DerefMut for OffRuntimeDrop<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: Send + 'static> Drop for OffRuntimeDrop<T> {
    #[expect(
        unsafe_code,
        reason = "`ManuallyDrop` moves the value out exactly once, in its owner's destructor"
    )]
    fn drop(&mut self) {
        if drops_inline_here() {
            // SAFETY: `drop` runs once and nothing reads `self.0` afterwards.
            unsafe { ManuallyDrop::drop(&mut self.0) };
            return;
        }
        // SAFETY: `drop` runs once and nothing reads `self.0` afterwards.
        let value = unsafe { ManuallyDrop::take(&mut self.0) };
        // Capturing the value directly would drop it on this thread if spawn failed.
        let (sender, receiver) = mpsc::channel::<T>();
        if let Err(error) = thread::Builder::new()
            .name("dbflux-connection-close".into())
            .spawn(move || drop(receiver.recv()))
        {
            mem::forget(value);
            log::error!("Leaked connection after failing to spawn its close thread: {error}");
        } else if let Err(error) = sender.send(value) {
            mem::forget(error.0);
            log::error!("Leaked connection because its close thread disconnected before handoff");
        }
    }
}

#[cfg(test)]
mod tests;
