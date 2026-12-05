//! The line of background repository writes of one manager.

use futures::channel::oneshot;

/// Hands out [`WriteTurn`]s in request order.
#[derive(Default)]
pub struct WriteQueue {
    tail: Option<oneshot::Receiver<()>>,
}

impl WriteQueue {
    /// Takes the next place in the line.
    pub fn next_turn(&mut self) -> WriteTurn {
        let (finished, tail) = oneshot::channel();

        WriteTurn {
            previous: self.tail.replace(tail),
            _finished: finished,
        }
    }
}

/// A place in the line of background writes. Writes started through a
/// [`WriteQueue`] reach the repository in the order they were requested, so
/// the last edit the user asked for is the one that is stored. Dropping the
/// turn (the write finished or was cancelled) lets the next one go.
pub struct WriteTurn {
    previous: Option<oneshot::Receiver<()>>,
    _finished: oneshot::Sender<()>,
}

impl WriteTurn {
    /// Resolves once every write requested before this one has finished.
    pub async fn wait(&mut self) {
        if let Some(previous) = self.previous.take() {
            // A cancelled sender means the earlier write is over, not an error.
            previous.await.ok();
        }
    }
}
