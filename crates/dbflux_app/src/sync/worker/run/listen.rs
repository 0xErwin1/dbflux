//! The stream on which the server says that a head moved. A thread of its own
//! reads it, for as long as one stream is open, and only tells the worker.

use std::thread;

use dbflux_sync_client::{ApiError, Listener};

use super::{Message, Runner};
use crate::sync::worker::schedule::StreamEnd;

impl Runner {
    /// Opens a stream with the session of the last round. What becomes of it
    /// arrives on the queue, and no failure of it is one of sync: rounds go on
    /// without it.
    pub(super) fn listen(&mut self) {
        let now = self.clock.now();
        let account = self.account.as_ref();
        let Some(listener) = account.and_then(|account| account.session.listener()) else {
            self.schedule.stream_ended(now, StreamEnd::Failed(None));
            return;
        };

        let queue = self.queue.clone();
        let spawned = thread::Builder::new()
            .name("dbflux-sync-events".to_owned())
            .spawn(move || {
                let end = follow(listener, || {
                    // It fails only if the worker ended, as below.
                    queue.send(Message::StreamOpened).ok();
                });
                queue.send(Message::StreamEnded(end)).ok();
            });

        match spawned {
            Ok(_) => self.schedule.stream_asked(now),
            Err(error) => {
                log::warn!("sync: no thread to listen on: {error}");
                self.schedule.stream_ended(now, StreamEnd::Failed(None));
            }
        }
    }
}

fn follow(listener: Listener, opened: impl FnOnce()) -> StreamEnd {
    let told = listener.open().and_then(|stream| {
        opened();
        stream.wait()
    });

    match told {
        Ok(true) => StreamEnd::Told,
        Ok(false) => StreamEnd::Quiet,
        Err(error) => {
            log::debug!("sync: no stream of events: {error}");
            StreamEnd::Failed(match error {
                ApiError::Wait { retry_after, .. } => retry_after,
                _ => None,
            })
        }
    }
}
