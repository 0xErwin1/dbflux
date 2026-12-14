//! A local peer a test holds for the whole dial.
//!
//! A port that was bound and then released can be handed to another process
//! before the dial happens, so a test that needs "something answers on this
//! port" never gets there by dropping its listener. The peer keeps the
//! listener bound, accepts every dial and closes it at once, and counts the
//! dials: a test asserts on how many connections were attempted instead of on
//! the platform's wording for a refused one.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;

pub(crate) struct HeldPeer {
    port: u16,
    dials: Arc<AtomicUsize>,
    stopping: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl HeldPeer {
    pub(crate) fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind an ephemeral port");
        let port = listener.local_addr().expect("bound address").port();
        let dials = Arc::new(AtomicUsize::new(0));
        let stopping = Arc::new(AtomicBool::new(false));

        let thread = std::thread::spawn({
            let dials = dials.clone();
            let stopping = stopping.clone();
            move || {
                for stream in listener.incoming() {
                    if stopping.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    dials.fetch_add(1, Ordering::SeqCst);
                    drop(stream);
                }
            }
        });

        Self {
            port,
            dials,
            stopping,
            thread: Some(thread),
        }
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// Connections the peer accepted. The peer counts a dial before it closes
    /// it, and a client only sees the close after that, so a call made once
    /// the connect attempt returned never misses the attempt's own dial.
    pub(crate) fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }
}

impl Drop for HeldPeer {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        // Wakes the accept loop; the wake-up dial itself is never counted.
        drop(TcpStream::connect(("127.0.0.1", self.port)).ok());
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            eprintln!("the held peer's thread panicked");
        }
    }
}
