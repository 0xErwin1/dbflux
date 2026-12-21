//! The pump between the TLS session to an HTTPS proxy and one end of a
//! socket pair (C6).
//!
//! The driver is handed the other end of the pair as a [`ProvidedStream`], so
//! it runs its own protocol, and its own verified TLS, over a file descriptor
//! this process holds privately, exactly as it does over an SSH channel. No
//! port is bound: the pair is anonymous and the proxy socket is an outgoing
//! connection.
//!
//! One thread per stream owns the TLS session and both sockets, both
//! non-blocking, and waits in `poll(2)` for the side that can move. It ends
//! when both directions have finished, when either side fails, or when the
//! driver has gone and the proxy does not finish its half within
//! [`LINGER`].

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::os::unix::net::UnixStream;
use std::thread;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustls::ClientConnection;

const CHUNK: usize = 16 * 1024;
/// How long the proxy side may keep the stream open after the driver is gone.
const LINGER: Duration = Duration::from_secs(5);
/// The longest one wait in `poll(2)` lasts, so a deadline is never missed.
const TICK: Timespec = Timespec {
    tv_sec: 1,
    tv_nsec: 0,
};

/// Starts the pump for a session whose CONNECT was answered, and returns the
/// driver's end of the socket pair.
pub(super) fn spawn(connection: ClientConnection, socket: TcpStream) -> io::Result<UnixStream> {
    let (driver_end, bridge_end) = UnixStream::pair()?;
    bridge_end.set_nonblocking(true)?;
    socket.set_nonblocking(true)?;
    let mut bridge = Bridge::new(connection, socket, bridge_end);
    thread::Builder::new()
        .name("dbflux-proxy-tls".to_string())
        .spawn(move || bridge.run())?;
    Ok(driver_end)
}

struct Bridge {
    tls: ClientConnection,
    socket: TcpStream,
    local: UnixStream,
    to_proxy: Vec<u8>,
    to_local: Vec<u8>,
    local_finished: bool,
    close_sent: bool,
    proxy_finished: bool,
    local_shut: bool,
    write_shut: bool,
    failed: bool,
    linger_until: Option<Instant>,
    buffer: Vec<u8>,
}

impl Bridge {
    fn new(tls: ClientConnection, socket: TcpStream, local: UnixStream) -> Self {
        Self {
            tls,
            socket,
            local,
            to_proxy: Vec::new(),
            to_local: Vec::new(),
            local_finished: false,
            close_sent: false,
            proxy_finished: false,
            local_shut: false,
            write_shut: false,
            failed: false,
            linger_until: None,
            buffer: vec![0_u8; CHUNK],
        }
    }

    fn run(&mut self) {
        while !self.is_done() {
            if !self.step() {
                self.wait();
            }
        }
        self.release();
    }

    fn is_done(&self) -> bool {
        if self.failed {
            return true;
        }
        if self
            .linger_until
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return true;
        }
        self.local_finished
            && self.proxy_finished
            && self.to_proxy.is_empty()
            && self.to_local.is_empty()
    }

    fn release(&mut self) {
        // The driver sees the end of the stream whichever way this ended.
        self.local.shutdown(Shutdown::Both).ok();
        self.socket.shutdown(Shutdown::Both).ok();
    }

    /// Moves what can move; returns whether anything did.
    fn step(&mut self) -> bool {
        let mut moved = false;
        moved |= self.flush_tls();
        moved |= self.read_local();
        moved |= self.feed_tls();
        moved |= self.flush_tls();
        moved |= self.read_proxy();
        moved |= self.flush_local();
        moved |= self.finish_halves();
        moved
    }

    fn wait(&self) {
        let mut socket_flags = PollFlags::empty();
        if self.tls.wants_write() {
            socket_flags |= PollFlags::OUT;
        }
        if !self.proxy_finished && self.to_local.is_empty() && self.tls.wants_read() {
            socket_flags |= PollFlags::IN;
        }
        let mut local_flags = PollFlags::empty();
        if !self.local_finished && self.to_proxy.is_empty() {
            local_flags |= PollFlags::IN;
        }
        if !self.to_local.is_empty() {
            local_flags |= PollFlags::OUT;
        }
        let mut fds = [
            PollFd::new(&self.socket, socket_flags),
            PollFd::new(&self.local, local_flags),
        ];
        // An interrupted or failed wait only means the next turn comes
        // sooner; the sockets report their own errors when they are used.
        if let Err(error) = poll(&mut fds, Some(&TICK)) {
            log::debug!("[PROXY] poll failed: {error}");
        }
    }

    /// Writes the TLS records the session has ready to the proxy socket.
    fn flush_tls(&mut self) -> bool {
        let mut moved = false;
        while self.tls.wants_write() {
            match self.tls.write_tls(&mut self.socket) {
                Ok(0) => break,
                Ok(_) => moved = true,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    log::debug!("[PROXY] write to the proxy failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
        moved
    }

    fn read_local(&mut self) -> bool {
        if self.local_finished || !self.to_proxy.is_empty() {
            return false;
        }
        match self.local.read(&mut self.buffer) {
            Ok(0) => {
                self.local_finished = true;
                self.linger_until = Some(Instant::now() + LINGER);
                true
            }
            Ok(count) => {
                if let Some(chunk) = self.buffer.get(..count) {
                    self.to_proxy.extend_from_slice(chunk);
                }
                true
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => false,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => false,
            Err(error) => {
                log::debug!("[PROXY] local read failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    /// Hands the driver's bytes to the TLS session.
    fn feed_tls(&mut self) -> bool {
        let mut moved = false;
        while !self.to_proxy.is_empty() {
            match self.tls.writer().write(&self.to_proxy) {
                Ok(0) => break,
                Ok(count) => {
                    self.to_proxy.drain(..count);
                    moved = true;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => {
                    log::debug!("[PROXY] TLS write failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
        moved
    }

    fn read_proxy(&mut self) -> bool {
        if self.proxy_finished || !self.to_local.is_empty() {
            return false;
        }
        let mut moved = self.drain_plaintext();
        if !self.to_local.is_empty() || self.proxy_finished || self.failed {
            return moved;
        }
        match self.tls.read_tls(&mut self.socket) {
            Ok(0) => {
                // The socket ended; whatever the session still holds has
                // been drained above or is drained now.
                self.proxy_finished = true;
                moved = true;
            }
            Ok(_) => {
                moved = true;
                if let Err(error) = self.tls.process_new_packets() {
                    log::debug!("[PROXY] TLS error from the proxy: {error}");
                    // The alert the session queued goes out before it closes.
                    self.flush_tls();
                    self.failed = true;
                    return true;
                }
                self.drain_plaintext();
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => {
                log::debug!("[PROXY] read from the proxy failed: {error}");
                self.failed = true;
                moved = true;
            }
        }
        moved
    }

    /// Moves decrypted bytes the session holds into the local queue.
    fn drain_plaintext(&mut self) -> bool {
        let mut moved = false;
        loop {
            match self.tls.reader().read(&mut self.buffer) {
                Ok(0) => {
                    self.proxy_finished = true;
                    return true;
                }
                Ok(count) => {
                    if let Some(chunk) = self.buffer.get(..count) {
                        self.to_local.extend_from_slice(chunk);
                    }
                    moved = true;
                    if self.to_local.len() >= CHUNK {
                        return moved;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return moved,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    // The proxy closed the socket without close_notify.
                    self.proxy_finished = true;
                    return true;
                }
                Err(error) => {
                    log::debug!("[PROXY] TLS read failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
    }

    fn flush_local(&mut self) -> bool {
        let mut moved = false;
        while !self.to_local.is_empty() {
            match self.local.write(&self.to_local) {
                Ok(0) => break,
                Ok(count) => {
                    self.to_local.drain(..count);
                    moved = true;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    log::debug!("[PROXY] local write failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
        moved
    }

    /// Passes each side's end of stream on once what preceded it has been
    /// delivered.
    fn finish_halves(&mut self) -> bool {
        let mut moved = false;
        if self.local_finished && self.to_proxy.is_empty() && !self.close_sent {
            self.tls.send_close_notify();
            self.close_sent = true;
            moved = true;
        }
        if self.close_sent && !self.tls.wants_write() && !self.proxy_finished_writing() {
            self.socket.shutdown(Shutdown::Write).ok();
            moved = true;
        }
        if self.proxy_finished && self.to_local.is_empty() && !self.local_shut {
            self.local.shutdown(Shutdown::Write).ok();
            self.local_shut = true;
            moved = true;
        }
        moved
    }

    /// Returns whether the write half of the proxy socket was already shut,
    /// and records that it is now.
    fn proxy_finished_writing(&mut self) -> bool {
        std::mem::replace(&mut self.write_shut, true)
    }
}
