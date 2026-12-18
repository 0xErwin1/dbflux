//! The pump between one SSH channel and one end of a socket pair.
//!
//! The session thread owns every channel of a session and runs in
//! non-blocking mode, so a bridge never blocks: a write the peer cannot take
//! yet is kept and retried, and a read waits for the next turn. Bytes are
//! copied in order, none is dropped and none is duplicated.

use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;

const CHUNK: usize = 16 * 1024;

/// The remote half of a bridge: an SSH channel, or a stand-in for one.
pub(super) trait Remote: Read + Write {
    /// Whether the remote side has finished sending.
    fn remote_has_closed_its_side(&self) -> bool;

    /// Tells the remote side nothing more will be sent.
    fn finish_sending(&mut self) -> io::Result<()>;

    /// Releases the remote side.
    fn close(&mut self);
}

impl Remote for ssh2::Channel {
    fn remote_has_closed_its_side(&self) -> bool {
        self.eof()
    }

    fn finish_sending(&mut self) -> io::Result<()> {
        self.send_eof().map_err(io::Error::from)
    }

    fn close(&mut self) {
        // A channel that fails to close is dropped with the session.
        if let Err(error) = ssh2::Channel::close(self) {
            log::debug!("[SSH] channel close failed: {error}");
        }
    }
}

pub(super) struct Bridge<R: Remote> {
    remote: R,
    local: UnixStream,
    to_remote: Vec<u8>,
    to_local: Vec<u8>,
    local_finished: bool,
    eof_sent: bool,
    remote_finished: bool,
    local_shut: bool,
    failed: bool,
    released: bool,
    buffer: Vec<u8>,
}

impl<R: Remote> Bridge<R> {
    pub(super) fn new(remote: R, local: UnixStream) -> io::Result<Self> {
        local.set_nonblocking(true)?;
        Ok(Self {
            remote,
            local,
            to_remote: Vec::new(),
            to_local: Vec::new(),
            local_finished: false,
            eof_sent: false,
            remote_finished: false,
            local_shut: false,
            failed: false,
            released: false,
            buffer: vec![0_u8; CHUNK],
        })
    }

    pub(super) fn is_closed(&self) -> bool {
        self.released
    }

    /// Ends the bridge now, whatever is still in flight.
    pub(super) fn shut_down(&mut self) {
        self.release();
    }

    /// Moves what can move. Returns whether any byte or state moved, so the
    /// caller can sleep when nothing did.
    pub(super) fn pump(&mut self) -> bool {
        if self.released {
            return false;
        }
        let mut moved = false;
        moved |= self.flush_to_remote();
        moved |= self.read_from_local();
        moved |= self.flush_to_remote();
        moved |= self.flush_to_local();
        moved |= self.read_from_remote();
        moved |= self.flush_to_local();
        moved |= self.finish_halves();

        let drained = self.to_remote.is_empty() && self.to_local.is_empty();
        if self.failed || (self.local_finished && self.remote_finished && drained) {
            self.release();
            moved = true;
        }
        moved
    }

    fn release(&mut self) {
        if !self.released {
            self.released = true;
            self.remote.close();
            // The peer sees the end of the stream whichever way this ended.
            self.local.shutdown(Shutdown::Both).ok();
        }
    }

    fn flush_to_remote(&mut self) -> bool {
        let mut moved = false;
        while !self.to_remote.is_empty() {
            match self.remote.write(&self.to_remote) {
                Ok(0) => break,
                Ok(count) => {
                    self.to_remote.drain(..count);
                    moved = true;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    log::debug!("[SSH] channel write failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
        moved
    }

    fn read_from_local(&mut self) -> bool {
        if self.local_finished || !self.to_remote.is_empty() {
            return false;
        }
        match self.local.read(&mut self.buffer) {
            Ok(0) => {
                self.local_finished = true;
                true
            }
            Ok(count) => {
                if let Some(chunk) = self.buffer.get(..count) {
                    self.to_remote.extend_from_slice(chunk);
                }
                true
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => false,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => false,
            Err(error) => {
                log::debug!("[SSH] local read failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    fn flush_to_local(&mut self) -> bool {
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
                    log::debug!("[SSH] local write failed: {error}");
                    self.failed = true;
                    return true;
                }
            }
        }
        moved
    }

    fn read_from_remote(&mut self) -> bool {
        if self.remote_finished || !self.to_local.is_empty() {
            return false;
        }
        match self.remote.read(&mut self.buffer) {
            Ok(0) => {
                self.remote_finished = true;
                true
            }
            Ok(count) => {
                if let Some(chunk) = self.buffer.get(..count) {
                    self.to_local.extend_from_slice(chunk);
                }
                true
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if self.remote.remote_has_closed_its_side() {
                    self.remote_finished = true;
                    return true;
                }
                false
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => false,
            Err(error) => {
                log::debug!("[SSH] channel read failed: {error}");
                self.failed = true;
                true
            }
        }
    }

    /// Passes each side's end of stream to the other once what was read
    /// before it has been delivered.
    fn finish_halves(&mut self) -> bool {
        let mut moved = false;
        if self.local_finished && self.to_remote.is_empty() && !self.eof_sent {
            match self.remote.finish_sending() {
                Ok(()) => {
                    self.eof_sent = true;
                    moved = true;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => {
                    log::debug!("[SSH] channel eof failed: {error}");
                    self.eof_sent = true;
                }
            }
        }
        if self.remote_finished && self.to_local.is_empty() && !self.local_shut {
            self.local.shutdown(Shutdown::Write).ok();
            self.local_shut = true;
            moved = true;
        }
        moved
    }
}
