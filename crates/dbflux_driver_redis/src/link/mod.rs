//! The standalone connection a [`RedisConnection`](crate::driver::RedisConnection)
//! runs commands over: the redis crate's own connection, or a session over a
//! stream the caller provides.
//!
//! The daemon reaches a database through a proxy or an SSH tunnel without a
//! local listener (C6), so a driver never dials: it takes a connected
//! [`ProvidedStream`], does the TLS handshake over it against the real host
//! name, and speaks RESP itself. The redis crate builds its connection from an
//! address only and offers no way to run one over a given stream, so this is a
//! small synchronous [`ConnectionLike`] around the crate's own request
//! encoding and response parser: every command, pipeline and `SCAN` the driver
//! sends through `redis::Cmd` runs unchanged. The driver is synchronous, so no
//! async runtime or thread bridge is needed.

mod tls;

#[cfg(test)]
mod tests;

use std::io::{self, Read, Write};
use std::sync::Arc;
use std::time::Duration;

use dbflux_core::ProvidedStream;
use redis::{Cmd, ConnectionLike, Parser, RedisError, RedisResult, Value};
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, StreamOwned};

pub(crate) use self::tls::{ClientIdentity, client_config};

/// The connection every standalone code path locks.
pub(crate) enum StandaloneLink {
    /// Opened by the redis crate, which dialled the address itself.
    Native(redis::Connection),
    /// Opened over a [`ProvidedStream`].
    Provided(ProvidedConnection),
}

impl From<redis::Connection> for StandaloneLink {
    fn from(connection: redis::Connection) -> Self {
        Self::Native(connection)
    }
}

impl From<ProvidedConnection> for StandaloneLink {
    fn from(connection: ProvidedConnection) -> Self {
        Self::Provided(connection)
    }
}

impl ConnectionLike for StandaloneLink {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        match self {
            Self::Native(connection) => connection.req_packed_command(cmd),
            Self::Provided(connection) => connection.req_packed_command(cmd),
        }
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        match self {
            Self::Native(connection) => connection.req_packed_commands(cmd, offset, count),
            Self::Provided(connection) => connection.req_packed_commands(cmd, offset, count),
        }
    }

    fn req_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        match self {
            Self::Native(connection) => connection.req_command(cmd),
            Self::Provided(connection) => connection.req_command(cmd),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Self::Native(connection) => connection.get_db(),
            Self::Provided(connection) => connection.get_db(),
        }
    }

    fn supports_pipelining(&self) -> bool {
        match self {
            Self::Native(connection) => connection.supports_pipelining(),
            Self::Provided(connection) => connection.supports_pipelining(),
        }
    }

    fn check_connection(&mut self) -> bool {
        match self {
            Self::Native(connection) => connection.check_connection(),
            Self::Provided(connection) => connection.check_connection(),
        }
    }

    fn is_open(&self) -> bool {
        match self {
            Self::Native(connection) => connection.is_open(),
            Self::Provided(connection) => connection.is_open(),
        }
    }
}

/// The bytes of a session: the stream itself, or TLS over it.
enum Wire {
    Plain(ProvidedStream),
    Tls(Box<StreamOwned<ClientConnection, ProvidedStream>>),
}

impl Wire {
    fn stream(&self) -> &ProvidedStream {
        match self {
            Self::Plain(stream) => stream,
            Self::Tls(session) => &session.sock,
        }
    }
}

impl Read for Wire {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buffer),
            Self::Tls(session) => session.read(buffer),
        }
    }
}

impl Write for Wire {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buffer),
            Self::Tls(session) => session.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(session) => session.flush(),
        }
    }
}

/// A Redis session over a provided stream.
pub(crate) struct ProvidedConnection {
    wire: Wire,
    parser: Parser,
    open: bool,
    database: i64,
}

impl ProvidedConnection {
    /// Runs the session over `stream`: in clear when `tls` is `None`,
    /// otherwise after a TLS handshake that verifies the server certificate
    /// against `server_name` (the real database host, never the hop).
    ///
    /// The handshake completes here, so a certificate that does not verify
    /// fails the connection and not the first command. `timeout` bounds every
    /// read and write until [`Self::set_timeout`] changes it.
    pub(crate) fn open(
        stream: ProvidedStream,
        tls: Option<(Arc<rustls::ClientConfig>, ServerName<'static>)>,
        timeout: Option<Duration>,
    ) -> io::Result<Self> {
        stream.set_read_timeout(timeout)?;
        stream.set_write_timeout(timeout)?;
        let wire = match tls {
            None => Wire::Plain(stream),
            Some((config, server_name)) => {
                let connection = ClientConnection::new(config, server_name)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
                let mut session = StreamOwned::new(connection, stream);
                while session.conn.is_handshaking() {
                    session.conn.complete_io(&mut session.sock)?;
                }
                Wire::Tls(Box::new(session))
            }
        };
        Ok(Self {
            wire,
            parser: Parser::new(),
            open: true,
            database: 0,
        })
    }

    /// Bounds every later read and write, or lifts the bound with `None`.
    pub(crate) fn set_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.wire.stream().set_read_timeout(timeout)?;
        self.wire.stream().set_write_timeout(timeout)
    }

    fn send(&mut self, bytes: &[u8]) -> RedisResult<()> {
        if !self.open {
            return Err(closed_connection());
        }
        let result = self
            .wire
            .write_all(bytes)
            .and_then(|()| self.wire.flush())
            .map_err(RedisError::from);
        if result.is_err() {
            self.open = false;
        }
        result
    }

    fn read_value(&mut self) -> RedisResult<Value> {
        let result = self.parser.parse_value(&mut self.wire);
        if result.is_err() {
            // A half-read reply leaves the stream out of step with the
            // requests, so a failed read ends the session.
            self.open = false;
        }
        result
    }

    fn read_response(&mut self) -> RedisResult<Value> {
        loop {
            match self.read_value()? {
                Value::Push { .. } => continue,
                value => return Ok(value),
            }
        }
    }
}

fn closed_connection() -> RedisError {
    RedisError::from(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "the Redis connection is closed",
    ))
}

impl ConnectionLike for ProvidedConnection {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        self.send(cmd)?;
        self.read_response()
    }

    fn req_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        self.send(&cmd.get_packed_command())?;
        if cmd.is_no_response() {
            return Ok(Value::Nil);
        }
        self.read_response()
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        self.send(cmd)?;
        let mut replies = Vec::new();
        let mut first_error = None;
        let mut remaining = count;
        let mut index = 0;
        while index < offset + remaining {
            // A transaction can answer some commands with an error; the
            // replies after it still have to be read to keep the stream in
            // step, so a server error does not end the loop.
            match self.read_value() {
                Ok(Value::ServerError(error)) => {
                    if index < offset {
                        if first_error.is_none() {
                            first_error = Some(error.into());
                        }
                    } else {
                        replies.push(Value::ServerError(error));
                    }
                }
                Ok(Value::Push { .. }) => remaining += 1,
                Ok(value) => {
                    if index >= offset {
                        replies.push(value);
                    }
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    if !self.open {
                        break;
                    }
                }
            }
            index += 1;
        }
        first_error.map_or(Ok(replies), Err)
    }

    fn get_db(&self) -> i64 {
        self.database
    }

    fn check_connection(&mut self) -> bool {
        redis::cmd("PING").query::<String>(self).is_ok()
    }

    fn is_open(&self) -> bool {
        self.open
    }
}
