//! Time limits of a connect: every session is opened with a read timeout that
//! is lifted once setup is done, and with TCP keepalive for the rest of its
//! life.

#[cfg(test)]
mod tests;

use std::io;
use std::time::Duration;

use dbflux_core::DbError;
use mysql::{Conn, Opts, OptsBuilder};

/// Longest a connect waits on the TCP dial or on a silent server.
pub(super) const CONNECT_LIMIT: Duration = Duration::from_secs(30);

const KEEPALIVE_IDLE_MS: u32 = 60_000;
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KEEPALIVE_INTERVAL_SECS: u32 = 15;
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KEEPALIVE_PROBES: u32 = 4;
#[cfg(target_os = "linux")]
const USER_TIMEOUT_MS: u32 = 120_000;

/// Adds the limits `opts` does not already set.
///
/// The read timeout stays on the socket until [`lift_read_timeout`], so it is
/// only set where that can lift it.
pub(super) fn bounded(opts: Opts, limit: Duration) -> Opts {
    let connect_timeout = opts.get_tcp_connect_timeout().unwrap_or(limit);
    let keepalive_idle = opts
        .get_tcp_keepalive_time_ms()
        .unwrap_or(KEEPALIVE_IDLE_MS);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let keepalive_interval = opts
        .get_tcp_keepalive_probe_interval_secs()
        .unwrap_or(KEEPALIVE_INTERVAL_SECS);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let keepalive_probes = opts
        .get_tcp_keepalive_probe_count()
        .unwrap_or(KEEPALIVE_PROBES);
    #[cfg(target_os = "linux")]
    let user_timeout = opts.get_tcp_user_timeout_ms().unwrap_or(USER_TIMEOUT_MS);
    #[cfg(unix)]
    let read_timeout = opts.get_read_timeout().copied().unwrap_or(limit);

    let builder = OptsBuilder::from_opts(opts)
        .tcp_connect_timeout(Some(connect_timeout))
        .tcp_keepalive_time_ms(Some(keepalive_idle));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let builder = builder
        .tcp_keepalive_probe_interval_secs(Some(keepalive_interval))
        .tcp_keepalive_probe_count(Some(keepalive_probes));
    #[cfg(target_os = "linux")]
    let builder = builder.tcp_user_timeout_ms(Some(user_timeout));
    #[cfg(unix)]
    let builder = builder.read_timeout(Some(read_timeout));

    builder.into()
}

/// Removes the setup read timeout from an established session, so a long
/// statement is not cut. A URI has no read timeout parameter, so the one found
/// here is always the one [`bounded`] set.
#[cfg(unix)]
pub(super) fn lift_read_timeout(conn: &Conn) -> Result<(), DbError> {
    use std::net::TcpStream;
    use std::os::fd::{AsRawFd, BorrowedFd};

    // SAFETY: `conn` owns the descriptor and outlives this borrow.
    #[expect(
        unsafe_code,
        reason = "the mysql crate exposes its socket only as a raw descriptor"
    )]
    let socket = unsafe { BorrowedFd::borrow_raw(conn.as_raw_fd()) };

    // The duplicate shares the socket, and SO_RCVTIMEO belongs to the socket,
    // whether it is TCP or a unix one.
    socket
        .try_clone_to_owned()
        .and_then(|owned| TcpStream::from(owned).set_read_timeout(None))
        .map_err(|error| {
            DbError::connection_failed(format!("Could not clear the connect time limit: {error}"))
        })
}

#[cfg(not(unix))]
pub(super) fn lift_read_timeout(_conn: &Conn) -> Result<(), DbError> {
    Ok(())
}

/// Whether `error` is one of the limits of [`bounded`] running out. A read that
/// times out inside the protocol arrives wrapped in a codec error.
pub(super) fn is_timeout(error: &mysql::Error) -> bool {
    let io_error = match error {
        mysql::Error::IoError(io_error) => Some(io_error),
        mysql::Error::CodecError(codec_error) => std::error::Error::source(codec_error)
            .and_then(|source| source.downcast_ref::<io::Error>()),
        mysql::Error::DriverError(mysql::DriverError::ConnectTimeout) => return true,
        _ => None,
    };

    io_error.is_some_and(|io_error| {
        matches!(
            io_error.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
        )
    })
}

pub(super) fn timeout_error(target: &str) -> DbError {
    DbError::connection_failed(format!(
        "Timed out connecting to {target}: the server stopped answering"
    ))
}
