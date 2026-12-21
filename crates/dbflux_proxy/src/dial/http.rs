//! HTTP CONNECT (RFC 9110 §9.3.6) with Basic proxy authentication.

use std::net::TcpStream;
use std::time::Instant;

use dbflux_core::DbError;
use dbflux_core::secrecy::ExposeSecret;
use zeroize::Zeroizing;

use super::{HandshakeStream, ProxyLogin, remaining_time};

/// A header line longer than this is not a proxy answer.
const MAX_LINE_BYTES: usize = 8 * 1024;
/// The whole answer head, status line included.
const MAX_HEAD_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;

pub(super) fn connect<S: HandshakeStream>(
    stream: &mut S,
    host: &str,
    port: u16,
    login: Option<&ProxyLogin>,
    deadline: Instant,
    proxy: (&str, u16),
) -> Result<(), DbError> {
    let request = request_for(host, port, login);
    set_timeouts(stream.socket(), deadline, proxy)?;
    stream
        .write_all(request.as_bytes())
        .map_err(|error| io_failure("send the CONNECT request to", proxy, &error, deadline))?;
    stream
        .flush()
        .map_err(|error| io_failure("send the CONNECT request to", proxy, &error, deadline))?;

    let head = read_head(stream, deadline, proxy)?;
    interpret(&head, host, port, login.is_some(), proxy)
}

/// The request. The credentials' encoded form lives in zeroizing buffers.
fn request_for(host: &str, port: u16, login: Option<&ProxyLogin>) -> Zeroizing<String> {
    let authority = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let mut request = Zeroizing::new(format!(
        "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n"
    ));
    if let Some(login) = login {
        let raw = Zeroizing::new(format!(
            "{}:{}",
            login.username.expose_secret(),
            login.password.expose_secret()
        ));
        let encoded = Zeroizing::new(crate::base64_encode(raw.as_bytes()));
        request.push_str("Proxy-Authorization: Basic ");
        request.push_str(&encoded);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request
}

/// Re-arms the socket timeouts to what is left of the deadline.
pub(super) fn set_timeouts(
    stream: &TcpStream,
    deadline: Instant,
    proxy: (&str, u16),
) -> Result<(), DbError> {
    let remaining = remaining_time(deadline, proxy.0, proxy.1)?;
    stream
        .set_read_timeout(Some(remaining))
        .and_then(|()| stream.set_write_timeout(Some(remaining)))
        .map_err(|error| {
            DbError::connection_failed(format!(
                "cannot set the handshake timeout for the proxy {}:{}: {error}",
                proxy.0, proxy.1
            ))
        })
}

fn io_failure(
    action: &str,
    proxy: (&str, u16),
    error: &std::io::Error,
    deadline: Instant,
) -> DbError {
    if matches!(
        error.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    ) || Instant::now() >= deadline
    {
        return DbError::connection_failed(format!(
            "the proxy {}:{} did not finish its handshake in time",
            proxy.0, proxy.1
        ));
    }
    DbError::connection_failed(format!(
        "cannot {action} the proxy {}:{}: {error}",
        proxy.0, proxy.1
    ))
}

/// Reads the answer one byte at a time up to the blank line, so no byte of
/// the tunnelled protocol that follows is consumed.
fn read_head<S: HandshakeStream>(
    stream: &mut S,
    deadline: Instant,
    proxy: (&str, u16),
) -> Result<Vec<String>, DbError> {
    let mut lines = Vec::new();
    let mut line = Vec::with_capacity(128);
    let mut total = 0_usize;
    let mut byte = [0_u8; 1];
    loop {
        set_timeouts(stream.socket(), deadline, proxy)?;
        match stream.read(&mut byte) {
            Ok(0) => {
                return Err(DbError::connection_failed(format!(
                    "the proxy {}:{} closed the connection before it answered",
                    proxy.0, proxy.1
                )));
            }
            Ok(_) => {}
            Err(error) => return Err(io_failure("read the answer of", proxy, &error, deadline)),
        }
        total += 1;
        if total > MAX_HEAD_BYTES || line.len() >= MAX_LINE_BYTES {
            return Err(DbError::connection_failed(format!(
                "the proxy {}:{} sent a header block that is too large",
                proxy.0, proxy.1
            )));
        }
        let Some(&current) = byte.first() else {
            continue;
        };
        if current != b'\n' {
            line.push(current);
            continue;
        }
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        if line.is_empty() {
            return Ok(lines);
        }
        lines.push(String::from_utf8_lossy(&line).into_owned());
        line.clear();
        if lines.len() > MAX_HEADERS {
            return Err(DbError::connection_failed(format!(
                "the proxy {}:{} sent too many header lines",
                proxy.0, proxy.1
            )));
        }
    }
}

fn interpret(
    head: &[String],
    host: &str,
    port: u16,
    authenticated: bool,
    proxy: (&str, u16),
) -> Result<(), DbError> {
    let status_line = head.first().map(String::as_str).unwrap_or_default();
    let mut parts = status_line.split_whitespace();
    let version_ok = parts
        .next()
        .is_some_and(|version| version == "HTTP/1.0" || version == "HTTP/1.1");
    let status: Option<u16> = parts.next().and_then(|code| code.parse().ok());
    let (true, Some(status)) = (version_ok, status) else {
        return Err(DbError::connection_failed(format!(
            "the proxy {}:{} did not answer with an HTTP status line",
            proxy.0, proxy.1
        )));
    };

    match status {
        200..=299 => Ok(()),
        300..=399 => Err(DbError::connection_failed(format!(
            "the proxy {}:{} answered {status} to CONNECT {host}:{port}: a redirect is refused, \
             because the tunnel must lead to the target and nowhere else",
            proxy.0, proxy.1
        ))),
        407 => Err(DbError::connection_failed(refusal_407(
            head,
            authenticated,
            proxy,
        ))),
        _ => Err(DbError::connection_failed(format!(
            "the proxy {}:{} refused CONNECT {host}:{port} with status {status}",
            proxy.0, proxy.1
        ))),
    }
}

fn refusal_407(head: &[String], authenticated: bool, proxy: (&str, u16)) -> String {
    let schemes: Vec<String> = head
        .iter()
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("proxy-authenticate")
                .then(|| value.trim().to_string())
        })
        .collect();
    let offers = |scheme: &str| {
        schemes.iter().any(|offer| {
            offer
                .split_whitespace()
                .next()
                .is_some_and(|name| name.eq_ignore_ascii_case(scheme))
        })
    };
    let ntlm_or_negotiate = offers("NTLM") || offers("Negotiate");
    let basic = offers("Basic");

    if ntlm_or_negotiate && !basic {
        return format!(
            "the proxy {}:{} answered 407 and asks for NTLM or Negotiate authentication, which \
             is not supported: configure the proxy for Basic authentication or use an SSH \
             tunnel",
            proxy.0, proxy.1
        );
    }
    if authenticated {
        return format!(
            "the proxy {}:{} answered 407: it rejected the credentials of the proxy profile",
            proxy.0, proxy.1
        );
    }
    format!(
        "the proxy {}:{} answered 407: it requires authentication and the proxy profile has no \
         credentials",
        proxy.0, proxy.1
    )
}
