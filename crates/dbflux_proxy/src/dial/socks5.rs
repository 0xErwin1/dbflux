//! SOCKS5 (RFC 1928) with username/password authentication (RFC 1929).
//!
//! Host names are sent as names, never resolved here: the proxy resolves them,
//! so the name that reaches the target's TLS check is the real one and no DNS
//! query for it leaves this host.

use std::io::{Read, Write};
use std::net::{IpAddr, TcpStream};
use std::time::Instant;

use dbflux_core::DbError;
use dbflux_core::secrecy::ExposeSecret;
use zeroize::Zeroizing;

use super::{ProxyLogin, remaining_time};

const VERSION: u8 = 5;
const METHOD_NO_AUTH: u8 = 0;
const METHOD_PASSWORD: u8 = 2;
const METHOD_NONE_ACCEPTABLE: u8 = 0xff;
const COMMAND_CONNECT: u8 = 1;
const ADDRESS_IPV4: u8 = 1;
const ADDRESS_DOMAIN: u8 = 3;
const ADDRESS_IPV6: u8 = 4;
const PASSWORD_AUTH_VERSION: u8 = 1;

pub(super) fn connect(
    mut stream: &TcpStream,
    host: &str,
    port: u16,
    login: Option<&ProxyLogin>,
    deadline: Instant,
    proxy: (&str, u16),
) -> Result<(), DbError> {
    let mut io = Exchange {
        stream: &mut stream,
        deadline,
        proxy,
    };

    let greeting: &[u8] = match login {
        Some(_) => &[VERSION, 2, METHOD_NO_AUTH, METHOD_PASSWORD],
        None => &[VERSION, 1, METHOD_NO_AUTH],
    };
    io.send(greeting)?;
    let [version, method] = io.receive::<2>()?;
    if version != VERSION {
        return Err(io.failure("did not answer with SOCKS version 5"));
    }
    match (method, login) {
        (METHOD_NO_AUTH, _) => {}
        (METHOD_PASSWORD, Some(login)) => authenticate(&mut io, login)?,
        (METHOD_NONE_ACCEPTABLE, _) => {
            return Err(io.failure("found no acceptable authentication method"));
        }
        _ => {
            return Err(io.failure("selected an authentication method that was not offered"));
        }
    }

    io.send(&connect_request(host, port)?)?;
    let [version, reply, _reserved, address_type] = io.receive::<4>()?;
    if version != VERSION {
        return Err(io.failure("did not answer with SOCKS version 5"));
    }
    if reply != 0 {
        return Err(io.failure(&format!(
            "refused CONNECT {host}:{port}: {}",
            reply_reason(reply)
        )));
    }
    // The bound address is read to leave the stream at the tunnelled bytes.
    let bound = match address_type {
        ADDRESS_IPV4 => 4,
        ADDRESS_IPV6 => 16,
        ADDRESS_DOMAIN => usize::from(io.receive::<1>()?[0]),
        _ => return Err(io.failure("answered with an unknown address type")),
    };
    io.discard(bound + 2)
}

fn authenticate(io: &mut Exchange<'_, '_>, login: &ProxyLogin) -> Result<(), DbError> {
    let username = login.username.expose_secret().as_bytes();
    let password = login.password.expose_secret().as_bytes();
    let (Ok(username_length), Ok(password_length)) =
        (u8::try_from(username.len()), u8::try_from(password.len()))
    else {
        return Err(DbError::InvalidProfile(
            "SOCKS5 user names and passwords are at most 255 bytes; this proxy login is longer"
                .to_string(),
        ));
    };
    let mut message = Zeroizing::new(Vec::with_capacity(3 + username.len() + password.len()));
    message.push(PASSWORD_AUTH_VERSION);
    message.push(username_length);
    message.extend_from_slice(username);
    message.push(password_length);
    message.extend_from_slice(password);
    io.send(&message)?;

    let [_version, status] = io.receive::<2>()?;
    if status != 0 {
        return Err(io.failure("rejected the credentials of the proxy profile"));
    }
    Ok(())
}

fn connect_request(host: &str, port: u16) -> Result<Vec<u8>, DbError> {
    let mut request = vec![VERSION, COMMAND_CONNECT, 0];
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(address)) => {
            request.push(ADDRESS_IPV4);
            request.extend_from_slice(&address.octets());
        }
        Ok(IpAddr::V6(address)) => {
            request.push(ADDRESS_IPV6);
            request.extend_from_slice(&address.octets());
        }
        Err(_) => {
            let length = u8::try_from(host.len()).map_err(|_| {
                DbError::InvalidProfile(format!(
                    "'{host}' is longer than the 255 bytes a SOCKS5 host name can be"
                ))
            })?;
            request.push(ADDRESS_DOMAIN);
            request.push(length);
            request.extend_from_slice(host.as_bytes());
        }
    }
    request.extend_from_slice(&port.to_be_bytes());
    Ok(request)
}

fn reply_reason(reply: u8) -> &'static str {
    match reply {
        1 => "general SOCKS server failure",
        2 => "connection not allowed by ruleset",
        3 => "network unreachable",
        4 => "host unreachable",
        5 => "connection refused",
        6 => "TTL expired",
        7 => "command not supported",
        8 => "address type not supported",
        _ => "unknown reply code",
    }
}

struct Exchange<'stream, 'owner> {
    stream: &'owner mut &'stream TcpStream,
    deadline: Instant,
    proxy: (&'owner str, u16),
}

impl Exchange<'_, '_> {
    fn failure(&self, what: &str) -> DbError {
        DbError::connection_failed(format!(
            "the SOCKS5 proxy {}:{} {what}",
            self.proxy.0, self.proxy.1
        ))
    }

    fn arm(&self) -> Result<(), DbError> {
        let remaining = remaining_time(self.deadline, self.proxy.0, self.proxy.1)?;
        self.stream
            .set_read_timeout(Some(remaining))
            .and_then(|()| self.stream.set_write_timeout(Some(remaining)))
            .map_err(|error| self.failure(&format!("could not be given a timeout: {error}")))
    }

    fn timed_out_or(&self, error: &std::io::Error, action: &str) -> DbError {
        if matches!(
            error.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ) || Instant::now() >= self.deadline
        {
            return DbError::connection_failed(format!(
                "the proxy {}:{} did not finish its handshake in time",
                self.proxy.0, self.proxy.1
            ));
        }
        self.failure(&format!("failed while we {action}: {error}"))
    }

    fn send(&mut self, bytes: &[u8]) -> Result<(), DbError> {
        self.arm()?;
        self.stream
            .write_all(bytes)
            .and_then(|()| self.stream.flush())
            .map_err(|error| self.timed_out_or(&error, "sent a request"))
    }

    fn receive<const N: usize>(&mut self) -> Result<[u8; N], DbError> {
        self.arm()?;
        let mut buffer = [0_u8; N];
        self.stream
            .read_exact(&mut buffer)
            .map_err(|error| self.timed_out_or(&error, "read an answer"))?;
        Ok(buffer)
    }

    fn discard(&mut self, count: usize) -> Result<(), DbError> {
        self.arm()?;
        let mut remaining = count;
        let mut sink = [0_u8; 32];
        while remaining > 0 {
            let chunk = remaining.min(sink.len());
            let Some(slice) = sink.get_mut(..chunk) else {
                break;
            };
            self.stream
                .read_exact(slice)
                .map_err(|error| self.timed_out_or(&error, "read an answer"))?;
            remaining -= chunk;
        }
        Ok(())
    }
}
