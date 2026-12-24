//! The server a login is bound to (README "Login"), parsed by hand.

use std::net::{Ipv4Addr, Ipv6Addr};

use crate::{error::Error, limits::MAX_ORIGIN_BYTES};

const IPV6_FORM: &str = "an IPv6 literal must be a bracketed address in RFC 5952 form";
const PORT_FORM: &str = "the port must be 1 to 65535 without a leading zero";

/// The scheme, host and port of a sync server, in the only form a login signs:
/// `https://host[:port]`, or `http` for `localhost`, `127.0.0.0/8` and `[::1]`.
///
/// An international name is accepted only in its ASCII `xn--` form, which is
/// not decoded.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Origin(String);

impl Origin {
    pub fn new(origin: impl Into<String>) -> Result<Self, Error> {
        let origin = origin.into();

        if origin.len() > MAX_ORIGIN_BYTES {
            return Err(Error::OriginTooLong {
                len: origin.len(),
                limit: MAX_ORIGIN_BYTES,
            });
        }

        check(&origin).map_err(|reason| Error::InvalidOrigin { reason })?;

        Ok(Self(origin))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn check(origin: &str) -> Result<(), &'static str> {
    if origin.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err("it must be lowercase");
    }

    let (authority, default_port, is_http) = if let Some(rest) = origin.strip_prefix("https://") {
        (rest, 443, false)
    } else if let Some(rest) = origin.strip_prefix("http://") {
        (rest, 80, true)
    } else {
        return Err("the scheme must be https or http");
    };

    if authority.contains(['/', '?', '#']) {
        return Err("a trailing slash, path, query or fragment is not allowed");
    }

    if authority.contains('@') {
        return Err("user info is not allowed");
    }

    let (loopback, port) = match authority.strip_prefix('[') {
        Some(literal) => check_ipv6(literal)?,
        None => {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            (check_host(host)?, port)
        }
    };

    if let Some(port) = port
        && parse_port(port)? == default_port
    {
        return Err("the default port must be left out");
    }

    if is_http && !loopback {
        return Err("http is only allowed for a loopback host");
    }

    Ok(())
}

/// Takes what follows `[`; returns whether it is loopback, and the port text.
fn check_ipv6(literal: &str) -> Result<(bool, Option<&str>), &'static str> {
    let (text, after) = literal.split_once(']').ok_or(IPV6_FORM)?;
    let address: Ipv6Addr = text.parse().map_err(|_| IPV6_FORM)?;

    if address.to_string() != text {
        return Err(IPV6_FORM);
    }

    let port = match after {
        "" => None,
        _ => Some(after.strip_prefix(':').ok_or(IPV6_FORM)?),
    };

    Ok((address.is_loopback(), port))
}

/// A name or an IPv4 address; returns whether it is loopback.
fn check_host(host: &str) -> Result<bool, &'static str> {
    if host.is_empty() {
        return Err("the host is empty");
    }

    if host.split('.').any(str::is_empty) {
        return Err("a host name label is empty");
    }

    let allowed = |byte: u8| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
    };

    if !host.bytes().all(allowed) {
        return Err(
            "a host name holds only a-z, 0-9, '-' and '_'; write an international name in its xn-- form",
        );
    }

    // URL parsers read a host that ends in a number as an IPv4 address, and
    // accept several spellings of one.
    if ends_in_a_number(host) {
        let address: Ipv4Addr = host
            .parse()
            .map_err(|_| "a numeric host must be an IPv4 address in dotted-quad form")?;
        return Ok(address.is_loopback());
    }

    Ok(host == "localhost")
}

fn ends_in_a_number(host: &str) -> bool {
    let last = host.rsplit('.').next().unwrap_or(host);

    match last.strip_prefix("0x") {
        Some(hex) => hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
        None => last.bytes().all(|byte| byte.is_ascii_digit()),
    }
}

fn parse_port(port: &str) -> Result<u16, &'static str> {
    if port.starts_with('0') || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(PORT_FORM);
    }

    port.parse().map_err(|_| PORT_FORM)
}
