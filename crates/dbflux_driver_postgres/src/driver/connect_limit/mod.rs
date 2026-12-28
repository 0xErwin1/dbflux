use std::collections::HashMap;
use std::net::ToSocketAddrs;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

use dbflux_core::DbError;
use postgres::Client;
use postgres::config::Host;

use super::selected_schema::SelectedSchemaSession;

const DEFAULT_LIMIT: Duration = Duration::from_secs(30);

#[cfg(test)]
thread_local! {
    /// Lets a test shorten the default for the connects it makes itself.
    pub(super) static TEST_DEFAULT_LIMIT: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
}

fn default_limit() -> Duration {
    #[cfg(test)]
    if let Some(limit) = TEST_DEFAULT_LIMIT.get() {
        return limit;
    }
    DEFAULT_LIMIT
}

/// The settings written in a keyword string or a URI query. The parsed config
/// cannot tell an explicit zero from a setting the user never gave.
fn supplied_settings(conn_string: &str) -> HashMap<String, String> {
    let uri = ["postgres://", "postgresql://"]
        .into_iter()
        .find_map(|scheme| conn_string.strip_prefix(scheme));

    let Some(uri) = uri else {
        return keyword_settings(conn_string);
    };

    // The client reads credentials up to the first `@`, so a `?` in them does
    // not start the query.
    let after_credentials = uri.split_once('@').map_or(uri, |(_, rest)| rest);
    let decode = |text| {
        urlencoding::decode(text).map_or_else(|_| String::from(text), |text| text.into_owned())
    };

    after_credentials
        .split_once('?')
        .map_or("", |(_, query)| query)
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (decode(key), decode(value)))
        .collect()
}

/// Reads `key = value` pairs, with libpq's quoting and backslash escapes.
fn keyword_settings(conn_string: &str) -> HashMap<String, String> {
    let mut settings = HashMap::new();
    let mut chars = conn_string.chars().peekable();

    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut key = String::new();
        while let Some(c) = chars.next_if(|c| !c.is_whitespace() && *c != '=') {
            key.push(c);
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if key.is_empty() || chars.next_if_eq(&'=').is_none() {
            return settings;
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}

        let quoted = chars.next_if_eq(&'\'').is_some();
        let mut value = String::new();
        while let Some(c) = chars.next() {
            match c {
                '\\' => value.extend(chars.next()),
                '\'' if quoted => break,
                c if !quoted && c.is_whitespace() => break,
                c => value.push(c),
            }
        }
        settings.insert(key, value);
    }
}

/// Gives each dial a timeout and lets a vanished peer be detected, leaving
/// alone whatever `conn_string`, the user's own settings, already decides.
pub(super) fn apply_connect_defaults(config: &mut postgres::Config, conn_string: &str) {
    let supplied = supplied_settings(conn_string);
    let unset = |key: &str| !supplied.contains_key(key);

    if unset("connect_timeout") {
        config.connect_timeout(default_limit());
    }
    if !config.get_keepalives() {
        return;
    }
    if unset("keepalives_idle") {
        config.keepalives_idle(Duration::from_secs(60));
    }
    if unset("keepalives_interval") {
        config.keepalives_interval(Duration::from_secs(15));
    }
    if unset("keepalives_retries") {
        config.keepalives_retries(4);
    }
    if unset("tcp_user_timeout") {
        config.tcp_user_timeout(Duration::from_secs(120));
    }
}

/// The time a connect that dials for itself may take: the per-dial timeout for
/// every address of every host. `None` when the user asked for no limit.
pub(super) fn connect_limit(config: &postgres::Config) -> Option<Duration> {
    connect_limit_with(config, resolved_addresses)
}

/// The name to look up, if any: a Unix socket has none.
fn tcp_name(host: &Host) -> Option<&str> {
    match host {
        Host::Tcp(name) => Some(name),
        #[cfg(unix)]
        Host::Unix(_) => None,
    }
}

fn resolved_addresses(host: &str, port: u16) -> usize {
    // A name that does not resolve fails in the client, which reports why.
    (host, port)
        .to_socket_addrs()
        .map_or(1, |addresses| addresses.count())
}

pub(super) fn connect_limit_with(
    config: &postgres::Config,
    resolve: fn(&str, u16) -> usize,
) -> Option<Duration> {
    let per_dial = config.get_connect_timeout().copied()?;
    let targets = config
        .get_hosts()
        .len()
        .max(config.get_hostaddrs().len())
        .max(1);

    // Only names the client will look up: `hostaddr` replaces the lookup.
    let names: Vec<(String, u16)> = config
        .get_hosts()
        .iter()
        .enumerate()
        .filter(|(index, _)| config.get_hostaddrs().get(*index).is_none())
        .filter_map(|(index, host)| {
            let ports = config.get_ports();
            let port = ports.get(index).or_else(|| ports.first());
            Some((tcp_name(host)?.to_string(), port.copied().unwrap_or(5432)))
        })
        .collect();
    let other_targets = targets - names.len();

    let named_attempts = names.len();
    let resolved = within(Some(per_dial), move || {
        names
            .iter()
            .map(|(name, port)| resolve(name, *port).max(1))
            .sum::<usize>()
    })
    .unwrap_or(named_attempts);

    let attempts = u32::try_from(other_targets + resolved).unwrap_or(u32::MAX);
    Some(per_dial.saturating_mul(attempts))
}

/// Runs a blocking connect step and stops waiting for it after `limit`.
///
/// The blocking client bounds only the TCP connect, so TLS, login and setup
/// queries run on their own thread. A result that arrives late is dropped,
/// which closes its connection; a thread whose peer never answers ends when
/// the socket fails.
pub(super) fn within<T: Send + 'static>(
    limit: Option<Duration>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, DbError> {
    let Some(limit) = limit else {
        return Ok(work());
    };
    let (sender, receiver) = mpsc::sync_channel(1);

    std::thread::Builder::new()
        .name("postgres-connect".to_string())
        .spawn(move || {
            if sender.send(work()).is_err() {
                log::debug!("[CONNECT] Dropped a result that arrived after the limit");
            }
        })
        .map_err(|error| {
            DbError::connection_failed(format!("cannot start the connect thread: {error}"))
        })?;

    receiver.recv_timeout(limit).map_err(|error| match error {
        RecvTimeoutError::Timeout => {
            DbError::connection_failed(format!("Connection timed out after {} s", limit.as_secs()))
        }
        RecvTimeoutError::Disconnected => {
            DbError::connection_failed("the connect thread stopped without a result")
        }
    })
}

fn configured(conn_string: &str) -> Option<postgres::Config> {
    let mut config = conn_string.parse::<postgres::Config>().ok()?;
    apply_connect_defaults(&mut config, conn_string);
    Some(config)
}

/// The limit for one step on a stream that is already connected.
pub(super) fn step_limit(conn_string: &str) -> Option<Duration> {
    configured(conn_string).map_or(Some(default_limit()), |config| {
        config.get_connect_timeout().copied()
    })
}

/// Reads the session's `search_path` within the step limit.
pub(super) fn capture_selected_schema(
    mut client: Client,
    limit: Option<Duration>,
) -> Result<(Client, SelectedSchemaSession), DbError> {
    within(limit, move || {
        let selected_schema = SelectedSchemaSession::capture(&mut client);
        (client, selected_schema)
    })
}

#[cfg(test)]
mod tests;
