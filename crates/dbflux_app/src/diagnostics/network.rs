use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Resolves `host:port` with a deadline. The resolver call itself cannot be
/// interrupted, so it runs on its own thread that is left to finish.
pub(super) fn resolve_with_timeout(
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<Vec<SocketAddr>, String> {
    let (sender, receiver) = mpsc::channel();
    let host_for_thread = host.to_string();

    std::thread::spawn(move || {
        let resolved = (host_for_thread.as_str(), port)
            .to_socket_addrs()
            .map(|addresses| addresses.collect::<Vec<_>>())
            .map_err(|error| error.to_string());
        // The receiver is gone once the deadline passed.
        sender.send(resolved).ok();
    });

    match receiver.recv_timeout(timeout) {
        Ok(Ok(addresses)) if addresses.is_empty() => {
            Err(format!("{host} did not resolve to any address"))
        }
        Ok(result) => result,
        Err(_) => Err(format!(
            "Resolving {host} timed out after {} ms",
            timeout.as_millis()
        )),
    }
}

/// Opens a TCP connection to the first address that answers and drops it.
pub(super) fn connect_first_reachable(
    addresses: &[SocketAddr],
    timeout: Duration,
) -> Result<(SocketAddr, Duration), String> {
    let mut last_error = "no address to connect to".to_string();

    for address in addresses {
        let started = Instant::now();
        match TcpStream::connect_timeout(address, timeout) {
            Ok(_stream) => return Ok((*address, started.elapsed())),
            Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                last_error = format!(
                    "Connecting to {address} timed out after {} ms",
                    timeout.as_millis()
                );
            }
            Err(error) => last_error = format!("Connecting to {address} failed: {error}"),
        }
    }

    Err(last_error)
}
