#[cfg(unix)]
fn main() -> std::process::ExitCode {
    std::process::ExitCode::from(dbflux_agent::run(std::env::args_os().skip(1)))
}

/// The forwarder speaks to a unix domain socket, so there is nothing to do on a
/// platform without one; failing loudly beats a binary that cannot connect.
#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("dbflux-agent requires a unix system: the daemon socket is a unix domain socket");
    std::process::ExitCode::from(1)
}
