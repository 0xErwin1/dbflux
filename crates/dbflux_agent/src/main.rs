use std::process::ExitCode;

fn main() -> ExitCode {
    ExitCode::from(dbflux_agent::run(std::env::args_os().skip(1)))
}
