use std::process::ExitCode;

fn main() -> ExitCode {
    ExitCode::from(u8::try_from(dbflux_server::run_from_args()).unwrap_or(1))
}
