use std::path::PathBuf;

use dbflux_cli::*;

fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(std::iter::once("dbflux").chain(args.iter().copied()))
}

#[cfg(feature = "mcp")]
mod mcp {
    use super::*;

    #[test]
    fn mcp_requires_client_id() {
        assert!(parse(&["mcp"]).is_err());
    }

    #[test]
    fn mcp_parses_options() {
        let cli = parse(&["mcp", "--client-id", "claude", "--config-dir", "/tmp/x"]).unwrap();
        let Some(Command::Mcp(args)) = cli.command else {
            panic!("expected mcp subcommand");
        };
        assert_eq!(args.client_id.as_deref(), Some("claude"));
        assert_eq!(args.config_dir, Some(PathBuf::from("/tmp/x")));
        assert!(args.command.is_none());
    }

    #[test]
    fn approvals_passes_its_arguments_through_without_client_id() {
        let cli = parse(&[
            "mcp",
            "approvals",
            "watch",
            "--pending-id",
            "abc",
            "--timeout",
            "5",
            "--help",
        ])
        .unwrap();
        let Some(Command::Mcp(args)) = cli.command else {
            panic!("expected mcp subcommand");
        };
        let Some(McpCommand::Approvals { args }) = args.command else {
            panic!("expected approvals subcommand");
        };
        assert_eq!(
            args,
            ["watch", "--pending-id", "abc", "--timeout", "5", "--help"]
        );
    }

    #[test]
    fn path_cannot_be_combined_with_subcommand() {
        assert!(parse(&["script.sql", "mcp", "--client-id", "x"]).is_err());
    }
}

#[test]
fn gui_flag_runs_gui_in_process() {
    assert_eq!(parse(&["--gui"]).unwrap().run(), Dispatch::RunGui);
}

#[test]
fn several_paths_are_accepted_in_order() {
    let cli = parse(&["first.sql", "second.sql"]).unwrap();
    assert_eq!(
        cli.paths,
        [PathBuf::from("first.sql"), PathBuf::from("second.sql")]
    );
    assert!(cli.command.is_none());
}

#[test]
fn unknown_argument_is_rejected() {
    assert!(parse(&["--bogus"]).is_err());
}
