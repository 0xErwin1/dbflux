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

mod headless {
    use super::*;

    #[allow(clippy::unwrap_used, clippy::expect_used, reason = "test helper")]
    fn headless(args: &[&str]) -> Command {
        parse(args).unwrap().command.expect("a subcommand")
    }

    #[test]
    fn query_requires_a_profile() {
        assert!(parse(&["query", "--execute", "SELECT 1"]).is_err());
    }

    #[test]
    fn query_requires_a_statement_source() {
        assert!(parse(&["query", "--profile", "p"]).is_err());
    }

    #[test]
    fn query_execute_and_file_conflict() {
        assert!(
            parse(&[
                "query",
                "--profile",
                "p",
                "--execute",
                "SELECT 1",
                "--file",
                "q.sql"
            ])
            .is_err()
        );
    }

    #[test]
    fn query_parses_its_options() {
        let Command::Query(args) = headless(&[
            "query",
            "--profile",
            "p",
            "--execute",
            "SELECT 1",
            "--format",
            "json",
            "--confirm-dangerous",
            "--password-env",
            "PW",
        ]) else {
            panic!("expected query");
        };
        assert_eq!(args.connection.profile, "p");
        assert_eq!(args.source.execute.as_deref(), Some("SELECT 1"));
        assert_eq!(args.format, Some(FormatName::Json));
        assert!(args.connection.confirm_dangerous);
        assert_eq!(args.connection.password_env.as_deref(), Some("PW"));
    }

    #[test]
    fn query_rejects_an_unknown_format() {
        assert!(
            parse(&[
                "query",
                "--profile",
                "p",
                "--execute",
                "x",
                "--format",
                "yaml"
            ])
            .is_err()
        );
    }

    #[test]
    fn run_takes_a_file_and_requires_a_profile() {
        let Command::Run(args) = headless(&["run", "--profile", "p", "script.sql"]) else {
            panic!("expected run");
        };
        assert_eq!(args.file, PathBuf::from("script.sql"));
        assert!(parse(&["run", "script.sql"]).is_err());
        assert!(parse(&["run", "--profile", "p"]).is_err());
    }

    #[test]
    fn export_requires_output() {
        assert!(parse(&["export", "--profile", "p", "--execute", "SELECT 1"]).is_err());
    }

    #[test]
    fn export_parses_its_options() {
        let Command::Export(args) = headless(&[
            "export",
            "--profile",
            "p",
            "--file",
            "q.sql",
            "--output",
            "out.csv",
            "--format",
            "md",
        ]) else {
            panic!("expected export");
        };
        assert_eq!(args.output, PathBuf::from("out.csv"));
        assert_eq!(args.source.file, Some(PathBuf::from("q.sql")));
        assert_eq!(args.format, Some(FormatName::Markdown));
    }

    #[test]
    fn headless_commands_cannot_be_combined_with_paths() {
        assert!(parse(&["script.sql", "query", "--profile", "p", "--execute", "x"]).is_err());
    }
}
