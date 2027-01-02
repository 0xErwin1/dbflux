//! Startup refusals of the daemon (C2', C4, C10).
//!
//! Every case here is a configuration an operator could write and the daemon must
//! not accept. What is observable is the typed refusal, its message, and — for a
//! run that is refused — that nothing was created: no socket in the development
//! directory and no contact with `dbflux.db`.

mod drivers;
// The egress rules name the PostgreSQL driver's own setting keys.
#[cfg(feature = "postgres")]
mod egress;
#[cfg(feature = "postgres")]
mod egress_supabase;

// The AWS SDK drivers and the HTTP drivers carry the same gate; each is compiled in on its own feature.
mod egress_aws;
mod egress_http;
#[cfg(feature = "postgres")]
mod egress_relaxed;
mod preflight;
mod process_egress;

use std::fs;
use std::path::{Path, PathBuf};

use dbflux_ipc::daemon_socket::current_uid;

use super::config::{
    AutoUnlock, DEFAULT_IDLE_TIMEOUT_SECONDS, DEFAULT_MAX_CONNECTIONS_PER_UID, DaemonMode,
    DaemonSettings, DaemonStartupError,
};
use super::{DaemonError, read_proxy_ca, run};
use crate::args::DaemonArgs;

/// A configuration file the test owns.
struct ConfigFixture {
    directory: tempfile::TempDir,
}

impl ConfigFixture {
    fn new() -> Self {
        Self {
            directory: tempfile::tempdir().expect("create the configuration directory"),
        }
    }

    fn directory(&self) -> &Path {
        self.directory.path()
    }

    /// Writes `body` as the daemon configuration and returns its path.
    fn write(&self, body: &str) -> PathBuf {
        let path = self.directory().join("daemon.toml");
        fs::write(&path, body).expect("write the daemon configuration");
        path
    }

    fn load(&self, body: &str) -> Result<DaemonSettings, DaemonStartupError> {
        // A daemon that is root is refused for its own reason; the
        // configuration rules under test are about the identities the file
        // names, so a runner that is root still validates as an ordinary one.
        let daemon_uid = match current_uid() {
            0 => 4_000_000,
            uid => uid,
        };
        self.load_for(body, daemon_uid)
    }

    /// [`Self::load`] against a fixed daemon uid: the uid rules are about
    /// identities, not about whoever happens to run the test, and root under
    /// a CI runner is refused for its own reasons.
    fn load_for(&self, body: &str, daemon_uid: u32) -> Result<DaemonSettings, DaemonStartupError> {
        DaemonSettings::load_for(&self.write(body), &DaemonMode::SocketActivated, daemon_uid)
    }
}

fn agent(uid: u32, client_id: &str) -> String {
    format!("[[agents]]\nuid = {uid}\nclient_id = \"{client_id}\"\n")
}

fn config_with_agents(operator_uid: u32, agents: &[(u32, &str)]) -> String {
    let mut body = format!("operator_uid = {operator_uid}\nagents_group = \"root\"\n\n");
    for (uid, client_id) in agents {
        body.push_str(&agent(*uid, client_id));
    }
    body
}

/// A production configuration that also satisfies the operator socket's group
/// requirement, for the tests that need a fully valid one.
fn valid_config_with_agents(operator_uid: u32, agents: &[(u32, &str)]) -> String {
    let mut body =
        format!("operator_uid = {operator_uid}\noperator_gid = 4243\nagents_group = \"root\"\n\n");
    for (uid, client_id) in agents {
        body.push_str(&agent(*uid, client_id));
    }
    body
}

/// An uid that is not the daemon's and not used by these tests as the operator.
fn other_uid(base: u32) -> u32 {
    if base == u32::MAX { base - 1 } else { base + 1 }
}

#[test]
fn a_configuration_without_agents_serves_the_operator_alone() {
    let fixture = ConfigFixture::new();

    fixture
        .load(&valid_config_with_agents(other_uid(current_uid()), &[]))
        .expect("the operator needs no agent");
}

#[test]
fn an_agent_uid_that_is_the_operator_is_refused() {
    let fixture = ConfigFixture::new();
    let operator = other_uid(current_uid());

    let error = fixture
        .load(&config_with_agents(
            operator,
            &[(operator, "agent-that-is-the-operator")],
        ))
        .expect_err("an agent must never be able to act as the operator");

    assert!(
        matches!(error, DaemonStartupError::AgentUidIsOperatorUid { uid } if uid == operator),
        "{error:?}"
    );
    assert!(error.to_string().contains("operator uid"), "{error}");
}

#[test]
fn an_agent_uid_that_is_the_daemon_is_refused_in_production() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();

    let error = fixture
        .load(&config_with_agents(
            other_uid(daemon),
            &[(daemon, "agent-that-is-the-daemon")],
        ))
        .expect_err("an agent that runs as the daemon is not separated from it");

    assert!(
        matches!(error, DaemonStartupError::AgentUidIsDaemonUid { uid } if uid == daemon),
        "{error:?}"
    );
    assert!(error.to_string().contains("daemon's own uid"), "{error}");
}

#[test]
fn a_development_run_accepts_an_agent_that_is_the_calling_user() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = config_with_agents(other_uid(daemon), &[(daemon, "dev-agent")]);
    let path = fixture.write(&body);
    let directory = fixture.directory().join("sockets");

    let settings = DaemonSettings::load(
        &path,
        &DaemonMode::Development {
            socket_directory: directory.clone(),
        },
    )
    .expect("a development machine has one user, so the daemon accepts its own uid");

    assert_eq!(
        settings
            .identities()
            .client_id_for(daemon)
            .expect("the development agent uid is mapped"),
        "dev-agent"
    );
    assert_eq!(
        settings.socket_directory(),
        directory,
        "the development directory overrides the configured one"
    );
}

#[test]
fn two_agent_entries_on_one_uid_are_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let shared = other_uid(other_uid(daemon));

    let error = fixture
        .load(&config_with_agents(
            other_uid(daemon),
            &[(shared, "first-agent"), (shared, "second-agent")],
        ))
        .expect_err("one uid must stand for exactly one client id");

    match error {
        DaemonStartupError::IdentityMap { source } => {
            assert!(
                source.to_string().contains("more than one client id"),
                "{source}"
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn one_client_id_on_two_uids_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let first = other_uid(other_uid(daemon));

    let error = fixture
        .load(&config_with_agents(
            other_uid(daemon),
            &[
                (first, "shared-client"),
                (other_uid(first), "shared-client"),
            ],
        ))
        .expect_err("two agent users must never be one client");

    match error {
        DaemonStartupError::IdentityMap { source } => {
            assert!(source.to_string().contains("more than one uid"), "{source}");
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn a_connection_cap_of_zero_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[limits]\nmax_connections_per_uid = 0\n\n[[agents]]\nuid = {}\n\
         client_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("a cap of zero would refuse every agent the configuration registers");

    assert!(
        matches!(error, DaemonStartupError::ZeroConnectionCap),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("max_connections_per_uid"),
        "{error}"
    );
}

#[test]
fn a_max_agent_streams_cap_of_zero_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[limits]\nmax_agent_streams_per_uid = 0\n\n[[agents]]\nuid = {}\n\
         client_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("a cap of zero would refuse every agent stream");

    assert!(
        error.to_string().contains("max_agent_streams_per_uid"),
        "{error}"
    );
}

#[test]
fn an_idle_timeout_of_zero_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[limits]\nidle_timeout_seconds = 0\n\n[[agents]]\nuid = {}\n\
         client_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("an idle timeout of zero would cut every connection immediately");

    assert!(
        matches!(error, DaemonStartupError::ZeroIdleTimeout),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("idle_timeout_seconds"),
        "{error}"
    );
}

#[test]
fn an_agent_uid_of_zero_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[[agents]]\nuid = 0\nclient_id = \"root-agent\"\n",
        other_uid(daemon)
    );

    let error = fixture
        .load(&body)
        .expect_err("root is not an agent user: nothing separates it from the daemon or the host");

    assert!(
        matches!(error, DaemonStartupError::AgentUidIsRoot),
        "{error:?}"
    );
    assert!(error.to_string().contains("uid 0"), "{error}");
}

#[test]
fn a_client_id_with_whitespace_inside_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[[agents]]\nuid = {}\nclient_id = \"agent one\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("a client id with whitespace reads as two identities");

    match error {
        DaemonStartupError::IdentityMap { source } => {
            assert!(source.to_string().contains("whitespace"), "{source}");
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn production_requires_the_agent_socket_group() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[[agents]]\nuid = {}\nclient_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("adoption must pin the group the unit gave the socket");

    assert!(
        matches!(error, DaemonStartupError::MissingAgentGroup),
        "{error:?}"
    );
    assert!(error.to_string().contains("agents_group"), "{error}");
}

#[test]
fn the_agent_group_is_pinned_as_a_name_or_a_gid() {
    let daemon = current_uid();
    let agent = other_uid(other_uid(daemon));
    let operator = other_uid(daemon);

    let by_name = ConfigFixture::new();
    let settings = by_name
        .load(&format!(
            "operator_uid = {operator}\noperator_gid = 4243\nagents_group = \"root\"\n\n[[agents]]\nuid = {agent}\n\
             client_id = \"agent\"\n"
        ))
        .expect("a group name pins the socket group");
    assert_eq!(
        settings
            .adopted_spec(current_uid())
            .expect("production adopts with the configured group")
            .gid(),
        0,
        "the group name resolves to its gid"
    );

    let by_gid = ConfigFixture::new();
    let settings = by_gid
        .load(&format!(
            "operator_uid = {operator}\noperator_group = \"root\"\nagents_gid = 4242\n\n[[agents]]\nuid = {agent}\n\
             client_id = \"agent\"\n"
        ))
        .expect("a gid pins the socket group");
    assert_eq!(
        settings
            .adopted_spec(current_uid())
            .expect("production adopts with the configured group")
            .gid(),
        4242
    );
}

#[test]
fn a_group_name_and_a_gid_together_are_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\nagents_group = \"root\"\nagents_gid = 42\n\n[[agents]]\nuid = {}\n\
         client_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("two spellings of the group could disagree");

    assert!(
        matches!(error, DaemonStartupError::AmbiguousAgentGroup),
        "{error:?}"
    );
}

#[test]
fn an_unknown_agent_group_name_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\nagents_group = \"dbflux-group-that-does-not-exist\"\n\n[[agents]]\n\
         uid = {}\nclient_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("a group that does not exist cannot be pinned");

    match error {
        DaemonStartupError::UnknownAgentGroup { source } => {
            assert!(
                source
                    .to_string()
                    .contains("dbflux-group-that-does-not-exist")
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn a_development_run_needs_no_group() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[[agents]]\nuid = {}\nclient_id = \"agent\"\n",
        other_uid(daemon),
        daemon
    );
    let path = fixture.write(&body);

    let settings = DaemonSettings::load(
        &path,
        &DaemonMode::Development {
            socket_directory: fixture.directory().join("sockets"),
        },
    )
    .expect("the development bind sets no group");

    assert!(settings.adopted_spec(current_uid()).is_none());
}

#[test]
fn a_missing_configuration_file_is_refused() {
    let fixture = ConfigFixture::new();

    let error = DaemonSettings::load(
        &fixture.directory().join("absent.toml"),
        &DaemonMode::SocketActivated,
    )
    .expect_err("the daemon cannot invent an identity map");

    assert!(matches!(error, DaemonStartupError::ConfigUnreadable { .. }));
}

#[test]
fn an_unknown_configuration_key_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\n\n[[agents]]\nuid = {}\nclient_id = \"agent\"\nhooks_enabled = true\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let error = fixture
        .load(&body)
        .expect_err("a misspelled key must not be ignored");

    assert!(
        matches!(error, DaemonStartupError::ConfigInvalid { .. }),
        "{error:?}"
    );
    assert!(error.to_string().contains("hooks_enabled"), "{error}");
}

#[test]
fn hooks_are_off_and_the_limits_are_small_unless_the_operator_says_otherwise() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();

    let settings = fixture
        .load(&valid_config_with_agents(
            other_uid(daemon),
            &[(other_uid(other_uid(daemon)), "agent")],
        ))
        .expect("a valid configuration");

    assert!(
        !settings.hooks_enabled(),
        "hooks are commands, so daemon mode runs none by default"
    );
    assert_eq!(
        settings.limits().max_connections_per_uid(),
        DEFAULT_MAX_CONNECTIONS_PER_UID
    );
    assert_eq!(settings.limits().max_agent_streams_per_uid(), 2);
    assert_eq!(
        settings.limits().idle_timeout(),
        std::time::Duration::from_secs(DEFAULT_IDLE_TIMEOUT_SECONDS)
    );
    assert_eq!(
        settings.socket_directory(),
        Path::new(super::config::DEFAULT_SOCKET_DIRECTORY)
    );
}

#[test]
fn the_operator_can_turn_hooks_on_explicitly() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();
    let body = format!(
        "operator_uid = {}\noperator_gid = 4243\nagents_group = \"root\"\n\n[limits]\nhooks = true\n\
         max_connections_per_uid = 5\nidle_timeout_seconds = 60\n\n[[agents]]\nuid = {}\n\
         client_id = \"agent\"\n",
        other_uid(daemon),
        other_uid(other_uid(daemon))
    );

    let settings = fixture.load(&body).expect("a valid configuration");

    assert!(settings.hooks_enabled());
    assert_eq!(settings.limits().max_connections_per_uid(), 5);
    assert_eq!(
        settings.limits().idle_timeout(),
        std::time::Duration::from_secs(60)
    );
}

#[test]
fn a_refused_configuration_binds_no_socket() {
    let fixture = ConfigFixture::new();
    let config = fixture.write(&config_with_agents(
        other_uid(current_uid()),
        &[(0, "root-agent")],
    ));
    let sockets = fixture.directory().join("sockets");
    fs::create_dir(&sockets).expect("create the development socket directory");
    fs::set_permissions(
        &sockets,
        std::os::unix::fs::PermissionsExt::from_mode(0o711),
    )
    .expect("the socket directory mode of C10'");

    let error = run(DaemonArgs {
        config,
        dev_bind: Some(sockets.clone()),
    })
    .expect_err("an agent that is root must refuse to start");

    assert!(
        matches!(
            error,
            DaemonError::Startup(DaemonStartupError::AgentUidIsRoot)
        ),
        "{error:?}"
    );
    assert_eq!(
        fs::read_dir(&sockets)
            .expect("read the development socket directory")
            .count(),
        0,
        "a refused start must not bind a socket"
    );
}

// ---------------------------------------------------------------------------
// The secret store's place in the configuration (S4)
// ---------------------------------------------------------------------------

#[test]
fn the_store_path_defaults_to_the_state_directory() {
    let fixture = ConfigFixture::new();
    let body = valid_config_with_agents(
        other_uid(current_uid()),
        &[(other_uid(other_uid(current_uid())), "a")],
    );

    let settings = fixture.load(&body).expect("a valid configuration");

    assert_eq!(
        settings.store_path(),
        Path::new(crate::store::DEFAULT_STORE_PATH),
        "the store lives with the daemon's state by default"
    );
}

#[test]
fn the_store_path_is_configurable() {
    let fixture = ConfigFixture::new();
    let body = format!(
        "store_path = \"/srv/dbflux/secrets.db\"\n\n{}",
        valid_config_with_agents(
            other_uid(current_uid()),
            &[(other_uid(other_uid(current_uid())), "a")],
        )
    );

    let settings = fixture.load(&body).expect("a valid configuration");

    assert_eq!(settings.store_path(), Path::new("/srv/dbflux/secrets.db"));
}

// ---------------------------------------------------------------------------
// Auto-unlock is declared, never inferred (C9', F6)
// ---------------------------------------------------------------------------

fn valid_body_with(extra: &str) -> String {
    format!(
        "{extra}\n{}",
        valid_config_with_agents(
            other_uid(current_uid()),
            &[(other_uid(other_uid(current_uid())), "a")],
        )
    )
}

#[test]
fn auto_unlock_is_off_unless_the_configuration_declares_it() {
    let fixture = ConfigFixture::new();

    let settings = fixture
        .load(&valid_body_with(""))
        .expect("a valid configuration");

    assert_eq!(settings.auto_unlock(), None);
}

#[test]
fn a_declared_physical_tpm_turns_auto_unlock_on() {
    let fixture = ConfigFixture::new();

    let settings = fixture
        .load(&valid_body_with("auto_unlock = \"physical-tpm\""))
        .expect("a valid configuration");

    assert_eq!(settings.auto_unlock(), Some(AutoUnlock::PhysicalTpm));
}

#[test]
fn an_auto_unlock_value_the_daemon_does_not_know_is_refused() {
    let fixture = ConfigFixture::new();

    // A vTPM counts as no TPM (C9'): there is no value that declares one.
    let error = fixture
        .load(&valid_body_with("auto_unlock = \"vtpm\""))
        .expect_err("only a physical TPM is a declaration");

    assert!(
        matches!(&error, DaemonStartupError::UnknownAutoUnlock { value } if value == "vtpm"),
        "{error}"
    );
    assert!(error.to_string().contains("physical-tpm"), "{error}");
    assert!(error.to_string().contains("credential-file"), "{error}");
}

#[test]
fn no_proxy_ca_file_means_the_public_roots_only() {
    let fixture = ConfigFixture::new();

    let settings = fixture
        .load(&valid_body_with(""))
        .expect("a valid configuration");

    assert_eq!(settings.proxy_ca_file(), None);
    assert_eq!(read_proxy_ca(&settings).expect("nothing to read"), None);
}

#[test]
fn a_proxy_ca_file_with_a_certificate_is_read() {
    let fixture = ConfigFixture::new();
    let mut params = rcgen::CertificateParams::new(Vec::new()).expect("params");
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let key = rcgen::KeyPair::generate().expect("key");
    let pem = params.self_signed(&key).expect("certificate").pem();
    let path = fixture.directory().join("proxy-ca.pem");
    fs::write(&path, &pem).expect("write the bundle");
    let settings = fixture
        .load(&valid_body_with(&format!(
            "proxy_ca_file = \"{}\"",
            path.display()
        )))
        .expect("a valid configuration");

    let read = read_proxy_ca(&settings).expect("the bundle is accepted");

    assert_eq!(read, Some(pem.into_bytes()));
}

#[test]
fn a_proxy_ca_file_that_cannot_be_read_or_holds_no_certificate_stops_the_daemon() {
    let fixture = ConfigFixture::new();
    let missing = fixture.directory().join("missing-ca.pem");
    let empty = fixture.directory().join("empty-ca.pem");
    fs::write(&empty, "not a certificate\n").expect("write the file");

    for path in [missing, empty] {
        let settings = fixture
            .load(&valid_body_with(&format!(
                "proxy_ca_file = \"{}\"",
                path.display()
            )))
            .expect("the path is accepted by the parser");
        assert_eq!(settings.proxy_ca_file(), Some(path.as_path()));

        let error = read_proxy_ca(&settings).expect_err("the bundle is refused");

        let message = error.to_string();
        assert!(message.contains("proxy_ca_file"), "{message}");
        assert!(message.contains(&path.display().to_string()), "{message}");
    }
}

#[test]
fn telemetry_defaults_to_basic_and_each_level_is_read() {
    use crate::telemetry::TelemetryLevel;
    let fixture = ConfigFixture::new();

    let default = fixture.load(&valid_body_with("")).expect("valid");
    assert_eq!(default.telemetry(), TelemetryLevel::Basic);

    for (value, expected) in [
        ("basic", TelemetryLevel::Basic),
        ("minimal", TelemetryLevel::Minimal),
        ("off", TelemetryLevel::Off),
    ] {
        let settings = fixture
            .load(&valid_body_with(&format!("telemetry = \"{value}\"")))
            .expect("a declared level");
        assert_eq!(settings.telemetry(), expected, "{value}");
    }
}

#[test]
fn an_unknown_telemetry_level_stops_the_daemon_and_names_the_choices() {
    let fixture = ConfigFixture::new();

    for value in ["full", "Basic", "", "on"] {
        let error = fixture
            .load(&valid_body_with(&format!("telemetry = \"{value}\"")))
            .expect_err("only the three levels are a declaration");

        assert!(
            matches!(&error, DaemonStartupError::UnknownTelemetryLevel { value: seen } if seen == value),
            "{error}"
        );
        let message = error.to_string();
        for choice in ["basic", "minimal", "off"] {
            assert!(message.contains(choice), "{message}");
        }
    }
}

#[test]
fn a_telemetry_value_that_is_not_a_string_is_refused_like_any_other_key() {
    let fixture = ConfigFixture::new();

    for body in ["telemetry = false", "telemetry = 1"] {
        let error = fixture
            .load(&valid_body_with(body))
            .expect_err("the key is a string");
        assert!(
            matches!(error, DaemonStartupError::ConfigInvalid { .. }),
            "{body}"
        );
    }
}

#[test]
fn a_daemon_that_is_root_is_refused() {
    let fixture = ConfigFixture::new();
    let body = valid_config_with_agents(
        other_uid(current_uid()),
        &[(other_uid(other_uid(current_uid())), "a")],
    );

    let error = fixture
        .load_for(&body, 0)
        .expect_err("a root daemon proves nothing");

    assert!(matches!(error, DaemonStartupError::DaemonIsRoot), "{error}");
}

#[test]
fn the_agent_and_operator_sockets_may_not_share_a_group() {
    let fixture = ConfigFixture::new();
    let body = format!(
        "operator_uid = {}\noperator_gid = 777\nagents_gid = 777\n\n{}",
        other_uid(current_uid()),
        agent(other_uid(other_uid(current_uid())), "a")
    );

    let error = fixture
        .load(&body)
        .expect_err("one group for both sockets is refused");

    assert!(
        matches!(error, DaemonStartupError::SharedSocketGroup { gid: 777 }),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// The operator socket's configuration
// ---------------------------------------------------------------------------

#[test]
fn an_operator_uid_that_is_the_daemon_is_refused_in_production() {
    let fixture = ConfigFixture::new();
    let daemon = 60000;

    let error = fixture
        .load_for(
            &format!(
                "operator_uid = {daemon}\noperator_group = \"root\"\n\n{}",
                agent(other_uid(daemon), "an-agent")
            ),
            daemon,
        )
        .expect_err("an operator that is the daemon proves nothing about separation");

    assert!(
        matches!(error, DaemonStartupError::OperatorUidIsDaemonUid { uid } if uid == daemon),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("the daemon's own uid"),
        "{error}"
    );
}

#[test]
fn a_development_run_accepts_an_operator_that_is_the_daemon_user() {
    let fixture = ConfigFixture::new();
    // A fixed non-root daemon uid, so the test reaches its assertions on a
    // runner that is root — where uid 0 would be refused for being root
    // before the development exception could accept it.
    let daemon = 60000;
    let body = format!(
        "operator_uid = {daemon}\n\n{}",
        agent(other_uid(daemon), "dev-agent")
    );
    let path = fixture.write(&body);

    let settings = DaemonSettings::load_for(
        &path,
        &DaemonMode::Development {
            socket_directory: fixture.directory().join("sockets"),
        },
        daemon,
    )
    .expect("a development machine has one user, so the daemon accepts it as the operator");

    assert_eq!(settings.operator_uid(), daemon);
    assert!(
        settings
            .operator_policy()
            .authorize(Path::new("/run/dbflux/operator.sock"), daemon)
            .is_ok(),
        "the operator policy admits exactly the operator uid"
    );
    assert!(
        settings
            .operator_policy()
            .authorize(Path::new("/run/dbflux/operator.sock"), other_uid(daemon))
            .is_err(),
        "the operator policy refuses every other uid"
    );
}

#[test]
fn an_operator_uid_of_root_is_refused() {
    let fixture = ConfigFixture::new();
    // A fixed non-root daemon uid, so the same-uid guard cannot take this
    // case over from the root refusal when the runner itself is root.
    let daemon = 60000;

    let error = fixture
        .load_for(
            &format!(
                "operator_uid = 0\noperator_group = \"root\"\n\n{}",
                agent(other_uid(daemon), "an-agent")
            ),
            daemon,
        )
        .expect_err("root is separated from nothing");

    assert!(
        matches!(error, DaemonStartupError::OperatorUidIsRoot),
        "{error:?}"
    );
}

#[test]
fn a_missing_operator_group_is_refused_in_production() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();

    let error = fixture
        .load(&config_with_agents(
            other_uid(daemon),
            &[(other_uid(other_uid(daemon)), "an-agent")],
        ))
        .expect_err("production adoption must check the operator socket's group");

    assert!(
        matches!(error, DaemonStartupError::MissingOperatorGroup),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("operator_group"),
        "the refusal names what to set: {error}"
    );
}

#[test]
fn an_ambiguous_operator_group_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();

    let error = fixture
        .load(&format!(
            "operator_uid = {}\noperator_group = \"root\"\noperator_gid = 0\n\
             agents_group = \"root\"\n\n{}",
            other_uid(daemon),
            agent(other_uid(other_uid(daemon)), "an-agent")
        ))
        .expect_err("two names for one group could disagree");

    assert!(
        matches!(error, DaemonStartupError::AmbiguousOperatorGroup),
        "{error:?}"
    );
}

#[test]
fn an_unknown_operator_group_is_refused() {
    let fixture = ConfigFixture::new();
    let daemon = current_uid();

    let error = fixture
        .load(&format!(
            "operator_uid = {}\noperator_group = \"no-such-group-xyz\"\nagents_group = \"root\"\n\n{}",
            other_uid(daemon),
            agent(other_uid(other_uid(daemon)), "an-agent")
        ))
        .expect_err("a group that does not exist cannot be checked");

    match error {
        DaemonStartupError::UnknownOperatorGroup { source } => {
            assert!(source.to_string().contains("no-such-group-xyz"), "{source}")
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The private certificate authority of the AWS drivers (egress_ca_file)
// ---------------------------------------------------------------------------

#[test]
fn no_egress_ca_file_means_no_extra_authority() {
    let fixture = ConfigFixture::new();

    let settings = fixture
        .load(&valid_body_with(""))
        .expect("a valid configuration");

    assert_eq!(settings.egress_authority_pem(), None);
}

#[test]
fn a_valid_egress_ca_file_is_read_at_start() {
    let fixture = ConfigFixture::new();
    let pem = dbflux_egress_http::testing::Authority::new().pem;
    let ca = fixture.directory().join("corp-ca.pem");
    fs::write(&ca, &pem).expect("write the authority");

    let settings = fixture
        .load(&valid_body_with(&format!(
            "egress_ca_file = \"{}\"",
            ca.display()
        )))
        .expect("a valid configuration");

    assert_eq!(settings.egress_authority_pem(), Some(pem.as_bytes()));
}

#[test]
fn an_egress_ca_file_that_cannot_be_trusted_stops_the_daemon() {
    let fixture = ConfigFixture::new();

    let missing = fixture.directory().join("absent-ca.pem");
    let error = fixture
        .load(&valid_body_with(&format!(
            "egress_ca_file = \"{}\"",
            missing.display()
        )))
        .expect_err("an unreadable file");
    assert!(
        matches!(error, DaemonStartupError::ConfigUnreadable { .. }),
        "{error:?}"
    );

    for (name, content) in [
        ("empty.pem", ""),
        ("text.pem", "this is not a certificate"),
        (
            "broken.pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        ),
    ] {
        let file = fixture.directory().join(name);
        fs::write(&file, content).expect("write");
        let error = fixture
            .load(&valid_body_with(&format!(
                "egress_ca_file = \"{}\"",
                file.display()
            )))
            .expect_err(name);
        match error {
            DaemonStartupError::ConfigInvalid { message, .. } => {
                assert!(message.contains("egress_ca_file"), "{name}: {message}");
            }
            other => panic!("{name}: {other:?}"),
        }
    }
}

#[test]
fn a_relative_egress_ca_file_is_refused() {
    let fixture = ConfigFixture::new();

    let error = fixture
        .load(&valid_body_with("egress_ca_file = \"corp-ca.pem\""))
        .expect_err("a relative path depends on the working directory");

    match error {
        DaemonStartupError::ConfigInvalid { message, .. } => {
            assert!(message.contains("absolute"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

/// Runs `test` again in a child process with `variables` added.
pub(super) fn run_in_a_child_process(test: &str, variables: &[(&str, &str)]) {
    let executable = std::env::current_exe().expect("this test binary");
    let mut command = std::process::Command::new(executable);
    command.args([test, "--exact", "--nocapture"]);
    command.envs(variables.iter().copied());
    let output = command.output().expect("the child process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
