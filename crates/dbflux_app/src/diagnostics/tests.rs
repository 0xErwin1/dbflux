use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    CancelToken, CheckOutcome, CheckResult, CheckSummary, Connection, ConnectionProfile, DbConfig,
    DbDriver, DbError, DbKind, DiagnosticProbe, DiagnosticReport, DiagnosticStep,
    DiagnosticVerdict, DriverFormDef, DriverMetadata, DriverMetadataBuilder, FormValues,
    PrivilegeObservation, QueryRequest, QueryResult, SchemaLoadingStrategy, SchemaSnapshot,
    SuggestedFix, TlsObservation, WritePrivilege,
};

use super::{
    DiagnosticProgress, DiagnosticsInput, RunSettings, run_diagnostics,
    run_diagnostics_with_settings,
};

static FORM: std::sync::LazyLock<DriverFormDef> =
    std::sync::LazyLock::new(|| DriverFormDef { tabs: vec![] });

fn metadata() -> DriverMetadata {
    DriverMetadataBuilder::new(
        "diagnostics-fake",
        "Fake",
        dbflux_core::DatabaseCategory::Relational,
        dbflux_core::QueryLanguage::Sql,
    )
    .build()
}

/// What the fake database answers, and what the run did to it.
struct Behavior {
    connect_error: Option<fn() -> DbError>,
    tls: DiagnosticProbe<TlsObservation>,
    privileges: DiagnosticProbe<PrivilegeObservation>,
    schema_error: Option<fn() -> DbError>,
    ping_delay: Duration,
    /// While set and `false`, `connect` blocks, as a server that accepts the
    /// TCP connection and never answers does.
    connect_release: Option<Arc<AtomicBool>>,
    version: Option<&'static str>,
    /// The TLS probe panics, as a driver bug on the helper thread would.
    panic_in_tls: bool,
    connects: AtomicUsize,
    closes: AtomicUsize,
    pings: AtomicUsize,
}

impl Default for Behavior {
    fn default() -> Self {
        Self {
            connect_error: None,
            tls: DiagnosticProbe::NotSupported,
            privileges: DiagnosticProbe::NotSupported,
            schema_error: None,
            ping_delay: Duration::ZERO,
            connect_release: None,
            version: None,
            panic_in_tls: false,
            connects: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
            pings: AtomicUsize::new(0),
        }
    }
}

struct FakeDriver {
    behavior: Arc<Behavior>,
    metadata: DriverMetadata,
}

impl DbDriver for FakeDriver {
    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }

    fn form_definition(&self) -> &DriverFormDef {
        &FORM
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:diagnostics-fake".into()
    }

    fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
        Ok(DbConfig::default_postgres())
    }

    fn extract_values(&self, _config: &DbConfig) -> FormValues {
        FormValues::new()
    }

    fn connect_with_secrets(
        &self,
        _profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        self.behavior.connects.fetch_add(1, Ordering::SeqCst);

        if let Some(release) = &self.behavior.connect_release {
            while !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        if let Some(error) = self.behavior.connect_error {
            return Err(error());
        }

        Ok(Box::new(FakeConnection {
            behavior: self.behavior.clone(),
            metadata: self.metadata.clone(),
        }))
    }

    fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
        Ok(())
    }
}

struct FakeConnection {
    behavior: Arc<Behavior>,
    metadata: DriverMetadata,
}

impl Connection for FakeConnection {
    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }

    fn ping(&self) -> Result<(), DbError> {
        self.behavior.pings.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(self.behavior.ping_delay);
        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        self.behavior.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
        match self.behavior.version {
            Some(version) => Ok(QueryResult::table(
                Vec::new(),
                vec![vec![dbflux_core::Value::Text(version.to_string())]],
                None,
                Duration::ZERO,
            )),
            None => Ok(QueryResult::empty()),
        }
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        match self.behavior.version {
            Some(_) => Ok("SELECT version()"),
            None => Err(DbError::NotSupported("no version query".to_string())),
        }
    }

    fn cancel(&self, _handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
        Ok(())
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        match self.behavior.schema_error {
            Some(error) => Err(error()),
            None => Ok(SchemaSnapshot::default()),
        }
    }

    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::SingleDatabase
    }

    fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }

    fn diagnose_tls(&self) -> Result<DiagnosticProbe<TlsObservation>, DbError> {
        assert!(!self.behavior.panic_in_tls, "the driver probe panicked");
        Ok(self.behavior.tls.clone())
    }

    fn diagnose_privileges(&self) -> Result<DiagnosticProbe<PrivilegeObservation>, DbError> {
        Ok(self.behavior.privileges.clone())
    }
}

fn input(
    profile: ConnectionProfile,
    behavior: &Arc<Behavior>,
    skipped_hook_count: usize,
) -> DiagnosticsInput {
    DiagnosticsInput {
        profile,
        driver: Arc::new(FakeDriver {
            behavior: behavior.clone(),
            metadata: metadata(),
        }),
        password: Ok(None),
        ssh_secret: None,
        pipeline: Ok(None),
        access_endpoint: None,
        skipped_hook_count,
    }
}

fn postgres_profile(port: u16) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("orders", DbConfig::default_postgres());
    if let DbConfig::Postgres {
        host, port: target, ..
    } = &mut profile.config
    {
        *host = "127.0.0.1".to_string();
        *target = port;
    }
    profile
}

fn sqlite_profile() -> ConnectionProfile {
    ConnectionProfile::new("local", DbConfig::default_sqlite())
}

/// A TCP port with a listener, so the reachability step can connect.
fn listening_port() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local port");
    let port = listener.local_addr().expect("local address").port();
    (listener, port)
}

fn closed_port() -> u16 {
    let (listener, port) = listening_port();
    drop(listener);
    port
}

fn run(input: DiagnosticsInput) -> DiagnosticReport {
    run_diagnostics(input, &CancelToken::new(), |_| {})
}

fn check(report: &DiagnosticReport, step: DiagnosticStep) -> &CheckResult {
    report
        .checks
        .iter()
        .find(|check| check.step == step)
        .expect("every step is in the report")
}

fn outcomes(report: &DiagnosticReport) -> Vec<CheckOutcome> {
    report.checks.iter().map(|check| check.outcome).collect()
}

fn encrypted() -> DiagnosticProbe<TlsObservation> {
    DiagnosticProbe::Supported(TlsObservation {
        encrypted: true,
        version: Some("TLSv1.3".to_string()),
        cipher: Some("TLS_AES_256_GCM_SHA384".to_string()),
    })
}

fn privileges(
    write: WritePrivilege,
    limitations: &[&str],
) -> DiagnosticProbe<PrivilegeObservation> {
    DiagnosticProbe::Supported(PrivilegeObservation {
        user: Some("app".to_string()),
        write,
        limitations: limitations.iter().map(|text| text.to_string()).collect(),
    })
}

#[test]
fn report_has_every_step_in_order_and_passes_when_everything_works() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        tls: encrypted(),
        privileges: privileges(WritePrivilege::Writable, &[]),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let steps: Vec<_> = report.checks.iter().map(|check| check.step).collect();
    assert_eq!(steps, DiagnosticStep::ALL.to_vec());
    assert_eq!(report.profile_name, "orders");
    assert_eq!(report.driver_name, "Fake");
    assert_eq!(
        outcomes(&report),
        vec![
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Skipped,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
            CheckOutcome::Passed,
        ]
    );
    assert_eq!(
        check(&report, DiagnosticStep::TunnelAndProxy).summary,
        CheckSummary::NoTunnelOrProxy
    );
    assert!(matches!(
        check(&report, DiagnosticStep::Tls).summary,
        CheckSummary::TlsNegotiated { .. }
    ));
    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
    assert_eq!(behavior.pings.load(Ordering::SeqCst), 3);
}

#[test]
fn the_connection_is_closed_once_at_the_end() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());

    run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(behavior.connects.load(Ordering::SeqCst), 1);
    assert_eq!(behavior.closes.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_sign_in_fails_authentication_and_skips_what_needs_it() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(|| {
            DbError::auth_failed("password authentication failed for user \"app\"")
        }),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let authentication = check(&report, DiagnosticStep::Authentication);
    assert_eq!(authentication.outcome, CheckOutcome::Failed);
    assert_eq!(
        authentication.suggested_fix,
        Some(SuggestedFix::CheckCredentials)
    );
    assert!(
        matches!(&authentication.summary, CheckSummary::Error { message } if message.contains("password authentication failed"))
    );
    assert!(
        authentication
            .details
            .iter()
            .all(|line| !line.contains("password authentication failed")),
        "the detail must not repeat the summary: {:?}",
        authentication.details
    );
    assert_eq!(
        check(&report, DiagnosticStep::Tls).outcome,
        CheckOutcome::Skipped
    );
    for step in [
        DiagnosticStep::DatabaseSelection,
        DiagnosticStep::BasicPermissions,
        DiagnosticStep::MetadataAccess,
        DiagnosticStep::SafeQuery,
    ] {
        let skipped = check(&report, step);
        assert_eq!(skipped.outcome, CheckOutcome::Skipped, "{step:?}");
        assert_eq!(
            skipped.summary,
            CheckSummary::SkippedNeedsSignIn,
            "{step:?}"
        );
    }
    assert_eq!(report.verdict(), DiagnosticVerdict::Failed);
    assert_eq!(
        report.failing_step().map(|check| check.step),
        Some(DiagnosticStep::Authentication)
    );
}

#[test]
fn tls_related_connect_error_fails_the_tls_step() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(|| {
            DbError::connection_failed("invalid peer certificate: UnknownIssuer")
        }),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let tls = check(&report, DiagnosticStep::Tls);
    assert_eq!(tls.outcome, CheckOutcome::Failed);
    assert_eq!(tls.suggested_fix, Some(SuggestedFix::CheckTlsSettings));
    assert_eq!(
        check(&report, DiagnosticStep::Authentication).summary,
        CheckSummary::SkippedEarlierStepFailed
    );
}

#[test]
fn read_only_privileges_are_limited_and_degrade_the_verdict() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        tls: encrypted(),
        privileges: privileges(WritePrivilege::ReadOnly, &[]),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let permissions = check(&report, DiagnosticStep::BasicPermissions);
    assert_eq!(permissions.outcome, CheckOutcome::Limited);
    assert_eq!(
        permissions.summary,
        CheckSummary::PrivilegesReadOnly {
            user: Some("app".to_string())
        }
    );
    assert_eq!(
        permissions.suggested_fix,
        Some(SuggestedFix::RequestPrivileges)
    );
    assert_eq!(report.counts().failed, 0);
    assert_eq!(report.verdict(), DiagnosticVerdict::Degraded);
}

#[test]
fn listed_limitations_make_permissions_limited_with_details() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        privileges: privileges(WritePrivilege::Writable, &["cannot read pg_stat_activity"]),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let permissions = check(&report, DiagnosticStep::BasicPermissions);
    assert_eq!(permissions.outcome, CheckOutcome::Limited);
    assert_eq!(permissions.details, vec!["cannot read pg_stat_activity"]);
}

#[test]
fn metadata_permission_denied_is_limited_not_failed() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        schema_error: Some(|| DbError::permission_denied("permission denied for catalog")),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(
        check(&report, DiagnosticStep::MetadataAccess).outcome,
        CheckOutcome::Limited
    );
    assert_eq!(
        check(&report, DiagnosticStep::SafeQuery).outcome,
        CheckOutcome::Passed
    );
    assert_eq!(report.verdict(), DiagnosticVerdict::Degraded);
}

#[test]
fn driver_without_probes_reports_not_supported_and_still_passes() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());

    let report = run(input(postgres_profile(port), &behavior, 0));

    for step in [DiagnosticStep::Tls, DiagnosticStep::BasicPermissions] {
        let probe = check(&report, step);
        assert_eq!(probe.outcome, CheckOutcome::NotSupported, "{step:?}");
        assert_eq!(
            probe.summary,
            CheckSummary::NotSupportedByDriver,
            "{step:?}"
        );
    }
    assert_eq!(report.counts().not_supported, 2);
    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
}

#[test]
fn unencrypted_connection_is_a_tls_warning() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        tls: DiagnosticProbe::Supported(TlsObservation {
            encrypted: false,
            version: None,
            cipher: None,
        }),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let tls = check(&report, DiagnosticStep::Tls);
    assert_eq!(tls.outcome, CheckOutcome::Warning);
    assert_eq!(tls.summary, CheckSummary::TlsNotUsed);
    assert_eq!(report.verdict(), DiagnosticVerdict::Degraded);
}

#[test]
fn slow_pings_warn_with_a_retry_suggestion() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        ping_delay: Duration::from_millis(20),
        ..Behavior::default()
    });
    let settings = RunSettings {
        slow_response_threshold: Duration::from_millis(5),
        ..RunSettings::default()
    };

    let report = run_diagnostics_with_settings(
        input(postgres_profile(port), &behavior, 0),
        &CancelToken::new(),
        settings,
        |_| {},
    );

    let query = check(&report, DiagnosticStep::SafeQuery);
    assert_eq!(query.outcome, CheckOutcome::Warning);
    assert!(matches!(query.summary, CheckSummary::SlowResponse { .. }));
    assert_eq!(query.suggested_fix, Some(SuggestedFix::RetryLater));
    assert_eq!(report.verdict(), DiagnosticVerdict::Degraded);
}

#[test]
fn hostless_profile_skips_dns_and_reachability() {
    let behavior = Arc::new(Behavior::default());

    let report = run(input(sqlite_profile(), &behavior, 0));

    for step in [DiagnosticStep::Dns, DiagnosticStep::NetworkReachability] {
        let skipped = check(&report, step);
        assert_eq!(skipped.outcome, CheckOutcome::Skipped, "{step:?}");
        assert_eq!(skipped.summary, CheckSummary::NotApplicable, "{step:?}");
    }
    assert_eq!(
        check(&report, DiagnosticStep::Authentication).outcome,
        CheckOutcome::Passed
    );
    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
}

#[test]
fn unreachable_port_fails_reachability_and_never_connects() {
    let behavior = Arc::new(Behavior::default());

    let report = run(input(postgres_profile(closed_port()), &behavior, 0));

    let reachability = check(&report, DiagnosticStep::NetworkReachability);
    assert_eq!(reachability.outcome, CheckOutcome::Failed);
    assert_eq!(
        reachability.suggested_fix,
        Some(SuggestedFix::CheckNetworkPath)
    );
    assert_eq!(
        check(&report, DiagnosticStep::Tls).outcome,
        CheckOutcome::Skipped
    );
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
    assert_eq!(report.verdict(), DiagnosticVerdict::Failed);
}

#[test]
fn unresolvable_host_fails_dns_with_a_host_name_suggestion() {
    let behavior = Arc::new(Behavior::default());
    let mut profile = postgres_profile(5432);
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = "no-such-host.invalid".to_string();
    }

    let report = run(input(profile, &behavior, 0));

    let dns = check(&report, DiagnosticStep::Dns);
    assert_eq!(dns.outcome, CheckOutcome::Failed);
    assert_eq!(dns.suggested_fix, Some(SuggestedFix::CheckHostName));
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

#[test]
fn proxy_and_ssh_tunnel_together_fail_configuration() {
    let behavior = Arc::new(Behavior::default());
    let mut profile = postgres_profile(5432);
    profile.proxy_profile_id = Some(uuid::Uuid::new_v4());
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut profile.config
    {
        *ssh_tunnel_profile_id = Some(uuid::Uuid::new_v4());
    }

    let report = run(input(profile, &behavior, 0));

    let configuration = check(&report, DiagnosticStep::Configuration);
    assert_eq!(configuration.outcome, CheckOutcome::Failed);
    assert_eq!(
        configuration.suggested_fix,
        Some(SuggestedFix::CheckConfiguration)
    );
    assert!(matches!(
        &configuration.summary,
        CheckSummary::Error { message } if message.contains("proxy and SSH tunnel")
    ));
    assert_eq!(report.counts().skipped, 9);
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

#[test]
fn unreadable_password_fails_configuration_with_a_credentials_suggestion() {
    let behavior = Arc::new(Behavior::default());
    let mut diagnostics_input = input(sqlite_profile(), &behavior, 0);
    diagnostics_input.password = Err("keyring is locked".to_string());

    let report = run(diagnostics_input);

    let configuration = check(&report, DiagnosticStep::Configuration);
    assert_eq!(configuration.outcome, CheckOutcome::Failed);
    assert_eq!(
        configuration.suggested_fix,
        Some(SuggestedFix::CheckCredentials)
    );
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

#[test]
fn failed_pipeline_preparation_fails_configuration() {
    let behavior = Arc::new(Behavior::default());
    let mut diagnostics_input = input(sqlite_profile(), &behavior, 0);
    diagnostics_input.pipeline = Err("Managed access requires an auth profile.".to_string());

    let report = run(diagnostics_input);

    assert_eq!(
        check(&report, DiagnosticStep::Configuration).outcome,
        CheckOutcome::Failed
    );
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

#[test]
fn hooks_are_never_run_and_configuration_says_how_many_were_left_out() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());

    let report = run(input(postgres_profile(port), &behavior, 2));

    let configuration = check(&report, DiagnosticStep::Configuration);
    assert_eq!(configuration.outcome, CheckOutcome::Passed);
    assert!(
        configuration
            .details
            .iter()
            .any(|line| line.starts_with("2 connection hook(s)") && line.contains("not run")),
        "{:?}",
        configuration.details
    );
    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
}

#[test]
fn no_hook_line_when_the_profile_has_no_hooks() {
    let behavior = Arc::new(Behavior::default());

    let report = run(input(sqlite_profile(), &behavior, 0));

    assert!(
        check(&report, DiagnosticStep::Configuration)
            .details
            .is_empty()
    );
}

#[test]
fn cancellation_skips_the_remaining_steps_and_still_returns_the_report() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());
    let cancel = CancelToken::new();
    let cancel_after_dns = cancel.clone();

    let report = run_diagnostics(
        input(postgres_profile(port), &behavior, 0),
        &cancel,
        |event| {
            if let DiagnosticProgress::StepFinished(result) = event
                && result.step == DiagnosticStep::Dns
            {
                cancel_after_dns.cancel();
            }
        },
    );

    assert_eq!(report.checks.len(), DiagnosticStep::ALL.len());
    assert_eq!(
        check(&report, DiagnosticStep::Dns).outcome,
        CheckOutcome::Passed
    );
    for step in &DiagnosticStep::ALL[2..] {
        assert_eq!(
            check(&report, *step).outcome,
            CheckOutcome::Skipped,
            "{step:?}"
        );
        assert_eq!(
            check(&report, *step).summary,
            CheckSummary::SkippedCancelled,
            "{step:?}"
        );
    }
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

#[test]
fn the_server_version_keeps_only_the_product_and_release() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        privileges: privileges(WritePrivilege::Writable, &[]),
        version: Some(
            "PostgreSQL 16.13 (Debian 16.13-1.pgdg120+1) on x86_64-pc-linux-gnu, compiled by gcc",
        ),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(
        check(&report, DiagnosticStep::Authentication).summary,
        CheckSummary::Authenticated {
            user: Some("app".to_string()),
            server_version: Some("PostgreSQL 16.13".to_string()),
        }
    );
}

#[test]
fn progress_reports_each_step_started_then_finished_in_order() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());
    let mut events = Vec::new();

    let report = run_diagnostics(
        input(postgres_profile(port), &behavior, 0),
        &CancelToken::new(),
        |event| events.push(event),
    );

    let mut expected = Vec::new();
    for check in &report.checks {
        expected.push(DiagnosticProgress::StepStarted(check.step));
        expected.push(DiagnosticProgress::StepFinished(check.clone()));
    }
    assert_eq!(events, expected);
}

#[test]
fn access_endpoint_uses_the_referenced_ssh_tunnel() {
    let tunnel = dbflux_core::SshTunnelProfile {
        id: uuid::Uuid::new_v4(),
        name: "bastion".to_string(),
        config: dbflux_core::SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 2222,
            user: "ops".to_string(),
            auth_method: Default::default(),
            ssh_config_host: None,
        },
        save_secret: false,
    };
    let mut profile = postgres_profile(5432);
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut profile.config
    {
        *ssh_tunnel_profile_id = Some(tunnel.id);
    }

    let endpoint = super::access_endpoint(&profile, &[tunnel], &[]);

    assert_eq!(
        endpoint,
        Some(super::AccessEndpoint {
            host: "bastion.example.com".to_string(),
            port: 2222,
            kind: super::AccessEndpointKind::Ssh { config_alias: None },
        })
    );
    assert_eq!(
        super::access_endpoint(&postgres_profile(5432), &[], &[]),
        None
    );
}

/// Runs `work` while another thread cancels the token after `delay`.
fn run_cancelled_after(input: DiagnosticsInput, delay: Duration) -> (DiagnosticReport, Duration) {
    let cancel = CancelToken::new();
    let canceller = cancel.clone();
    let handle = std::thread::spawn(move || {
        std::thread::sleep(delay);
        canceller.cancel();
    });

    let started = std::time::Instant::now();
    let report = run_diagnostics(input, &cancel, |_| {});
    let elapsed = started.elapsed();
    handle.join().expect("the canceller thread finishes");
    (report, elapsed)
}

fn wait_until(mut condition: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

#[test]
fn stop_ends_a_run_blocked_in_the_driver_connect_and_keeps_the_finished_steps() {
    let (_listener, port) = listening_port();
    let release = Arc::new(AtomicBool::new(false));
    let behavior = Arc::new(Behavior {
        connect_release: Some(release.clone()),
        ..Behavior::default()
    });

    let (report, elapsed) = run_cancelled_after(
        input(postgres_profile(port), &behavior, 0),
        Duration::from_millis(300),
    );

    assert!(
        elapsed < Duration::from_secs(2),
        "the run took {elapsed:?} to stop"
    );
    assert_eq!(report.checks.len(), DiagnosticStep::ALL.len());
    for step in [
        DiagnosticStep::Configuration,
        DiagnosticStep::Dns,
        DiagnosticStep::NetworkReachability,
    ] {
        assert_eq!(
            check(&report, step).outcome,
            CheckOutcome::Passed,
            "{step:?}"
        );
    }
    for step in &DiagnosticStep::ALL[4..] {
        let skipped = check(&report, *step);
        assert_eq!(skipped.outcome, CheckOutcome::Skipped, "{step:?}");
        assert_eq!(skipped.duration, None, "{step:?}");
    }

    release.store(true, Ordering::SeqCst);
    assert!(
        wait_until(|| behavior.closes.load(Ordering::SeqCst) == 1),
        "the connection the abandoned connect produced must be closed"
    );
}

#[test]
fn stop_ends_a_run_blocked_in_a_ping_and_closes_the_connection() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        ping_delay: Duration::from_secs(1),
        ..Behavior::default()
    });

    let (report, elapsed) = run_cancelled_after(
        input(postgres_profile(port), &behavior, 0),
        Duration::from_millis(300),
    );

    assert!(
        elapsed < Duration::from_secs(2),
        "the run took {elapsed:?} to stop"
    );
    assert_eq!(
        check(&report, DiagnosticStep::Authentication).outcome,
        CheckOutcome::Passed
    );
    assert_eq!(
        check(&report, DiagnosticStep::SafeQuery).outcome,
        CheckOutcome::Skipped
    );
    assert!(
        wait_until(|| behavior.closes.load(Ordering::SeqCst) == 1),
        "the abandoned connection must be closed"
    );
}

#[test]
fn successful_sign_in_reports_the_user_and_the_server_version() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        privileges: privileges(WritePrivilege::Writable, &[]),
        version: Some("PostgreSQL 16.2"),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(
        check(&report, DiagnosticStep::Authentication).summary,
        CheckSummary::Authenticated {
            user: Some("app".to_string()),
            server_version: Some("PostgreSQL 16.2".to_string()),
        }
    );
    assert_eq!(
        check(&report, DiagnosticStep::BasicPermissions).summary,
        CheckSummary::PrivilegesWritable {
            user: Some("app".to_string())
        }
    );
}

#[test]
fn sign_in_without_user_or_version_leaves_them_unset() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior::default());

    let report = run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(
        check(&report, DiagnosticStep::Authentication).summary,
        CheckSummary::Authenticated {
            user: None,
            server_version: None,
        }
    );
}

fn sign_in_failure_fix(message: &'static str) -> (Option<SuggestedFix>, CheckResult) {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(match message {
            "password authentication failed for user \"app\"" => {
                || DbError::connection_failed("password authentication failed for user \"app\"")
            }
            "role \"app\" does not exist" => {
                || DbError::connection_failed("role \"app\" does not exist")
            }
            "database \"orders\" does not exist" => {
                || DbError::connection_failed("database \"orders\" does not exist")
            }
            _ => || DbError::connection_failed("Database or user does not exist"),
        }),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));
    let authentication = check(&report, DiagnosticStep::Authentication).clone();
    (authentication.suggested_fix, authentication)
}

#[test]
fn rejected_sign_in_after_reachability_suggests_the_credentials() {
    for message in [
        "password authentication failed for user \"app\"",
        "role \"app\" does not exist",
        "Database or user does not exist",
    ] {
        let (fix, authentication) = sign_in_failure_fix(message);

        assert_eq!(authentication.outcome, CheckOutcome::Failed, "{message}");
        assert_eq!(fix, Some(SuggestedFix::CheckCredentials), "{message}");
        assert!(
            authentication
                .details
                .iter()
                .all(|line| !line.contains(message)),
            "{message}: {:?}",
            authentication.details
        );
    }
}

#[test]
fn a_missing_database_at_sign_in_suggests_the_database_name() {
    let (fix, _) = sign_in_failure_fix("database \"orders\" does not exist");

    assert_eq!(fix, Some(SuggestedFix::CheckDatabaseName));
}

#[test]
fn a_connect_failure_that_is_not_a_rejection_after_reachability_still_suggests_credentials() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(|| DbError::connection_failed("the handshake ended early")),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    assert_eq!(
        check(&report, DiagnosticStep::Authentication).suggested_fix,
        Some(SuggestedFix::CheckCredentials)
    );
}

#[test]
fn steps_that_did_not_run_or_are_unsupported_carry_no_duration() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(|| DbError::auth_failed("password authentication failed")),
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    for check in &report.checks {
        if matches!(
            check.outcome,
            CheckOutcome::Skipped | CheckOutcome::NotSupported
        ) {
            assert_eq!(check.duration, None, "{:?}", check.step);
        } else {
            assert!(check.duration.is_some(), "{:?}", check.step);
        }
    }
}

// --- Review findings (#1522) ---

fn run_with(input: DiagnosticsInput, settings: RunSettings) -> DiagnosticReport {
    run_diagnostics_with_settings(input, &CancelToken::new(), settings, |_| {})
}

/// A scratch home directory that removes itself.
struct ScratchDir(std::path::PathBuf);

impl ScratchDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dbflux-diag-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).expect("create the scratch directory");
        Self(path)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn dns_addresses(report: &DiagnosticReport) -> Vec<String> {
    match &check(report, DiagnosticStep::Dns).summary {
        CheckSummary::Resolved { addresses } => addresses.clone(),
        other => panic!("DNS did not resolve: {other:?}"),
    }
}

#[test]
fn ssh_config_alias_is_resolved_before_dns_and_reachability() {
    let (_listener, port) = listening_port();
    let home = ScratchDir::new();
    std::fs::create_dir_all(home.0.join(".ssh")).expect("create .ssh");
    std::fs::write(
        home.0.join(".ssh/config"),
        format!("Host bastion\n  HostName 127.0.0.1\n  Port {port}\n"),
    )
    .expect("write the ssh config");

    let tunnel = dbflux_core::SshTunnelProfile {
        id: uuid::Uuid::new_v4(),
        name: "bastion".to_string(),
        config: dbflux_core::SshTunnelConfig {
            host: String::new(),
            port: 22,
            user: String::new(),
            auth_method: Default::default(),
            ssh_config_host: Some("bastion".to_string()),
        },
        save_secret: false,
    };
    let mut profile = postgres_profile(5432);
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut profile.config
    {
        *ssh_tunnel_profile_id = Some(tunnel.id);
    }
    let behavior = Arc::new(Behavior::default());
    let mut diagnostics_input = input(profile.clone(), &behavior, 0);
    diagnostics_input.access_endpoint = super::access_endpoint(&profile, &[tunnel], &[]);

    let report = run_with(
        diagnostics_input,
        RunSettings {
            ssh_home: Some(home.0.clone()),
            ..RunSettings::default()
        },
    );

    assert_eq!(dns_addresses(&report), vec!["127.0.0.1".to_string()]);
    assert_eq!(
        check(&report, DiagnosticStep::NetworkReachability).outcome,
        CheckOutcome::Passed
    );
}

fn unresolvable_proxy(enabled: bool, no_proxy: Option<&str>) -> dbflux_core::ProxyProfile {
    dbflux_core::ProxyProfile {
        id: uuid::Uuid::new_v4(),
        name: "corp".to_string(),
        kind: dbflux_core::ProxyKind::Http,
        host: "proxy.invalid".to_string(),
        port: 3128,
        auth: dbflux_core::ProxyAuth::None,
        no_proxy: no_proxy.map(str::to_string),
        enabled,
        save_secret: false,
        ca_certificate_path: None,
    }
}

fn proxied_report(proxy: dbflux_core::ProxyProfile, port: u16) -> DiagnosticReport {
    let mut profile = postgres_profile(port);
    profile.proxy_profile_id = Some(proxy.id);
    let behavior = Arc::new(Behavior::default());
    let mut diagnostics_input = input(profile.clone(), &behavior, 0);
    diagnostics_input.access_endpoint = super::access_endpoint(&profile, &[], &[proxy]);
    run(diagnostics_input)
}

#[test]
fn a_disabled_proxy_is_not_the_dns_and_reachability_target() {
    let (_listener, port) = listening_port();

    let report = proxied_report(unresolvable_proxy(false, None), port);

    assert_eq!(dns_addresses(&report), vec!["127.0.0.1".to_string()]);
    assert_eq!(
        check(&report, DiagnosticStep::NetworkReachability).outcome,
        CheckOutcome::Passed
    );
}

#[test]
fn a_no_proxy_match_makes_dns_target_the_database_host() {
    let (_listener, port) = listening_port();

    let report = proxied_report(unresolvable_proxy(true, Some("127.0.0.1")), port);

    assert_eq!(dns_addresses(&report), vec!["127.0.0.1".to_string()]);
}

#[test]
fn an_active_proxy_is_still_the_dns_target() {
    let (_listener, port) = listening_port();

    let report = proxied_report(unresolvable_proxy(true, Some("other.example.com")), port);

    let dns = check(&report, DiagnosticStep::Dns);
    assert_eq!(dns.outcome, CheckOutcome::Failed);
    assert!(
        dns.details
            .iter()
            .any(|line| line.contains("proxy.invalid")),
        "{:?}",
        dns.details
    );
}

#[test]
fn a_unix_socket_host_is_not_resolved_or_dialled() {
    let behavior = Arc::new(Behavior::default());
    let mut profile = postgres_profile(5432);
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = "/var/run/postgresql".to_string();
    }

    let report = run(input(profile, &behavior, 0));

    for step in [DiagnosticStep::Dns, DiagnosticStep::NetworkReachability] {
        let skipped = check(&report, step);
        assert_eq!(skipped.outcome, CheckOutcome::Skipped, "{step:?}");
        assert_eq!(skipped.summary, CheckSummary::NotApplicable, "{step:?}");
        assert!(
            skipped.details.iter().any(|line| line.contains("socket")),
            "{step:?}: {:?}",
            skipped.details
        );
    }
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 1);
    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
}

#[test]
fn a_lost_helper_thread_fails_its_step_instead_of_skipping_it() {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        panic_in_tls: true,
        ..Behavior::default()
    });

    let report = run(input(postgres_profile(port), &behavior, 0));

    let tls = check(&report, DiagnosticStep::Tls);
    assert_eq!(tls.outcome, CheckOutcome::Failed);
    assert!(matches!(&tls.summary, CheckSummary::Error { .. }));
    assert_eq!(tls.suggested_fix, Some(SuggestedFix::RetryLater));
    assert_eq!(
        check(&report, DiagnosticStep::Authentication).summary,
        CheckSummary::SkippedEarlierStepFailed
    );
    assert_eq!(report.verdict(), DiagnosticVerdict::Failed);
}

fn connect_failure_report(message: &'static str) -> DiagnosticReport {
    let (_listener, port) = listening_port();
    let behavior = Arc::new(Behavior {
        connect_error: Some(match message {
            "tls_test" => || DbError::connection_failed("database \"tls_test\" does not exist"),
            _ => || {
                DbError::connection_failed(
                    "Database or user does not exist: database \"orders\" does not exist",
                )
            },
        }),
        ..Behavior::default()
    });

    run(input(postgres_profile(port), &behavior, 0))
}

#[test]
fn a_database_named_like_a_tls_term_is_not_a_tls_failure() {
    let report = connect_failure_report("tls_test");

    assert_ne!(
        check(&report, DiagnosticStep::Tls).outcome,
        CheckOutcome::Failed
    );
    let authentication = check(&report, DiagnosticStep::Authentication);
    assert_eq!(
        authentication.suggested_fix,
        Some(SuggestedFix::CheckDatabaseName)
    );
}

#[test]
fn tls_wording_in_the_message_still_fails_the_tls_step() {
    for message in [
        "SSL error: certificate verify failed",
        "tls handshake eof",
        "server does not support SSL, but SSL was required (sslmode=require)",
        "self-signed certificate in certificate chain",
    ] {
        let (_listener, port) = listening_port();
        let behavior = Arc::new(Behavior {
            connect_error: Some(match message {
                "SSL error: certificate verify failed" => {
                    || DbError::connection_failed("SSL error: certificate verify failed")
                }
                "tls handshake eof" => || DbError::connection_failed("tls handshake eof"),
                "self-signed certificate in certificate chain" => {
                    || DbError::connection_failed("self-signed certificate in certificate chain")
                }
                _ => || {
                    DbError::connection_failed(
                        "server does not support SSL, but SSL was required (sslmode=require)",
                    )
                },
            }),
            ..Behavior::default()
        });

        let report = run(input(postgres_profile(port), &behavior, 0));

        assert_eq!(
            check(&report, DiagnosticStep::Tls).outcome,
            CheckOutcome::Failed,
            "{message}"
        );
    }
}

#[test]
fn the_formatter_prefix_does_not_hide_a_missing_database() {
    let report = connect_failure_report("prefixed");

    let authentication = check(&report, DiagnosticStep::Authentication);
    assert_eq!(
        authentication.suggested_fix,
        Some(SuggestedFix::CheckDatabaseName)
    );
}

#[test]
fn a_missing_database_file_is_reported_and_never_created() {
    let scratch = ScratchDir::new();
    let missing = scratch.0.join("absent.db");
    let behavior = Arc::new(Behavior::default());
    let profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path: missing.clone(),
            connection_id: None,
        },
    );

    let report = run(input(profile, &behavior, 0));

    let configuration = check(&report, DiagnosticStep::Configuration);
    assert_eq!(configuration.outcome, CheckOutcome::Failed);
    assert_eq!(
        configuration.suggested_fix,
        Some(SuggestedFix::CheckConfiguration)
    );
    assert!(matches!(
        &configuration.summary,
        CheckSummary::Error { message } if message.contains("absent.db")
    ));
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
    assert!(!missing.exists());
}

#[test]
fn an_existing_database_file_still_connects() {
    let scratch = ScratchDir::new();
    let file = scratch.0.join("present.db");
    std::fs::write(&file, b"").expect("create the database file");
    let behavior = Arc::new(Behavior::default());
    let profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path: file,
            connection_id: None,
        },
    );

    let report = run(input(profile, &behavior, 0));

    assert_eq!(report.verdict(), DiagnosticVerdict::Passed);
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 1);
}

struct SignedOutProvider {
    logins: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl dbflux_core::auth::DynAuthProvider for SignedOutProvider {
    fn provider_id(&self) -> &str {
        "signed-out"
    }

    fn display_name(&self) -> &str {
        "Corp SSO"
    }

    fn form_def(&self) -> &dbflux_core::auth::AuthFormDef {
        static FORM: std::sync::OnceLock<dbflux_core::auth::AuthFormDef> =
            std::sync::OnceLock::new();
        FORM.get_or_init(|| dbflux_core::auth::AuthFormDef { tabs: vec![] })
    }

    async fn validate_session(
        &self,
        _profile: &dbflux_core::AuthProfile,
    ) -> Result<dbflux_core::auth::AuthSessionState, DbError> {
        Ok(dbflux_core::auth::AuthSessionState::LoginRequired)
    }

    async fn login(
        &self,
        profile: &dbflux_core::AuthProfile,
        _url_callback: dbflux_core::auth::UrlCallback,
    ) -> Result<dbflux_core::auth::AuthSession, DbError> {
        self.logins.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(dbflux_core::auth::AuthSession {
            provider_id: "signed-out".to_string(),
            profile_id: profile.id,
            expires_at: None,
            data: None,
        })
    }

    async fn resolve_credentials(
        &self,
        _profile: &dbflux_core::AuthProfile,
    ) -> Result<dbflux_core::auth::ResolvedCredentials, DbError> {
        Ok(dbflux_core::auth::ResolvedCredentials::default())
    }
}

struct DirectAccess;

#[async_trait::async_trait]
impl dbflux_core::access::AccessManager for DirectAccess {
    async fn open(
        &self,
        _kind: &dbflux_core::access::AccessKind,
        _host: &str,
        _port: u16,
    ) -> Result<dbflux_core::access::AccessHandle, DbError> {
        Ok(dbflux_core::access::AccessHandle::direct())
    }
}

#[test]
fn an_interactive_sign_in_is_never_started_and_fails_authentication() {
    let (_listener, port) = listening_port();
    let logins = Arc::new(AtomicUsize::new(0));
    let profile = postgres_profile(port);
    let behavior = Arc::new(Behavior::default());
    let mut diagnostics_input = input(profile.clone(), &behavior, 0);
    diagnostics_input.pipeline = Ok(Some(dbflux_core::PipelineInput {
        profile,
        auth_provider: Some(Box::new(SignedOutProvider {
            logins: logins.clone(),
        })),
        auth_profile: Some(dbflux_core::AuthProfile::new(
            "corp",
            "signed-out",
            Default::default(),
        )),
        database_auth: None,
        generated_password: None,
        resolver: dbflux_core::values::CompositeValueResolver::new(Arc::new(
            dbflux_core::values::ValueCache::new(Duration::from_secs(60)),
        )),
        access_manager: Arc::new(DirectAccess),
        cancel: CancelToken::new(),
    }));

    let started = std::time::Instant::now();
    let report = run(diagnostics_input);

    assert_eq!(logins.load(Ordering::SeqCst), 0, "no login was started");
    assert!(started.elapsed() < Duration::from_millis(1500));
    let authentication = check(&report, DiagnosticStep::Authentication);
    assert_eq!(authentication.outcome, CheckOutcome::Failed);
    assert!(
        matches!(&authentication.summary, CheckSummary::Error { message } if message.contains("Corp SSO") && message.contains("sign in")),
        "{:?}",
        authentication.summary
    );
    assert_eq!(
        check(&report, DiagnosticStep::SafeQuery).outcome,
        CheckOutcome::Skipped
    );
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
}

fn path_override_input(
    stored: &std::path::Path,
    override_path: &std::path::Path,
    behavior: &Arc<Behavior>,
) -> DiagnosticsInput {
    let mut profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path: stored.to_path_buf(),
            connection_id: None,
        },
    );
    profile.value_refs.insert(
        "path".to_string(),
        dbflux_core::values::ValueRef::Literal {
            value: override_path.display().to_string(),
        },
    );

    let mut diagnostics_input = input(profile.clone(), behavior, 0);
    diagnostics_input.pipeline = Ok(Some(dbflux_core::PipelineInput {
        profile,
        auth_provider: None,
        auth_profile: None,
        database_auth: None,
        generated_password: None,
        resolver: dbflux_core::values::CompositeValueResolver::new(Arc::new(
            dbflux_core::values::ValueCache::new(Duration::from_secs(60)),
        )),
        access_manager: Arc::new(DirectAccess),
        cancel: CancelToken::new(),
    }));
    diagnostics_input
}

#[test]
fn a_resolved_path_override_is_validated_instead_of_the_stored_path() {
    let scratch = ScratchDir::new();
    let stored = scratch.0.join("stale.db");
    let present = scratch.0.join("present.db");
    std::fs::write(&present, b"").expect("create the database file");
    let behavior = Arc::new(Behavior::default());

    let report = run(path_override_input(&stored, &present, &behavior));

    assert_eq!(
        check(&report, DiagnosticStep::Configuration).outcome,
        CheckOutcome::Passed
    );
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 1);
    assert!(!stored.exists());
}

#[test]
fn a_resolved_path_override_that_is_absent_fails_and_is_never_created() {
    let scratch = ScratchDir::new();
    let stored = scratch.0.join("present.db");
    std::fs::write(&stored, b"").expect("create the database file");
    let absent = scratch.0.join("absent.db");
    let behavior = Arc::new(Behavior::default());

    let report = run(path_override_input(&stored, &absent, &behavior));

    let configuration = check(&report, DiagnosticStep::Configuration);
    assert_eq!(configuration.outcome, CheckOutcome::Failed);
    assert!(matches!(
        &configuration.summary,
        CheckSummary::Error { message } if message.contains("absent.db")
    ));
    assert_eq!(behavior.connects.load(Ordering::SeqCst), 0);
    assert!(!absent.exists());
}
