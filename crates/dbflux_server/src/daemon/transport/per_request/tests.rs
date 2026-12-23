//! HTTP and AWS drivers connecting through a proxy: each host the driver asks
//! for is audited, honours `no_proxy`, and goes through the proxy otherwise.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use dbflux_core::observability::{EventRecord, EventSink, EventSinkError};
use dbflux_core::{
    ConnectionProfile, DaemonEgressMode, DbConfig, EgressTransport, ProxyKind, ProxyProfile,
    own_listening_tcp_sockets,
};
use dbflux_egress_http::testing::{Authority, FakeServer, TlsTerminatingProxy, listen, reply};

use super::super::DaemonTransports;
use super::super::relaxed::RelaxedTransports;
use super::super::relaxed::tests::{Fixture, fixture};
use crate::daemon::tests::run_in_a_child_process;

const CHILD: &str = "DBFLUX_HOP_TEST_CHILD";
const ANSWER: &str = r#"{"TableNames":[]}"#;

/// Runs `test` once more in its own process, where it can trust its own
/// certificate authority and read its own AWS credentials.
fn in_its_own_process(test: &str) -> bool {
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    let name = format!("daemon::transport::per_request::tests::{test}");
    run_in_a_child_process(
        &name,
        &[
            (CHILD, "1"),
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
            ("AWS_CONFIG_FILE", "/nonexistent/config"),
            ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ],
    );
    false
}

/// A plain HTTP server, the upstream behind the proxy: it records every
/// request line and answers 200.
fn upstream() -> (u16, Arc<Mutex<Vec<String>>>) {
    upstream_answering(|_| ANSWER.to_string())
}

/// [`upstream`], with the body chosen from each request's line and headers.
fn upstream_answering(answer: fn(&str) -> String) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let seen = Arc::clone(&seen);
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().ok()?;
                let mut reader = BufReader::new(stream);
                loop {
                    let mut request = String::new();
                    if reader.read_line(&mut request).ok()? == 0 {
                        return Some(());
                    }
                    let mut length = 0;
                    let mut head = request.clone();
                    let mut header = String::new();
                    while header != "\r\n" {
                        header.clear();
                        reader.read_line(&mut header).ok()?;
                        head.push_str(&header);
                        if let Some((name, value)) = header.split_once(':')
                            && name.eq_ignore_ascii_case("content-length")
                        {
                            length = value.trim().parse().ok()?;
                        }
                    }
                    reader.read_exact(&mut vec![0; length]).ok()?;
                    seen.lock().ok()?.push(request);
                    let body = answer(&head);
                    write!(
                        writer,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.0\r\n\
                         content-length: {}\r\n\r\n{body}",
                        body.len()
                    )
                    .ok()?;
                }
            });
        }
    });
    (port, requests)
}

/// Saves a proxy in the fixture's profile database and names it in `profile`.
fn through_proxy(
    transports: &DaemonTransports,
    profile: &mut ConnectionProfile,
    port: u16,
    no_proxy: Option<&str>,
) {
    let mut proxy = ProxyProfile::new("test-proxy", ProxyKind::Http);
    proxy.host = "127.0.0.1".to_string();
    proxy.port = port;
    proxy.no_proxy = no_proxy.map(str::to_string);
    let database = transports.profile_store_path.as_deref().expect("database");
    dbflux_app::config_loader::save_proxy_profile_at(database, &proxy).expect("save the proxy");
    profile.proxy_profile_id = Some(proxy.id);
}

fn clickhouse(url: String) -> ConnectionProfile {
    ConnectionProfile::new(
        "analytics",
        DbConfig::ClickHouse {
            url,
            user: "default".to_string(),
            database: "default".to_string(),
            request_timeout_seconds: Some(20),
        },
    )
}

fn dynamodb(endpoint: Option<String>) -> ConnectionProfile {
    ConnectionProfile::new(
        "tables",
        DbConfig::DynamoDB {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint,
            table: None,
        },
    )
}

/// Plans `profile` and connects its driver over the hop, as a session does.
fn connect(
    fixture: Fixture,
    mode: DaemonEgressMode,
    profile: &ConnectionProfile,
) -> Result<(), String> {
    let drivers = Arc::clone(&fixture.transports.drivers);
    let plan = match mode {
        DaemonEgressMode::Strict => fixture.transports.plan(profile, "operator-uid-1"),
        DaemonEgressMode::Relaxed => {
            RelaxedTransports::new(fixture.transports).plan(profile, "operator-uid-1")
        }
    }
    .map_err(|failure| format!("plan: {failure}"))?;
    let dialer = plan.dialer.ok_or("the plan gave no dialer")?;
    drivers[&plan.profile.driver_id()]
        .connect_with_transport(&plan.profile, None, None, dialer)
        .map(drop)
        .map_err(|error| error.to_string())
}

fn connects_through_the_proxy(profile: ConnectionProfile, target: &str, mode: DaemonEgressMode) {
    let (upstream_port, requests) = upstream();
    let proxy = TlsTerminatingProxy::start(upstream_port);
    dbflux_egress_http::install_process_authorities(proxy.ca_pem().as_bytes())
        .expect("trust the proxy's authority");
    let fixture = fixture();
    let rows = Arc::clone(&fixture.rows);
    let mut profile = profile;
    through_proxy(&fixture.transports, &mut profile, proxy.port(), None);
    let listening = own_listening_tcp_sockets();

    connect(fixture, mode, &profile).expect("connected");

    let host = target.split_once(':').expect("host:port").0;
    let targets = proxy.targets();
    assert!(
        !targets.is_empty() && targets.iter().all(|seen| seen == target),
        "{targets:?}"
    );
    assert!(
        !requests.lock().expect("requests").is_empty(),
        "the server got the request"
    );
    let rows = rows.0.lock().expect("rows");
    assert_eq!(rows.len(), 1, "one row per host");
    assert!(rows[0].summary.contains(host), "{}", rows[0].summary);
    assert!(
        rows[0].summary.contains("proxy 127.0.0.1"),
        "{}",
        rows[0].summary
    );
    assert_eq!(own_listening_tcp_sockets(), listening);
}

#[test]
fn clickhouse_connects_through_a_proxy_in_strict() {
    if in_its_own_process("clickhouse_connects_through_a_proxy_in_strict") {
        connects_through_the_proxy(
            clickhouse("https://db.example.test:8443".to_string()),
            "db.example.test:8443",
            DaemonEgressMode::Strict,
        );
    }
}

#[test]
fn clickhouse_connects_through_a_proxy_in_relaxed() {
    if in_its_own_process("clickhouse_connects_through_a_proxy_in_relaxed") {
        connects_through_the_proxy(
            clickhouse("https://db.example.test:8443".to_string()),
            "db.example.test:8443",
            DaemonEgressMode::Relaxed,
        );
    }
}

#[test]
fn dynamodb_connects_through_a_proxy_to_the_host_the_sdk_asks_for() {
    if in_its_own_process("dynamodb_connects_through_a_proxy_to_the_host_the_sdk_asks_for") {
        connects_through_the_proxy(
            dynamodb(None),
            "dynamodb.us-east-1.amazonaws.com:443",
            DaemonEgressMode::Strict,
        );
    }
}

fn connects_direct_on_no_proxy(
    profile: impl FnOnce(u16) -> ConnectionProfile,
    mode: DaemonEgressMode,
) {
    let authority = Authority::new();
    dbflux_egress_http::install_process_authorities(authority.pem.as_bytes())
        .expect("trust the server's authority");
    let server = Arc::new(FakeServer::with_handler(
        authority.issue(&["localhost"]),
        Arc::new(|_| {
            reply(
                200,
                &[("content-type", "application/x-amz-json-1.0")],
                ANSWER.as_bytes(),
            )
        }),
    ));
    let runtime = tokio::runtime::Runtime::new().expect("server runtime");
    let (address, _accepting) = runtime.block_on(listen(Arc::clone(&server)));
    let proxy = TlsTerminatingProxy::start(1);
    let fixture = fixture();
    let rows = Arc::clone(&fixture.rows);
    let mut profile = profile(address.port());
    through_proxy(
        &fixture.transports,
        &mut profile,
        proxy.port(),
        Some("localhost"),
    );
    let listening = own_listening_tcp_sockets();

    connect(fixture, mode, &profile).expect("connected");

    assert!(proxy.targets().is_empty(), "{:?}", proxy.targets());
    assert!(
        !server
            .observed
            .lock()
            .expect("observed")
            .requests
            .is_empty()
    );
    let rows = rows.0.lock().expect("rows");
    assert_eq!(rows.len(), 1);
    assert!(rows[0].summary.contains("localhost"), "{}", rows[0].summary);
    assert!(rows[0].summary.contains("no_proxy"), "{}", rows[0].summary);
    assert_eq!(own_listening_tcp_sockets(), listening);
}

#[test]
fn an_http_host_on_no_proxy_is_dialled_direct_over_the_same_verified_client() {
    if in_its_own_process(
        "an_http_host_on_no_proxy_is_dialled_direct_over_the_same_verified_client",
    ) {
        connects_direct_on_no_proxy(
            |port| clickhouse(format!("https://localhost:{port}")),
            DaemonEgressMode::Strict,
        );
    }
}

#[test]
fn an_aws_host_on_no_proxy_is_dialled_direct() {
    if in_its_own_process("an_aws_host_on_no_proxy_is_dialled_direct") {
        // Strict refuses a local AWS endpoint, so this one is relaxed.
        connects_direct_on_no_proxy(
            |port| dynamodb(Some(format!("https://localhost:{port}"))),
            DaemonEgressMode::Relaxed,
        );
    }
}

struct RefusingSink;

impl EventSink for RefusingSink {
    fn record(&self, _event: EventRecord) -> Result<EventRecord, EventSinkError> {
        Err(EventSinkError::Storage("the disk is full".to_string()))
    }
}

#[test]
fn a_host_whose_audit_row_cannot_be_written_is_never_dialled() {
    let (upstream_port, requests) = upstream();
    let proxy = TlsTerminatingProxy::start(upstream_port);
    let mut fixture = fixture();
    fixture.transports.audit_sink = Some(Arc::new(RefusingSink));
    let mut profile = clickhouse("https://db.example.test:8443".to_string());
    through_proxy(&fixture.transports, &mut profile, proxy.port(), None);

    let error = connect(fixture, DaemonEgressMode::Strict, &profile).expect_err("refused");

    assert!(error.contains("audit"), "{error}");
    assert!(proxy.targets().is_empty());
    assert!(requests.lock().expect("requests").is_empty());
}

#[test]
fn every_host_asked_for_gets_its_own_row_once_and_metadata_never_uses_the_proxy() {
    let (upstream_port, _requests) = upstream();
    let proxy = TlsTerminatingProxy::start(upstream_port);
    let fixture = fixture();
    let rows = Arc::clone(&fixture.rows);
    let mut profile = dynamodb(None);
    through_proxy(&fixture.transports, &mut profile, proxy.port(), None);
    let plan = fixture
        .transports
        .plan(&profile, "operator-uid-1")
        .expect("a plan");
    let dialer = plan.dialer.expect("a dialer");
    assert!(
        rows.0.lock().expect("rows").is_empty(),
        "no host asked for yet"
    );

    for host in ["a.example.test", "b.example.test", "a.example.test"] {
        dialer.dial(host, 443).expect("through the proxy");
    }
    for host in ["169.254.169.254", "fe80::1", "fd00:ec2::254", "2852039166"] {
        let error = dialer.dial(host, 80).expect_err(host);
        assert!(error.to_string().contains("metadata"), "{error}");
    }

    assert_eq!(
        proxy.targets(),
        [
            "a.example.test:443",
            "b.example.test:443",
            "a.example.test:443"
        ]
    );
    assert_eq!(rows.0.lock().expect("rows").len(), 2);
}

/// Connects through a proxy a driver that dials two hosts, and expects a
/// CONNECT and a row for each.
fn connects_to_both_hosts_through_the_proxy(
    profile: ConnectionProfile,
    answer: fn(&str) -> String,
    targets: [&str; 2],
) {
    let (upstream_port, _requests) = upstream_answering(answer);
    let proxy = TlsTerminatingProxy::start(upstream_port);
    dbflux_egress_http::install_process_authorities(proxy.ca_pem().as_bytes())
        .expect("trust the proxy's authority");
    let fixture = fixture();
    let rows = Arc::clone(&fixture.rows);
    let mut profile = profile;
    through_proxy(&fixture.transports, &mut profile, proxy.port(), None);
    let listening = own_listening_tcp_sockets();

    connect(fixture, DaemonEgressMode::Strict, &profile).expect("connected");

    let mut seen = proxy.targets();
    seen.dedup();
    assert_eq!(seen, targets);
    let rows = rows.0.lock().expect("rows");
    assert_eq!(rows.len(), 2, "one row per host");
    for (row, target) in rows.iter().zip(targets) {
        let host = target.split_once(':').expect("host:port").0;
        assert!(row.summary.contains(host), "{}", row.summary);
    }
    assert_eq!(own_listening_tcp_sockets(), listening);
}

#[cfg(feature = "trino")]
#[test]
fn a_trino_next_uri_on_another_host_is_audited_and_goes_through_the_proxy() {
    if !in_its_own_process("a_trino_next_uri_on_another_host_is_audited_and_goes_through_the_proxy")
    {
        return;
    }
    let profile = ConnectionProfile::new(
        "lake",
        DbConfig::Trino {
            url: "https://coordinator.example.test:8443".to_string(),
            user: "analyst".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: Some(20),
        },
    );
    connects_to_both_hosts_through_the_proxy(
        profile,
        |head| {
            if head.starts_with("POST ") {
                r#"{"nextUri":"https://worker.example.test:8443/v1/statement/q/1"}"#
            } else {
                r#"{"columns":[{"name":"one","type":"integer"}],"data":[[1]]}"#
            }
            .to_string()
        },
        ["coordinator.example.test:8443", "worker.example.test:8443"],
    );
}

#[test]
fn the_sts_call_of_an_assumed_role_is_audited_and_goes_through_the_proxy() {
    const NAME: &str = "daemon::transport::per_request::tests::\
                        the_sts_call_of_an_assumed_role_is_audited_and_goes_through_the_proxy";
    if std::env::var_os(CHILD).is_none() {
        let scratch = tempfile::tempdir().expect("scratch directory");
        let config = scratch.path().join("config");
        std::fs::write(
            &config,
            "[profile assumed]\nrole_arn = arn:aws:iam::123456789012:role/reader\n\
             source_profile = base\n[profile base]\naws_access_key_id = test\n\
             aws_secret_access_key = test\n",
        )
        .expect("write the shared config");
        run_in_a_child_process(
            NAME,
            &[
                (CHILD, "1"),
                ("AWS_CONFIG_FILE", config.to_str().expect("a UTF-8 path")),
                ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
                ("AWS_EC2_METADATA_DISABLED", "true"),
            ],
        );
        return;
    }
    let mut profile = dynamodb(None);
    if let DbConfig::DynamoDB { profile: name, .. } = &mut profile.config {
        *name = Some("assumed".to_string());
    }
    connects_to_both_hosts_through_the_proxy(
        profile,
        |head| {
            if head.to_ascii_lowercase().contains("x-amz-target") {
                return ANSWER.to_string();
            }
            "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
             <AssumeRoleResult><Credentials><AccessKeyId>ASIAEXAMPLE</AccessKeyId>\
             <SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>\
             <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult>\
             </AssumeRoleResponse>"
                .to_string()
        },
        [
            "sts.us-east-1.amazonaws.com:443",
            "dynamodb.us-east-1.amazonaws.com:443",
        ],
    );
}
