//! SQL Server, InfluxDB, CloudWatch Logs, S3 and AWS Secrets Manager through the
//! daemon's operator socket, against fake endpoints on this machine. A host
//! under `.invalid` is only ever named to the fake proxy, so nothing resolves
//! it and nothing leaves the machine.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{AccessKind, ConnectionProfile, DbConfig, ProxyKind, ProxyProfile};
use dbflux_ipc::{CONTENT_CHUNK_BYTES, Content};
use serde_json::{Value, json};

use super::support::DaemonProcess;
use super::{OperatorClient, PASSPHRASE, empty_store_file};

const CAPABILITIES: &[&str] = &[
    "sessions",
    "copy_profile",
    "copy_inline_access",
    "copy_auth_profile",
    "driver_tunnel",
];
/// The key S3 and Secrets Manager profiles name.
const ACCESS_KEY: &str = "AKIAFAKEFAKEFAKE";
/// The key in the daemon's own environment, for a profile that names none.
const DAEMON_ACCESS_KEY: &str = "AKIADAEMONDAEMON";
const SECRET: &str = "fake-secret-value";
/// The drivers under test, with the kind each answers a tunnelled hello with.
const DRIVERS: [(&str, &str); 5] = [
    ("mssql", "SqlServer"),
    ("influxdb", "InfluxDB"),
    ("cloudwatch", "CloudWatchLogs"),
    ("s3", "S3"),
    ("aws_secrets", "AwsSecrets"),
];

/// A listener that records the first thing each connection sends, then closes it.
struct Endpoint {
    port: u16,
    requests: Receiver<String>,
}

impl Endpoint {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake endpoint");
        let port = listener.local_addr().expect("its address").port();
        let (sender, requests) = channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let _bounded = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                while let Ok(read) = stream.read(&mut chunk) {
                    request.extend_from_slice(&chunk[..read]);
                    // HTTP ends its headers with a blank line; TDS and TLS
                    // are recorded from their first packet.
                    let http = request.first().is_some_and(u8::is_ascii_uppercase);
                    if read == 0 || !http || request.windows(4).any(|end| end == b"\r\n\r\n") {
                        break;
                    }
                }
                if sender
                    .send(String::from_utf8_lossy(&request).into_owned())
                    .is_err()
                {
                    return;
                }
            }
        });
        Self { port, requests }
    }

    fn request(&self) -> String {
        self.requests
            .recv_timeout(Duration::from_secs(20))
            .expect("the driver reaches the fake endpoint")
    }

    /// Connections are recorded in order, also one that sent nothing, so any
    /// dial comes out before this one.
    fn assert_untouched(&self) {
        let mut mark = TcpStream::connect(("127.0.0.1", self.port)).expect("mark the endpoint");
        mark.write_all(b"MARK").expect("write the mark");
        drop(mark);

        assert_eq!(
            self.request(),
            "MARK",
            "nothing is dialled for a refused connection"
        );
    }
}

/// A daemon in `egress` mode with an unlocked, empty store, and AWS credentials
/// of its own for the profiles that name none.
fn start(egress: &str, scratch: &Path) -> (DaemonProcess, OperatorClient) {
    let store = empty_store_file(scratch);
    let credentials = [
        ("AWS_ACCESS_KEY_ID", DAEMON_ACCESS_KEY),
        ("AWS_SECRET_ACCESS_KEY", SECRET),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ]
    .map(|(name, value)| (name.to_string(), value.to_string()));
    let mut daemon = DaemonProcess::start_with(
        &super::unmapped_agents(),
        super::current_uid(),
        |_| {},
        &credentials,
        &format!(
            "store_path = \"{}\"\negress = \"{egress}\"\n",
            store.display()
        ),
    );
    daemon.wait_until_ready();
    daemon.wait_for_operator_socket();
    let (mut client, _) =
        OperatorClient::connect_declaring(&daemon.operator_socket_path(), CAPABILITIES);
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
    (daemon, client)
}

/// A profile of `driver` at `host:port`, reached over `scheme` by the drivers
/// configured with a URL.
fn profile(driver: &str, scheme: &str, host: &str, port: u16) -> ConnectionProfile {
    let url = format!("{scheme}://{host}:{port}");
    let region = "us-east-1".to_string();
    let config = match driver {
        "mssql" => {
            let mut config = DbConfig::default_sqlserver();
            if let DbConfig::SqlServer {
                host: at,
                port: on,
                ssl_mode,
                trust_server_certificate,
                ..
            } = &mut config
            {
                *at = host.to_string();
                *on = port;
                *ssl_mode = Some("required".to_string());
                *trust_server_certificate = false;
            }
            config
        }
        "influxdb" => {
            let mut config = DbConfig::default_influxdb();
            if let DbConfig::InfluxDB { url: at, org, .. } = &mut config {
                *at = url;
                *org = Some("org".to_string());
            }
            config
        }
        "cloudwatch" => DbConfig::CloudWatchLogs {
            region,
            profile: None,
            endpoint: Some(url),
        },
        "s3" => DbConfig::S3 {
            region,
            profile: None,
            access_key_id: Some(ACCESS_KEY.to_string()),
            endpoint: Some(url),
            path_style: true,
        },
        "aws_secrets" => DbConfig::AwsSecrets {
            region,
            profile: None,
            access_key_id: Some(ACCESS_KEY.to_string()),
            endpoint: Some(url),
        },
        other => panic!("no profile for {other}"),
    };
    ConnectionProfile::new(driver, config)
}

/// The secrets a copy carries for `driver`; CloudWatch Logs has none.
fn carried_secrets(driver: &str) -> Value {
    match driver {
        "cloudwatch" => json!([]),
        _ => json!([{"field": "password", "value": SECRET}]),
    }
}

/// Sends the copy `op` and returns the new id.
fn copy(client: &mut OperatorClient, mut op: Value) -> String {
    let answered = match op.get("auth_profile") {
        Some(_) => "profile_copied_with_auth",
        None => "profile_copied",
    };
    op["op"] = json!("copy_profile");
    let (answer, raw) = client.request(op);
    assert_eq!(answer["type"], answered, "{raw}");
    answer["profile_id"]
        .as_str()
        .expect("the new id")
        .to_string()
}

fn copy_profile(client: &mut OperatorClient, driver: &str, profile: &ConnectionProfile) -> String {
    copy(
        client,
        json!({
            "profile": serde_json::to_value(profile).expect("serialize the profile"),
            "secrets": carried_secrets(driver),
        }),
    )
}

/// Asks for the schema, which makes the session connect.
fn browse(client: &mut OperatorClient, profile_id: &str) -> (Value, String) {
    let session = client.open_session(profile_id);
    client.request(json!({"op": "browse_schema", "session_id": session}))
}

/// The answer of a connection the fake endpoint dropped. InfluxDB opens nothing
/// until a request and answers an empty schema when that request fails, so only
/// what reached the endpoint tells for it.
fn assert_dial_failed(driver: &str, answer: &Value, raw: &str) {
    if driver != "influxdb" {
        assert_eq!(answer["code"], "connect_failed", "{driver}: {raw}");
    }
}

#[test]
fn a_copied_profile_of_each_driver_is_listed_and_answers_a_driver_hello() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("strict", scratch.path());

    for (driver, kind) in DRIVERS {
        let id = copy_profile(
            &mut client,
            driver,
            &profile(driver, "https", "db.example.invalid", 443),
        );

        let (answer, raw) = client.request(json!({"op": "list_profiles"}));
        let listed = answer["profiles"]
            .as_array()
            .expect("the profiles")
            .iter()
            .find(|listed| listed["id"] == json!(id))
            .unwrap_or_else(|| panic!("{driver} is listed: {raw}"));
        assert_eq!(listed["driver"], driver, "{raw}");

        let session = client.open_session(&id);
        let hello = dbflux_ipc::driver_protocol::DriverRequestBody::Hello(
            dbflux_ipc::driver_protocol::DriverHelloRequest {
                client_name: "desktop".to_string(),
                client_version: "0".to_string(),
                supported_versions: vec![dbflux_ipc::DRIVER_RPC_VERSION],
                requested_capabilities: Vec::new(),
                auth_token: None,
            },
        );
        let (answer, raw) = client.request(json!({
            "op": "driver_request",
            "session_id": session,
            "body": serde_json::to_value(hello).expect("serialize the hello"),
        }));
        assert_eq!(answer["body"]["Hello"]["driver_kind"], kind, "{raw}");
    }
}

#[test]
fn a_strict_daemon_reaches_each_driver_through_a_stored_proxy() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("strict", scratch.path());

    for (driver, _) in DRIVERS {
        let proxy_endpoint = Endpoint::start();
        let mut proxy = ProxyProfile::new("the proxy", ProxyKind::Http);
        proxy.host = "127.0.0.1".to_string();
        proxy.port = proxy_endpoint.port;
        let host = format!("{}.example.invalid", driver.replace('_', "-"));
        let mut through = profile(driver, "https", &host, 8443);
        through.proxy_profile_id = Some(proxy.id);
        through.access_kind = Some(AccessKind::Proxy {
            proxy_profile_id: proxy.id,
        });
        let id = copy(
            &mut client,
            json!({
                "profile": serde_json::to_value(&through).expect("serialize the profile"),
                "secrets": carried_secrets(driver),
                "proxy_profile": serde_json::to_value(&proxy).expect("serialize the proxy"),
            }),
        );

        let (answer, raw) = browse(&mut client, &id);

        assert_dial_failed(driver, &answer, &raw);
        let request = proxy_endpoint.request();
        assert!(
            request.starts_with(&format!("CONNECT {host}:8443 ")),
            "{driver}: {request:?} {raw}"
        );
    }
}

#[test]
fn a_strict_daemon_dials_sql_server_and_influxdb_directly() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("strict", scratch.path());

    for driver in ["mssql", "influxdb"] {
        let endpoint = Endpoint::start();
        let id = copy_profile(
            &mut client,
            driver,
            &profile(driver, "https", "127.0.0.1", endpoint.port),
        );

        let (answer, raw) = browse(&mut client, &id);

        assert_dial_failed(driver, &answer, &raw);
        endpoint.request();
    }
}

#[test]
fn a_strict_daemon_dials_nothing_for_a_profile_that_would_not_verify_the_server() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("strict", scratch.path());

    for (driver, _) in DRIVERS {
        let endpoint = Endpoint::start();
        let mut plain = profile(driver, "http", "127.0.0.1", endpoint.port);
        if let DbConfig::SqlServer {
            trust_server_certificate,
            ..
        } = &mut plain.config
        {
            *trust_server_certificate = true;
        }
        let id = copy_profile(&mut client, driver, &plain);

        let (answer, raw) = browse(&mut client, &id);

        assert_eq!(answer["code"], "connect_failed", "{driver}: {raw}");
        endpoint.assert_untouched();
    }
}

#[test]
fn a_relaxed_daemon_signs_in_to_each_driver_with_the_credentials_it_holds() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("relaxed", scratch.path());

    for (driver, _) in DRIVERS {
        let endpoint = Endpoint::start();
        let id = copy_profile(
            &mut client,
            driver,
            &profile(driver, "http", "127.0.0.1", endpoint.port),
        );

        let (answer, raw) = browse(&mut client, &id);

        assert_dial_failed(driver, &answer, &raw);
        let request = endpoint.request();
        let expected = match driver {
            // The login travels inside TLS; the prelogin is what is observable.
            "mssql" => "\u{12}".to_string(),
            "influxdb" => format!("Token {SECRET}"),
            "cloudwatch" => format!("Credential={DAEMON_ACCESS_KEY}/"),
            _ => format!("Credential={ACCESS_KEY}/"),
        };
        assert!(request.contains(&expected), "{driver}: {request:?} {raw}");
    }
}

/// The daemon has AWS credentials of its own here, which must not stand in for
/// the ones a connection names.
#[test]
fn an_access_key_without_its_secret_never_signs_in_as_the_server() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("relaxed", scratch.path());

    for driver in ["s3", "aws_secrets"] {
        let endpoint = Endpoint::start();
        let id = copy(
            &mut client,
            json!({
                "profile": serde_json::to_value(profile(
                    driver,
                    "http",
                    "127.0.0.1",
                    endpoint.port,
                ))
                .expect("serialize the profile"),
                "secrets": [],
            }),
        );

        let (answer, raw) = browse(&mut client, &id);

        assert_eq!(answer["code"], "connect_failed", "{driver}: {raw}");
        assert!(raw.contains("no secret access key"), "{driver}: {raw}");
        endpoint.assert_untouched();
    }
}

#[test]
fn an_aws_driver_with_an_sso_profile_and_no_session_answers_login_required() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("strict", scratch.path());
    let auth_id = uuid::Uuid::new_v4();

    for driver in ["cloudwatch", "s3", "aws_secrets"] {
        let mut signed = profile(driver, "https", "aws.example.invalid", 443);
        if let DbConfig::S3 { access_key_id, .. } | DbConfig::AwsSecrets { access_key_id, .. } =
            &mut signed.config
        {
            *access_key_id = None;
        }
        signed.auth_profile_id = Some(auth_id);
        let id = copy(
            &mut client,
            json!({
                "profile": serde_json::to_value(&signed).expect("serialize the profile"),
                "auth_profile": {
                    "id": auth_id,
                    "name": "team",
                    "provider_id": "aws-sso",
                    "fields": {
                        "region": "us-east-1",
                        "sso_session": "corp",
                        "sso_start_url": "https://fake-org.awsapps.example/start",
                        "sso_region": "us-east-1",
                        "sso_account_id": "111122223333",
                        "sso_role_name": "ReadOnly",
                        "sso_registration_scopes": "sso:account:access",
                    },
                },
            }),
        );

        let (answer, raw) = browse(&mut client, &id);

        assert_eq!(answer["code"], "login_required", "{driver}: {raw}");
        let message = answer["message"].as_str().expect("the message");
        assert!(message.contains("'team'"), "{driver}: {raw}");
    }
}

fn copy_source(request: &str) -> Option<&str> {
    request.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("x-amz-copy-source")
            .then(|| value.trim())
    })
}

/// What the S3 fake answers to one request line, with its status.
fn s3_answer(request: &str) -> (&'static str, &'static str) {
    let line = request.lines().next().unwrap_or_default();
    let (method, target) = line.split_once(' ').unwrap_or_default();
    let target = target.split(' ').next().unwrap_or_default();
    match method {
        "GET" if target.contains("prefix=locked") => (
            "200 OK",
            "<ListBucketResult><IsTruncated>false</IsTruncated>\
             <Contents><Key>locked/a</Key></Contents></ListBucketResult>",
        ),
        "GET" if target.contains("list-type=2") => (
            "200 OK",
            "<ListBucketResult><IsTruncated>false</IsTruncated>\
             <Contents><Key>2026/q1.csv</Key><Size>7</Size></Contents></ListBucketResult>",
        ),
        "GET" if target.contains("versions") => (
            "200 OK",
            "<ListVersionsResult><IsTruncated>false</IsTruncated><Version>\
             <Key>2026/q1.csv</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest>\
             <Size>7</Size></Version></ListVersionsResult>",
        ),
        "GET" => (
            "200 OK",
            "<ListAllMyBucketsResult><Buckets><Bucket><Name>reports</Name></Bucket></Buckets>\
             </ListAllMyBucketsResult>",
        ),
        "PUT" if copy_source(request) == Some("reports/2026/q1.csv") => (
            "200 OK",
            "<CopyObjectResult><ETag>x</ETag></CopyObjectResult>",
        ),
        "PUT" => (
            "403 Forbidden",
            "<Error><Code>AccessDenied</Code><Message>unexpected copy source</Message></Error>",
        ),
        "POST" if request.contains("<Key>locked/a</Key>") => (
            "200 OK",
            "<DeleteResult><Error><Key>locked/a</Key><Code>AccessDenied</Code>\
             <Message>Access Denied</Message></Error></DeleteResult>",
        ),
        "POST" => (
            "200 OK",
            "<DeleteResult><Deleted><Key>2026/q1.csv</Key></Deleted></DeleteResult>",
        ),
        "DELETE" => ("204 No Content", ""),
        _ => ("200 OK", ""),
    }
}

/// An S3 endpoint on this machine that answers each request and records its
/// headers.
fn s3_endpoint() -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake endpoint");
    let port = listener.local_addr().expect("its address").port();
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let _bounded = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            let head = loop {
                let Ok(read) = stream.read(&mut chunk) else {
                    break None;
                };
                request.extend_from_slice(&chunk[..read]);
                if let Some(end) = request.windows(4).position(|end| end == b"\r\n\r\n") {
                    break Some(end + 4);
                }
                if read == 0 {
                    break None;
                }
            };
            let Some(head) = head else { continue };
            let text = String::from_utf8_lossy(&request[..head]).into_owned();
            let length = text
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            while request.len() < head + length {
                match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&chunk[..read]),
                }
            }
            let (status, body) = s3_answer(&String::from_utf8_lossy(&request));
            // Recorded before the answer, so a test that has the answer also
            // has the request.
            if sender.send(text).is_err() {
                return;
            }
            let _answered = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    Endpoint { port, requests }
}

#[test]
fn a_daemon_serves_the_objects_of_an_s3_connection() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("relaxed", scratch.path());
    let endpoint = s3_endpoint();
    let id = copy_profile(
        &mut client,
        "s3",
        &profile("s3", "http", "127.0.0.1", endpoint.port),
    );
    let session = client.open_session(&id);
    let mut ask = |request: Value| {
        let (answer, raw) = client.request(json!({
            "op": "driver_request",
            "session_id": session,
            "body": {"ObjectStore": request},
        }));
        assert_eq!(answer["type"], "driver_response", "{raw}");
        answer["body"]["ObjectStore"].clone()
    };
    let object = json!({"bucket": "reports", "key": "2026/q1.csv"});

    let buckets = ask(json!("ListBuckets"));
    let page = ask(json!({"List": {
        "bucket": "reports", "prefix": "2026/", "continuation_token": null,
    }}));
    let versions = ask(json!({"Versions": object}));
    ask(json!({"Copy": {
        "bucket": "reports", "source_key": "2026/q1.csv", "target_key": "2026/q2.csv",
    }}));
    ask(json!({"Delete": object}));
    let deleted = ask(json!({"DeletePrefix": {"bucket": "reports", "prefix": "2026/"}}));
    let signed = ask(json!({"Presign": {
        "bucket": "reports", "key": "2026/q1.csv", "method": "Get", "expiry_secs": 60,
    }}));

    assert_eq!(
        buckets["Buckets"]["buckets"][0]["name"], "reports",
        "{buckets}"
    );
    assert_eq!(
        page["Page"]["page"]["objects"][0]["key"], "2026/q1.csv",
        "{page}"
    );
    assert_eq!(
        versions["Versions"]["versions"][0]["version_id"], "v1",
        "{versions}"
    );
    assert_eq!(
        deleted["PrefixDeleted"]["outcome"]["deleted_count"], 1,
        "{deleted}"
    );
    let (refused, raw) = client.request(json!({
        "op": "driver_request",
        "session_id": session,
        "body": {"ObjectStore": {"DeletePrefix": {"bucket": "reports", "prefix": "locked/"}}},
    }));
    let message = refused["body"]["Error"]["message"]
        .as_str()
        .unwrap_or_default();
    assert!(message.contains("refused to delete 1"), "{raw}");
    let url = signed["Presigned"]["url"].as_str().expect("the signed url");
    assert!(
        url.starts_with(&format!(
            "http://127.0.0.1:{}/reports/2026/q1.csv?",
            endpoint.port
        )) && url.contains("X-Amz-Signature="),
        "{url}"
    );
    let seen: Vec<String> = endpoint.requests.try_iter().collect();
    for start in [
        "PUT /reports/2026/q2.csv",
        "DELETE /reports/2026/q1.csv",
        "POST /reports/?delete",
    ] {
        assert!(
            seen.iter().any(|request| request.starts_with(start)),
            "{start}: {seen:?}"
        );
    }
}

/// What the stateful S3 fake holds: each key's bytes and revision.
type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u32)>>>;

/// The body of an `aws-chunked` upload: each chunk is its hex size, then its
/// bytes.
fn dechunked(body: &[u8]) -> Vec<u8> {
    let mut rest = body;
    let mut bytes = Vec::new();
    while let Some(end) = rest.windows(2).position(|pair| pair == b"\r\n") {
        let header = String::from_utf8_lossy(&rest[..end]);
        let size = header.split(';').next().unwrap_or_default();
        let Ok(size) = usize::from_str_radix(size, 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        let from = end + 2;
        bytes.extend_from_slice(&rest[from..from + size]);
        rest = &rest[from + size + 2..];
    }
    bytes
}

/// Reads one request, answers it from `objects` and returns its head.
fn serve_object(stream: &mut TcpStream, objects: &Objects) -> Option<String> {
    let mut request = Vec::new();
    let mut chunk = [0u8; 64 * 1024];
    let head = loop {
        let read = stream.read(&mut chunk).ok()?;
        if read == 0 {
            return None;
        }
        request.extend_from_slice(&chunk[..read]);
        if let Some(end) = request.windows(4).position(|end| end == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let text = String::from_utf8_lossy(&request[..head]).into_owned();
    let header = |wanted: &str| {
        text.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(wanted)
                .then(|| value.trim().to_string())
        })
    };
    if header("expect").is_some() {
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").ok()?;
    }
    let length = header("content-length").and_then(|value| value.parse::<usize>().ok());
    while request.len() < head + length.unwrap_or(0) {
        let read = stream.read(&mut chunk).ok()?;
        if read == 0 {
            return None;
        }
        request.extend_from_slice(&chunk[..read]);
    }

    let mut line = text.split(' ');
    let method = line.next().unwrap_or_default();
    let key = line
        .next()
        .and_then(|target| target.split('?').next())
        .and_then(|path| path.strip_prefix("/reports/"))
        .unwrap_or_default()
        .to_string();
    let mut objects = objects.lock().expect("objects");
    let mut answer = |status: &str, extra: String, body: &[u8], length: usize| {
        let _answered = write!(
            stream,
            "HTTP/1.1 {status}\r\n{extra}Content-Length: {length}\r\nConnection: close\r\n\r\n"
        )
        .and_then(|()| stream.write_all(body));
    };
    match method {
        "PUT" => {
            let body = &request[head..];
            let chunked = header("content-encoding").is_some_and(|it| it.contains("aws-chunked"));
            let body = if chunked {
                dechunked(body)
            } else {
                body.to_vec()
            };
            let revision = objects.get(&key).map_or(1, |(_, revision)| revision + 1);
            objects.insert(key, (body, revision));
            answer("200 OK", format!("ETag: \"{revision}\"\r\n"), b"", 0);
        }
        // The list of buckets a connect asks for.
        "GET" if key.is_empty() => {
            let buckets = b"<ListAllMyBucketsResult><Buckets/></ListAllMyBucketsResult>";
            answer("200 OK", String::new(), buckets, buckets.len());
        }
        "HEAD" | "GET" => match objects.get(&key) {
            None => answer("404 Not Found", String::new(), b"", 0),
            Some((body, revision)) => {
                let etag = format!("\"{revision}\"");
                let range = header("range").and_then(|range| {
                    let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
                    Some((from.parse::<usize>().ok()?, to.parse::<usize>().ok()?))
                });
                if header("if-match").is_some_and(|wanted| wanted != etag) {
                    let error = b"<Error><Code>PreconditionFailed</Code></Error>";
                    answer("412 Precondition Failed", String::new(), error, error.len());
                } else if method == "HEAD" {
                    answer("200 OK", format!("ETag: {etag}\r\n"), b"", body.len());
                } else if let Some((from, to)) = range {
                    let part = &body[from..body.len().min(to + 1)];
                    let ranged = format!(
                        "ETag: {etag}\r\nContent-Range: bytes {from}-{}/{}\r\n",
                        from + part.len() - 1,
                        body.len()
                    );
                    answer("206 Partial Content", ranged, part, part.len());
                } else {
                    answer("200 OK", format!("ETag: {etag}\r\n"), body, body.len());
                }
            }
        },
        _ => answer("200 OK", String::new(), b"", 0),
    }
    Some(text)
}

/// An S3 endpoint on this machine that stores what is put into it.
fn s3_object_store(objects: Objects) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake endpoint");
    let port = listener.local_addr().expect("its address").port();
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let _bounded = stream.set_read_timeout(Some(Duration::from_secs(10)));
            if let Some(head) = serve_object(&mut stream, &objects)
                && sender.send(head).is_err()
            {
                return;
            }
        }
    });
    Endpoint { port, requests }
}

#[test]
fn a_daemon_stores_and_reads_the_content_of_an_s3_object_in_chunks() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("relaxed", scratch.path());
    let objects = Objects::default();
    let endpoint = s3_object_store(Arc::clone(&objects));
    let id = copy_profile(
        &mut client,
        "s3",
        &profile("s3", "http", "127.0.0.1", endpoint.port),
    );
    let session = client.open_session(&id);
    let mut ask = |request: Value| {
        let (answer, raw) = client.request(json!({
            "op": "driver_request",
            "session_id": session,
            "body": {"ObjectStore": request},
        }));
        assert_eq!(answer["type"], "driver_response", "{raw}");
        answer["body"].clone()
    };
    let chunk = CONTENT_CHUNK_BYTES as usize;
    let written: Vec<u8> = (0..2 * chunk + 17).map(|at| (at % 251) as u8).collect();

    let started = ask(json!({"WriteBegin": {
        "bucket": "reports", "key": "big.bin", "content_type": null, "size": written.len(),
    }}));
    let transfer = started["ObjectStore"]["WriteStarted"]["transfer_id"].clone();
    for (index, part) in written.chunks(chunk).enumerate() {
        ask(json!({"WriteChunk": {
            "transfer_id": transfer, "offset": index * chunk,
            "data": serde_json::to_value(Content(part.to_vec())).expect("content"),
        }}));
    }
    assert!(objects.lock().expect("objects").is_empty());
    loop {
        let answer = ask(json!({"WriteCommit": {"transfer_id": transfer}}));
        if answer["ObjectStore"] != "Committing" {
            assert_eq!(answer["ObjectStore"], "Done", "{answer}");
            break;
        }
    }
    assert!(objects.lock().expect("objects")["big.bin"].0 == written);

    let content_of = |value: &Value| {
        serde_json::from_value::<Content>(value.clone())
            .expect("content")
            .0
    };
    let begin = json!({"ReadBegin": {"bucket": "reports", "key": "big.bin", "range": null}});
    let first = ask(begin.clone())["ObjectStore"]["ReadStarted"].clone();
    let mut read = content_of(&first["data"]);
    while read.len() < written.len() {
        let next = ask(json!({"ReadChunk": {
            "transfer_id": first["transfer_id"], "offset": read.len(),
        }}));
        read.extend(content_of(&next["ObjectStore"]["ReadData"]["data"]));
    }
    assert!(read == written, "{} bytes", read.len());

    let second = ask(begin)["ObjectStore"]["ReadStarted"].clone();
    objects
        .lock()
        .expect("objects")
        .insert("big.bin".to_string(), (vec![0; written.len()], 9));
    let changed = ask(json!({"ReadChunk": {
        "transfer_id": second["transfer_id"], "offset": chunk,
    }}));
    assert!(
        changed["Error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("changed")),
        "{changed}"
    );

    let seen: Vec<String> = endpoint.requests.try_iter().collect();
    let conditional = seen
        .iter()
        .filter(|head| head.to_ascii_lowercase().contains("if-match: \"1\""))
        .count();
    assert!(conditional >= 4, "{seen:#?}");
    let puts = seen.iter().filter(|head| head.starts_with("PUT ")).count();
    assert_eq!(puts, 1, "one upload of the whole object");
}

/// What the Secrets Manager fake answers to one request, by its target.
fn secrets_manager_answer(request: &str) -> &'static str {
    let target = request
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("x-amz-target")
                .then(|| value.trim())
        })
        .unwrap_or_default();
    match target {
        "secretsmanager.ListSecrets" => r#"{"SecretList":[{"Name":"app/db"}]}"#,
        "secretsmanager.GetSecretValue" => {
            r#"{"Name":"app/db","VersionId":"v1-0000-0000-0000-000000000000","SecretString":"fake-stored-value"}"#
        }
        _ => "{}",
    }
}

/// A JSON endpoint on this machine that records each request's headers.
fn secrets_manager_endpoint() -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake endpoint");
    let port = listener.local_addr().expect("its address").port();
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let _bounded = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            let head = loop {
                let Ok(read) = stream.read(&mut chunk) else {
                    break None;
                };
                request.extend_from_slice(&chunk[..read]);
                if let Some(end) = request.windows(4).position(|end| end == b"\r\n\r\n") {
                    break Some(end + 4);
                }
                if read == 0 {
                    break None;
                }
            };
            let Some(head) = head else { continue };
            let text = String::from_utf8_lossy(&request[..head]).into_owned();
            let length = text
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            while request.len() < head + length {
                match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&chunk[..read]),
                }
            }
            let body = secrets_manager_answer(&text);
            if sender.send(text).is_err() {
                return;
            }
            let _answered = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.1\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    Endpoint { port, requests }
}

#[test]
fn a_daemon_serves_an_aws_secrets_connection_in_the_region_asked_for() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (_daemon, mut client) = start("relaxed", scratch.path());
    let endpoint = secrets_manager_endpoint();
    let id = copy_profile(
        &mut client,
        "aws_secrets",
        &profile("aws_secrets", "http", "127.0.0.1", endpoint.port),
    );

    for (region, asked) in [("eu-west-1", true), ("us-east-1", false)] {
        let session = client.open_session(&id);
        let mut ask = |request: Value| {
            let (answer, raw) = client.request(json!({
                "op": "driver_request",
                "session_id": session,
                "body": {"SecretStore": request},
            }));
            assert_eq!(answer["type"], "driver_response", "{raw}");
            answer["body"].clone()
        };
        if asked {
            let opened = ask(json!({"OpenInRegion": {"region": region}}));
            assert!(opened["SessionOpened"].is_object(), "{opened}");
        }

        let stores = ask(json!("Stores"));
        let page = ask(json!({"List": {
            "store_id": "secrets-manager", "request": {"recursive": false},
        }}));
        let value = ask(json!({"GetValue": {
            "store_id": "secrets-manager", "name": "app/db", "version": null,
        }}));

        assert_eq!(
            stores["SecretStore"]["Stores"]["region"], region,
            "{stores}"
        );
        assert_eq!(
            page["SecretStore"]["Page"]["page"]["entries"][0]["name"], "app/db",
            "{page}"
        );
        assert_eq!(
            value["SecretStore"]["Value"]["payload"]["Text"], "fake-stored-value",
            "{value}"
        );
        // The endpoint and the key stay the stored profile's; only the region
        // of the signature moves.
        let seen: Vec<String> = endpoint.requests.try_iter().collect();
        let scope = format!("/{region}/secretsmanager/aws4_request");
        for target in [
            "secretsmanager.ListSecrets",
            "secretsmanager.GetSecretValue",
        ] {
            let request = seen
                .iter()
                .find(|head| {
                    head.to_ascii_lowercase()
                        .contains(&format!("x-amz-target: {}", target.to_ascii_lowercase()))
                })
                .unwrap_or_else(|| panic!("{target} reached the endpoint: {seen:?}"));
            let authorization = request
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("authorization")
                        .then(|| value.trim())
                })
                .unwrap_or_default();
            let key = format!("Credential={ACCESS_KEY}/");
            assert!(
                authorization.starts_with("AWS4-HMAC-SHA256")
                    && authorization.contains(&key)
                    && authorization.contains(&scope),
                "{target} is signed with the key and region: {request}"
            );
        }
    }
}
