use super::{TelemetryLevel, effective, notice, start_message};

#[test]
fn the_three_levels_parse_exactly_and_nothing_else() {
    assert_eq!(TelemetryLevel::parse("basic"), Some(TelemetryLevel::Basic));
    assert_eq!(
        TelemetryLevel::parse("minimal"),
        Some(TelemetryLevel::Minimal)
    );
    assert_eq!(TelemetryLevel::parse("off"), Some(TelemetryLevel::Off));
    for refused in ["", "Basic", "OFF", " off", "full", "on", "true", "none"] {
        assert_eq!(TelemetryLevel::parse(refused), None, "{refused:?}");
    }
}

#[test]
fn the_environment_kill_switch_wins_over_the_configuration() {
    let forced = effective(TelemetryLevel::Basic, Some("off"));
    assert_eq!(forced.level, TelemetryLevel::Off);
    assert!(forced.forced_off_by_environment);

    let spaced = effective(TelemetryLevel::Minimal, Some(" OFF "));
    assert_eq!(spaced.level, TelemetryLevel::Off);
    assert!(spaced.forced_off_by_environment);
}

#[test]
fn any_other_environment_value_leaves_the_configured_level() {
    for value in [None, Some(""), Some("basic"), Some("on"), Some("1")] {
        let kept = effective(TelemetryLevel::Minimal, value);
        assert_eq!(kept.level, TelemetryLevel::Minimal, "{value:?}");
        assert!(!kept.forced_off_by_environment);
    }
    let already_off = effective(TelemetryLevel::Off, Some("off"));
    assert_eq!(already_off.level, TelemetryLevel::Off);
    assert!(!already_off.forced_off_by_environment);
}

#[test]
fn the_notice_names_the_level_what_is_sent_and_both_ways_to_turn_it_off() {
    for level in [TelemetryLevel::Basic, TelemetryLevel::Minimal] {
        let text = notice(level);
        assert!(text.contains(level.as_str()), "{text}");
        assert!(text.contains("telemetry = \"off\""), "{text}");
        assert!(text.contains("daemon.toml"), "{text}");
        assert!(text.contains("DBFLUX_TELEMETRY=off"), "{text}");
        assert!(text.contains("PRIVACY.md"), "{text}");
        assert!(text.contains("random server id"), "{text}");
    }
}

#[test]
fn the_start_message_names_the_level_and_how_to_turn_it_off_at_every_start() {
    let basic = start_message(effective(TelemetryLevel::Basic, None));
    assert!(basic.contains("basic"), "{basic}");
    assert!(basic.contains("telemetry = \"off\""), "{basic}");
    assert!(basic.contains("DBFLUX_TELEMETRY=off"), "{basic}");

    let forced = start_message(effective(TelemetryLevel::Basic, Some("off")));
    assert!(forced.contains("off"), "{forced}");
    assert!(forced.contains("DBFLUX_TELEMETRY"), "{forced}");
    assert!(!forced.contains("basic"), "{forced}");

    let off = start_message(effective(TelemetryLevel::Off, None));
    assert!(off.contains("off"), "{off}");
    assert!(off.contains("nothing is sent"), "{off}");
}

#[cfg(feature = "telemetry")]
mod scheduler {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    use chrono::{DateTime, Duration, Utc};
    use dbflux_app::telemetry::{BuildIdentity, TelemetryConfig};
    use dbflux_core::release_channel::ReleaseChannel;
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_storage::repositories::server_identity::ServerIdentityRepository;
    use dbflux_storage::repositories::telemetry::StandaloneTelemetryRepository;
    use dbflux_telemetry::{Architecture, Platform};
    use uuid::Uuid;

    use crate::telemetry::TelemetryLevel;
    use crate::telemetry::scheduler::{ServerTelemetry, Tick};

    const ACK: &str = r#"{"schema":"dbflux.telemetry-delivery/v1","decision":"stored"}"#;

    fn start() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-03-01T00:00:00Z")
            .expect("clock")
            .with_timezone(&Utc)
    }

    /// A loopback collector that acknowledges every request and keeps the
    /// bodies it received.
    struct Collector {
        endpoint: String,
        bodies: Arc<Mutex<Vec<String>>>,
    }

    impl Collector {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener");
            let endpoint = format!("http://{}/v1/events", listener.local_addr().expect("addr"));
            let bodies = Arc::new(Mutex::new(Vec::new()));
            let seen = bodies.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let mut buffer = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let body = loop {
                        let Ok(read) = stream.read(&mut chunk) else {
                            break None;
                        };
                        if read == 0 {
                            break None;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                        let text = String::from_utf8_lossy(&buffer).to_string();
                        if let Some((head, rest)) = text.split_once("\r\n\r\n") {
                            let length = head
                                .lines()
                                .find_map(|line| {
                                    line.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|value| value.trim().parse::<usize>().ok())
                                })
                                .unwrap_or(0);
                            if rest.len() >= length {
                                break Some(rest[..length].to_string());
                            }
                        }
                    };
                    if let Some(body) = body {
                        seen.lock().expect("bodies").push(body);
                        let response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{ACK}",
                            ACK.len()
                        );
                        stream.write_all(response.as_bytes()).ok();
                    }
                }
            });
            Self { endpoint, bodies }
        }

        fn events(&self) -> Vec<serde_json::Value> {
            self.bodies
                .lock()
                .expect("bodies")
                .iter()
                .map(|body| serde_json::from_str(body).expect("json"))
                .collect()
        }
    }

    fn config_for(collector: &Collector) -> TelemetryConfig {
        TelemetryConfig::from_values(Some(&collector.endpoint), Some("1"), true).expect("config")
    }

    fn identity() -> Result<BuildIdentity, dbflux_app::telemetry::TelemetryError> {
        BuildIdentity::published(
            "1.2.3",
            ReleaseChannel::Stable,
            Platform::Linux,
            Architecture::Amd64,
        )
    }

    struct Database {
        directory: tempfile::TempDir,
    }

    impl Database {
        fn new() -> Self {
            Self {
                directory: tempfile::tempdir().expect("scratch directory"),
            }
        }
        fn path(&self) -> std::path::PathBuf {
            self.directory.path().join("dbflux.db")
        }
        fn server_id(&self) -> Uuid {
            ServerIdentityRepository::open_at(&self.path())
                .and_then(|repository| repository.get_or_create())
                .expect("server id")
        }
        fn open(
            &self,
            level: TelemetryLevel,
            config: TelemetryConfig,
            now: DateTime<Utc>,
        ) -> ServerTelemetry {
            // Created through the runtime first so the migrations have run.
            StorageRuntime::for_path(self.path()).expect("runtime");
            ServerTelemetry::open(
                StandaloneTelemetryRepository::open_at(&self.path()).expect("repository"),
                self.server_id(),
                level,
                config,
                identity(),
                now,
            )
            .expect("open")
        }
    }

    fn drain(telemetry: &mut ServerTelemetry, now: DateTime<Utc>) -> usize {
        let mut delivered = 0;
        for _ in 0..8 {
            match telemetry.tick(now) {
                Tick::Delivered(_) => delivered += 1,
                Tick::Idle => break,
                Tick::Failed(code) => panic!("delivery failed: {code}"),
            }
        }
        delivered
    }

    fn kinds(collector: &Collector) -> Vec<String> {
        let mut kinds: Vec<String> = collector
            .events()
            .iter()
            .map(|event| event["event"].as_str().expect("event").to_string())
            .collect();
        kinds.sort();
        kinds
    }

    #[test]
    fn minimal_sends_a_ping_and_the_weekly_active_as_a_server() {
        let collector = Collector::start();
        let database = Database::new();
        let mut telemetry = database.open(TelemetryLevel::Minimal, config_for(&collector), start());

        assert_eq!(drain(&mut telemetry, start()), 2);

        assert_eq!(kinds(&collector), ["active", "ping"]);
        let server_id = database.server_id().to_string();
        for event in collector.events() {
            assert_eq!(event["client"], "server");
            assert_eq!(event["server_id"], server_id);
            assert_eq!(event["install_id"], server_id, "one identity");
            assert!(event.get("account_id").is_none());
            assert!(event.get("servers").is_none());
        }
    }

    #[test]
    fn basic_sends_a_ping_and_a_weekly_report_without_feature_counts() {
        let collector = Collector::start();
        let database = Database::new();
        let mut telemetry = database.open(TelemetryLevel::Basic, config_for(&collector), start());

        assert_eq!(drain(&mut telemetry, start()), 2);

        assert_eq!(kinds(&collector), ["basic", "ping"]);
        let basic = collector
            .events()
            .into_iter()
            .find(|event| event["event"] == "basic")
            .expect("the weekly report");
        assert_eq!(basic["client"], "server");
        assert_eq!(basic["features"], serde_json::json!({}));
        assert_eq!(basic["system_language"], "und");
        assert_eq!(basic["country"], "ZZ");
    }

    #[test]
    fn off_sends_nothing_and_stores_no_report() {
        let collector = Collector::start();
        let database = Database::new();
        let mut telemetry = database.open(TelemetryLevel::Off, config_for(&collector), start());

        assert_eq!(drain(&mut telemetry, start()), 0);
        assert_eq!(
            drain(&mut telemetry, start() + Duration::days(30)),
            0,
            "not even a week later"
        );

        assert!(collector.events().is_empty());
        assert!(
            telemetry.pending_is_empty(),
            "nothing is queued while off, so nothing can be sent later"
        );
    }

    #[test]
    fn lowering_the_level_in_the_configuration_discards_what_was_queued() {
        let collector = Collector::start();
        let database = Database::new();
        // A collector nobody can reach, so the first deliveries stay queued.
        let unreachable =
            TelemetryConfig::from_values(Some("http://127.0.0.1:9/v1/events"), Some("1"), true)
                .expect("config");
        let mut failing = database.open(TelemetryLevel::Basic, unreachable, start());
        assert!(matches!(failing.tick(start()), Tick::Failed(_)));
        drop(failing);

        let mut off = database.open(TelemetryLevel::Off, config_for(&collector), start());

        assert_eq!(drain(&mut off, start() + Duration::days(1)), 0);
        assert!(collector.events().is_empty());
    }

    #[test]
    fn a_restart_does_not_repeat_what_the_collector_acknowledged() {
        let collector = Collector::start();
        let database = Database::new();
        let mut first = database.open(TelemetryLevel::Basic, config_for(&collector), start());
        assert_eq!(drain(&mut first, start()), 2);
        drop(first);

        let mut second = database.open(
            TelemetryLevel::Basic,
            config_for(&collector),
            start() + Duration::hours(1),
        );

        assert_eq!(drain(&mut second, start() + Duration::hours(1)), 0);
        assert_eq!(collector.events().len(), 2);
    }

    #[test]
    fn the_weekly_report_comes_back_a_week_later() {
        let collector = Collector::start();
        let database = Database::new();
        let mut telemetry = database.open(TelemetryLevel::Basic, config_for(&collector), start());
        assert_eq!(drain(&mut telemetry, start()), 2);

        assert_eq!(drain(&mut telemetry, start() + Duration::days(3)), 0);
        assert_eq!(drain(&mut telemetry, start() + Duration::days(8)), 1);

        assert_eq!(kinds(&collector), ["basic", "basic", "ping"]);
    }

    #[test]
    fn an_unreachable_collector_is_a_reported_failure_and_never_a_panic() {
        let database = Database::new();
        let unreachable =
            TelemetryConfig::from_values(Some("http://127.0.0.1:9/v1/events"), Some("1"), true)
                .expect("config");
        let mut telemetry = database.open(TelemetryLevel::Basic, unreachable, start());

        let outcome = telemetry.tick(start());

        assert!(matches!(outcome, Tick::Failed("network")), "{outcome:?}");
    }

    #[test]
    fn the_identity_is_the_server_id_and_survives_a_restart() {
        let database = Database::new();
        let collector = Collector::start();
        let server_id = {
            let telemetry = database.open(TelemetryLevel::Basic, config_for(&collector), start());
            telemetry.install_id()
        };
        assert_eq!(server_id, database.server_id());

        let again = database.open(TelemetryLevel::Basic, config_for(&collector), start());

        assert_eq!(again.install_id(), server_id);
    }

    /// Listening TCP sockets this process owns, by inode (Linux `/proc`).
    #[cfg(target_os = "linux")]
    fn listening_inodes() -> std::collections::BTreeSet<u64> {
        let mut ours = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir("/proc/self/fd")
            .expect("fd table")
            .flatten()
        {
            if let Ok(target) = std::fs::read_link(entry.path())
                && let Some(inode) = target
                    .to_string_lossy()
                    .strip_prefix("socket:[")
                    .and_then(|rest| rest.strip_suffix(']'))
                    .and_then(|inode| inode.parse::<u64>().ok())
            {
                ours.insert(inode);
            }
        }
        let mut listening = std::collections::BTreeSet::new();
        for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
            let Ok(text) = std::fs::read_to_string(table) else {
                continue;
            };
            for line in text.lines().skip(1) {
                let columns: Vec<&str> = line.split_whitespace().collect();
                if columns.get(3) == Some(&"0A")
                    && let Some(inode) = columns.get(9).and_then(|inode| inode.parse::<u64>().ok())
                    && ours.contains(&inode)
                {
                    listening.insert(inode);
                }
            }
        }
        listening
    }

    #[cfg(target_os = "linux")]
    const ISOLATED_CHILD: &str = "DBFLUX_SERVER_TELEMETRY_NO_LISTENER_CHILD";

    /// Runs alone in a child process: the inodes cover the whole process, and
    /// the other tests here open collectors of their own.
    #[cfg(target_os = "linux")]
    #[test]
    fn delivering_opens_no_listening_socket() {
        if std::env::var_os(ISOLATED_CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "telemetry::tests::scheduler::delivering_opens_no_listening_socket",
                ])
                .env(ISOLATED_CHILD, "1")
                .output()
                .expect("child test process");
            let summary = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && summary.contains("1 passed; 0 failed"),
                "{summary}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let collector = Collector::start();
        let database = Database::new();
        let before = listening_inodes();
        let mut telemetry = database.open(TelemetryLevel::Basic, config_for(&collector), start());

        drain(&mut telemetry, start());

        assert_eq!(listening_inodes(), before);
    }

    #[test]
    fn the_scheduler_source_binds_nothing_and_the_endpoint_comes_from_the_transport() {
        let source = include_str!("scheduler.rs");
        for forbidden in [
            "bind(",
            "listen(",
            "TcpListener",
            "UnixListener",
            "hyper::Server",
        ] {
            assert!(!source.contains(forbidden), "{forbidden}");
        }
        assert!(
            !source.contains("reqwest"),
            "the only egress is the telemetry transport, with its pinned policy"
        );
    }
}
