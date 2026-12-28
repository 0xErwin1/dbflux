//! The fake server and the dialer shared by the transport unit tests and the
//! no-listener integration test.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, FormValues, ProvidedStream,
    StreamDialer, TransportKind, TransportRoute,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

use super::{
    MysqlDriver, STRICT_EGRESS_TLS_SETTING, TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM,
    TUNNEL_TEST_LEAF_PEM,
};

/// The only name the test certificate is valid for.
pub(super) const REAL_HOST: &str = "db.tunnel.test";

/// A root certificate file removed on drop.
pub(super) struct RootFile(std::path::PathBuf);

impl RootFile {
    pub(super) fn new() -> Self {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "dbflux-mysql-transport-{}-{unique}.pem",
            std::process::id()
        ));
        std::fs::write(&path, TUNNEL_TEST_CERT_PEM).expect("write the root certificate");
        Self(path)
    }

    pub(super) fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for RootFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).ok();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Seen {
    /// A session finished its handshake.
    Session { sni: Option<String>, tls: bool },
    /// A `KILL QUERY` arrived, on a session with this SNI.
    Kill {
        statement: String,
        sni: Option<String>,
    },
    /// A `SLEEP` statement arrived and is held until a kill does.
    Held,
}

/// How long the fake takes to list its databases, a schema fetch that is slower
/// than any connect limit a test injects.
pub(super) const SLOW_CATALOG: Duration = Duration::from_millis(1200);

pub(super) type KillSignal = Arc<(Mutex<bool>, Condvar)>;

/// A MySQL server that answers every connection: the handshake (with TLS
/// valid for [`REAL_HOST`] only, or in clear), the queries a driver runs
/// while connecting, `KILL`, and a statement held until a `KILL` arrives.
pub(super) struct FakeMysql {
    pub(super) port: u16,
    pub(super) seen: Receiver<Seen>,
}

impl FakeMysql {
    pub(super) fn start(tls: bool) -> Self {
        // The application installs the process-wide provider at startup; the
        // client under test reads it, as it does in the daemon.
        static PROVIDER: std::sync::Once = std::sync::Once::new();
        PROVIDER.call_once(|| {
            if rustls::crypto::aws_lc_rs::default_provider()
                .install_default()
                .is_err()
            {
                eprintln!("a default crypto provider was already installed");
            }
        });
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sender, seen) = mpsc::channel();
        let killed: KillSignal = Arc::default();
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![
                    CertificateDer::from_pem_slice(TUNNEL_TEST_LEAF_PEM.as_bytes()).expect("cert"),
                ],
                PrivateKeyDer::from_pem_slice(TUNNEL_TEST_KEY_PEM.as_bytes()).expect("key"),
            )
            .expect("server certificate"),
        );
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let sender = sender.clone();
                let config = Arc::clone(&config);
                let killed = Arc::clone(&killed);
                std::thread::spawn(move || serve(stream, tls, config, &sender, &killed));
            }
        });
        Self { port, seen }
    }

    pub(super) fn next(&self) -> Seen {
        self.seen
            .recv_timeout(Duration::from_secs(10))
            .expect("the server saw nothing in time")
    }
}

pub(super) fn read_packet<S: Read>(stream: &mut S) -> Option<(u8, Vec<u8>)> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).ok()?;
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload).ok()?;
    Some((header[3], payload))
}

pub(super) fn write_packet<S: Write>(stream: &mut S, sequence: u8, payload: &[u8]) -> bool {
    let length = (payload.len() as u32).to_le_bytes();
    let mut packet = vec![length[0], length[1], length[2], sequence];
    packet.extend_from_slice(payload);
    stream.write_all(&packet).is_ok() && stream.flush().is_ok()
}

pub(super) fn handshake(tls: bool) -> Vec<u8> {
    // Long password, long flag, connect with db, protocol 41, transactions,
    // secure connection, and TLS when offered.
    let lower: u16 =
        0x0001 | 0x0004 | 0x0008 | 0x0200 | 0x2000 | 0x8000 | if tls { 0x0800 } else { 0 };
    // Plugin auth, connect attrs, lenenc client data.
    let upper: u16 = 0x0008 | 0x0010 | 0x0020;
    let mut payload = vec![10];
    payload.extend_from_slice(b"8.0.36-fake\0");
    payload.extend_from_slice(&7_u32.to_le_bytes());
    payload.extend_from_slice(b"abcdefgh");
    payload.push(0);
    payload.extend_from_slice(&lower.to_le_bytes());
    payload.push(0x2d);
    payload.extend_from_slice(&2_u16.to_le_bytes());
    payload.extend_from_slice(&upper.to_le_bytes());
    payload.push(21);
    payload.extend_from_slice(&[0; 10]);
    payload.extend_from_slice(b"ijklmnopqrst\0");
    payload.extend_from_slice(b"mysql_native_password\0");
    payload
}

pub(super) const OK: &[u8] = &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];

pub(super) fn error_packet(code: u16, message: &str) -> Vec<u8> {
    let mut payload = vec![0xff];
    payload.extend_from_slice(&code.to_le_bytes());
    payload.extend_from_slice(b"#70100");
    payload.extend_from_slice(message.as_bytes());
    payload
}

/// A one-column, one-row text result.
pub(super) fn write_result<S: Write>(stream: &mut S, value: &str) -> bool {
    let mut definition = Vec::new();
    for text in ["def", "", "", "", "c", "c"] {
        definition.push(text.len() as u8);
        definition.extend_from_slice(text.as_bytes());
    }
    definition.push(0x0c);
    definition.extend_from_slice(&[0x2d, 0x00]);
    definition.extend_from_slice(&64_u32.to_le_bytes());
    definition.push(0xfd);
    definition.extend_from_slice(&[0, 0, 0, 0, 0]);
    let mut row = vec![value.len() as u8];
    row.extend_from_slice(value.as_bytes());
    let end: &[u8] = &[0xfe, 0, 0, 0x02, 0];
    write_packet(stream, 1, &[1])
        && write_packet(stream, 2, &definition)
        && write_packet(stream, 3, end)
        && write_packet(stream, 4, &row)
        && write_packet(stream, 5, end)
}

pub(super) fn serve(
    mut stream: TcpStream,
    tls: bool,
    config: Arc<rustls::ServerConfig>,
    sender: &mpsc::Sender<Seen>,
    killed: &KillSignal,
) {
    stream.set_read_timeout(Some(Duration::from_secs(15))).ok();
    if !write_packet(&mut stream, 0, &handshake(tls)) {
        return;
    }
    let Some((_, first)) = read_packet(&mut stream) else {
        return;
    };
    // A 32-byte reply is the SSL request: the real response follows in TLS.
    if tls && first.len() == 32 {
        let Ok(connection) = rustls::ServerConnection::new(config) else {
            return;
        };
        let mut session = rustls::StreamOwned::new(connection, stream);
        if read_packet(&mut session).is_none() {
            return;
        }
        let sni = session.conn.server_name().map(str::to_string);
        if !write_packet(&mut session, 3, OK) {
            return;
        }
        sender
            .send(Seen::Session {
                sni: sni.clone(),
                tls: true,
            })
            .ok();
        commands(&mut session, sni, sender, killed);
        return;
    }
    if !write_packet(&mut stream, 2, OK) {
        return;
    }
    sender
        .send(Seen::Session {
            sni: None,
            tls: false,
        })
        .ok();
    commands(&mut stream, None, sender, killed);
}

pub(super) fn commands<S: Read + Write>(
    stream: &mut S,
    sni: Option<String>,
    sender: &mpsc::Sender<Seen>,
    killed: &KillSignal,
) {
    while let Some((_, payload)) = read_packet(stream) {
        let Some((&command, rest)) = payload.split_first() else {
            return;
        };
        let text = String::from_utf8_lossy(rest).into_owned();
        let kept_going = match command {
            0x01 => return,
            0x03 if text == "SHOW DATABASES" => {
                std::thread::sleep(SLOW_CATALOG);
                write_packet(stream, 1, OK)
            }
            0x03 if text.contains("max_allowed_packet") => write_result(stream, "16777216"),
            0x03 if text.contains("CONNECTION_ID") => write_result(stream, "7"),
            0x03 if text.starts_with("KILL") => {
                sender
                    .send(Seen::Kill {
                        statement: text.clone(),
                        sni: sni.clone(),
                    })
                    .ok();
                let (flag, signal) = &**killed;
                *flag.lock().unwrap() = true;
                signal.notify_all();
                write_packet(stream, 1, OK)
            }
            // The driver prepares a statement before it runs it: a statement
            // with no columns and no parameters is answered with its id.
            0x16 => write_packet(stream, 1, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            // Closing a statement has no answer.
            0x19 => true,
            0x17 | 0x03 if text.contains("SLEEP") || command == 0x17 => {
                sender.send(Seen::Held).ok();
                let (flag, signal) = &**killed;
                let held = flag.lock().unwrap();
                let (_held, _timeout) = signal
                    .wait_timeout_while(held, Duration::from_secs(10), |killed| !*killed)
                    .unwrap();
                write_packet(
                    stream,
                    1,
                    &error_packet(1317, "Query execution was interrupted"),
                )
            }
            _ => write_packet(stream, 1, OK),
        };
        if !kept_going {
            return;
        }
    }
}

/// Dials the fake server whatever the target, and remembers the target the
/// driver asked for.
pub(super) struct LoopbackDialer {
    pub(super) port: u16,
    pub(super) kind: TransportKind,
    pub(super) asked: Mutex<Vec<(String, u16)>>,
}

impl LoopbackDialer {
    pub(super) fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn asked(&self) -> Vec<(String, u16)> {
        self.asked.lock().unwrap().clone()
    }
}

impl StreamDialer for LoopbackDialer {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test dialer: mutex poisoning makes the fixture's recorded state untrustworthy, \
            so aborting the test is intentional"
    )]
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.asked.lock().unwrap().push((host.to_string(), port));
        TcpStream::connect(("127.0.0.1", self.port))
            .map(ProvidedStream::Tcp)
            .map_err(|error| DbError::connection_failed(error.to_string()))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: self.kind,
            via: "test hop".to_string(),
        }
    }
}

pub(super) fn form_profile(
    host: &str,
    ssl_mode: &str,
    root: Option<&str>,
    strict: bool,
) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 3306,
            user: "app".to_string(),
            database: Some("app".to_string()),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: root.map(str::to_string),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    if strict {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "true".to_string(),
        )]));
    }
    profile
}

pub(super) fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
    MysqlDriver::new(DbKind::MySQL).connect_with_transport(profile, None, None, dialer.clone())
}
