use super::{NoticeBuffer, PostgresConnectParams, connect_postgres};
use crate::tls::PgTlsFiles;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const SSL_REQUEST_CODE: u32 = 80_877_103;

/// How the fake server answers an `SSLRequest`.
#[derive(Clone, Copy)]
enum SslAnswer {
    /// Refuses TLS, so the client continues in plaintext on the same socket.
    Refuse,
    /// Accepts TLS, then sends bytes that are not a TLS record.
    AcceptThenBreakHandshake,
}

/// Serves PostgreSQL connections that fail authentication and returns the
/// port and the number of connections accepted.
fn spawn_server(answer: SslAnswer) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake server");
    let port = listener.local_addr().expect("local addr").port();
    let connections = Arc::new(AtomicUsize::new(0));

    std::thread::spawn({
        let connections = connections.clone();
        move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                connections.fetch_add(1, Ordering::SeqCst);
                serve(stream, answer).ok();
            }
        }
    });

    (port, connections)
}

fn serve(mut stream: TcpStream, answer: SslAnswer) -> std::io::Result<()> {
    let mut header = [0u8; 8];
    stream.read_exact(&mut header)?;
    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let code = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);

    if code == SSL_REQUEST_CODE {
        match answer {
            SslAnswer::AcceptThenBreakHandshake => {
                stream.write_all(b"S")?;
                stream.write_all(b"this is not a TLS record\n")?;
                return Ok(());
            }
            SslAnswer::Refuse => {
                stream.write_all(b"N")?;
                let mut length_bytes = [0u8; 4];
                stream.read_exact(&mut length_bytes)?;
                let mut rest = vec![0u8; u32::from_be_bytes(length_bytes) as usize - 4];
                stream.read_exact(&mut rest)?;
            }
        }
    } else {
        let mut rest = vec![0u8; length.saturating_sub(8)];
        stream.read_exact(&mut rest)?;
    }

    stream.write_all(&error_response("28P01", "password authentication failed"))
}

fn error_response(code: &str, message: &str) -> Vec<u8> {
    let mut fields = Vec::new();
    for (tag, value) in [
        (b'S', "FATAL"),
        (b'V', "FATAL"),
        (b'C', code),
        (b'M', message),
    ] {
        fields.push(tag);
        fields.extend_from_slice(value.as_bytes());
        fields.push(0);
    }
    fields.push(0);

    let mut packet = vec![b'E'];
    packet.extend_from_slice(&(fields.len() as u32 + 4).to_be_bytes());
    packet.extend_from_slice(&fields);
    packet
}

fn connect_with_prefer(port: u16) -> String {
    let tls_files = PgTlsFiles::default();
    let params = PostgresConnectParams {
        host: "127.0.0.1",
        port,
        user: "dbflux",
        password: Some("wrong"),
        database: "postgres",
        ssl_mode: "prefer",
        tls_files: &tls_files,
        tunnel_local_port: None,
    };

    match connect_postgres(
        &params,
        &crate::tls::egress::EgressTlsPolicy::default(),
        &NoticeBuffer::default(),
    ) {
        Ok(_) => panic!("the fake server never accepts a login"),
        Err(error) => format!("{error:?}"),
    }
}

#[test]
fn prefer_reports_a_server_error_without_a_plaintext_retry() {
    let (port, connections) = spawn_server(SslAnswer::Refuse);

    let error = connect_with_prefer(port);

    assert!(
        error.contains("Authentication failed"),
        "unexpected error: {error}"
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[test]
fn prefer_retries_in_plaintext_when_the_tls_handshake_fails() {
    let (port, connections) = spawn_server(SslAnswer::AcceptThenBreakHandshake);

    let error = connect_with_prefer(port);

    assert!(
        error.contains("Authentication failed"),
        "unexpected error: {error}"
    );
    assert_eq!(connections.load(Ordering::SeqCst), 2);
}

#[test]
fn cancel_reuses_the_tls_connector_for_a_required_tls_session() {
    use crate::tls::test_identity::{TEST_CA_PEM, TEST_CLIENT_KEY_PEM};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    use std::time::Duration;

    let server = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = server.local_addr().unwrap().port();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![CertificateDer::from_pem_slice(TEST_CA_PEM.as_bytes()).unwrap()],
        PrivateKeyDer::from_pem_slice(TEST_CLIENT_KEY_PEM.as_bytes()).unwrap(),
    )
    .unwrap();
    let config = Arc::new(config);
    let backend = std::thread::spawn(move || {
        let accept = || {
            let (mut stream, _) = server.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = [0; 8];
            stream.read_exact(&mut request).unwrap();
            assert_eq!(&request[4..], &SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(b"S").unwrap();
            rustls::StreamOwned::new(
                rustls::ServerConnection::new(config.clone()).unwrap(),
                stream,
            )
        };

        let mut session = accept();
        let mut size = [0; 4];
        session.read_exact(&mut size).unwrap();
        let length = u32::from_be_bytes(size);
        assert!((8..=10_000).contains(&length));
        let mut startup = vec![0; length as usize - 4];
        session.read_exact(&mut startup).unwrap();
        // AuthenticationOk, BackendKeyData (PID 1, key 2), ReadyForQuery.
        session
            .write_all(b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I")
            .unwrap();
        session.flush().unwrap();
        let mut cancel = [0; 16];
        accept().read_exact(&mut cancel).unwrap();
        assert_eq!(
            cancel,
            [0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 1, 0, 0, 0, 2]
        );
    });

    let uri = format!("postgres://reader@127.0.0.1:{port}/app?sslmode=require");
    let (client, tls) = super::connect_with_tls_policy(
        &uri,
        super::PgSslMode::Require,
        &PgTlsFiles::default(),
        &NoticeBuffer::default(),
        |error| super::format_pg_error(error, "127.0.0.1", port),
    )
    .unwrap();
    super::send_cancel(
        &client.cancel_token(),
        tls.as_ref(),
        None,
        &super::CancelState::default(),
        uuid::Uuid::new_v4(),
    )
    .unwrap();
    backend.join().unwrap();
}
