//! Results larger than one RPC frame, over a real socket.

use std::thread;
use std::time::Duration;

use dbflux_core::{
    ColumnKind, ColumnMeta, ConnectionProfile, DbConfig, DbKind, QueryRequest, QueryResult, Value,
};
use dbflux_ipc::driver_protocol::{
    DriverHelloRequest, DriverRequestBody, DriverRequestEnvelope, DriverResponseBody,
    DriverResponseEnvelope, QueryRequestDto,
};
use dbflux_ipc::{
    DRIVER_RPC_V1_13, DRIVER_RPC_VERSION, ProtocolVersion, ResponseAssembly, driver_socket_name,
    framing,
};
use dbflux_test_support::FakeDriver;
use interprocess::local_socket::traits::{Listener as _, Stream as _};
use interprocess::local_socket::{ListenerOptions, Stream};
use uuid::Uuid;

const TOKEN: &str = "test-token";
const ROWS: usize = 20;
const CELL_BYTES: usize = 1024 * 1024;

/// A 20 MiB result: over the 16 MiB a frame carries.
fn large_result() -> QueryResult {
    QueryResult::table(
        vec![ColumnMeta {
            name: "payload".to_string(),
            type_name: "text".to_string(),
            kind: ColumnKind::Text,
            nullable: true,
            is_primary_key: false,
        }],
        (0..ROWS)
            .map(|_| vec![Value::Text("x".repeat(CELL_BYTES))])
            .collect(),
        None,
        Duration::ZERO,
    )
}

/// A client speaking one fixed protocol version to the host.
struct Client {
    stream: Stream,
    version: ProtocolVersion,
    session_id: Option<Uuid>,
    next_id: u64,
}

impl Client {
    /// Serves one connection of a fake driver and opens a session on it.
    fn open(version: ProtocolVersion) -> (Self, thread::JoinHandle<()>) {
        let socket = driver_socket_name(&format!("large-responses-{}", Uuid::new_v4()))
            .expect("socket name");
        let listener = ListenerOptions::new()
            .name(socket.borrow())
            .create_sync()
            .expect("the host listens");

        let host = thread::spawn(move || {
            let driver = FakeDriver::new(DbKind::SQLite).with_default_result(large_result());
            let stream = listener.accept().expect("the client connects");
            super::handle_connection(stream, &driver, Some(TOKEN));
        });

        let mut client = Self {
            stream: Stream::connect(socket.borrow()).expect("the host accepts"),
            version,
            session_id: None,
            next_id: 0,
        };

        client.request(DriverRequestBody::Hello(DriverHelloRequest {
            client_name: "test".to_string(),
            client_version: "0".to_string(),
            supported_versions: vec![version],
            requested_capabilities: Vec::new(),
            auth_token: Some(TOKEN.to_string()),
        }));

        let profile = ConnectionProfile::new("large", DbConfig::default_sqlite());
        let opened = client.request(DriverRequestBody::OpenSession {
            profile_json: serde_json::to_string(&profile).expect("the profile serializes"),
            password: None,
            ssh_secret: None,
        });
        assert!(matches!(
            opened.body,
            DriverResponseBody::SessionOpened { .. }
        ));
        client.session_id = opened.session_id;

        (client, host)
    }

    fn request(&mut self, body: DriverRequestBody) -> DriverResponseEnvelope {
        self.next_id += 1;
        let mut envelope = DriverRequestEnvelope::new(self.version, self.next_id, body);
        envelope.session_id = self.session_id;
        framing::send_msg(&mut self.stream, &envelope).expect("the host reads the request");

        let mut assembly = ResponseAssembly::default();
        loop {
            let response: DriverResponseEnvelope =
                framing::recv_msg(&mut self.stream).expect("the host answers the request");

            let DriverResponseBody::ResponseFragment { data } = &response.body else {
                return response;
            };
            if let Some(whole) = assembly.push(data, response.done).expect("fragments join") {
                return whole;
            }
        }
    }

    fn execute(&mut self) -> DriverResponseBody {
        self.request(DriverRequestBody::Execute {
            request: QueryRequestDto::from(&QueryRequest::new("SELECT payload FROM large")),
        })
        .body
    }

    /// Checks the session outlived the large result, then ends the host.
    fn finish(mut self, host: thread::JoinHandle<()>) {
        let pong = self.request(DriverRequestBody::Ping);
        assert!(matches!(pong.body, DriverResponseBody::Pong));

        drop(self);
        host.join().expect("the host ends cleanly");
    }
}

#[test]
fn a_result_larger_than_a_frame_arrives_whole() {
    let (mut client, host) = Client::open(DRIVER_RPC_VERSION);

    let DriverResponseBody::ExecuteResultSets { results } = client.execute() else {
        panic!("expected the result sets");
    };
    let result = QueryResult::from(results);

    assert_eq!(result.rows.len(), ROWS);
    assert!(
        result
            .rows
            .iter()
            .all(|row| matches!(&row[..], [Value::Text(text)] if text.len() == CELL_BYTES))
    );
    client.finish(host);
}

#[test]
fn an_older_client_gets_an_error_and_keeps_its_session() {
    let (mut client, host) = Client::open(DRIVER_RPC_V1_13);

    let DriverResponseBody::Error(error) = client.execute() else {
        panic!("expected an error");
    };

    assert!(
        error.message.contains("over the 16 MiB"),
        "{}",
        error.message
    );
    client.finish(host);
}
