use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::secrecy::ExposeSecret;
use dbflux_core::{
    CodeGenCapabilities, Connection, DatabaseCategory, DbError, DbKind, DriverCapabilities,
    DriverFormDef, DriverMetadataBuilder, QueryLanguage, SchemaFeatures, SchemaLoadingStrategy,
    SecretPayload, SecretPutRequest, SecretStoreCapabilities, SecretStoreDescriptor,
};
use dbflux_ipc::driver_protocol::{
    DriverHelloResponse, DriverRequestBody, DriverRequestEnvelope, DriverResponseBody,
    DriverResponseEnvelope,
};
use dbflux_ipc::secret_store::{
    FailureKind, SecretFailure, SecretStoreRequest as Request, SecretStoreResponse as Response,
    WirePayload,
};
use dbflux_ipc::{DRIVER_RPC_V1_12, DRIVER_RPC_V1_13, ProtocolVersion};
use uuid::Uuid;

use crate::connection::IpcConnection;
use crate::transport::{DriverWire, RpcClient, RpcError, WireAnswer};

const VALUE: &str = "marker-client-value";

struct Machine {
    version: ProtocolVersion,
    asked: Mutex<Vec<String>>,
}

fn metadata() -> dbflux_core::DriverMetadata {
    DriverMetadataBuilder::new(
        "fake",
        "Fake",
        DatabaseCategory::SecretStore,
        QueryLanguage::Sql,
    )
    .capabilities(DriverCapabilities::SECRET_STORE | DriverCapabilities::REGION_SWITCH)
    .build()
}

impl DriverWire for Machine {
    fn exchange(&self, request: DriverRequestEnvelope) -> Result<WireAnswer, RpcError> {
        let body = match request.body {
            DriverRequestBody::Hello(_) => DriverResponseBody::Hello(DriverHelloResponse {
                server_name: "machine".to_string(),
                server_version: "0".to_string(),
                selected_version: self.version,
                capabilities: Vec::new(),
                driver_kind: DbKind::AwsSecrets,
                driver_metadata: metadata(),
                form_definition: DriverFormDef { tabs: Vec::new() },
                settings_schema: None,
            }),
            DriverRequestBody::SecretStore(asked) => {
                self.asked
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(format!("{asked:?}"));
                DriverResponseBody::SecretStore(answer(&asked))
            }
            other => panic!("unexpected: {other:?}"),
        };
        Ok(WireAnswer {
            response: DriverResponseEnvelope::ok(
                request.protocol_version,
                request.request_id,
                request.session_id,
                body,
            ),
            notes: Default::default(),
        })
    }
}

fn answer(request: &Request) -> Response {
    match request {
        Request::Stores => Response::Stores {
            stores: vec![SecretStoreDescriptor::new(
                "flat",
                "Flat",
                SecretStoreCapabilities::WRITE,
            )],
            region: Some("us-east-1".to_string()),
        },
        Request::Regions => Response::Regions {
            regions: vec!["eu-west-1".to_string()],
        },
        Request::GetValue { name, .. } if name == "denied" => Response::Failed {
            failure: SecretFailure::from(&DbError::permission_denied("no decrypt")),
            refused: false,
        },
        Request::GetValue { .. } => Response::Value {
            version: Some("v1".to_string()),
            payload: WirePayload(SecretPayload::Text(VALUE.to_string().into())),
        },
        Request::PutValue { .. } => Response::Written {
            version: Some("v2".to_string()),
        },
        other => panic!("unexpected: {other:?}"),
    }
}

fn connection(version: ProtocolVersion) -> (Arc<Machine>, IpcConnection) {
    let machine = Arc::new(Machine {
        version,
        asked: Mutex::new(Vec::new()),
    });
    let client = RpcClient::over_wire(machine.clone()).expect("hello");
    let connection = IpcConnection::new(
        Arc::new(client),
        Uuid::from_u128(1),
        DbKind::AwsSecrets,
        metadata(),
        metadata().capabilities,
        SchemaLoadingStrategy::SingleDatabase,
        SchemaFeatures::empty(),
        CodeGenCapabilities::empty(),
    )
    .probe_secret_stores()
    .expect("probes");
    (machine, connection)
}

#[test]
fn the_stores_behind_the_session_work_as_local_ones() {
    let (machine, connection) = connection(DRIVER_RPC_V1_13);
    let store = connection.secret_store("flat").expect("the store");

    assert_eq!(connection.current_region().as_deref(), Some("us-east-1"));
    assert_eq!(
        connection.available_regions().expect("regions"),
        ["eu-west-1"]
    );
    let value = store.get_value("app/db", None).expect("the value");
    assert!(matches!(&value.payload, SecretPayload::Text(text) if text.expose_secret() == VALUE));
    assert!(!format!("{value:?}").contains(VALUE));

    let written = store
        .put_value(&SecretPutRequest::text("app/db", VALUE))
        .expect("written");
    assert_eq!(written.version.as_deref(), Some("v2"));

    let denied = store.get_value("denied", None).expect_err("denied");
    assert!(matches!(denied, DbError::PermissionDenied(_)), "{denied:?}");
    let asked = machine.asked.lock().expect("asked").join(" ");
    assert!(!asked.contains(VALUE), "{asked}");
}

#[test]
fn an_older_server_is_offered_no_store_and_no_region() {
    let (machine, connection) = connection(DRIVER_RPC_V1_12);

    let capabilities = connection.metadata().capabilities;
    assert!(!capabilities.contains(DriverCapabilities::SECRET_STORE));
    assert!(!capabilities.contains(DriverCapabilities::REGION_SWITCH));
    assert!(connection.secret_stores().is_empty());
    assert_eq!(connection.current_region(), None);
    assert!(matches!(
        connection.available_regions(),
        Err(DbError::NotSupported(_))
    ));
    assert!(machine.asked.lock().expect("asked").is_empty());

    let client = RpcClient::over_wire(machine.clone()).expect("hello");
    assert!(matches!(
        client.open_session_in_region("eu-west-1"),
        Err(RpcError::UnsupportedMethod(_))
    ));
}

#[test]
fn a_failure_keeps_what_the_window_reads_of_it() {
    let lost = DbError::connection_failed("the link dropped");
    let back = DbError::from(SecretFailure::from(&lost));

    assert!(matches!(back, DbError::ConnectionFailed(_)), "{back:?}");
    assert_eq!(
        SecretFailure::from(&DbError::Timeout).kind,
        FailureKind::Timeout
    );
}

struct FailingProbe;

impl DriverWire for FailingProbe {
    fn exchange(&self, request: DriverRequestEnvelope) -> Result<WireAnswer, RpcError> {
        let body = match request.body {
            DriverRequestBody::Hello(_) => DriverResponseBody::Hello(DriverHelloResponse {
                server_name: "machine".to_string(),
                server_version: "0".to_string(),
                selected_version: DRIVER_RPC_V1_13,
                capabilities: Vec::new(),
                driver_kind: DbKind::AwsSecrets,
                driver_metadata: metadata(),
                form_definition: DriverFormDef { tabs: Vec::new() },
                settings_schema: None,
            }),
            DriverRequestBody::SecretStore(Request::Stores) => {
                DriverResponseBody::SecretStore(Response::Failed {
                    failure: SecretFailure::from(&DbError::permission_denied(
                        "the credentials cannot list secrets",
                    )),
                    refused: false,
                })
            }
            other => panic!("unexpected: {other:?}"),
        };
        Ok(WireAnswer {
            response: DriverResponseEnvelope::ok(
                request.protocol_version,
                request.request_id,
                request.session_id,
                body,
            ),
            notes: Default::default(),
        })
    }
}

#[test]
fn a_failed_store_probe_fails_the_connect() {
    let machine = Arc::new(FailingProbe);
    let client = RpcClient::over_wire(machine).expect("hello");
    let pending = IpcConnection::new(
        Arc::new(client),
        Uuid::from_u128(1),
        DbKind::AwsSecrets,
        metadata(),
        metadata().capabilities,
        SchemaLoadingStrategy::SingleDatabase,
        SchemaFeatures::empty(),
        CodeGenCapabilities::empty(),
    );

    let error = match pending.probe_secret_stores() {
        Ok(_) => panic!("the probe must fail the connect"),
        Err(error) => error,
    };

    assert!(matches!(error, DbError::PermissionDenied(_)), "{error:?}");
    assert!(error.to_string().contains("cannot list secrets"));
}

#[test]
fn an_external_host_connection_exposes_no_region_switch() {
    let (_machine, connection) = connection(DRIVER_RPC_V1_13);

    let connection = connection.without_region_switch();

    assert!(
        !connection
            .metadata()
            .capabilities
            .contains(DriverCapabilities::REGION_SWITCH)
    );
    assert!(!connection.secret_stores().is_empty());
}

/// An unknown outcome arrives as a connection failure the window reads as
/// "may have landed"; a refusal keeps its own kind.
struct Unsettled;

impl DriverWire for Unsettled {
    fn exchange(&self, request: DriverRequestEnvelope) -> Result<WireAnswer, RpcError> {
        let body = match request.body {
            DriverRequestBody::Hello(_) => DriverResponseBody::Hello(DriverHelloResponse {
                server_name: "machine".to_string(),
                server_version: "0".to_string(),
                selected_version: DRIVER_RPC_V1_13,
                capabilities: Vec::new(),
                driver_kind: DbKind::AwsSecrets,
                driver_metadata: metadata(),
                form_definition: DriverFormDef { tabs: Vec::new() },
                settings_schema: None,
            }),
            DriverRequestBody::SecretStore(Request::Stores) => {
                DriverResponseBody::SecretStore(Response::Stores {
                    stores: vec![SecretStoreDescriptor::new(
                        "flat",
                        "Flat",
                        dbflux_core::SecretStoreCapabilities::WRITE,
                    )],
                    region: None,
                })
            }
            DriverRequestBody::SecretStore(request) => {
                let refused = request.subject().2 == Some("refused");
                let failure = if refused {
                    SecretFailure::from(&DbError::constraint_violation("bad name"))
                } else {
                    SecretFailure::from(&DbError::connection_failed(
                        "the change may have been made: the store panicked",
                    ))
                };
                DriverResponseBody::SecretStore(Response::Failed { failure, refused })
            }
            other => panic!("unexpected: {other:?}"),
        };
        Ok(WireAnswer {
            response: DriverResponseEnvelope::ok(
                request.protocol_version,
                request.request_id,
                request.session_id,
                body,
            ),
            notes: Default::default(),
        })
    }
}

#[test]
fn an_unknown_store_outcome_is_a_connection_failure() {
    use dbflux_core::{SecretDeleteRequest, SecretPutRequest};

    let machine = Arc::new(Unsettled);
    let client = RpcClient::over_wire(machine).expect("hello");
    let connection = IpcConnection::new(
        Arc::new(client),
        Uuid::from_u128(1),
        DbKind::AwsSecrets,
        metadata(),
        metadata().capabilities,
        SchemaLoadingStrategy::SingleDatabase,
        SchemaFeatures::empty(),
        CodeGenCapabilities::empty(),
    )
    .probe_secret_stores()
    .expect("probes");
    let store = connection.secret_store("flat").expect("the store");

    for error in [
        store
            .put_value(&SecretPutRequest::text("app/db", "v"))
            .unwrap_err(),
        store
            .delete_secret(&SecretDeleteRequest::scheduled("app/db", 7))
            .unwrap_err(),
    ] {
        assert!(matches!(error, DbError::ConnectionFailed(_)), "{error:?}");
        assert!(error.to_string().contains("may have been made"));
    }

    let refused = store
        .put_value(&SecretPutRequest::text("refused", "v"))
        .unwrap_err();
    assert!(
        matches!(refused, DbError::ConstraintViolation(_)),
        "{refused:?}"
    );
    assert!(!matches!(refused, DbError::ConnectionFailed(_)));
}
