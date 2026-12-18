use super::{METADATA, PRESTO, PRESTO_FORM, PrestoDriver};
use dbflux_core::{
    DbConfig, DbDriver, DbError, DbKind, DriverCapabilities, FormValues, Icon, PaginationStyle,
};
use dbflux_driver_trino::protocol::ProtocolFlavor;

fn values(url: &str) -> FormValues {
    FormValues::from([
        ("url".to_string(), url.to_string()),
        ("user".to_string(), "alice".to_string()),
    ])
}

#[test]
fn metadata_declares_the_presto_contract() {
    assert_eq!(METADATA.id, "presto");
    assert_eq!(METADATA.display_name, "Presto");
    assert_eq!(METADATA.default_port, Some(8080));
    assert_eq!(METADATA.uri_scheme, "http");
    assert!(matches!(METADATA.icon, Icon::Presto));
    for capability in [
        DriverCapabilities::MULTIPLE_DATABASES,
        DriverCapabilities::SCHEMAS,
        DriverCapabilities::QUERY_CANCELLATION,
        DriverCapabilities::REQUEST_ROW_LIMIT,
        DriverCapabilities::CHART_AUTHORING,
    ] {
        assert!(METADATA.capabilities.contains(capability));
    }
    let syntax = METADATA.syntax.as_ref().unwrap();
    assert_eq!(syntax.identifier_quote, '"');
    assert!(syntax.supports_schemas);
    assert_eq!(
        METADATA.query.as_ref().unwrap().pagination,
        vec![PaginationStyle::Offset]
    );
}

#[test]
fn metadata_makes_no_write_or_transaction_claims() {
    for capability in [
        DriverCapabilities::INSERT,
        DriverCapabilities::UPDATE,
        DriverCapabilities::DELETE,
        DriverCapabilities::TRANSACTIONS,
        DriverCapabilities::PREPARED_STATEMENTS,
        DriverCapabilities::MULTI_STATEMENT,
        DriverCapabilities::INSTANCE_METRICS,
        DriverCapabilities::INSTANCE_INSPECTOR,
    ] {
        assert!(!METADATA.capabilities.contains(capability));
    }
    assert!(METADATA.mutation.is_none());
    assert!(METADATA.ddl.is_none());
    assert!(METADATA.transactions.is_none());
    let query = METADATA.query.as_ref().unwrap();
    assert!(!query.supports_explain);
    assert!(!query.supports_explain_analyze);
}

#[test]
fn the_product_describes_presto_0_300() {
    assert_eq!(PRESTO.name, "Presto");
    assert_eq!(PRESTO.kind, DbKind::Presto);
    assert_eq!(PRESTO.flavor, ProtocolFlavor::PRESTO);
    assert_eq!(
        PRESTO.offset_session_property,
        Some("offset_clause_enabled")
    );
    assert!(PRESTO.missing_objects_are_syntax_errors);
    assert_eq!((PRESTO.metadata)().id, "presto");
}

#[test]
fn form_declares_the_connection_fields() {
    for id in [
        "url",
        "catalog",
        "schema",
        "request_timeout_seconds",
        "user",
        "password",
    ] {
        assert!(PRESTO_FORM.field(id).is_some(), "{id}");
    }
    assert!(PRESTO_FORM.field("url").unwrap().required);
    assert!(PRESTO_FORM.field("user").unwrap().required);
    assert!(!PRESTO_FORM.field("catalog").unwrap().required);
    assert_eq!(
        PRESTO_FORM.field("url").unwrap().default_value,
        "http://localhost:8080"
    );
}

#[test]
fn identity_comes_from_the_driver() {
    let driver = PrestoDriver::new();
    assert_eq!(driver.kind(), DbKind::Presto);
    assert_eq!(driver.driver_key(), "builtin:presto");
    assert_eq!(driver.metadata().id, "presto");
}

#[test]
fn config_round_trips_without_password() {
    let driver = PrestoDriver::new();
    let mut form = values("https://presto.example.com:8443");
    form.insert("catalog".to_string(), " hive ".to_string());
    form.insert("schema".to_string(), "web".to_string());
    form.insert("request_timeout_seconds".to_string(), "45".to_string());

    let config = driver.build_config(&form).unwrap();

    assert_eq!(
        config,
        DbConfig::Presto {
            url: "https://presto.example.com:8443".to_string(),
            user: "alice".to_string(),
            catalog: Some("hive".to_string()),
            schema: Some("web".to_string()),
            request_timeout_seconds: Some(45),
        }
    );
    let extracted = driver.extract_values(&config);
    assert!(!extracted.contains_key("password"));
    assert_eq!(extracted.get("catalog").map(String::as_str), Some("hive"));
    assert_eq!(extracted.get("schema").map(String::as_str), Some("web"));
    assert_eq!(
        extracted.get("request_timeout_seconds").map(String::as_str),
        Some("45")
    );
}

#[test]
fn a_trino_config_is_not_a_presto_config() {
    let driver = PrestoDriver::new();

    assert!(driver.extract_values(&DbConfig::default_trino()).is_empty());
    let profile = dbflux_core::ConnectionProfile::new("trino", DbConfig::default_trino());
    let error = driver
        .connect_with_secrets(&profile, None, None)
        .err()
        .unwrap();
    assert!(matches!(error, DbError::InvalidProfile(message) if message.contains("Presto")));
}

#[test]
fn empty_optional_fields_become_none() {
    let mut form = values("http://localhost:8080");
    form.insert("catalog".to_string(), "  ".to_string());

    let config = PrestoDriver::new().build_config(&form).unwrap();

    assert_eq!(
        config,
        DbConfig::Presto {
            url: "http://localhost:8080".to_string(),
            user: "alice".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: None,
        }
    );
}

#[test]
fn refuses_a_url_with_embedded_credentials() {
    let error = PrestoDriver::new()
        .build_config(&values("https://alice:secret@presto.example.com"))
        .unwrap_err();

    let DbError::InvalidProfile(message) = error else {
        panic!("expected an invalid profile");
    };
    assert!(message.contains("user and password fields"));
    assert!(!message.contains("secret"));
}

#[test]
fn refuses_a_password_over_plain_http() {
    let mut form = values("http://presto.example.com:8080");
    form.insert("password".to_string(), "hunter2".to_string());

    let error = PrestoDriver::new().build_config(&form).unwrap_err();

    let DbError::InvalidProfile(message) = error else {
        panic!("expected an invalid profile");
    };
    assert_eq!(
        message,
        "A password requires an https:// URL: a password sent over plain HTTP would travel unencrypted"
    );
    assert!(!message.contains("hunter2"));
}

#[test]
fn accepts_a_password_over_https_and_no_password_over_http() {
    let driver = PrestoDriver::new();
    let mut secure = values("https://presto.example.com");
    secure.insert("password".to_string(), "hunter2".to_string());
    assert!(driver.build_config(&secure).is_ok());

    let mut empty_password = values("http://localhost:8080");
    empty_password.insert("password".to_string(), String::new());
    assert!(driver.build_config(&empty_password).is_ok());
}

#[test]
fn rejects_missing_fields_and_bad_timeouts() {
    let driver = PrestoDriver::new();
    assert!(driver.build_config(&FormValues::new()).is_err());
    let mut no_user = values("http://localhost:8080");
    no_user.remove("user");
    assert!(driver.build_config(&no_user).is_err());

    for timeout in ["0", "soon", "2147483648"] {
        let mut form = values("http://localhost:8080");
        form.insert("request_timeout_seconds".to_string(), timeout.to_string());
        assert!(driver.build_config(&form).is_err(), "{timeout}");
    }
}
