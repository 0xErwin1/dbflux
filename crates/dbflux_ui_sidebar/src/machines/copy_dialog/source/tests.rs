use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbError, DriverCapabilities, SecretStore, ValueRef,
};
use dbflux_ipc::daemon_socket::OperatorOp;
use dbflux_machine_link::{DriverSupport, build_copy_op};

use super::*;

#[derive(Default)]
struct MemoryKeyring(Mutex<HashMap<String, String>>);

impl MemoryKeyring {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SecretStore for MemoryKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .entries()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        self.entries()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.entries().remove(secret_ref);
        Ok(())
    }
}

fn postgres() -> ConnectionProfile {
    ConnectionProfile::new(
        "shop-pg",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.test".to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "shop".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    )
}

fn gathered(profile: ConnectionProfile, keyring: Keyring, saved: bool) -> Gathered {
    let password_ref = saved.then(|| profile.secret_ref());
    Gathered {
        keyring,
        password_ref,
        remembered_password: None,
        tunnel_ref: None,
        proxy_ref: None,
        tunnel_host: None,
        connection: None,
        source: CopySource {
            profile,
            driver_label: "PostgreSQL".to_string(),
            server_version: None,
            driver_support: DriverSupport::Served,
            auth_profile_name: None,
            ssh_tunnel: None,
            proxy: None,
            hooks: HookCounts::default(),
            has_password: false,
            has_tunnel_secret: false,
            has_proxy_secret: false,
            recorded_bastion_key: None,
            file_problems: Vec::new(),
            server_local_files: Vec::new(),
        },
    }
}

fn keyring_with(entries: &[(String, &str)]) -> Keyring {
    let keyring = MemoryKeyring::default();
    for (key, value) in entries {
        keyring
            .set(key, &SecretString::from((*value).to_string()))
            .expect("the memory keyring stores it");
    }
    Arc::new(RwLock::new(Box::new(keyring)))
}

fn sent_fields(source: &CopySource, secrets: CopySecrets) -> Vec<(String, String)> {
    let OperatorOp::CopyProfile { secrets, .. } =
        build_copy_op(source, "shop-eu", secrets).expect("the copy builds")
    else {
        panic!("a copy request");
    };
    secrets
        .iter()
        .map(|entry| (entry.field.clone(), entry.value.expose().to_string()))
        .collect()
}

#[test]
fn a_password_saved_in_the_keyring_is_read_listed_and_sent_as_the_password_entry() {
    let mut profile = postgres();
    profile.save_password = true;
    let keyring = keyring_with(&[(profile.secret_ref(), "hunter2")]);

    let (source, secrets, _) = gathered(profile, keyring, true).resolve();

    assert!(source.has_password);
    assert!(source.preview().password, "the Password row is listed");
    assert_eq!(
        sent_fields(&source, secrets),
        [("password".to_string(), "hunter2".to_string())]
    );
}

#[test]
fn a_profile_that_saves_no_password_sends_none_and_lists_no_password_row() {
    let mut profile = postgres();
    profile.save_password = false;
    let keyring = keyring_with(&[(profile.secret_ref(), "left-over")]);

    let (source, secrets, _) = gathered(profile, keyring, false).resolve();

    assert!(!source.has_password);
    assert!(!source.preview().password);
    assert!(sent_fields(&source, secrets).is_empty());
}

#[test]
fn a_password_typed_for_this_session_travels_when_nothing_is_saved() {
    let mut pending = gathered(postgres(), keyring_with(&[]), false);
    pending.remembered_password = Some(SecretString::from("session-value".to_string()));

    let (source, secrets, _) = pending.resolve();

    assert!(source.has_password);
    assert_eq!(
        sent_fields(&source, secrets),
        [("password".to_string(), "session-value".to_string())]
    );
}

#[test]
fn a_literal_password_value_travels_without_the_keyring() {
    let mut profile = postgres();
    profile.value_refs = HashMap::from([(
        "password".to_string(),
        ValueRef::Literal {
            value: "literal-value".to_string(),
        },
    )]);

    let (source, secrets, _) = gathered(profile, keyring_with(&[]), false).resolve();

    assert!(source.has_password);
    assert_eq!(
        sent_fields(&source, secrets),
        [("password".to_string(), "literal-value".to_string())]
    );
}

#[test]
fn a_driver_without_a_provided_stream_is_unserved_and_names_the_drivers_that_are() {
    let plain = DriverCapabilities::empty();
    let streamed = DriverCapabilities::PROVIDED_STREAM;

    let support = support_of(
        Some(plain),
        [
            (streamed, "PostgreSQL".to_string()),
            (plain, "SQLite".to_string()),
            (streamed, "MySQL".to_string()),
            (streamed, "PostgreSQL".to_string()),
        ]
        .into_iter(),
    );

    assert_eq!(
        support,
        DriverSupport::Unserved {
            served: vec!["MySQL".to_string(), "PostgreSQL".to_string()],
        }
    );
}

#[test]
fn a_driver_with_a_provided_stream_or_unknown_to_this_build_is_left_to_the_machine() {
    let streamed = DriverCapabilities::PROVIDED_STREAM;

    assert_eq!(
        support_of(Some(streamed), std::iter::empty()),
        DriverSupport::Served
    );
    assert_eq!(support_of(None, std::iter::empty()), DriverSupport::Served);
}

#[test]
fn the_version_is_the_first_number_of_whatever_the_server_answers() {
    for (answer, version) in [
        (
            "PostgreSQL 16.2 (Debian 16.2-1) on x86_64-pc-linux-gnu",
            "16.2",
        ),
        ("8.0.36", "8.0.36"),
        ("redis_version:7.2.4", "7.2.4"),
        ("Microsoft SQL Server 2022 (RTM) - 16.0.1000.6", "2022"),
    ] {
        assert_eq!(
            extract_version(answer).as_deref(),
            Some(version),
            "{answer}"
        );
    }
    assert_eq!(extract_version("unknown"), None);
    assert_eq!(extract_version(""), None);
}

fn with_files(profile: &mut ConnectionProfile, files: &[(dbflux_core::CarriedFileKind, &str)]) {
    for (kind, path) in files {
        assert!(
            profile
                .config
                .set_carried_file_path(*kind, Some((*path).to_string()))
        );
    }
}

#[test]
fn the_files_a_connection_names_are_read_listed_and_sent_by_kind() {
    use dbflux_core::CarriedFileKind;

    let directory = tempfile::tempdir().expect("scratch");
    let root = directory.path().join("root");
    let client = directory.path().join("client");
    let pem =
        |label: &str| format!("-----BEGIN {label}-----\nMIIBplanted\n-----END {label}-----\n");
    std::fs::write(&root, pem("CERTIFICATE")).expect("write");
    std::fs::write(&client, pem("PRIVATE KEY")).expect("write");
    let mut profile = postgres();
    with_files(
        &mut profile,
        &[
            (CarriedFileKind::TlsRootCa, root.to_str().expect("utf-8")),
            (
                CarriedFileKind::TlsClientKey,
                client.to_str().expect("utf-8"),
            ),
        ],
    );

    let (source, secrets, _) = gathered(profile, keyring_with(&[]), false).resolve();

    assert!(source.file_problems.is_empty());
    let preview = source.preview();
    assert_eq!(preview.files.len(), 2, "both files are listed");
    let sent = sent_fields(&source, secrets);
    let names: Vec<&str> = sent.iter().map(|(field, _)| field.as_str()).collect();
    assert_eq!(names, ["tls_client_key", "tls_root_ca"]);
    assert!(sent.iter().all(|(_, value)| value.contains("-----BEGIN ")));
}

#[test]
fn a_file_that_cannot_be_read_blocks_the_copy_and_no_other_file_is_kept() {
    use dbflux_core::CarriedFileKind;

    let directory = tempfile::tempdir().expect("scratch");
    let root = directory.path().join("root");
    std::fs::write(
        &root,
        "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n",
    )
    .expect("write");
    let absent = directory.path().join("absent");
    let mut profile = postgres();
    with_files(
        &mut profile,
        &[
            (CarriedFileKind::TlsRootCa, root.to_str().expect("utf-8")),
            (
                CarriedFileKind::TlsClientKey,
                absent.to_str().expect("utf-8"),
            ),
        ],
    );

    let (source, secrets, _) = gathered(profile, keyring_with(&[]), false).resolve();

    assert_eq!(source.file_problems.len(), 1);
    assert!(!source.preview().can_copy());
    let read: Vec<_> = secrets.files.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(
        read,
        [CarriedFileKind::TlsRootCa],
        "kept for a switch to the machine's own file"
    );
}

struct VersionConnection {
    metadata: dbflux_core::DriverMetadata,
    unaudited_on: Option<&'static str>,
}

impl dbflux_core::Connection for VersionConnection {
    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        &self.metadata
    }

    fn ping(&self) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }

    fn execute(
        &self,
        _request: &dbflux_core::QueryRequest,
    ) -> Result<dbflux_core::QueryResult, dbflux_core::DbError> {
        let mut result = dbflux_core::QueryResult::empty();
        result.rows = vec![vec![dbflux_core::Value::Text(
            "PostgreSQL 16.2 (Debian)".to_string(),
        )]];
        if let Some(machine) = self.unaudited_on {
            result.set_audit_gap(Some(dbflux_core::AuditGap {
                machine: machine.to_string(),
                detail: "not written".to_string(),
            }));
        }
        Ok(result)
    }

    fn cancel(&self, _handle: &dbflux_core::QueryHandle) -> Result<(), dbflux_core::DbError> {
        Ok(())
    }

    fn schema(&self) -> Result<dbflux_core::SchemaSnapshot, dbflux_core::DbError> {
        Ok(dbflux_core::SchemaSnapshot::default())
    }

    fn kind(&self) -> dbflux_core::DbKind {
        dbflux_core::DbKind::Postgres
    }

    fn schema_loading_strategy(&self) -> dbflux_core::SchemaLoadingStrategy {
        dbflux_core::SchemaLoadingStrategy::SingleDatabase
    }

    fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }

    fn version_query(&self) -> Result<&'static str, dbflux_core::DbError> {
        Ok("SELECT version()")
    }
}

fn version_connection(unaudited_on: Option<&'static str>) -> VersionConnection {
    VersionConnection {
        metadata: dbflux_core::DriverMetadataBuilder::new(
            "postgres",
            "PostgreSQL",
            dbflux_core::DatabaseCategory::Relational,
            dbflux_core::QueryLanguage::Sql,
        )
        .build(),
        unaudited_on,
    }
}

#[test]
fn a_version_read_a_machine_could_not_audit_hands_the_gap_back_with_the_version() {
    let (version, gap) = read_server_version(&version_connection(Some("vps-agents")));

    assert_eq!(version.as_deref(), Some("16.2"));
    assert_eq!(
        gap,
        Some(dbflux_core::AuditGap {
            machine: "vps-agents".to_string(),
            detail: "not written".to_string(),
        })
    );
}

#[test]
fn an_audited_version_read_hands_back_no_gap() {
    let (version, gap) = read_server_version(&version_connection(None));

    assert_eq!(version.as_deref(), Some("16.2"));
    assert_eq!(gap, None);
}

#[test]
fn the_gap_of_the_version_read_travels_with_what_the_copy_gathered() {
    let mut pending = gathered(postgres(), keyring_with(&[]), false);
    pending.connection = Some(Arc::new(version_connection(Some("vps-agents"))));

    let (source, _carried, gaps) = pending.resolve();

    assert_eq!(source.server_version.as_deref(), Some("16.2"));
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].machine, "vps-agents");
}
