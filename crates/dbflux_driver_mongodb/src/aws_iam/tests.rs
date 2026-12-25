use super::*;
use crate::MongoDriver;
use dbflux_core::{DbDriver, FormValues};

const SRV: &str = "mongodb+srv://cluster.example.test/app?authMechanism=MONGODB-AWS&readPreference=secondaryPreferred";

fn fields(uri: &str) -> FormValues {
    [
        ("use_uri".into(), "true".into()),
        ("uri".into(), uri.into()),
    ]
    .into()
}

#[test]
fn only_iam_uris_block_a_lossy_switch_to_fields() {
    let driver = MongoDriver::new();
    for uri in [SRV, "mongodb://a,b/?AUTHMECHANISM=MONGODB%2DAWS&tls=true"] {
        assert_eq!(
            driver.uri_only_options(&fields(uri)),
            ["authMechanism=MONGODB-AWS"]
        );
    }
    assert!(
        driver
            .uri_only_options(&fields("mongodb://a/?appName=MONGODB-AWS"))
            .is_empty()
    );
}

#[cfg(not(feature = "aws"))]
#[test]
fn iam_requires_aws_support() {
    assert!(
        MongoDriver::new()
            .build_config(&fields(SRV))
            .unwrap_err()
            .to_string()
            .contains("AWS support")
    );
}

#[cfg(feature = "aws")]
#[test]
fn form_and_driver_reject_unverified_tls_and_uri_secrets_without_echoing_them() {
    let driver = MongoDriver::new();
    for uri in [
        "mongodb://a/?authMechanism=MONGODB-AWS",
        "mongodb://a,%2Ftmp%2Fmongo.sock/?authMechanism=MONGODB-AWS&tls=true",
        "mongodb+srv://a.example.test/?authMechanism=MONGODB-AWS&tls=false",
        "mongodb://a/?authMechanism=MONGODB-AWS&tlsInsecure=true",
        "mongodb://a/?authMechanism=MONGODB-AWS&tlsAllowInvalidCertificates=true",
        "mongodb://a/?authMechanism=MONGODB-AWS&tls=true&tlsAllowInvalidHostnames=true",
        "mongodb://a/?authMechanism=MONGODB-AWS&tls=true&authSource=admin",
        "mongodb://a/?authMechanism=MONGODB-AWS&tls=true&authMechanismProperties=AWS_SESSION_TOKEN:test-secret",
        "mongodb://:test-secret@a/?authMechanism=MONGODB-AWS&tls=true",
        "mongodb://key:test-secret@a/?authMechanism=MONGODB-AWS&tls=true",
    ] {
        let err = driver.build_config(&fields(uri)).unwrap_err();
        assert!(!err.to_string().contains("test-secret"));
        assert!(parse(uri, None).is_err());
    }
}

#[cfg(feature = "aws")]
#[test]
fn profile_round_trip_retains_iam_and_drops_stale_password_references() {
    use mongodb::options::ReadPreference;
    let driver = MongoDriver::new();
    let mut profile = ConnectionProfile::new("test", driver.build_config(&fields(SRV)).unwrap());
    profile.save_password = true;
    profile.value_refs.insert(
        "password".into(),
        dbflux_core::ValueRef::Env {
            key: "OLD_PASSWORD".into(),
        },
    );
    driver.apply_profile_flags(&mut profile, &fields(SRV));
    assert!(!profile.save_password && !profile.value_refs.contains_key("password"));
    let persisted = serde_json::to_string(&profile).unwrap();
    let loaded: ConnectionProfile = serde_json::from_str(&persisted).unwrap();
    assert!(driver.generated_password(&loaded).is_some());
    let parsed = parse(
        &driver.extract_profile_values(&loaded)["uri"],
        Some(&loaded),
    )
    .unwrap();
    assert!(matches!(
        parsed.read_preference,
        Some(ReadPreference::SecondaryPreferred { .. })
    ));
    let credential = parsed.credential.unwrap();
    assert_eq!(credential.source.as_deref(), Some("$external"));
    assert!(credential.aws_credential_provider.is_none());
    assert_eq!(
        MongoIam.remote_endpoint(&loaded).unwrap(),
        ("cluster.example.test".into(), 27017)
    );
}

#[cfg(feature = "aws")]
#[test]
fn named_identity_is_required_at_connect_and_tunnels_fail_closed() {
    let uri = "mongodb://seed:27018,peer:27019/app?authMechanism=MONGODB-AWS&tls=true";
    let mut profile = ConnectionProfile::new(
        "test",
        MongoDriver::new().build_config(&fields(uri)).unwrap(),
    );
    let mut auth = AuthProfile::new(
        "Display name",
        "aws-sso",
        [("profile_name".into(), "reader".into())].into(),
    );
    profile.auth_profile_id = Some(auth.id);
    assert!(parse(uri, Some(&profile)).is_err());
    assert!(MongoIam.bind_auth_profile(&mut profile, None, &[]).is_err());
    assert!(
        MongoIam
            .bind_auth_profile(&mut profile, Some(&auth), &[])
            .unwrap()
            .is_none()
    );
    assert_eq!(profile.runtime.auth_parameters["profile_name"], "reader");
    let options = mongodb::options::ClientOptions::parse(parse(uri, Some(&profile)).unwrap())
        .run()
        .unwrap();
    assert_eq!(options.hosts.len(), 2);
    assert!(
        options
            .credential
            .unwrap()
            .aws_credential_provider
            .is_some()
    );
    assert_eq!(
        MongoIam.remote_endpoint(&profile).unwrap(),
        ("seed".into(), 27018)
    );
    auth.enabled = false;
    assert!(
        MongoIam
            .bind_auth_profile(&mut profile, Some(&auth), &[])
            .is_err()
    );
    profile.access_kind = Some(AccessKind::Managed {
        provider: "aws-ssm".into(),
        params: Default::default(),
    });
    assert!(MongoIam.remote_endpoint(&profile).is_err());
    assert!(parse(uri, Some(&profile)).is_err());
}

#[cfg(feature = "aws")]
const CHILD_PROCESS: &str = "DBFLUX_MONGODB_TEST_CHILD";

/// Runs `test` again in a child process with `environment` and no other AWS
/// variable, so that the process-wide daemon flag stays out of this one.
#[cfg(feature = "aws")]
fn in_a_child_process(test: &str, environment: &[(&str, &std::path::Path)]) {
    let executable = std::env::current_exe().expect("this test binary");
    let mut command = std::process::Command::new(executable);
    command.args([test, "--exact", "--nocapture"]);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AWS_") {
            command.env_remove(name);
        }
    }
    command
        .env(CHILD_PROCESS, "1")
        .env("AWS_EC2_METADATA_DISABLED", "true");
    command.envs(environment.iter().copied());
    let output = command.output().expect("the child process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "aws")]
#[test]
fn a_daemon_never_leaves_mongodb_iam_to_the_sdk_default_loader() {
    use aws_credential_types::provider::ProvideCredentials;

    const NAME: &str =
        "aws_iam::tests::a_daemon_never_leaves_mongodb_iam_to_the_sdk_default_loader";
    if std::env::var_os(CHILD_PROCESS).is_none() {
        let scratch = tempfile::tempdir().expect("scratch directory");
        let marker = scratch.path().join("ran");
        let config = scratch.path().join("config");
        std::fs::write(
            &config,
            format!(
                "[default]\ncredential_process = touch {}\n",
                marker.display()
            ),
        )
        .expect("write the shared config");
        let credentials = scratch.path().join("credentials");
        in_a_child_process(
            NAME,
            &[
                ("HOME", scratch.path()),
                ("AWS_CONFIG_FILE", &config),
                ("AWS_SHARED_CREDENTIALS_FILE", &credentials),
            ],
        );
        assert!(!marker.exists(), "credential_process must never run");
        return;
    }

    let driver = MongoDriver::new();
    let profile = ConnectionProfile::new("iam", driver.build_config(&fields(SRV)).unwrap());
    let desktop = parse(SRV, Some(&profile)).unwrap();
    assert!(
        desktop
            .credential
            .unwrap()
            .aws_credential_provider
            .is_none(),
        "the desktop keeps the driver's default chain"
    );

    dbflux_aws::egress::enter_daemon_mode();
    let parsed = parse(SRV, Some(&profile)).unwrap();
    let provider = parsed
        .credential
        .unwrap()
        .aws_credential_provider
        .expect("no provider: the driver would call aws_config::load_defaults");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let error = runtime
        .block_on(provider.provide_credentials())
        .expect_err("a credential_process is refused in a daemon");
    let chain = format!("{error:?}");
    assert!(chain.contains("credential_process"), "{chain}");
}

#[test]
fn import_lists_uris_and_hosts_that_use_this_machine_s_credentials() {
    let driver = MongoDriver::new();
    let listed = |field: &str, value: &str| {
        let values = FormValues::from([(field.to_string(), value.to_string())]);
        driver
            .imported_local_access(&values)
            .into_iter()
            .map(|(field, _)| field)
            .collect::<Vec<_>>()
    };

    for uri in [
        SRV,
        "mongodb://h/?AUTHMECHANISM=MONGODB%2DAWS&tls=true",
        "mongodb://h/?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:k8s",
        "mongodb://u@h/?authMechanism=GSSAPI",
        "not a uri authMechanism=MONGODB%2DAWS",
    ] {
        assert_eq!(listed("uri", uri), ["uri"], "{uri}");
    }
    for uri in [
        "mongodb://u@h/d",
        "mongodb://h/?tls=true&tlsCertificateKeyFile=/tmp/k.pem",
        "mongodb://u@h/?authMechanism=SCRAM-SHA-256",
        "mongodb://u@h/?authMechanism=MONGODB-X509",
    ] {
        assert!(listed("uri", uri).is_empty(), "{uri}");
    }
    assert_eq!(listed("host", "h/?authMechanism=MONGODB-AWS&x="), ["host"]);
    assert!(listed("host", "db.example").is_empty());
}
