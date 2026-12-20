use super::*;

fn form_values(pairs: &[(&str, &str)]) -> FormValues {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn form_field_ids() -> Vec<String> {
    AWS_SECRETS_FORM
        .tabs
        .iter()
        .flat_map(|tab| tab.sections.iter())
        .flat_map(|section| section.fields.iter())
        .map(|field| field.id.clone())
        .collect()
}

#[test]
fn metadata_declares_the_secret_store_category_and_capability() {
    assert_eq!(AWS_SECRETS_METADATA.id, "aws_secrets");
    assert_eq!(AWS_SECRETS_METADATA.category, DatabaseCategory::SecretStore);
    assert!(
        AWS_SECRETS_METADATA
            .capabilities
            .contains(DriverCapabilities::SECRET_STORE | DriverCapabilities::AUTHENTICATION)
    );
}

#[test]
fn form_declares_aws_fields_without_path_style() {
    assert_eq!(
        form_field_ids(),
        ["region", "profile", "access_key_id", "password", "endpoint"]
    );

    let profile = AWS_SECRETS_FORM
        .tabs
        .iter()
        .flat_map(|tab| tab.sections.iter())
        .flat_map(|section| section.fields.iter())
        .find(|field| field.id == "profile")
        .expect("profile field");
    assert_eq!(
        profile.kind,
        FormFieldKind::AuthProfileRef { provider_id: None }
    );
}

#[test]
fn build_config_requires_region() {
    let error = AwsSecretsDriver::new()
        .build_config(&form_values(&[]))
        .expect_err("region is required");

    match error {
        DbError::InvalidProfile(message) => assert!(message.to_lowercase().contains("region")),
        other => panic!("expected InvalidProfile, got {other:?}"),
    }
}

#[test]
fn build_config_rejects_a_profile_and_static_keys_together() {
    let error = AwsSecretsDriver::new()
        .build_config(&form_values(&[
            ("region", "us-east-1"),
            ("profile", "11111111-1111-1111-1111-111111111111"),
            ("access_key_id", "AKIAEXAMPLE"),
        ]))
        .expect_err("both credential sources must be rejected");

    match error {
        DbError::InvalidProfile(message) => {
            assert!(message.contains("Profile"), "{message}");
            assert!(message.contains("Access Key ID"), "{message}");
        }
        other => panic!("expected InvalidProfile, got {other:?}"),
    }
}

#[test]
fn build_config_then_extract_values_round_trips() {
    let driver = AwsSecretsDriver::new();
    let original = form_values(&[
        ("region", " eu-west-1 "),
        ("access_key_id", "AKIAROUNDTRIP"),
        ("endpoint", "http://localhost:4566"),
    ]);

    let config = driver.build_config(&original).expect("valid config");
    match &config {
        DbConfig::AwsSecrets {
            region,
            profile,
            access_key_id,
            endpoint,
        } => {
            assert_eq!(region, "eu-west-1");
            assert_eq!(profile, &None);
            assert_eq!(access_key_id.as_deref(), Some("AKIAROUNDTRIP"));
            assert_eq!(endpoint.as_deref(), Some("http://localhost:4566"));
        }
        other => panic!("expected DbConfig::AwsSecrets, got {other:?}"),
    }

    let extracted = driver.extract_values(&config);
    assert_eq!(
        extracted.get("region").map(String::as_str),
        Some("eu-west-1")
    );
    assert_eq!(extracted.get("profile").map(String::as_str), Some(""));
    assert_eq!(
        extracted.get("access_key_id").map(String::as_str),
        Some("AKIAROUNDTRIP")
    );
    assert_eq!(
        extracted.get("endpoint").map(String::as_str),
        Some("http://localhost:4566")
    );
}

#[test]
fn extract_values_ignores_other_configs() {
    let values = AwsSecretsDriver::new().extract_values(&DbConfig::default_s3());

    assert!(values.is_empty());
}

#[test]
fn profile_config_rejects_a_blank_region() {
    let error = profile_config(&DbConfig::AwsSecrets {
        region: "  ".to_string(),
        profile: None,
        access_key_id: None,
        endpoint: None,
    })
    .expect_err("blank region");

    assert!(matches!(error, DbError::InvalidProfile(_)));
}

fn secrets_config(region: &str) -> DbConfig {
    DbConfig::AwsSecrets {
        region: region.to_string(),
        profile: Some("11111111-1111-1111-1111-111111111111".to_string()),
        access_key_id: None,
        endpoint: Some("http://localhost:4566".to_string()),
    }
}

#[test]
fn metadata_advertises_the_region_switch() {
    assert!(
        AWS_SECRETS_METADATA
            .capabilities
            .contains(DriverCapabilities::REGION_SWITCH)
    );
}

#[test]
fn with_region_rewrites_only_the_region() {
    let config = secrets_config("us-east-1");

    let switched = AwsSecretsDriver::new()
        .with_region(&config, " eu-west-1 ")
        .expect("the aws secrets driver supports a region");

    match (&config, &switched) {
        (
            DbConfig::AwsSecrets {
                profile: before_profile,
                access_key_id: before_keys,
                endpoint: before_endpoint,
                ..
            },
            DbConfig::AwsSecrets {
                region,
                profile,
                access_key_id,
                endpoint,
            },
        ) => {
            assert_eq!(region, "eu-west-1");
            assert_eq!(profile, before_profile);
            assert_eq!(access_key_id, before_keys);
            assert_eq!(endpoint, before_endpoint);
        }
        other => panic!("expected two DbConfig::AwsSecrets, got {other:?}"),
    }
}

#[test]
fn with_region_refuses_an_empty_region() {
    let config = secrets_config("us-east-1");

    assert!(
        AwsSecretsDriver::new()
            .with_region(&config, "   ")
            .is_none()
    );
}

#[test]
fn with_region_ignores_another_drivers_config() {
    let config = DbConfig::default_s3();

    assert!(
        AwsSecretsDriver::new()
            .with_region(&config, "eu-west-1")
            .is_none()
    );
}

#[test]
fn region_names_come_back_sorted_trimmed_and_distinct() {
    let names = normalize_regions([
        "us-west-2".to_string(),
        " eu-west-1 ".to_string(),
        "us-west-2".to_string(),
        String::new(),
        "ap-south-1".to_string(),
    ]);

    assert_eq!(names, ["ap-south-1", "eu-west-1", "us-west-2"]);
}

#[test]
fn the_region_catalog_fetches_once_and_reuses_the_answer() {
    let catalog = RegionCatalog::new();
    let mut fetches = 0;

    for _ in 0..2 {
        let regions = catalog
            .regions(|| {
                fetches += 1;
                Ok(vec!["eu-west-1".to_string()])
            })
            .expect("regions");
        assert_eq!(regions, ["eu-west-1"]);
    }

    assert_eq!(fetches, 1);
}

#[test]
fn the_region_catalog_does_not_cache_a_failure() {
    let catalog = RegionCatalog::new();

    let failed = catalog.regions(|| {
        Err(DbError::PermissionDenied(dbflux_core::FormattedError::new(
            "denied",
        )))
    });
    assert!(failed.is_err());

    let regions = catalog
        .regions(|| Ok(vec!["eu-west-1".to_string()]))
        .expect("the retry reaches the provider");

    assert_eq!(regions, ["eu-west-1"]);
}

/// Two concurrent callers of a cold catalog share one fetch: the lock is held
/// from the cache check through the cache write, so the second caller waits
/// for the first one's answer instead of asking the provider again.
#[test]
fn concurrent_callers_of_a_cold_catalog_share_one_fetch() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let catalog = Arc::new(RegionCatalog::new());
    let fetches = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(std::sync::Barrier::new(2));

    let callers: Vec<_> = (0..2)
        .map(|_| {
            let catalog = catalog.clone();
            let fetches = fetches.clone();
            let start = start.clone();

            std::thread::spawn(move || {
                start.wait();
                catalog
                    .regions(|| {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_millis(50));
                        Ok(vec!["eu-west-1".to_string()])
                    })
                    .expect("regions")
            })
        })
        .collect();

    for caller in callers {
        let regions = caller.join().expect("caller thread");
        assert_eq!(regions, ["eu-west-1"]);
    }

    assert_eq!(fetches.load(Ordering::SeqCst), 1);
}

fn static_key_config(access_key_id: Option<&str>) -> DbConfig {
    DbConfig::AwsSecrets {
        region: "us-east-1".to_string(),
        profile: None,
        access_key_id: access_key_id.map(str::to_string),
        endpoint: Some("http://localhost:4566".to_string()),
    }
}

/// A profile that names an Access Key ID must not connect without its secret:
/// the SDK would build no static credentials and answer with whatever identity
/// the default chain finds.
#[test]
fn an_access_key_id_without_its_secret_is_refused() {
    let error = require_static_secret(&static_key_config(Some("AKIAEXAMPLE")), None)
        .expect_err("the secret access key is missing");

    match error {
        DbError::InvalidProfile(message) => {
            assert!(message.contains("Access Key ID"), "{message}");
            assert!(message.contains("secret access key"), "{message}");
        }
        other => panic!("expected InvalidProfile, got {other:?}"),
    }
}

#[test]
fn an_access_key_id_with_its_secret_passes_the_guard() {
    let secret = SecretString::from("secret".to_string());

    require_static_secret(&static_key_config(Some("AKIAEXAMPLE")), Some(&secret))
        .expect("the key is present");
}

/// The guard belongs to the secret-bearing path only: a profile without an
/// Access Key ID reaches the default credential chain on purpose.
#[test]
fn a_profile_without_static_keys_passes_the_guard_without_a_password() {
    require_static_secret(&static_key_config(None), None).expect("no static key to guard");

    require_static_secret(&DbConfig::default_s3(), None)
        .expect("another driver's config is not this driver's concern");
}

/// The guard runs on the path the connect pipeline and both switch paths use,
/// before any AWS call, so a profile that lost its stored secret fails with a
/// message instead of connecting as whatever identity the SDK finds.
#[test]
fn connecting_a_static_key_profile_without_its_secret_fails_before_any_aws_call() {
    let profile = ConnectionProfile::new_with_driver(
        "static-keys",
        DbKind::AwsSecrets,
        "builtin:aws_secrets",
        static_key_config(Some("AKIAEXAMPLE")),
    );

    let Err(error) = AwsSecretsDriver::new().connect_with_secrets(&profile, None, None) else {
        panic!("a static-key profile without its secret must not connect");
    };

    assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
}

/// A blank Access Key ID means "no static keys" everywhere else — `profile_config`
/// trims it away — so the guard must not treat it as a key that lost its secret.
#[test]
fn a_blank_access_key_id_counts_as_no_static_key() {
    require_static_secret(&static_key_config(Some("   ")), None)
        .expect("a blank id reaches the default credential chain");
}

mod strict_egress {
    use std::sync::Arc;

    use dbflux_aws::egress::{AwsEgress, STRICT_EGRESS_TLS_SETTING};
    use dbflux_core::{
        ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues,
        ProvidedStream, StreamDialer, TransportKind, TransportRoute,
    };

    use super::super::{
        AWS_SECRETS_METADATA, AwsSecretsDriver, AwsSecretsProfileConfig, load_sdk_config,
        profile_config,
    };
    use dbflux_core::secrecy::SecretString;

    struct NeverDialer;

    impl StreamDialer for NeverDialer {
        fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
            panic!("a profile that is refused must not use the hop");
        }

        fn route(&self) -> TransportRoute {
            TransportRoute {
                kind: TransportKind::Proxy,
                via: "test".to_string(),
            }
        }
    }

    fn profile(endpoint: Option<&str>, setting: Option<&str>) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new(
            "aws",
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: endpoint.map(str::to_string),
            },
        );
        if let Some(value) = setting {
            profile.connection_settings = Some(FormValues::from([(
                STRICT_EGRESS_TLS_SETTING.to_string(),
                value.to_string(),
            )]));
        }
        profile
    }

    fn message(error: DbError) -> String {
        assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
        error.to_string()
    }

    #[test]
    fn the_driver_advertises_the_provided_stream_transport_and_the_shared_gate() {
        assert!(
            AWS_SECRETS_METADATA
                .capabilities
                .contains(DriverCapabilities::PROVIDED_STREAM)
        );
        assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
    }

    #[test]
    fn a_strict_profile_refuses_a_plain_http_endpoint_on_every_connect_path() {
        let strict = profile(Some("http://localhost:4566"), Some("true"));
        let driver = AwsSecretsDriver::new();

        let direct = driver.connect_with_secrets(&strict, None, None).err();
        assert!(message(direct.expect("refused")).contains("https"));
        let tested = driver.test_connection(&strict).err();
        assert!(message(tested.expect("refused")).contains("https"));
        let routed = driver
            .connect_with_transport(&strict, None, None, Arc::new(NeverDialer))
            .err();
        assert!(message(routed.expect("refused")).contains("https"));
    }

    #[test]
    fn a_hop_makes_the_profile_strict_without_the_setting() {
        let routed = driver_connect_with_transport_on(&profile(Some("http://example.com"), None));
        assert!(message(routed).contains("https"));
    }

    fn driver_connect_with_transport_on(profile: &ConnectionProfile) -> DbError {
        AwsSecretsDriver::new()
            .connect_with_transport(profile, None, None, Arc::new(NeverDialer))
            .err()
            .expect("refused")
    }

    #[test]
    fn a_strict_profile_refuses_an_address_or_localhost_endpoint() {
        for endpoint in [
            "https://127.0.0.1:8000",
            "https://10.0.0.5",
            "https://169.254.169.254",
            "https://[::1]:8000",
            "https://localhost:4566",
        ] {
            let strict = profile(Some(endpoint), Some("true"));
            let error = AwsSecretsDriver::new()
                .connect_with_secrets(&strict, None, None)
                .err()
                .expect("refused");
            assert!(message(error).contains("DNS name"), "{endpoint}");
        }
    }

    #[test]
    fn a_malformed_gate_value_refuses_the_connection() {
        let error = AwsSecretsDriver::new()
            .connect_with_secrets(&profile(None, Some("yes")), None, None)
            .err()
            .expect("refused");
        let text = message(error);
        assert!(text.contains(STRICT_EGRESS_TLS_SETTING), "{text}");
    }

    /// Points the SDK's shared config at a test file for the life of the guard.
    /// The variables are process-wide, so the guard also serializes the tests.
    struct SharedConfig {
        _lock: std::sync::MutexGuard<'static, ()>,
        _directory: tempfile::TempDir,
        saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
    }

    const SHARED_CONFIG_VARIABLES: [&str; 6] = [
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_PROFILE",
        "AWS_ENDPOINT_URL",
    ];

    impl SharedConfig {
        #[expect(
            unsafe_code,
            reason = "test-only process environment, serialized by LOCK"
        )]
        fn new(config: &str) -> Self {
            static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
            let lock = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let directory = tempfile::tempdir().expect("temp dir");
            let config_path = directory.path().join("config");
            std::fs::write(&config_path, config).expect("config");
            let saved = SHARED_CONFIG_VARIABLES
                .iter()
                .map(|name| (*name, std::env::var_os(name)))
                .collect();
            // SAFETY: every test that reads these variables holds `LOCK`.
            unsafe {
                for name in SHARED_CONFIG_VARIABLES {
                    std::env::remove_var(name);
                }
                std::env::set_var("AWS_CONFIG_FILE", &config_path);
                std::env::set_var(
                    "AWS_SHARED_CREDENTIALS_FILE",
                    directory.path().join("no-credentials"),
                );
            }
            Self {
                _lock: lock,
                _directory: directory,
                saved,
            }
        }
    }

    impl Drop for SharedConfig {
        #[expect(
            unsafe_code,
            reason = "test-only process environment, serialized by LOCK"
        )]
        fn drop(&mut self) {
            // SAFETY: the lock is still held until this guard's fields drop.
            unsafe {
                for (name, value) in &self.saved {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }

    const RISKY_DEFAULT: &str = "[profile default]\ncredential_process = /bin/true\n";

    #[test]
    fn static_keys_skip_the_credential_process_check_under_strict_egress() {
        let _config = SharedConfig::new(RISKY_DEFAULT);
        let config = static_config();
        let secret = SecretString::from("secret".to_string());
        load_sdk_config(&config, Some(&secret), &AwsEgress::strict())
            .expect("static keys never read the default profile");
    }

    #[test]
    fn without_static_keys_a_credential_process_is_refused_under_strict_egress() {
        let _config = SharedConfig::new(RISKY_DEFAULT);
        let mut config = static_config();
        config.access_key_id = None;
        let error = load_sdk_config(&config, None, &AwsEgress::strict())
            .map(|_| ())
            .expect_err("refused");
        assert!(message(error).contains("credential_process"));

        let mut keyless = static_config();
        keyless.access_key_id = Some("AKIATEST".to_string());
        let error = load_sdk_config(&keyless, None, &AwsEgress::strict())
            .map(|_| ())
            .expect_err("refused");
        assert!(message(error).contains("credential_process"));
    }

    #[test]
    fn an_endpoint_in_the_shared_config_is_refused_even_with_static_keys() {
        let _config = SharedConfig::new(
            "[profile default]\ncredential_process = /bin/true\nendpoint_url = https://example.com\n",
        );
        let secret = SecretString::from("secret".to_string());
        let error = load_sdk_config(&static_config(), Some(&secret), &AwsEgress::strict())
            .map(|_| ())
            .expect_err("refused");
        assert!(message(error).contains("endpoint_url"));
    }

    fn static_config() -> AwsSecretsProfileConfig {
        AwsSecretsProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: Some("AKIATEST".to_string()),
            endpoint: None,
        }
    }

    #[test]
    fn without_the_gate_the_desktop_keeps_its_endpoints() {
        for setting in [None, Some("false")] {
            let desktop = profile(Some("http://localhost:4566"), setting);
            let egress = AwsEgress::from_profile(&desktop).expect("policy");
            assert!(!egress.is_strict());
            egress
                .check_endpoint(Some("http://localhost:4566"))
                .expect("the desktop accepts a local endpoint");
            let config = profile_config(&desktop.config).expect("config");
            load_sdk_config(&config, None, &egress)
                .expect("a desktop config loads for a local endpoint");
        }
    }
}
