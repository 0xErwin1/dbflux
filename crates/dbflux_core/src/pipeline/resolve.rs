//! Profile value resolution: resolves `value_refs` from a `ConnectionProfile`
//! and patches the effective `DbConfig` fields with the resolved values.

use secrecy::SecretString;

use crate::DbError;
use crate::connection::profile::{ConnectionProfile, DbConfig};
use crate::values::{CompositeValueResolver, ResolveContext, ResolvedValue, ValueRef};

use super::PipelineError;

/// Resolves all `value_refs` in a connection profile and returns a cloned
/// profile with patched config fields, plus the extracted password (if any).
pub async fn resolve_profile_values(
    profile: &ConnectionProfile,
    resolver: &CompositeValueResolver,
    ctx: &ResolveContext<'_>,
) -> Result<(ConnectionProfile, Option<SecretString>), PipelineError> {
    resolve_profile_values_observed(profile, resolver, ctx, None).await
}

/// [`resolve_profile_values`] that reports every ref that resolves, even when
/// a sibling ref fails and the call returns an error.
pub async fn resolve_profile_values_observed(
    profile: &ConnectionProfile,
    resolver: &CompositeValueResolver,
    ctx: &ResolveContext<'_>,
    observer: Option<&ResolvedValueObserver>,
) -> Result<(ConnectionProfile, Option<SecretString>), PipelineError> {
    if profile.value_refs.is_empty() {
        return Ok((profile.clone(), None));
    }

    let resolved = match observer {
        None => resolver.resolve_all(&profile.value_refs, ctx).await,
        Some(observer) => resolve_observed(profile, resolver, ctx, observer).await,
    }
    .map_err(PipelineError::resolve)?;

    let mut patched = profile.clone();
    let mut password: Option<SecretString> = None;

    for (field, value) in &resolved {
        if field == "password" {
            password = Some(SecretString::from(value.expose_secret().to_string()));
            continue;
        }

        if patch_access_kind_field(&mut patched, field, value) {
            continue;
        }

        patch_config_field(&mut patched.config, field, value);
    }

    Ok((patched, password))
}

/// Reports each ref as it resolves. Every ref is awaited to the end, so one
/// failure does not hide the values its siblings resolved; the first error
/// (in field order) is returned, tagged like `resolve_all` tags it.
async fn resolve_observed(
    profile: &ConnectionProfile,
    resolver: &CompositeValueResolver,
    ctx: &ResolveContext<'_>,
    observer: &ResolvedValueObserver,
) -> Result<std::collections::HashMap<String, ResolvedValue>, DbError> {
    let attempts = profile
        .value_refs
        .iter()
        .map(|(field, value_ref)| async move {
            let outcome = resolver.resolve(value_ref, ctx).await;
            if let Ok(value) = &outcome {
                observer(field, value_ref, value);
            }
            (field.clone(), outcome)
        });

    let mut resolved = std::collections::HashMap::new();
    let mut first_error = None;
    for (field, outcome) in futures::future::join_all(attempts).await {
        match outcome {
            Ok(value) => {
                resolved.insert(field, value);
            }
            Err(error) => {
                first_error.get_or_insert_with(|| {
                    DbError::value_resolution_failed(format!(
                        "Failed to resolve field '{field}': {error}"
                    ))
                });
            }
        }
    }

    match first_error {
        Some(error) => Err(error),
        None => Ok(resolved),
    }
}

/// Called with the field name, its ref and the value, as each value ref
/// resolves.
pub type ResolvedValueObserver =
    std::sync::Arc<dyn Fn(&str, &ValueRef, &ResolvedValue) + Send + Sync>;

/// Patches a single field in `ConnectionProfile::access_kind`.
///
/// Returns `true` when the field was handled by access-kind patching.
fn patch_access_kind_field(
    profile: &mut ConnectionProfile,
    field: &str,
    value: &ResolvedValue,
) -> bool {
    let Some(access_kind) = profile.access_kind.as_mut() else {
        return false;
    };

    let val = value.expose_secret();

    match access_kind {
        crate::access::AccessKind::Managed { params, .. } => match field {
            "ssm_instance_id" => {
                params.insert("instance_id".to_string(), val.to_string());
                true
            }
            "ssm_region" => {
                params.insert("region".to_string(), val.to_string());
                true
            }
            "ssm_remote_port" => {
                params.insert("remote_port".to_string(), val.to_string());
                true
            }
            _ => false,
        },
        _ => false,
    }
}

/// Patches a single field in the `DbConfig` variant with a resolved value.
/// Unknown fields are silently ignored (the pipeline may carry extra
/// metadata fields that don't map to config).
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn patch_config_field(config: &mut DbConfig, field: &str, value: &ResolvedValue) {
    let val = value.expose_secret();

    match config {
        DbConfig::Postgres {
            host,
            port,
            user,
            database,
            ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = val.to_string(),
            "database" => *database = val.to_string(),
            _ => {}
        },

        DbConfig::MySQL {
            host,
            port,
            user,
            database,
            ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = val.to_string(),
            "database" => *database = Some(val.to_string()),
            _ => {}
        },

        DbConfig::MongoDB {
            host,
            port,
            user,
            database,
            ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = Some(val.to_string()),
            "database" => *database = Some(val.to_string()),
            _ => {}
        },

        DbConfig::Redis {
            host, port, user, ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = Some(val.to_string()),
            _ => {}
        },

        DbConfig::SQLite { path, .. } => {
            if field == "path" {
                *path = val.into();
            }
        }

        DbConfig::DuckDB {
            path,
            ducklake_catalog,
            ducklake_data_path,
            init_sql,
        } => match field {
            "path" => *path = val.into(),
            "ducklake_catalog" => *ducklake_catalog = Some(val.to_string()),
            "ducklake_data_path" => *ducklake_data_path = Some(val.to_string()),
            "init_sql" => *init_sql = Some(val.to_string()),
            _ => {}
        },

        DbConfig::DynamoDB {
            region,
            profile,
            endpoint,
            table,
        } => match field {
            "region" => *region = val.to_string(),
            "profile" => *profile = Some(val.to_string()),
            "endpoint" => *endpoint = Some(val.to_string()),
            "table" => *table = Some(val.to_string()),
            _ => {}
        },

        DbConfig::CloudWatchLogs {
            region,
            profile,
            endpoint,
        } => match field {
            "region" => *region = val.to_string(),
            "profile" => *profile = Some(val.to_string()),
            "endpoint" => *endpoint = Some(val.to_string()),
            _ => {}
        },

        DbConfig::InfluxDB {
            url,
            org,
            default_bucket,
            retention_policy,
            ..
        } => match field {
            "url" => *url = val.to_string(),
            "org" => *org = Some(val.to_string()),
            "default_bucket" | "bucket_or_database" => {
                *default_bucket = if val.is_empty() {
                    None
                } else {
                    Some(val.to_string())
                }
            }
            "retention_policy" => *retention_policy = Some(val.to_string()),
            _ => {}
        },

        DbConfig::ClickHouse {
            url,
            user,
            database,
            request_timeout_seconds,
        } => match field {
            "url" => *url = val.to_string(),
            "user" => *user = val.to_string(),
            "database" => *database = val.to_string(),
            "request_timeout_seconds" => {
                if let Ok(timeout) = val.parse() {
                    *request_timeout_seconds = Some(timeout);
                }
            }
            _ => {}
        },

        DbConfig::Trino {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        }
        | DbConfig::Presto {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } => match field {
            "url" => *url = val.to_string(),
            "user" => *user = val.to_string(),
            "catalog" => *catalog = (!val.is_empty()).then(|| val.to_string()),
            "schema" => *schema = (!val.is_empty()).then(|| val.to_string()),
            "request_timeout_seconds" => {
                if let Ok(timeout) = val.parse() {
                    *request_timeout_seconds = Some(timeout);
                }
            }
            _ => {}
        },

        DbConfig::SqlServer {
            host,
            port,
            user,
            database,
            ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = val.to_string(),
            "database" => *database = Some(val.to_string()),
            _ => {}
        },

        DbConfig::Redshift {
            host,
            port,
            user,
            database,
            ..
        } => match field {
            "host" => *host = val.to_string(),
            "port" => {
                if let Ok(p) = val.parse() {
                    *port = p;
                }
            }
            "user" => *user = val.to_string(),
            "database" => *database = val.to_string(),
            _ => {}
        },

        DbConfig::S3 {
            region,
            profile,
            access_key_id,
            endpoint,
            path_style,
        } => match field {
            "region" => *region = val.to_string(),
            "profile" => *profile = Some(val.to_string()),
            "access_key_id" => *access_key_id = Some(val.to_string()),
            "endpoint" => *endpoint = Some(val.to_string()),
            "path_style" => *path_style = val == "true",
            _ => {}
        },

        DbConfig::AwsSecrets {
            region,
            profile,
            access_key_id,
            endpoint,
        } => match field {
            "region" => *region = val.to_string(),
            "profile" => *profile = Some(val.to_string()),
            "access_key_id" => *access_key_id = Some(val.to_string()),
            "endpoint" => *endpoint = Some(val.to_string()),
            _ => {}
        },

        DbConfig::Turso { url } => {
            if field == "url" {
                *url = val.to_string();
            }
        }

        DbConfig::External { values, .. } => {
            values.insert(field.to_string(), val.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::values::{ValueCache, ValueRef};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use crate::values::SecretProvider;
    use secrecy::ExposeSecret;

    struct StubSecretProvider;

    impl SecretProvider for StubSecretProvider {
        fn provider_id(&self) -> &'static str {
            "stub"
        }

        fn display_name(&self) -> &'static str {
            "Stub"
        }

        async fn get_secret(
            &self,
            locator: &str,
            _json_key: Option<&str>,
        ) -> Result<SecretString, crate::DbError> {
            Ok(SecretString::from(format!("resolved-{}", locator)))
        }
    }

    fn test_profile_with_refs(refs: HashMap<String, ValueRef>) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("test", DbConfig::default_postgres());
        profile.value_refs = refs;
        profile
    }

    fn test_resolver() -> CompositeValueResolver {
        let cache = Arc::new(ValueCache::new(Duration::from_secs(60)));
        let mut resolver = CompositeValueResolver::new(cache);
        resolver.register_secret_provider(Arc::new(StubSecretProvider));
        resolver
    }

    #[tokio::test]
    async fn observer_sees_resolved_refs_even_when_a_sibling_fails() {
        let mut refs = HashMap::new();
        refs.insert("host".to_string(), ValueRef::literal("db.internal"));
        refs.insert(
            "password".to_string(),
            ValueRef::env("DBFLUX_PIPELINE_TEST_KEY_THAT_IS_NOT_SET"),
        );
        let profile = test_profile_with_refs(refs);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observer: ResolvedValueObserver = {
            let seen = seen.clone();
            Arc::new(move |field, _, value| {
                seen.lock()
                    .unwrap()
                    .push((field.to_string(), value.expose_secret().to_string()));
            })
        };

        let error = resolve_profile_values_observed(
            &profile,
            &test_resolver(),
            &ResolveContext::default(),
            Some(&observer),
        )
        .await
        .expect_err("the environment variable is not set");

        assert_eq!(error.stage, "value_resolution");
        assert!(
            error
                .to_string()
                .contains("Failed to resolve field 'password'")
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec![("host".to_string(), "db.internal".to_string())]
        );
    }

    #[tokio::test]
    async fn resolve_empty_refs_returns_unchanged() {
        let profile = ConnectionProfile::new("test", DbConfig::default_postgres());
        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, password) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        assert!(password.is_none());

        match &patched.config {
            DbConfig::Postgres { host, .. } => assert_eq!(host, "localhost"),
            _ => panic!("expected Postgres"),
        }
    }

    #[tokio::test]
    async fn resolve_host_and_password() {
        let mut refs = HashMap::new();
        refs.insert("host".to_string(), ValueRef::literal("db.example.com"));
        refs.insert(
            "password".to_string(),
            ValueRef::secret("stub", "db-pass", None),
        );

        let profile = test_profile_with_refs(refs);
        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, password) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        match &patched.config {
            DbConfig::Postgres { host, .. } => assert_eq!(host, "db.example.com"),
            _ => panic!("expected Postgres"),
        }

        let pw = password.unwrap();
        assert_eq!(pw.expose_secret(), "resolved-db-pass");
    }

    #[tokio::test]
    async fn resolve_port_parses_as_number() {
        let mut refs = HashMap::new();
        refs.insert("port".to_string(), ValueRef::literal("5433"));

        let profile = test_profile_with_refs(refs);
        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, _) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        match &patched.config {
            DbConfig::Postgres { port, .. } => assert_eq!(*port, 5433),
            _ => panic!("expected Postgres"),
        }
    }

    #[tokio::test]
    async fn resolve_clickhouse_fields_and_password() {
        let mut refs = HashMap::new();
        refs.insert(
            "url".to_string(),
            ValueRef::literal("https://ch.example.com"),
        );
        refs.insert("user".to_string(), ValueRef::literal("analytics"));
        refs.insert("database".to_string(), ValueRef::literal("events"));
        refs.insert(
            "request_timeout_seconds".to_string(),
            ValueRef::literal("45"),
        );
        refs.insert(
            "password".to_string(),
            ValueRef::secret("stub", "clickhouse-pass", None),
        );

        let mut profile = ConnectionProfile::new("clickhouse", DbConfig::default_clickhouse());
        profile.value_refs = refs;
        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, password) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        let DbConfig::ClickHouse {
            url,
            user,
            database,
            request_timeout_seconds,
        } = patched.config
        else {
            panic!("expected ClickHouse");
        };
        assert_eq!(url, "https://ch.example.com");
        assert_eq!(user, "analytics");
        assert_eq!(database, "events");
        assert_eq!(request_timeout_seconds, Some(45));
        assert_eq!(
            password.unwrap().expose_secret(),
            "resolved-clickhouse-pass"
        );
    }

    #[tokio::test]
    async fn resolve_trino_fields_and_password() {
        let mut refs = HashMap::new();
        refs.insert(
            "url".to_string(),
            ValueRef::literal("https://trino.example.com"),
        );
        refs.insert("user".to_string(), ValueRef::literal("analytics"));
        refs.insert("catalog".to_string(), ValueRef::literal("hive"));
        refs.insert("schema".to_string(), ValueRef::literal("web"));
        refs.insert(
            "request_timeout_seconds".to_string(),
            ValueRef::literal("45"),
        );
        refs.insert(
            "password".to_string(),
            ValueRef::secret("stub", "trino-pass", None),
        );

        let mut profile = ConnectionProfile::new("trino", DbConfig::default_trino());
        profile.value_refs = refs;
        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, password) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        let DbConfig::Trino {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = patched.config
        else {
            panic!("expected Trino");
        };
        assert_eq!(url, "https://trino.example.com");
        assert_eq!(user, "analytics");
        assert_eq!(catalog.as_deref(), Some("hive"));
        assert_eq!(schema.as_deref(), Some("web"));
        assert_eq!(request_timeout_seconds, Some(45));
        assert_eq!(password.unwrap().expose_secret(), "resolved-trino-pass");
    }

    #[tokio::test]
    async fn resolve_presto_fields_and_password() {
        let mut value_references = HashMap::new();
        value_references.insert(
            "url".to_string(),
            ValueRef::literal("https://presto.example.com"),
        );
        value_references.insert("user".to_string(), ValueRef::literal("analytics"));
        value_references.insert("catalog".to_string(), ValueRef::literal("hive"));
        value_references.insert("schema".to_string(), ValueRef::literal("web"));
        value_references.insert(
            "request_timeout_seconds".to_string(),
            ValueRef::literal("45"),
        );
        value_references.insert(
            "password".to_string(),
            ValueRef::secret("stub", "presto-pass", None),
        );

        let mut profile = ConnectionProfile::new("presto", DbConfig::default_presto());
        profile.value_refs = value_references;
        let resolver = test_resolver();
        let resolve_context = ResolveContext::default();

        let (patched, password) = resolve_profile_values(&profile, &resolver, &resolve_context)
            .await
            .unwrap();

        let DbConfig::Presto {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = patched.config
        else {
            panic!("expected Presto");
        };
        assert_eq!(url, "https://presto.example.com");
        assert_eq!(user, "analytics");
        assert_eq!(catalog.as_deref(), Some("hive"));
        assert_eq!(schema.as_deref(), Some("web"));
        assert_eq!(request_timeout_seconds, Some(45));
        assert_eq!(password.unwrap().expose_secret(), "resolved-presto-pass");
    }

    #[tokio::test]
    async fn resolve_ssm_access_fields() {
        let mut refs = HashMap::new();
        refs.insert("ssm_instance_id".to_string(), ValueRef::literal("i-abc123"));
        refs.insert("ssm_region".to_string(), ValueRef::literal("us-east-1"));
        refs.insert("ssm_remote_port".to_string(), ValueRef::literal("15432"));

        let mut params = HashMap::new();
        params.insert("instance_id".to_string(), "i-old".to_string());
        params.insert("region".to_string(), "eu-west-1".to_string());
        params.insert("remote_port".to_string(), "5432".to_string());

        let mut profile = test_profile_with_refs(refs);
        profile.access_kind = Some(crate::access::AccessKind::Managed {
            provider: "aws-ssm".to_string(),
            params,
        });

        let resolver = test_resolver();
        let ctx = ResolveContext::default();

        let (patched, _) = resolve_profile_values(&profile, &resolver, &ctx)
            .await
            .unwrap();

        match patched.access_kind {
            Some(crate::access::AccessKind::Managed { provider, params }) => {
                assert_eq!(provider, "aws-ssm");
                assert_eq!(params["instance_id"], "i-abc123");
                assert_eq!(params["region"], "us-east-1");
                assert_eq!(params["remote_port"], "15432");
            }
            other => panic!("expected AccessKind::Managed, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn resolve_turso_url_without_exposing_the_password_in_config() {
        let mut profile = ConnectionProfile::new("turso", DbConfig::default_turso());
        profile.value_refs = HashMap::from([
            (
                "url".to_string(),
                ValueRef::literal("https://example.turso.io"),
            ),
            (
                "password".to_string(),
                ValueRef::secret("stub", "turso-token", None),
            ),
        ]);

        let (patched, password) =
            resolve_profile_values(&profile, &test_resolver(), &ResolveContext::default())
                .await
                .expect("resolve values");

        assert!(matches!(
            patched.config,
            DbConfig::Turso { ref url } if url == "https://example.turso.io"
        ));
        assert_eq!(
            password.expect("password").expose_secret(),
            "resolved-turso-token"
        );
        assert!(
            !serde_json::to_string(&patched.config)
                .expect("serialize config")
                .contains("resolved-turso-token")
        );
    }
}
