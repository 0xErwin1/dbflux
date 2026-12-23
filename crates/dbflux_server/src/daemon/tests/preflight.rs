//! The refusal each gated driver reports before a profile is copied: what a
//! desktop asks through `DbDriver::daemon_egress_refusal`.

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, DbDriver, DbKind, InfluxVersion};

/// Strict refuses `refused` with the mode named and accepts `served`;
/// relaxed accepts both.
fn check(driver: &dyn DbDriver, refused: DbConfig, served: DbConfig) {
    let kind = driver.kind();
    let refused = ConnectionProfile::new("p", refused);
    let served = ConnectionProfile::new("p", served);

    let reason = driver
        .daemon_egress_refusal(&refused, DaemonEgressMode::Strict)
        .unwrap_or_else(|| panic!("{kind:?}: strict must refuse"));
    assert!(reason.contains("strict mode"), "{kind:?}: {reason}");
    assert_eq!(
        driver.daemon_egress_refusal(&served, DaemonEgressMode::Strict),
        None,
        "{kind:?}"
    );
    for profile in [&refused, &served] {
        assert_eq!(
            driver.daemon_egress_refusal(profile, DaemonEgressMode::Relaxed),
            None,
            "{kind:?}"
        );
    }
}

fn with_ssl_mode(mut config: DbConfig, mode: &str) -> DbConfig {
    if let DbConfig::Postgres { ssl_mode, .. }
    | DbConfig::MySQL { ssl_mode, .. }
    | DbConfig::SqlServer { ssl_mode, .. }
    | DbConfig::Redshift { ssl_mode, .. }
    | DbConfig::Redis { ssl_mode, .. } = &mut config
    {
        *ssl_mode = Some(mode.to_string());
    }
    config
}

#[cfg(all(
    feature = "postgres",
    feature = "mysql",
    feature = "mssql",
    feature = "redshift"
))]
#[test]
fn the_sql_drivers_refuse_an_unverified_mode_in_strict_only() {
    let postgres = dbflux_driver_postgres::PostgresDriver::new();
    check(
        &postgres,
        with_ssl_mode(DbConfig::default_postgres(), "disable"),
        with_ssl_mode(DbConfig::default_postgres(), "verify-full"),
    );
    let mysql = dbflux_driver_mysql::MysqlDriver::new(DbKind::MySQL);
    check(
        &mysql,
        with_ssl_mode(DbConfig::default_mysql(), "DISABLED"),
        with_ssl_mode(DbConfig::default_mysql(), "VERIFY_IDENTITY"),
    );
    let redshift = dbflux_driver_redshift::RedshiftDriver::new();
    check(
        &redshift,
        with_ssl_mode(DbConfig::default_redshift(), "disable"),
        with_ssl_mode(DbConfig::default_redshift(), "verify-full"),
    );

    let mssql = dbflux_driver_mssql::MssqlDriver::new();
    let [verified, trusting] = [false, true].map(|trust| {
        let mut config = DbConfig::default_sqlserver();
        if let DbConfig::SqlServer {
            ssl_mode,
            trust_server_certificate,
            ..
        } = &mut config
        {
            *ssl_mode = Some("required".to_string());
            *trust_server_certificate = trust;
        }
        config
    });
    check(&mssql, trusting, verified);
}

#[cfg(feature = "redis")]
#[test]
fn a_redis_cluster_and_mongodb_are_refused_in_strict_only() {
    let redis = dbflux_driver_redis::RedisDriver::new();
    let standalone = with_ssl_mode(DbConfig::default_redis(), "verify");
    let mut cluster = standalone.clone();
    if let DbConfig::Redis { topology, .. } = &mut cluster {
        *topology = Some("cluster".to_string());
    }
    check(&redis, cluster, standalone);

    let mongodb = dbflux_driver_mongodb::MongoDriver::new();
    let profile = ConnectionProfile::new("p", DbConfig::default_mongodb());
    let reason = mongodb
        .daemon_egress_refusal(&profile, DaemonEgressMode::Strict)
        .expect("no gate");
    assert!(reason.contains("strict mode"), "{reason}");
    assert_eq!(
        mongodb.daemon_egress_refusal(&profile, DaemonEgressMode::Relaxed),
        None
    );
}

#[cfg(all(
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
#[test]
fn the_aws_drivers_refuse_a_local_endpoint_in_strict_only() {
    let endpoints = ["http://127.0.0.1:4566", "https://service.example.com"];

    let [refused, served] = endpoints.map(|endpoint| DbConfig::DynamoDB {
        region: "us-east-1".to_string(),
        profile: None,
        endpoint: Some(endpoint.to_string()),
        table: None,
    });
    check(
        &dbflux_driver_dynamodb::DynamoDriver::new(),
        refused,
        served,
    );

    let [refused, served] = endpoints.map(|endpoint| DbConfig::CloudWatchLogs {
        region: "us-east-1".to_string(),
        profile: None,
        endpoint: Some(endpoint.to_string()),
    });
    check(
        &dbflux_driver_cloudwatch::CloudWatchDriver::new(),
        refused,
        served,
    );

    let [refused, served] = endpoints.map(|endpoint| DbConfig::S3 {
        region: "us-east-1".to_string(),
        profile: None,
        access_key_id: None,
        endpoint: Some(endpoint.to_string()),
        path_style: false,
    });
    check(&dbflux_driver_s3::S3Driver::new(), refused, served);

    let [refused, served] = endpoints.map(|endpoint| DbConfig::AwsSecrets {
        region: "us-east-1".to_string(),
        profile: None,
        access_key_id: None,
        endpoint: Some(endpoint.to_string()),
    });
    check(
        &dbflux_driver_aws_secrets::AwsSecretsDriver::new(),
        refused,
        served,
    );
}

#[cfg(all(
    feature = "clickhouse",
    feature = "influxdb",
    feature = "trino",
    feature = "presto",
    feature = "turso"
))]
#[test]
fn the_http_drivers_refuse_an_http_url_in_strict_only() {
    let urls = ["http://localhost:8080", "https://db.example.com:8443"];

    let [refused, served] = urls.map(|url| DbConfig::ClickHouse {
        url: url.to_string(),
        user: "u".to_string(),
        database: "d".to_string(),
        request_timeout_seconds: None,
    });
    check(
        &dbflux_driver_clickhouse::ClickHouseDriver::new(),
        refused,
        served,
    );

    let [refused, served] = urls.map(|url| DbConfig::InfluxDB {
        version: InfluxVersion::V2,
        url: url.to_string(),
        org: None,
        default_bucket: None,
        retention_policy: None,
        user: None,
        request_timeout_seconds: None,
    });
    check(
        &dbflux_driver_influxdb::InfluxDriver::new(),
        refused,
        served,
    );

    let [refused, served] = urls.map(|url| DbConfig::Trino {
        url: url.to_string(),
        user: "u".to_string(),
        catalog: None,
        schema: None,
        request_timeout_seconds: None,
    });
    check(&dbflux_driver_trino::TrinoDriver::new(), refused, served);

    let [refused, served] = urls.map(|url| DbConfig::Presto {
        url: url.to_string(),
        user: "u".to_string(),
        catalog: None,
        schema: None,
        request_timeout_seconds: None,
    });
    check(&dbflux_driver_presto::PrestoDriver::new(), refused, served);

    let [refused, served] = urls.map(|url| DbConfig::Turso {
        url: url.to_string(),
    });
    check(&dbflux_driver_turso::TursoDriver::new(), refused, served);
}
