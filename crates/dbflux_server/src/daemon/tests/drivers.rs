//! The server registers every driver it is built with.

// Compared only in a build with every driver the manifest enables by default.
#![cfg(all(
    feature = "postgres",
    feature = "mysql",
    feature = "mongodb",
    feature = "redis",
    feature = "dynamodb",
    feature = "cloudwatch",
    feature = "influxdb",
    feature = "mssql",
    feature = "redshift",
    feature = "clickhouse",
    feature = "trino",
    feature = "presto",
    feature = "turso",
    feature = "s3",
    feature = "aws_secrets"
))]

/// The default features that are not a driver.
const NOT_DRIVERS: &[&str] = &["aws", "mcp", "telemetry"];

#[test]
fn every_driver_the_server_is_built_with_is_registered() {
    let manifest: toml::Table = include_str!("../../../Cargo.toml")
        .parse()
        .expect("the server's manifest");
    let built_with = manifest["features"]["default"]
        .as_array()
        .expect("the default features")
        .iter()
        .map(|feature| feature.as_str().expect("a feature name"))
        .filter(|feature| !NOT_DRIVERS.contains(feature))
        // The MySQL feature builds one driver that serves two ids.
        .flat_map(|feature| match feature {
            "mysql" => vec!["mysql", "mariadb"],
            other => vec![other],
        });

    let registered = dbflux_app::AppState::build_builtin_drivers();
    let missing: Vec<&str> = built_with
        .filter(|driver| !registered.contains_key(*driver))
        .collect();

    assert!(
        missing.is_empty(),
        "the server is built with {missing:?} and does not register them: add each to \
         `AppState::build_builtin_drivers` in dbflux_app"
    );
}
