use std::time::{Duration, Instant};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, GenericImage, ImageExt};

/// Google's pull-through mirror of Docker Hub.
///
/// CI runners share NAT'd addresses, so anonymous Docker Hub pulls hit the
/// per-IP rate limit and abort mid-stream — the failure the workflow's
/// serialised pre-pull step exists to work around. The mirror has no such
/// limit and needs no credentials, which also keeps it working for pull
/// requests from forks, where secrets are unavailable.
const MIRROR: &str = "mirror.gcr.io";

/// A Docker Hub image, pulled from [`MIRROR`] instead.
///
/// Official images live under `library/` on the mirror, which is implicit on
/// Docker Hub: `postgres` is `library/postgres` here. A name that already
/// carries an organisation keeps it.
///
/// The image names passed here must stay in step with the pre-pull list in
/// `.github/workflows/tests.yml`; `pre_pull_list_covers_every_mirrored_image`
/// below fails the build when they drift apart.
fn hub_image(image: &str, tag: &str) -> GenericImage {
    let name = if image.contains('/') {
        format!("{MIRROR}/{image}")
    } else {
        format!("{MIRROR}/library/{image}")
    };

    GenericImage::new(name, tag.to_string())
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_postgres_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("postgres", "16")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stdout(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres");

    let container = image.start().expect("failed to start postgres container");
    let port = container
        .get_host_port_ipv4(5432)
        .expect("failed to get postgres host port");
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");

    run(url)
}

/// Starts a throwaway PostgreSQL 16 container that authenticates with `trust`
/// (no password at all) and returns its host port.
///
/// `POSTGRES_USER` doubles as the superuser name and the default database, so
/// a deliberately different database name (`testdb`) makes a swallowed
/// `dbname=` connection parameter observable instead of silently falling back
/// to the user name.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_trust_postgres_port<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(u16) -> Result<T, E>,
{
    let image = hub_image("postgres", "16")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stdout(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "testuser")
        .with_env_var("POSTGRES_DB", "testdb")
        .with_env_var("POSTGRES_HOST_AUTH_METHOD", "trust");

    let container = image.start().expect("failed to start postgres container");
    let port = container
        .get_host_port_ipv4(5432)
        .expect("failed to get postgres host port");

    run(port)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_pgvector_postgres_16_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("pgvector/pgvector", "0.8.0-pg16")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stdout(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres");

    let container = image
        .start()
        .expect("failed to start pgvector postgres container");
    let port = container
        .get_host_port_ipv4(5432)
        .expect("failed to get pgvector postgres host port");
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");

    run(url)
}

pub fn with_mysql_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    with_mysql_image_url(hub_image("mysql", "8.4"), run)
}

/// MySQL 5.7 predates `information_schema` tables such as `CHECK_CONSTRAINTS`,
/// so it covers the fallbacks the driver keeps for older servers.
pub fn with_mysql_57_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    with_mysql_image_url(hub_image("mysql", "5.7"), run)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
fn with_mysql_image_url<T, E, F>(image: GenericImage, run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = image
        .with_exposed_port(ContainerPort::Tcp(3306))
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_env_var("MYSQL_ROOT_PASSWORD", "root")
        .with_env_var("MYSQL_DATABASE", "testdb");

    let container = image.start().expect("failed to start mysql container");
    let port = container
        .get_host_port_ipv4(3306)
        .expect("failed to get mysql host port");
    let url = format!("mysql://root:root@127.0.0.1:{port}/testdb");

    run(url)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_mongodb_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("mongo", "7")
        .with_exposed_port(ContainerPort::Tcp(27017))
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"));

    let container = image.start().expect("failed to start mongo container");
    let port = container
        .get_host_port_ipv4(27017)
        .expect("failed to get mongo host port");
    let url = format!("mongodb://127.0.0.1:{port}/testdb");

    run(url)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_redis_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("redis", "7")
        .with_exposed_port(ContainerPort::Tcp(6379))
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"));

    let container = image.start().expect("failed to start redis container");
    let port = container
        .get_host_port_ipv4(6379)
        .expect("failed to get redis host port");
    let url = format!("redis://127.0.0.1:{port}/0");

    run(url)
}

/// Like [`with_redis_url`], but also hands `run` a reference to the running
/// container so it can `exec` into it (e.g. to `cat` a file written inside
/// the container's filesystem).
///
/// Prefer this over a host bind mount for reading files Redis writes (such
/// as `dump.rdb`): the official `redis` image declares `/data` as an
/// anonymous `VOLUME`, and a rootless container runtime maps that volume's
/// ownership to a subordinate UID/GID range that the host user does not
/// necessarily have configured, causing bind-mount and direct-volume access
/// to fail with a "potentially insufficient UIDs or GIDs" error. `docker
/// exec`/`podman exec` runs as a process inside the container's own user
/// namespace and has no such requirement.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_redis_container<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String, &Container<GenericImage>) -> Result<T, E>,
{
    let image = hub_image("redis", "7")
        .with_exposed_port(ContainerPort::Tcp(6379))
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"));

    let container = image.start().expect("failed to start redis container");
    let port = container
        .get_host_port_ipv4(6379)
        .expect("failed to get redis host port");
    let url = format!("redis://127.0.0.1:{port}/0");

    run(url, &container)
}

/// Host TCP ports of the six nodes (3 masters + 3 replicas) started by the
/// `grokzen/redis-cluster` all-in-one image.
pub const REDIS_CLUSTER_PORTS: [u16; 6] = [7000, 7001, 7002, 7003, 7004, 7005];

/// Spin up a six-node Redis Cluster via the `grokzen/redis-cluster`
/// all-in-one image and pass the per-node connection URLs
/// (`redis://127.0.0.1:<port>/0`, ordered by `REDIS_CLUSTER_PORTS`) to `run`.
///
/// # Port mapping
///
/// A Redis Cluster client does not stay pinned to the node it dialed: it
/// reads `CLUSTER SLOTS`/`CLUSTER SHARDS` and routes every command to
/// whatever address each master advertises there. Under testcontainers'
/// usual random host-port mapping, that reply would carry the container's
/// *internal* ports, which are unreachable from the host the moment the
/// client starts following slot ranges instead of the seed address the test
/// dialed in on.
///
/// This is worked around the way the image's own docs recommend: `IP=0.0.0.0`
/// makes every node advertise `0.0.0.0` (which the OS resolves back to
/// loopback on connect), and each container port is mapped 1:1 onto the same
/// host port via `with_mapped_port` so a client dialing `0.0.0.0:<port>`
/// lands on the right node through the identical published mapping. This
/// means ports 7000-7005 must be free on the host — acceptable on a CI
/// runner, but it can collide with a Redis Cluster already running locally.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup is a hard test-infrastructure failure that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_redis_cluster_urls<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(Vec<String>) -> Result<T, E>,
{
    // Docker Hub directly, not the mirror: mirror.gcr.io does not carry this
    // repository (every tag 404s there, while Docker Hub serves them). It is
    // therefore the one anonymous Hub pull left, and the least maintained
    // image in the suite — a personal account, last pushed in 2024. Replacing
    // it is its own change: the all-in-one layout, the fixed 7000-7005 ports
    // and the IP=0.0.0.0 contract below are specific to this image.
    let mut image = GenericImage::new("grokzen/redis-cluster", "7.0.10")
        .with_wait_for(WaitFor::seconds(5))
        .with_env_var("IP", "0.0.0.0");

    for port in REDIS_CLUSTER_PORTS {
        image = image.with_mapped_port(port, ContainerPort::Tcp(port));
    }

    let _container = image
        .start()
        .expect("failed to start redis cluster container");

    let urls: Vec<String> = REDIS_CLUSTER_PORTS
        .iter()
        .map(|port| format!("redis://127.0.0.1:{port}/0"))
        .collect();

    run(urls)
}

/// Connection parameters for a ClickHouse test container.
pub struct ClickHouseConfig {
    pub endpoint: String,
    pub user: String,
    pub password: String,
    pub database: String,
}

/// Spin up a ClickHouse 25.8 LTS container and wait for its HTTP API.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_clickhouse<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(ClickHouseConfig) -> Result<T, E>,
{
    let user = "dbflux";
    let password = "dbflux";
    let database = "dbflux_test";
    let image = hub_image("clickhouse/clickhouse-server", "25.8.30.16")
        .with_exposed_port(ContainerPort::Tcp(8123))
        .with_wait_for(WaitFor::seconds(1))
        .with_env_var("CLICKHOUSE_USER", user)
        .with_env_var("CLICKHOUSE_PASSWORD", password)
        .with_env_var("CLICKHOUSE_DB", database)
        .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1");

    let container = image.start().expect("failed to start clickhouse container");
    let port = container
        .get_host_port_ipv4(8123)
        .expect("failed to get clickhouse HTTP host port");
    let endpoint = format!("http://127.0.0.1:{port}");
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(60), || {
        client
            .get(format!("{endpoint}/ping"))
            .basic_auth(user, Some(password))
            .send()
            .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
            .map_err(E::from)
            .and_then(|response| {
                if response.status().is_success() {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "ClickHouse ping returned {}",
                        response.status()
                    ))))
                }
            })
    })?;

    run(ClickHouseConfig {
        endpoint,
        user: user.to_string(),
        password: password.to_string(),
        database: database.to_string(),
    })
}

/// Connection parameters for a Trino test container.
pub struct TrinoConfig {
    pub endpoint: String,
    pub user: String,
}

/// Connection parameters for a Presto test container.
pub struct PrestoConfig {
    pub endpoint: String,
    pub user: String,
}

/// Spin up a single-node Trino coordinator and wait until it finished
/// starting. The image ships the `tpch` catalog for reads and the `memory`
/// catalog for writes, and accepts unauthenticated requests over HTTP.
pub fn with_trino<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(TrinoConfig) -> Result<T, E>,
{
    with_coordinator(hub_image("trinodb/trino", "484"), "trino", |endpoint| {
        run(TrinoConfig {
            endpoint,
            user: "dbflux".to_string(),
        })
    })
}

/// Spin up a single-node Presto coordinator and wait until it finished
/// starting. The image ships the `tpch` catalog for reads and the `memory`
/// catalog for writes, and accepts unauthenticated requests over HTTP.
pub fn with_presto<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(PrestoConfig) -> Result<T, E>,
{
    with_coordinator(
        hub_image("prestodb/presto", "0.300"),
        "presto",
        |endpoint| {
            wait_until_presto_can_schedule(&endpoint)?;
            run(PrestoConfig {
                endpoint,
                user: "dbflux".to_string(),
            })
        },
    )
}

/// Presto reports `starting: false` on `/v1/info` before its scheduler counts
/// the coordinator as a worker, and a statement that reads a connector fails
/// with `NO_NODES_AVAILABLE` until it does. Runs a read of the `tpch` catalog
/// until one succeeds.
fn wait_until_presto_can_schedule<E>(endpoint: &str) -> Result<(), E>
where
    E: From<dbflux_core::DbError>,
{
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(120), || {
        run_presto_statement(&client, endpoint, "SELECT count(*) FROM tpch.tiny.nation")
            .map_err(dbflux_core::DbError::connection_failed)
            .map_err(E::from)
    })
}

/// Posts `sql` to a Presto coordinator and follows `nextUri` to the end,
/// returning the error message the server reported, if any.
fn run_presto_statement(
    client: &reqwest::blocking::Client,
    endpoint: &str,
    sql: &str,
) -> Result<(), String> {
    let mut response = client
        .post(format!("{endpoint}/v1/statement"))
        .header("X-Presto-User", "dbflux")
        .body(sql.to_string())
        .send()
        .map_err(|error| error.to_string())?;
    loop {
        let page: serde_json::Value = response.json().map_err(|error| error.to_string())?;
        if let Some(error) = page.get("error") {
            return Err(error
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("Presto reported an error")
                .to_string());
        }
        let Some(next) = page.get("nextUri").and_then(serde_json::Value::as_str) else {
            return Ok(());
        };
        response = client
            .get(next)
            .header("X-Presto-User", "dbflux")
            .send()
            .map_err(|error| error.to_string())?;
    }
}

/// Starts a Trino-family coordinator image on port 8080 and hands `run` its
/// HTTP endpoint once `/v1/info` reports it is no longer starting.
fn with_coordinator<T, E, F>(image: GenericImage, product: &str, run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(String) -> Result<T, E>,
{
    let image = image
        .with_exposed_port(ContainerPort::Tcp(8080))
        .with_wait_for(WaitFor::seconds(1));

    let container = image
        .start()
        .map_err(|error| {
            dbflux_core::DbError::connection_failed(format!(
                "failed to start {product} container: {error}"
            ))
        })
        .map_err(E::from)?;
    let port = container
        .get_host_port_ipv4(8080)
        .map_err(|error| {
            dbflux_core::DbError::connection_failed(format!(
                "failed to get {product} HTTP host port: {error}"
            ))
        })
        .map_err(E::from)?;
    let endpoint = format!("http://127.0.0.1:{port}");
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(120), || {
        client
            .get(format!("{endpoint}/v1/info"))
            .send()
            .and_then(reqwest::blocking::Response::text)
            .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
            .map_err(E::from)
            .and_then(|body| {
                if body.contains("\"starting\":false") {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "{product} is still starting: {body}"
                    ))))
                }
            })
    })?;

    run(endpoint)
}

/// Spin up a libSQL server (`sqld`, the engine behind Turso) and wait for its
/// health endpoint. The container serves the Hrana HTTP protocol without
/// authentication.
///
/// Set `TURSO_TEST_URL` (and optionally `TURSO_TEST_TOKEN`) to target an
/// existing server instead of starting a container; the closure then receives
/// that URL and no container is created.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_libsql_server<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(String) -> Result<T, E>,
{
    if let Ok(url) = std::env::var("TURSO_TEST_URL") {
        return run(url);
    }

    let image = GenericImage::new("ghcr.io/tursodatabase/libsql-server", "v0.24.33")
        .with_exposed_port(ContainerPort::Tcp(8080))
        .with_wait_for(WaitFor::seconds(1));

    let container = image
        .start()
        .expect("failed to start libsql-server container");
    let port = container
        .get_host_port_ipv4(8080)
        .expect("failed to get libsql-server host port");
    let endpoint = format!("http://127.0.0.1:{port}");
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(60), || {
        client
            .get(format!("{endpoint}/health"))
            .send()
            .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
            .map_err(E::from)
            .and_then(|response| {
                if response.status().is_success() {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "libsql-server health returned {}",
                        response.status()
                    ))))
                }
            })
    })?;

    run(endpoint)
}

/// Password used when launching the SQL Server test container.
///
/// SQL Server requires a "strong" SA password: at least 8 characters with
/// uppercase, lowercase, digit, and special-character classes represented.
/// The same constant is reused inside test URIs.
pub const MSSQL_TEST_PASSWORD: &str = "Strong!Passw0rd";

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_mssql_url<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    // The official `mcr.microsoft.com/mssql/server` image takes the EULA via
    // `ACCEPT_EULA=Y` and the SA password via `MSSQL_SA_PASSWORD`. The image
    // is amd64-only; on arm64 hosts, run via emulation or substitute the
    // Azure SQL Edge image manually.
    let image = GenericImage::new("mcr.microsoft.com/mssql/server", "2022-latest")
        .with_exposed_port(ContainerPort::Tcp(1433))
        .with_wait_for(WaitFor::message_on_stdout(
            "SQL Server is now ready for client connections",
        ))
        .with_env_var("ACCEPT_EULA", "Y")
        .with_env_var("MSSQL_SA_PASSWORD", MSSQL_TEST_PASSWORD)
        .with_env_var("MSSQL_PID", "Developer");

    let container = image.start().expect("failed to start mssql container");
    let port = container
        .get_host_port_ipv4(1433)
        .expect("failed to get mssql host port");
    // Connect to `master` by default; tests that need a clean database
    // create `dbflux_test` themselves and `USE` it.
    let url = format!(
        "sqlserver://sa:{password}@127.0.0.1:{port}/master",
        password = MSSQL_TEST_PASSWORD
    );

    run(url)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_dynamodb_endpoint<T, E, F>(run: F) -> Result<T, E>
where
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("amazon/dynamodb-local", "latest")
        .with_exposed_port(ContainerPort::Tcp(8000))
        .with_wait_for(WaitFor::message_on_stdout("Initializing DynamoDB Local"));

    let container = image.start().expect("failed to start dynamodb container");
    let port = container
        .get_host_port_ipv4(8000)
        .expect("failed to get dynamodb host port");
    let endpoint = format!("http://127.0.0.1:{port}");

    run(endpoint)
}

/// Container parameters for an InfluxDB v2 instance.
pub struct InfluxV2Config {
    pub endpoint: String,
    pub token: String,
    pub org: String,
    pub bucket: String,
}

/// Container parameters for an InfluxDB v1 instance.
pub struct InfluxV1Config {
    pub endpoint: String,
}

/// Spin up an InfluxDB 2.7 container and pass its endpoint + credentials to `run`.
///
/// Waits until the `/health` endpoint returns a 2xx response before calling `run`.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_influxdb_v2<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(InfluxV2Config) -> Result<T, E>,
{
    let token = "dbflux-test-token";
    let org = "dbflux-test-org";
    let bucket = "dbflux-test-bucket";

    // InfluxDB v2 logs to stdout; the "Listening" message signals HTTP readiness.
    let image = hub_image("influxdb", "2.7")
        .with_exposed_port(ContainerPort::Tcp(8086))
        .with_wait_for(WaitFor::message_on_stdout("Listening"))
        .with_env_var("DOCKER_INFLUXDB_INIT_MODE", "setup")
        .with_env_var("DOCKER_INFLUXDB_INIT_USERNAME", "admin")
        .with_env_var("DOCKER_INFLUXDB_INIT_PASSWORD", "adminpassword")
        .with_env_var("DOCKER_INFLUXDB_INIT_ORG", org)
        .with_env_var("DOCKER_INFLUXDB_INIT_BUCKET", bucket)
        .with_env_var("DOCKER_INFLUXDB_INIT_ADMIN_TOKEN", token);

    let container = image
        .start()
        .expect("failed to start influxdb v2 container");
    let port = container
        .get_host_port_ipv4(8086)
        .expect("failed to get influxdb v2 host port");
    let endpoint = format!("http://127.0.0.1:{port}");

    // Wait until the InfluxDB HTTP API is ready.
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(30), || {
        let url = format!("{endpoint}/health");
        client
            .get(&url)
            .send()
            .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
            .map_err(E::from)
            .and_then(|resp| {
                if resp.status().is_success() {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "health check returned {}",
                        resp.status()
                    ))))
                }
            })
    })?;

    run(InfluxV2Config {
        endpoint,
        token: token.to_string(),
        org: org.to_string(),
        bucket: bucket.to_string(),
    })
}

/// Spin up an InfluxDB 1.8 container and pass its endpoint to `run`.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_influxdb_v1<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(InfluxV1Config) -> Result<T, E>,
{
    // InfluxDB v1 logs to stderr; the "Listening on HTTP" message signals readiness.
    let image = hub_image("influxdb", "1.8")
        .with_exposed_port(ContainerPort::Tcp(8086))
        .with_wait_for(WaitFor::message_on_stderr("Listening on HTTP"));

    let container = image
        .start()
        .expect("failed to start influxdb v1 container");
    let port = container
        .get_host_port_ipv4(8086)
        .expect("failed to get influxdb v1 host port");
    let endpoint = format!("http://127.0.0.1:{port}");

    // Wait until HTTP is ready.
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(30), || {
        client
            .get(format!("{endpoint}/ping"))
            .send()
            .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
            .map_err(E::from)
            .and_then(|resp| {
                if resp.status().as_u16() < 300 {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "ping returned {}",
                        resp.status()
                    ))))
                }
            })
    })?;

    run(InfluxV1Config { endpoint })
}

/// Static credentials and connection parameters for a MinIO test container.
///
/// `region` is a fixed placeholder (MinIO ignores it, but the AWS SDK
/// requires a non-empty region string to build a client).
pub struct MinioConfig {
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub region: String,
}

/// Spin up a MinIO container and pass its endpoint + static credentials to `run`.
///
/// Readiness relies solely on polling the `/minio/health/live` endpoint:
/// MinIO has moved its startup banner between stdout and stderr across
/// releases, so a log-line wait times out depending on the image version.
/// The image tag is pinned for the same reason.
#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
pub fn with_minio_endpoint<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(MinioConfig) -> Result<T, E>,
{
    let access_key_id = "minioadmin";
    let secret_access_key = "minioadmin";

    // MinIO no longer publishes pullable images: quay.io and Docker Hub both
    // answer 401 anonymously. Chainguard builds MinIO from source and keeps it
    // public; only `latest` is free, so the multi-arch index is pinned by digest.
    // The image runs as uid 65532, so the data directory must be writable.
    let image = GenericImage::new(
        "cgr.dev/chainguard/minio",
        "latest@sha256:bd014394a80898e68c149f2311fdf8d5a2c2f3bb2c33b9327ae6d02b4b065ae1",
    )
    .with_exposed_port(ContainerPort::Tcp(9000))
    .with_wait_for(WaitFor::seconds(1))
    .with_env_var("MINIO_ROOT_USER", access_key_id)
    .with_env_var("MINIO_ROOT_PASSWORD", secret_access_key)
    .with_cmd(vec!["server".to_string(), "/tmp/minio-data".to_string()]);

    let container = image.start().expect("failed to start minio container");
    let port = container
        .get_host_port_ipv4(9000)
        .expect("failed to get minio host port");
    let endpoint = format!("http://127.0.0.1:{port}");

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(30), || {
        client
            .get(format!("{endpoint}/minio/health/live"))
            .send()
            .map_err(|e| dbflux_core::DbError::connection_failed(e.to_string()))
            .map_err(E::from)
            .and_then(|resp| {
                if resp.status().is_success() {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "health check returned {}",
                        resp.status()
                    ))))
                }
            })
    })?;

    run(MinioConfig {
        endpoint,
        access_key_id: access_key_id.to_string(),
        secret_access_key: secret_access_key.to_string(),
        region: "us-east-1".to_string(),
    })
}

/// Spin up a LocalStack community container scoped to the CloudWatch Logs and
/// CloudWatch (metrics/dashboards) APIs, and pass its endpoint to `run`.
///
/// `SERVICES=logs,cloudwatch` limits which backends LocalStack boots, keeping
/// startup fast. Readiness combines LocalStack's documented "Ready." stdout
/// marker with a poll of `/_localstack/health` so the test does not race a
/// container that has printed the marker but not yet finished wiring up the
/// scoped services.
pub fn with_localstack_cloudwatch_endpoint<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(String) -> Result<T, E>,
{
    with_localstack_services("logs,cloudwatch", run)
}

/// Spin up a LocalStack community container scoped to the Secrets Manager,
/// Systems Manager (Parameter Store) and KMS APIs, and pass its endpoint to
/// `run`. KMS is included so `SecureString` parameters and customer-managed
/// keys can be exercised. Readiness works like
/// [`with_localstack_cloudwatch_endpoint`].
pub fn with_localstack_secrets_endpoint<T, E, F>(run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(String) -> Result<T, E>,
{
    with_localstack_services("secretsmanager,ssm,kms", run)
}

#[expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "container startup and host-port lookup are hard test-infrastructure failures that must abort the run, distinct from the callback's `Err` contract"
)]
fn with_localstack_services<T, E, F>(services: &str, run: F) -> Result<T, E>
where
    E: From<dbflux_core::DbError>,
    F: FnOnce(String) -> Result<T, E>,
{
    let image = hub_image("localstack/localstack", "3")
        .with_exposed_port(ContainerPort::Tcp(4566))
        .with_wait_for(WaitFor::message_on_stdout("Ready."))
        .with_env_var("SERVICES", services);

    let container = image.start().expect("failed to start localstack container");
    let port = container
        .get_host_port_ipv4(4566)
        .expect("failed to get localstack host port");
    let endpoint = format!("http://127.0.0.1:{port}");

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
        .map_err(E::from)?;

    retry_db_operation(Duration::from_secs(60), || {
        client
            .get(format!("{endpoint}/_localstack/health"))
            .send()
            .map_err(|error| dbflux_core::DbError::connection_failed(error.to_string()))
            .map_err(E::from)
            .and_then(|response| {
                if response.status().is_success() {
                    Ok(())
                } else {
                    Err(E::from(dbflux_core::DbError::connection_failed(format!(
                        "LocalStack health check returned {}",
                        response.status()
                    ))))
                }
            })
    })?;

    run(endpoint)
}

pub fn retry_db_operation<T, E, F>(timeout: Duration, mut operation: F) -> Result<T, E>
where
    F: FnMut() -> Result<T, E>,
{
    let deadline = Instant::now() + timeout;

    loop {
        match operation() {
            Ok(value) => return Ok(value),
            Err(error) => {
                if Instant::now() >= deadline {
                    return Err(error);
                }
            }
        }

        std::thread::sleep(Duration::from_millis(250));
    }
}

#[cfg(test)]
mod tests {
    /// Every container image this module starts must also appear in the
    /// workflow's pre-pull list.
    ///
    /// The two drifted once already: the MinIO image is named in both places
    /// and a registry move that touched only one would have pre-pulled one
    /// image while the tests started another. This test reads both and fails
    /// on the difference, in either direction — an image started but never
    /// pre-pulled loses the throttling protection the list exists to give,
    /// and an image pre-pulled but no longer started is dead weight that
    /// slows every run.
    /// Collects `name:tag` from every `GenericImage::new` call with two string literals in
    /// `source`, including calls that rustfmt wrapped across several lines.
    /// Occurrences not followed by a string literal (such as this test's own
    /// escaped examples) are skipped.
    fn generic_image_references(source: &str) -> Vec<String> {
        let mut references = Vec::new();

        for (_, after) in source
            .match_indices("GenericImage::new(")
            .map(|(index, marker)| (index, &source[index + marker.len()..]))
        {
            let Some(image_start) = after.trim_start().strip_prefix('"') else {
                continue;
            };
            let Some((image, rest)) = image_start.split_once('"') else {
                continue;
            };
            let Some(rest) = rest.trim_start().strip_prefix(',') else {
                continue;
            };
            let Some(tag_start) = rest.trim_start().strip_prefix('"') else {
                continue;
            };
            let Some((tag, _)) = tag_start.split_once('"') else {
                continue;
            };

            references.push(format!("{image}:{tag}"));
        }

        references
    }

    #[test]
    fn pre_pull_list_covers_every_mirrored_image() {
        let source = include_str!("containers.rs");
        let workflow = include_str!("../../../.github/workflows/tests.yml");

        let mut started: Vec<String> = Vec::new();
        for line in source.lines() {
            // Skip this test's own text so its examples are not read as usage.
            if line.contains("include_str!") {
                continue;
            }
            if let Some(rest) = line.split_once("hub_image(\"") {
                let (image, rest) = rest.1.split_once("\", \"").expect("hub_image arity");
                let tag = rest.split('"').next().expect("hub_image tag");
                let prefix = if image.contains('/') { "" } else { "library/" };
                started.push(format!("mirror.gcr.io/{prefix}{image}:{tag}"));
            }
        }
        started.extend(generic_image_references(source));
        started.sort();
        started.dedup();
        assert!(!started.is_empty(), "found no images in containers.rs");

        // The pre-pull list is the union of the matrix's per-group `images:`
        // blocks: every line indented deeper than an `images:` key is one
        // image reference, and the block ends at the first line at or below
        // that key's indentation.
        let mut pre_pulled: Vec<String> = Vec::new();
        let mut images_block_indent: Option<usize> = None;
        for line in workflow.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let indent = line.len() - trimmed.len();
            if let Some(block_indent) = images_block_indent {
                if indent > block_indent {
                    pre_pulled.push(trimmed.to_string());
                    continue;
                }
                images_block_indent = None;
            }
            if trimmed.starts_with("images:") {
                images_block_indent = Some(indent);
            }
        }

        let missing: Vec<&String> = started
            .iter()
            .filter(|image| !pre_pulled.contains(image))
            .collect();
        let stale: Vec<&String> = pre_pulled
            .iter()
            .filter(|image| !started.contains(image))
            .collect();

        assert!(
            missing.is_empty() && stale.is_empty(),
            "pre-pull list and containers.rs disagree.\n  \
             started but not pre-pulled: {missing:?}\n  \
             pre-pulled but not started: {stale:?}"
        );
    }
}
