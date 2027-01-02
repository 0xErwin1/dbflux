use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

#[cfg(test)]
use aws_config::{BehaviorVersion, Region};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{Builder as S3ConfigBuilder, Credentials};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketLocationConstraint, BucketVersioningStatus, CreateBucketConfiguration, Delete,
    ObjectIdentifier, PublicAccessBlockConfiguration, ServerSideEncryption,
    ServerSideEncryptionByDefault, ServerSideEncryptionConfiguration, ServerSideEncryptionRule,
    VersioningConfiguration,
};
use chrono::{DateTime, TimeZone, Utc};
use dbflux_aws::egress::{AwsEgress, CredentialSource};
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketEncryption, BucketInfo,
    BucketSizeEstimate, Connection, ConnectionExt, ConnectionProfile, DatabaseCategory, DbConfig,
    DbDriver, DbError, DbKind, DeploymentClass, DocumentConnection, DriverCapabilities,
    DriverFormDef, DriverMetadata, FormFieldKind, FormSection, FormTab, FormValues, Icon,
    KeyValueConnection, LocalAccess, ObjectListingPage, ObjectMetadata, ObjectStoreConnection,
    ObjectSummary, ObjectVersionSummary, PresignMethod, PublicAccessStatus, QueryHandle,
    QueryLanguage, QueryRequest, QueryResult, RelationalConnection, RootSectionSource,
    SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, TransferFamily, VersioningStatus, field,
    field_required,
};

use crate::error_formatter::{
    ErrorTarget, S3_ERROR_FORMATTER, classify_connection_error, classify_query_error,
};

pub static S3_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "s3".into(),
    display_name: "Amazon S3".into(),
    description: "AWS S3 and S3-compatible object storage (Cloudflare R2, MinIO)".into(),
    category: DatabaseCategory::ObjectStorage,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: Some(DeploymentClass::CloudManaged),
    query_language: QueryLanguage::Custom("S3".into()),
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::OBJECT_STORAGE.bits()
            | DriverCapabilities::OBJECT_PREFIX_DELETE.bits()
            | DriverCapabilities::ROOT_SECTIONS.bits()
            | DriverCapabilities::PROVIDED_STREAM.bits(),
    ),
    default_port: None,
    uri_scheme: "s3".into(),
    icon: Icon::S3,
    syntax: None,
    query: None,
    mutation: None,
    ddl: None,
    transactions: None,
    limits: None,
    ssl_modes: None,
    ssl_cert_fields: None,
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

pub static S3_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "AWS".into(),
                icon: Some(dbflux_core::FormSectionIcon::Cloud),
                fields: vec![
                    field_required("region", "Region", FormFieldKind::Text, "us-east-1"),
                    field(
                        "profile",
                        "Profile",
                        FormFieldKind::AuthProfileRef { provider_id: None },
                        "",
                    ),
                    field(
                        "access_key_id",
                        "Access Key ID",
                        FormFieldKind::Text,
                        "optional — leave blank when a profile is set, or to use the default AWS credential chain",
                    ),
                    field("password", "Secret Access Key", FormFieldKind::Password, ""),
                ],
            },
            FormSection {
                title: "Endpoint".into(),
                icon: Some(dbflux_core::FormSectionIcon::Server),
                fields: vec![
                    field(
                        "endpoint",
                        "Endpoint Override",
                        FormFieldKind::Text,
                        "https://<account-id>.r2.cloudflarestorage.com",
                    ),
                    field(
                        "path_style",
                        "Force Path-Style Addressing",
                        FormFieldKind::Checkbox,
                        "",
                    ),
                ],
            },
        ],
    }],
});

pub struct S3Driver;

impl S3Driver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for S3Driver {
    fn default() -> Self {
        Self::new()
    }
}

/// Static AWS config for an S3 connection, resolved from `DbConfig::S3`.
///
/// Carries `access_key_id` (but never the secret key itself, which only ever
/// lives in the `SecretString` passed into `connect_with_secrets`) so error
/// formatting and the client builder can both reference the same profile
/// shape without re-destructuring `DbConfig`.
#[derive(Debug, Clone)]
pub(crate) struct S3ProfileConfig {
    pub(crate) region: String,
    pub(crate) profile: Option<String>,
    pub(crate) access_key_id: Option<String>,
    pub(crate) endpoint: Option<String>,
    pub(crate) path_style: bool,
}

impl S3ProfileConfig {
    /// Non-sensitive diagnostic summary attached to formatted errors —
    /// region and endpoint only, never credentials.
    pub(crate) fn diagnostic_detail(&self) -> String {
        match &self.endpoint {
            Some(endpoint) => format!("region={}, endpoint_override={endpoint}", self.region),
            None => format!("region={}", self.region),
        }
    }
}

impl DbDriver for S3Driver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, |hardened| {
            let config = profile_config(&hardened.config)?;
            AwsEgress::strict().check_endpoint(config.endpoint.as_deref())
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::S3
    }

    fn metadata(&self) -> &DriverMetadata {
        &S3_METADATA
    }

    fn picker_hint(&self) -> String {
        "S3, MinIO, R2".to_string()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &S3_FORM
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:s3".into()
    }

    fn secret_field_label(&self, _values: &FormValues) -> Option<String> {
        Some("Secret Access Key".to_string())
    }

    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        values
            .get("endpoint")
            .filter(|endpoint| !endpoint.trim().is_empty())
            .map(|_| ("endpoint", LocalAccess::CustomEndpoint))
            .into_iter()
            .collect()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let region = values
            .get("region")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("AWS Region is required".to_string()))?
            .to_string();

        let profile = trimmed_optional(values, "profile");
        let access_key_id = trimmed_optional(values, "access_key_id");
        ensure_single_credential_source(profile.as_deref(), access_key_id.as_deref())?;
        let endpoint = trimmed_optional(values, "endpoint");
        let path_style = values
            .get("path_style")
            .map(|value| value == "true")
            .unwrap_or(false);

        Ok(DbConfig::S3 {
            region,
            profile,
            access_key_id,
            endpoint,
            path_style,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let DbConfig::S3 {
            region,
            profile,
            access_key_id,
            endpoint,
            path_style,
        } = config
        else {
            return HashMap::new();
        };

        let mut values = HashMap::new();
        values.insert("region".to_string(), region.clone());
        values.insert("profile".to_string(), profile.clone().unwrap_or_default());
        values.insert(
            "access_key_id".to_string(),
            access_key_id.clone().unwrap_or_default(),
        );
        values.insert("endpoint".to_string(), endpoint.clone().unwrap_or_default());
        values.insert(
            "path_style".to_string(),
            if *path_style { "true" } else { "" }.to_string(),
        );

        values
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        Ok(Box::new(connect_internal(
            profile,
            password,
            &AwsEgress::from_profile(profile)?,
        )?))
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        Ok(Box::new(connect_internal(
            profile,
            password,
            &AwsEgress::through(transport),
        )?))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let config = profile_config(&profile.config)?;
        let client = build_client(&config, None, &AwsEgress::from_profile(profile)?)?;

        probe_connection(&client, &config)
    }
}

impl S3Driver {
    /// Connect and return the `ObjectStoreConnection` capability directly,
    /// bypassing the `Connection` trait boxing.
    ///
    /// `ConnectionExt::as_object_store()` is the app-facing capability-cast
    /// seam that the object-browser/buckets-table UI batches will use once
    /// they land; no call site downcasts a boxed `dyn Connection` to it yet.
    /// This inherent method lets callers that only need
    /// `ObjectStoreConnection` (the driver's own live-integration suite,
    /// today) reach it without waiting on that seam.
    pub fn connect_object_store(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
    ) -> Result<Box<dyn ObjectStoreConnection>, DbError> {
        Ok(Box::new(connect_internal(
            profile,
            password,
            &AwsEgress::from_profile(profile)?,
        )?))
    }
}

fn connect_internal(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    egress: &AwsEgress,
) -> Result<S3Connection, DbError> {
    let config = profile_config(&profile.config)?;
    let client = build_client(&config, password, egress)?;

    probe_connection(&client, &config)?;

    Ok(S3Connection { client, config })
}

fn trimmed_optional(values: &FormValues, id: &str) -> Option<String> {
    values
        .get(id)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

/// A profile and static keys are alternative credential sources; accepting
/// both would silently ignore one of them.
fn ensure_single_credential_source(
    profile: Option<&str>,
    access_key_id: Option<&str>,
) -> Result<(), DbError> {
    if profile.is_some() && access_key_id.is_some() {
        return Err(DbError::InvalidProfile(
            "Profile and Access Key ID cannot both be set: choose an AWS profile or static access keys, not both".to_string(),
        ));
    }

    Ok(())
}

fn profile_config(config: &DbConfig) -> Result<S3ProfileConfig, DbError> {
    let DbConfig::S3 {
        region,
        profile,
        access_key_id,
        endpoint,
        path_style,
    } = config
    else {
        return Err(DbError::InvalidProfile(
            "Expected S3 configuration".to_string(),
        ));
    };

    let trimmed_region = region.trim();
    if trimmed_region.is_empty() {
        return Err(DbError::InvalidProfile(
            "AWS Region is required".to_string(),
        ));
    }

    let profile = profile
        .as_ref()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    let access_key_id = access_key_id
        .as_ref()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    ensure_single_credential_source(profile.as_deref(), access_key_id.as_deref())?;

    Ok(S3ProfileConfig {
        region: trimmed_region.to_string(),
        profile,
        access_key_id,
        endpoint: endpoint
            .as_ref()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(ToString::to_string),
        path_style: *path_style,
    })
}

/// Build an S3 client from exactly one credential source: an explicit AWS
/// profile/SSO session (`config.profile`) or static access-key credentials,
/// which `profile_config` guarantees are never both set. When neither is set
/// the default credential chain (environment, instance role, container
/// credentials) applies.
fn build_client(
    config: &S3ProfileConfig,
    secret_access_key: Option<&SecretString>,
    egress: &AwsEgress,
) -> Result<Client, DbError> {
    egress.check_endpoint(config.endpoint.as_deref())?;

    let credentials = match (&config.access_key_id, secret_access_key) {
        (Some(_), Some(_)) => CredentialSource::Supplied,
        // The default chain would sign in as someone else.
        (Some(_), None) => {
            return Err(DbError::InvalidProfile(
                "This profile uses an Access Key ID but no secret access key was found for it. \
                 Enter the secret access key again to connect."
                    .to_string(),
            ));
        }
        (None, _) => CredentialSource::Chain,
    };
    let sdk_config = runtime().block_on(egress.load_sdk_config_with(
        &config.region,
        config.profile.as_deref(),
        credentials,
    ))?;

    let mut builder = S3ConfigBuilder::from(&sdk_config);

    if let (Some(access_key_id), Some(secret_access_key)) =
        (&config.access_key_id, secret_access_key)
    {
        builder = builder.credentials_provider(Credentials::new(
            access_key_id,
            secret_access_key.expose_secret(),
            None,
            None,
            "dbflux-s3-static",
        ));
    }

    if let Some(endpoint) = &config.endpoint {
        builder = builder.endpoint_url(endpoint_base_url(endpoint));
    }

    if config.path_style {
        builder = builder.force_path_style(true);
    }

    Ok(Client::from_conf(builder.build()))
}

/// Ends an endpoint that has a path with `/`.
///
/// The SDK appends a path-style bucket name straight after the endpoint path,
/// so `/storage/v1/s3` would otherwise become `/storage/v1/s3my-bucket`.
fn endpoint_base_url(endpoint: &str) -> String {
    let has_path = endpoint
        .split_once("://")
        .is_some_and(|(_, rest)| rest.contains('/'));

    if has_path && !endpoint.ends_with('/') {
        format!("{endpoint}/")
    } else {
        endpoint.to_string()
    }
}

fn probe_connection(client: &Client, config: &S3ProfileConfig) -> Result<(), DbError> {
    let runtime = runtime();
    runtime
        .block_on(client.list_buckets().send())
        .map_err(|error| {
            classify_connection_error(S3_ERROR_FORMATTER.format_service_error(
                &error,
                config,
                ErrorTarget::None,
            ))
        })?;

    Ok(())
}

/// Dedicated tokio runtime for the S3 driver's blocking SDK calls.
///
/// `Connection`'s trait methods are synchronous (called from `dbflux_core`'s
/// blocking connection-pool worker), while the AWS SDK is async-only. A
/// driver-owned runtime (mirroring `dbflux_driver_dynamodb`/
/// `dbflux_driver_cloudwatch`) lets every call `block_on` without any
/// Runtime-in-async-context panic risk.
#[allow(clippy::expect_used)]
static S3_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Runtime::new().expect("S3 driver failed to construct tokio runtime")
});

fn runtime() -> &'static tokio::runtime::Runtime {
    &S3_RUNTIME
}

fn smithy_datetime_to_chrono(value: &aws_smithy_types::DateTime) -> Option<DateTime<Utc>> {
    let millis = value.to_millis().ok()?;
    Utc.timestamp_millis_opt(millis).single()
}

pub(crate) struct S3Connection {
    client: Client,
    config: S3ProfileConfig,
}

impl S3Connection {
    fn get_object_body(
        &self,
        bucket: &str,
        key: &str,
        dest: &std::path::Path,
        limit: Option<u64>,
    ) -> Result<u64, DbError> {
        let runtime = runtime();
        let output = runtime
            .block_on(self.client.get_object().bucket(bucket).key(key).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object { bucket, key },
                ))
            })?;
        stream_to_file(runtime, output.body, dest, limit)
    }
}

fn stream_to_file(
    runtime: &tokio::runtime::Runtime,
    mut body: ByteStream,
    dest: &std::path::Path,
    limit: Option<u64>,
) -> Result<u64, DbError> {
    let mut file = std::fs::File::create(dest).map_err(|error| {
        DbError::query_failed(format!("Failed to create {}: {error}", dest.display()))
    })?;

    let mut written: u64 = 0;

    loop {
        let chunk = runtime.block_on(body.try_next()).map_err(|error| {
            DbError::query_failed(format!("Failed to read S3 object body: {error}"))
        })?;

        let Some(chunk) = chunk else { break };

        if let Some(limit) = limit
            && chunk.len() as u64 > limit.saturating_sub(written)
        {
            drop(file);
            if let Err(error) = std::fs::remove_file(dest)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                log::warn!(
                    "Failed to remove the oversized copy {}: {error}",
                    dest.display()
                );
            }
            return Err(dbflux_core::object_changed_while_read());
        }

        std::io::Write::write_all(&mut file, &chunk).map_err(|error| {
            DbError::query_failed(format!("Failed to write {}: {error}", dest.display()))
        })?;

        written += chunk.len() as u64;
    }

    Ok(written)
}

impl Connection for S3Connection {
    fn metadata(&self) -> &DriverMetadata {
        &S3_METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        probe_connection(&self.client, &self.config)
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
        Err(DbError::NotSupported(
            "S3 has no query language — browse buckets and objects through the object browser"
                .to_string(),
        ))
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        Err(DbError::NotSupported(
            "Query cancellation is not applicable to S3".to_string(),
        ))
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        Ok(SchemaSnapshot::default())
    }

    fn kind(&self) -> DbKind {
        DbKind::S3
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::SingleDatabase
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }

    fn object_store_api(&self) -> Option<&dyn ObjectStoreConnection> {
        Some(self)
    }

    fn root_section_source(&self) -> Option<&dyn RootSectionSource> {
        Some(self)
    }
}

impl ConnectionExt for S3Connection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        None
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        None
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }

    fn as_object_store(&self) -> Option<&dyn ObjectStoreConnection> {
        Some(self)
    }
}

/// Maximum number of keys accepted by a single S3 `DeleteObjects` call.
const DELETE_BATCH_SIZE: usize = 1000;

/// What S3 did with the keys of one or more `DeleteObjects` calls. A refused
/// key comes back inside a successful response.
#[derive(Default)]
struct BatchDeletion {
    deleted: u64,
    refused: u64,
    first_refusal: Option<String>,
}

impl BatchDeletion {
    fn add(&mut self, batch: BatchDeletion) {
        self.deleted += batch.deleted;
        self.refused += batch.refused;
        if self.first_refusal.is_none() {
            self.first_refusal = batch.first_refusal;
        }
    }

    #[allow(clippy::result_large_err)]
    fn outcome(self) -> Result<dbflux_core::DeletePrefixOutcome, DbError> {
        match self.first_refusal {
            None => Ok(dbflux_core::DeletePrefixOutcome {
                deleted_count: self.deleted,
            }),
            Some(reason) => Err(DbError::query_failed(format!(
                "Deleted {} object(s), but S3 refused to delete {}. First refusal: {reason}",
                self.deleted, self.refused
            ))),
        }
    }
}

/// Deletes one batch of up to [`DELETE_BATCH_SIZE`] keys via a single
/// `DeleteObjects` call.
fn delete_object_batch(
    client: &Client,
    config: &S3ProfileConfig,
    runtime: &tokio::runtime::Runtime,
    bucket: &str,
    keys: &[String],
) -> Result<BatchDeletion, DbError> {
    if keys.is_empty() {
        return Ok(BatchDeletion::default());
    }

    let mut objects = Vec::with_capacity(keys.len());
    for key in keys {
        let identifier = ObjectIdentifier::builder()
            .key(key.clone())
            .build()
            .map_err(|error| {
                DbError::query_failed(format!("Invalid S3 object key {key}: {error}"))
            })?;
        objects.push(identifier);
    }

    let delete = Delete::builder()
        .set_objects(Some(objects))
        .build()
        .map_err(|error| {
            DbError::query_failed(format!("Failed to build S3 delete batch: {error}"))
        })?;

    let output = runtime
        .block_on(client.delete_objects().bucket(bucket).delete(delete).send())
        .map_err(|error| {
            classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                &error,
                config,
                ErrorTarget::Bucket(bucket),
            ))
        })?;

    Ok(BatchDeletion {
        deleted: output.deleted().len() as u64,
        refused: output.errors().len() as u64,
        first_refusal: output.errors().first().map(|error| {
            format!(
                "{}: {}: {}",
                error.key().unwrap_or("unknown key"),
                error.code().unwrap_or("no error code"),
                error.message().unwrap_or("no message")
            )
        }),
    })
}

/// Builds the `x-amz-copy-source` header value (`bucket/key`). Each `/`-
/// delimited segment of the key is percent-encoded independently so folder
/// separators survive while special characters within a segment (spaces,
/// `%`, non-ASCII) round-trip correctly, per S3's `CopyObject` requirements.
fn build_copy_source(bucket: &str, key: &str) -> String {
    let encoded_key = key
        .split('/')
        .map(urlencoding::encode)
        .collect::<Vec<_>>()
        .join("/");

    format!("{bucket}/{encoded_key}")
}

/// AWS rejects an explicit `LocationConstraint` for `us-east-1` — it is the
/// API's implicit default and has no corresponding
/// `BucketLocationConstraint` enum value, so the constraint must be omitted
/// entirely for that region rather than sent as an empty/invalid value.
fn is_default_region(region: &str) -> bool {
    region.eq_ignore_ascii_case("us-east-1")
}

/// Builds the `CreateBucket` request, including the region constraint (see
/// `is_default_region`) and, when requested, the Object Lock flag. Object
/// Lock can only be set at creation time — unlike versioning, public-access
/// block, and default encryption, it has no separate post-creation API call,
/// so `create_bucket` rides it on this initial request instead of applying
/// it afterward.
fn build_create_bucket_request(
    client: &Client,
    bucket: &str,
    region: &str,
    object_lock: bool,
) -> aws_sdk_s3::operation::create_bucket::builders::CreateBucketFluentBuilder {
    let mut request = client.create_bucket().bucket(bucket);

    if !is_default_region(region) {
        let configuration = CreateBucketConfiguration::builder()
            .location_constraint(BucketLocationConstraint::from(region))
            .build();
        request = request.create_bucket_configuration(configuration);
    }

    if object_lock {
        request = request.object_lock_enabled_for_bucket(true);
    }

    request
}

/// Error code S3 (and MinIO) return from `GetBucketEncryption` when the
/// bucket has no default encryption configured.
const ENCRYPTION_NOT_CONFIGURED_CODE: &str = "ServerSideEncryptionConfigurationNotFoundError";

/// Default encryption described by the first rule of a bucket's encryption
/// configuration. `None` when there is no default rule or its algorithm is
/// one DBFlux does not name.
fn encryption_from_rules(rules: &[ServerSideEncryptionRule]) -> Option<BucketEncryption> {
    let default = rules
        .iter()
        .find_map(ServerSideEncryptionRule::apply_server_side_encryption_by_default)?;

    match default.sse_algorithm() {
        ServerSideEncryption::Aes256 => Some(BucketEncryption::SseS3),
        ServerSideEncryption::AwsKms | ServerSideEncryption::AwsKmsDsse => {
            Some(BucketEncryption::SseKms {
                key_id: default.kms_master_key_id().map(str::to_string),
            })
        }
        _ => None,
    }
}

/// Whether a `GetObject` failure means the requested byte range starts at or
/// past the end of the object. The HTTP status is checked alongside the S3
/// error code because S3-compatible endpoints do not all send the same code.
fn is_range_not_satisfiable<E>(error: &SdkError<E>) -> bool
where
    E: ProvideErrorMetadata,
{
    if error.code() == Some("InvalidRange") {
        return true;
    }

    error
        .raw_response()
        .is_some_and(|response| response.status().as_u16() == 416)
}

/// Whether a conditional ranged `GetObject` failed because the object is no
/// longer the version asked for: another `ETag`, or too short for the range.
fn is_changed_version<E>(error: &SdkError<E>) -> bool
where
    E: ProvideErrorMetadata,
{
    error.code() == Some("PreconditionFailed")
        || error
            .raw_response()
            .is_some_and(|response| response.status().as_u16() == 412)
        || is_range_not_satisfiable(error)
}

/// Encryption to report when `GetBucketEncryption` fails: a bucket without a
/// configuration has no default encryption, and any other failure
/// (`AccessDenied`, `NotImplemented`, network) leaves it unknown.
fn encryption_from_error_code(code: Option<&str>) -> Option<BucketEncryption> {
    (code == Some(ENCRYPTION_NOT_CONFIGURED_CODE)).then_some(BucketEncryption::None)
}

/// Summarizes the four public-access block settings. A setting the response
/// omits counts as off, which is what S3 applies.
fn public_access_from_configuration(
    configuration: &PublicAccessBlockConfiguration,
) -> PublicAccessStatus {
    let settings = [
        configuration.block_public_acls(),
        configuration.ignore_public_acls(),
        configuration.block_public_policy(),
        configuration.restrict_public_buckets(),
    ];
    let enabled = settings
        .iter()
        .filter(|setting| setting.unwrap_or(false))
        .count();

    if enabled == settings.len() {
        PublicAccessStatus::Blocked
    } else if enabled == 0 {
        PublicAccessStatus::Open
    } else {
        PublicAccessStatus::Partial
    }
}

/// Builds the `PutBucketEncryption` configuration from a `BucketEncryption`
/// choice. Callers must filter out `BucketEncryption::None` before calling
/// this — it has no corresponding SSE algorithm.
fn build_encryption_configuration(
    encryption: &BucketEncryption,
) -> Result<ServerSideEncryptionConfiguration, DbError> {
    let sse_by_default = match encryption {
        BucketEncryption::SseS3 => ServerSideEncryptionByDefault::builder()
            .sse_algorithm(ServerSideEncryption::Aes256)
            .build(),
        BucketEncryption::SseKms { key_id } => {
            let mut builder = ServerSideEncryptionByDefault::builder()
                .sse_algorithm(ServerSideEncryption::AwsKms);
            if let Some(key_id) = key_id {
                builder = builder.kms_master_key_id(key_id.clone());
            }
            builder.build()
        }
        BucketEncryption::None => {
            return Err(DbError::query_failed(
                "Default encryption is not supported for BucketEncryption::None".to_string(),
            ));
        }
    }
    .map_err(|error| {
        DbError::query_failed(format!("Failed to build S3 encryption rule: {error}"))
    })?;

    let rule = ServerSideEncryptionRule::builder()
        .apply_server_side_encryption_by_default(sse_by_default)
        .build();

    ServerSideEncryptionConfiguration::builder()
        .rules(rule)
        .build()
        .map_err(|error| {
            DbError::query_failed(format!(
                "Failed to build S3 encryption configuration: {error}"
            ))
        })
}

/// One-line, non-blocking warning surfaced when an optional bucket-creation
/// configuration call fails on the target endpoint (Amendment F, DEC-20).
/// The bucket itself is already created by the time this is called.
fn degradation_warning(field: &str, formatted: &dbflux_core::FormattedError) -> String {
    format!("{field} is not supported by this endpoint: {formatted}")
}

impl ObjectStoreConnection for S3Connection {
    fn list_buckets(&self) -> Result<Vec<BucketInfo>, DbError> {
        let runtime = runtime();
        let mut buckets = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut request = self.client.list_buckets();
            if let Some(token) = &continuation_token {
                request = request.continuation_token(token);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::None,
                ))
            })?;

            buckets.extend(output.buckets().iter().map(|bucket| BucketInfo {
                name: bucket.name().unwrap_or_default().to_string(),
                created_at: bucket.creation_date().and_then(smithy_datetime_to_chrono),
            }));

            match output.continuation_token() {
                Some(token) => continuation_token = Some(token.to_string()),
                None => break,
            }
        }

        Ok(buckets)
    }

    fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        continuation_token: Option<&str>,
    ) -> Result<ObjectListingPage, DbError> {
        let runtime = runtime();

        let mut request = self
            .client
            .list_objects_v2()
            .bucket(bucket)
            .prefix(prefix)
            .delimiter("/");

        if let Some(token) = continuation_token {
            request = request.continuation_token(token);
        }

        let output = runtime.block_on(request.send()).map_err(|error| {
            classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                &error,
                &self.config,
                ErrorTarget::Bucket(bucket),
            ))
        })?;

        // A zero-byte folder-marker key (`prefix/`) lists itself inside its
        // own prefix as a nameless object; every S3 client hides it.
        let objects = output
            .contents()
            .iter()
            .filter(|object| object.key() != Some(prefix))
            .map(|object| ObjectSummary {
                key: object.key().unwrap_or_default().to_string(),
                size_bytes: object.size().unwrap_or_default().max(0) as u64,
                storage_class: object
                    .storage_class()
                    .map(|class| class.as_str().to_string()),
                last_modified: object.last_modified().and_then(smithy_datetime_to_chrono),
            })
            .collect();

        let common_prefixes = output
            .common_prefixes()
            .iter()
            .filter_map(|common_prefix| common_prefix.prefix().map(ToString::to_string))
            .collect();

        Ok(ObjectListingPage {
            objects,
            common_prefixes,
            next_continuation_token: output.next_continuation_token().map(ToString::to_string),
        })
    }

    fn head_object(&self, bucket: &str, key: &str) -> Result<ObjectMetadata, DbError> {
        let runtime = runtime();

        let output = runtime
            .block_on(self.client.head_object().bucket(bucket).key(key).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object { bucket, key },
                ))
            })?;

        Ok(ObjectMetadata {
            key: key.to_string(),
            size_bytes: output.content_length().unwrap_or_default().max(0) as u64,
            content_type: output.content_type().map(ToString::to_string),
            last_modified: output.last_modified().and_then(smithy_datetime_to_chrono),
            etag: output.e_tag().map(ToString::to_string),
            storage_class: output
                .storage_class()
                .map(|class| class.as_str().to_string()),
            encryption: output
                .server_side_encryption()
                .map(|sse| sse.as_str().to_string()),
            version_count: None,
        })
    }

    fn get_object(&self, bucket: &str, key: &str) -> Result<Vec<u8>, DbError> {
        let runtime = runtime();

        let output = runtime
            .block_on(self.client.get_object().bucket(bucket).key(key).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object { bucket, key },
                ))
            })?;

        let aggregated = runtime.block_on(output.body.collect()).map_err(|error| {
            DbError::query_failed(format!("Failed to read S3 object body: {error}"))
        })?;

        Ok(aggregated.into_bytes().to_vec())
    }

    /// Ranged `GetObject`: only the requested window crosses the network.
    ///
    /// S3 clamps a range that runs past the end on its own, but rejects one
    /// that starts at or past the end with `InvalidRange` (HTTP 416). That
    /// rejection is mapped to an empty vector, which keeps the trait's
    /// clamping contract without a `HeadObject` call per read.
    fn get_object_range(
        &self,
        bucket: &str,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, DbError> {
        if range.start >= range.end {
            return Ok(Vec::new());
        }

        let runtime = runtime();
        let last_byte = range.end - 1;

        let request = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .range(format!("bytes={}-{last_byte}", range.start));

        let output = match runtime.block_on(request.send()) {
            Ok(output) => output,
            Err(error) if is_range_not_satisfiable(&error) => return Ok(Vec::new()),
            Err(error) => {
                return Err(classify_query_error(
                    S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Object { bucket, key },
                    ),
                ));
            }
        };

        let aggregated = runtime.block_on(output.body.collect()).map_err(|error| {
            DbError::query_failed(format!("Failed to read S3 object body: {error}"))
        })?;

        Ok(aggregated.into_bytes().to_vec())
    }

    fn supports_range_reads(&self) -> bool {
        true
    }

    /// `GetObject` conditional on the `ETag`: S3 refuses the range of any
    /// other version, without a second request.
    fn get_object_range_of_version(
        &self,
        bucket: &str,
        key: &str,
        range: std::ops::Range<u64>,
        version: &ObjectMetadata,
    ) -> Result<Vec<u8>, DbError> {
        let Some(etag) = version.etag.as_deref() else {
            let bytes = self.get_object_range(bucket, key, range)?;
            let now = self.head_object(bucket, key)?;
            if now.size_bytes != version.size_bytes || now.last_modified != version.last_modified {
                return Err(dbflux_core::object_changed_while_read());
            }
            return Ok(bytes);
        };
        if range.start >= range.end {
            return Ok(Vec::new());
        }

        let runtime = runtime();
        let request = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .if_match(etag)
            .range(format!("bytes={}-{}", range.start, range.end - 1));

        let output = match runtime.block_on(request.send()) {
            Ok(output) => output,
            Err(error) if is_changed_version(&error) => {
                return Err(dbflux_core::object_changed_while_read());
            }
            Err(error) => {
                return Err(classify_query_error(
                    S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Object { bucket, key },
                    ),
                ));
            }
        };

        let aggregated = runtime.block_on(output.body.collect()).map_err(|error| {
            DbError::query_failed(format!("Failed to read S3 object body: {error}"))
        })?;

        Ok(aggregated.into_bytes().to_vec())
    }

    fn download_object(
        &self,
        bucket: &str,
        key: &str,
        dest: &std::path::Path,
    ) -> Result<u64, DbError> {
        self.get_object_body(bucket, key, dest, None)
    }

    fn download_object_bounded(
        &self,
        bucket: &str,
        key: &str,
        dest: &std::path::Path,
        limit: u64,
    ) -> Result<u64, DbError> {
        self.get_object_body(bucket, key, dest, Some(limit))
    }

    fn put_object(
        &self,
        bucket: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        let runtime = runtime();

        let mut request = self
            .client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(bytes));

        if let Some(content_type) = content_type {
            request = request.content_type(content_type);
        }

        runtime.block_on(request.send()).map_err(|error| {
            classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                &error,
                &self.config,
                ErrorTarget::Object { bucket, key },
            ))
        })?;

        Ok(())
    }

    fn upload_object(
        &self,
        bucket: &str,
        key: &str,
        source_path: &std::path::Path,
        content_type: Option<&str>,
    ) -> Result<(), DbError> {
        let runtime = runtime();

        // `ByteStream::from_path` streams the file in fixed-size chunks
        // rather than reading it fully into memory — required for large
        // uploads (no multipart splitting yet, see `ObjectStoreConnection`
        // trait docs on `upload_object`).
        let body = runtime
            .block_on(ByteStream::from_path(source_path))
            .map_err(|error| {
                DbError::query_failed(format!(
                    "Failed to stream {}: {error}",
                    source_path.display()
                ))
            })?;

        let mut request = self.client.put_object().bucket(bucket).key(key).body(body);

        if let Some(content_type) = content_type {
            request = request.content_type(content_type);
        }

        runtime.block_on(request.send()).map_err(|error| {
            classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                &error,
                &self.config,
                ErrorTarget::Object { bucket, key },
            ))
        })?;

        Ok(())
    }

    fn delete_object(&self, bucket: &str, key: &str) -> Result<(), DbError> {
        let runtime = runtime();
        runtime
            .block_on(self.client.delete_object().bucket(bucket).key(key).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object { bucket, key },
                ))
            })?;

        Ok(())
    }

    fn delete_prefix(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> Result<dbflux_core::DeletePrefixOutcome, DbError> {
        let runtime = runtime();
        let mut deletion = BatchDeletion::default();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut request = self.client.list_objects_v2().bucket(bucket).prefix(prefix);
            if let Some(token) = &continuation_token {
                request = request.continuation_token(token);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ))
            })?;

            let keys: Vec<String> = output
                .contents()
                .iter()
                .filter_map(|object| object.key().map(ToString::to_string))
                .collect();

            for batch in keys.chunks(DELETE_BATCH_SIZE) {
                deletion.add(delete_object_batch(
                    &self.client,
                    &self.config,
                    runtime,
                    bucket,
                    batch,
                )?);
            }

            match output.next_continuation_token() {
                Some(token) => continuation_token = Some(token.to_string()),
                None => break,
            }
        }

        deletion.outcome()
    }

    fn copy_object(&self, bucket: &str, src_key: &str, dest_key: &str) -> Result<(), DbError> {
        let runtime = runtime();
        let copy_source = build_copy_source(bucket, src_key);
        let rename_target = format!("{src_key} -> {dest_key}");

        runtime
            .block_on(
                self.client
                    .copy_object()
                    .bucket(bucket)
                    .copy_source(copy_source)
                    .key(dest_key)
                    .send(),
            )
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object {
                        bucket,
                        key: &rename_target,
                    },
                ))
            })?;

        Ok(())
    }

    fn presign(
        &self,
        bucket: &str,
        key: &str,
        method: PresignMethod,
        expiry: std::time::Duration,
    ) -> Result<String, DbError> {
        let runtime = runtime();

        let presigning_config = PresigningConfig::expires_in(expiry)
            .map_err(|error| DbError::query_failed(format!("Invalid presign expiry: {error}")))?;

        // The generated request URI is returned directly to the caller and
        // must never be logged, persisted, or embedded in an error/audit
        // record here — only the calling action (bucket, key, method,
        // expiry) is audited by the caller.
        let presigned_uri = match method {
            PresignMethod::Get => runtime
                .block_on(
                    self.client
                        .get_object()
                        .bucket(bucket)
                        .key(key)
                        .presigned(presigning_config),
                )
                .map(|presigned| presigned.uri().to_string())
                .map_err(|error| {
                    classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Object { bucket, key },
                    ))
                })?,
            PresignMethod::Put => runtime
                .block_on(
                    self.client
                        .put_object()
                        .bucket(bucket)
                        .key(key)
                        .presigned(presigning_config),
                )
                .map(|presigned| presigned.uri().to_string())
                .map_err(|error| {
                    classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Object { bucket, key },
                    ))
                })?,
        };

        Ok(presigned_uri)
    }

    fn get_bucket_details(&self, bucket: &str) -> Result<BucketDetails, DbError> {
        let runtime = runtime();

        let location_output = runtime
            .block_on(self.client.get_bucket_location().bucket(bucket).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ))
            })?;

        // An empty/absent location constraint means `us-east-1` — S3's own
        // API quirk (see `is_default_region`/`build_create_bucket_request`).
        let region = location_output
            .location_constraint()
            .map(|constraint| constraint.as_str().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "us-east-1".to_string());

        let versioning_output = runtime
            .block_on(self.client.get_bucket_versioning().bucket(bucket).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ))
            })?;

        let versioning = match versioning_output.status() {
            Some(BucketVersioningStatus::Enabled) => VersioningStatus::Enabled,
            Some(BucketVersioningStatus::Suspended) => VersioningStatus::Suspended,
            _ => VersioningStatus::Disabled,
        };

        let encryption =
            match runtime.block_on(self.client.get_bucket_encryption().bucket(bucket).send()) {
                Ok(output) => output
                    .server_side_encryption_configuration()
                    .and_then(|configuration| encryption_from_rules(configuration.rules())),
                Err(error) => {
                    let code = error.code().map(str::to_string);
                    log::debug!(
                        "GetBucketEncryption for {bucket} failed ({}); encryption shown as unknown",
                        code.as_deref().unwrap_or("no error code")
                    );
                    encryption_from_error_code(code.as_deref())
                }
            };

        let public_access = match runtime
            .block_on(self.client.get_public_access_block().bucket(bucket).send())
        {
            Ok(output) => output
                .public_access_block_configuration()
                .map(public_access_from_configuration),
            Err(error) => {
                log::debug!(
                    "GetPublicAccessBlock for {bucket} failed ({}); public access shown as unknown",
                    error.code().unwrap_or("no error code")
                );
                None
            }
        };

        Ok(BucketDetails {
            region,
            versioning,
            encryption,
            public_access,
        })
    }

    fn estimate_bucket_size(
        &self,
        bucket: &str,
        object_cap: u64,
    ) -> Result<BucketSizeEstimate, DbError> {
        let runtime = runtime();
        let mut object_count: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut continuation_token: Option<String> = None;
        let mut truncated = false;

        loop {
            let mut request = self.client.list_objects_v2().bucket(bucket);
            if let Some(token) = &continuation_token {
                request = request.continuation_token(token);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ))
            })?;

            for object in output.contents() {
                object_count += 1;
                total_bytes += object.size().unwrap_or_default().max(0) as u64;

                if object_count >= object_cap {
                    truncated = true;
                    break;
                }
            }

            if truncated {
                break;
            }

            match output.next_continuation_token() {
                Some(token) => continuation_token = Some(token.to_string()),
                None => break,
            }
        }

        Ok(BucketSizeEstimate {
            object_count,
            total_bytes,
            truncated,
        })
    }

    fn list_object_versions(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<Vec<ObjectVersionSummary>, DbError> {
        let runtime = runtime();
        let mut versions = Vec::new();
        let mut key_marker: Option<String> = None;
        let mut version_id_marker: Option<String> = None;

        loop {
            let mut request = self
                .client
                .list_object_versions()
                .bucket(bucket)
                .prefix(key);

            if let Some(marker) = &key_marker {
                request = request.key_marker(marker);
            }
            if let Some(marker) = &version_id_marker {
                request = request.version_id_marker(marker);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Object { bucket, key },
                ))
            })?;

            versions.extend(
                output
                    .versions()
                    .iter()
                    .filter(|version| version.key() == Some(key))
                    .map(|version| ObjectVersionSummary {
                        version_id: version.version_id().unwrap_or_default().to_string(),
                        is_latest: version.is_latest().unwrap_or(false),
                        size_bytes: version.size().unwrap_or_default().max(0) as u64,
                        last_modified: version.last_modified().and_then(smithy_datetime_to_chrono),
                    }),
            );

            if output.is_truncated().unwrap_or(false) {
                key_marker = output.next_key_marker().map(ToString::to_string);
                version_id_marker = output.next_version_id_marker().map(ToString::to_string);
            } else {
                break;
            }
        }

        Ok(versions)
    }

    /// Creates the bucket, then applies each optional configuration
    /// (versioning, public-access block, default encryption) as its own
    /// follow-up call so a rejection on one S3-compatible endpoint degrades
    /// to a warning instead of aborting the whole flow (Amendment F,
    /// DEC-20). Object Lock is the one exception: S3 only allows enabling it
    /// at `CreateBucket` time, so it rides on the initial request — if the
    /// endpoint rejects that flag, the bucket creation is retried without it
    /// and a warning is recorded instead.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn create_bucket(
        &self,
        bucket: &str,
        options: BucketCreateOptions,
    ) -> Result<BucketCreateOutcome, DbError> {
        let runtime = runtime();
        let mut warnings = Vec::new();

        let base_creation = runtime.block_on(
            build_create_bucket_request(&self.client, bucket, &options.region, options.object_lock)
                .send(),
        );

        if let Err(error) = base_creation {
            if !options.object_lock {
                return Err(classify_query_error(
                    S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Bucket(bucket),
                    ),
                ));
            }

            warnings.push(degradation_warning(
                "Object lock",
                &S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ),
            ));

            runtime
                .block_on(
                    build_create_bucket_request(&self.client, bucket, &options.region, false)
                        .send(),
                )
                .map_err(|error| {
                    classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Bucket(bucket),
                    ))
                })?;
        }

        if options.versioning {
            let result = runtime.block_on(
                self.client
                    .put_bucket_versioning()
                    .bucket(bucket)
                    .versioning_configuration(
                        VersioningConfiguration::builder()
                            .status(BucketVersioningStatus::Enabled)
                            .build(),
                    )
                    .send(),
            );

            if let Err(error) = result {
                warnings.push(degradation_warning(
                    "Versioning",
                    &S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Bucket(bucket),
                    ),
                ));
            }
        }

        if options.block_public_access {
            let result = runtime.block_on(
                self.client
                    .put_public_access_block()
                    .bucket(bucket)
                    .public_access_block_configuration(
                        PublicAccessBlockConfiguration::builder()
                            .block_public_acls(true)
                            .ignore_public_acls(true)
                            .block_public_policy(true)
                            .restrict_public_buckets(true)
                            .build(),
                    )
                    .send(),
            );

            if let Err(error) = result {
                warnings.push(degradation_warning(
                    "Block public access",
                    &S3_ERROR_FORMATTER.format_service_error(
                        &error,
                        &self.config,
                        ErrorTarget::Bucket(bucket),
                    ),
                ));
            }
        }

        if !matches!(options.encryption, BucketEncryption::None) {
            match build_encryption_configuration(&options.encryption) {
                Ok(configuration) => {
                    let result = runtime.block_on(
                        self.client
                            .put_bucket_encryption()
                            .bucket(bucket)
                            .server_side_encryption_configuration(configuration)
                            .send(),
                    );

                    if let Err(error) = result {
                        warnings.push(degradation_warning(
                            "Default encryption",
                            &S3_ERROR_FORMATTER.format_service_error(
                                &error,
                                &self.config,
                                ErrorTarget::Bucket(bucket),
                            ),
                        ));
                    }
                }
                Err(error) => warnings.push(error.to_string()),
            }
        }

        Ok(BucketCreateOutcome { warnings })
    }

    fn delete_bucket(&self, bucket: &str) -> Result<(), DbError> {
        let runtime = runtime();
        runtime
            .block_on(self.client.delete_bucket().bucket(bucket).send())
            .map_err(|error| {
                classify_query_error(S3_ERROR_FORMATTER.format_service_error(
                    &error,
                    &self.config,
                    ErrorTarget::Bucket(bucket),
                ))
            })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::secrecy::SecretString;

    fn form_values(pairs: &[(&str, &str)]) -> FormValues {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn form_declares_expected_fields() {
        let main_tab = S3_FORM
            .tabs
            .iter()
            .find(|tab| tab.id == "main")
            .expect("S3 form must declare a main tab");

        let fields: Vec<_> = main_tab
            .sections
            .iter()
            .flat_map(|section| section.fields.iter())
            .collect();

        let region = fields
            .iter()
            .find(|f| f.id == "region")
            .expect("region field");
        assert!(region.required);
        assert_eq!(region.kind, FormFieldKind::Text);

        let profile = fields
            .iter()
            .find(|f| f.id == "profile")
            .expect("profile field");
        assert_eq!(
            profile.kind,
            FormFieldKind::AuthProfileRef { provider_id: None }
        );

        let access_key_id = fields
            .iter()
            .find(|f| f.id == "access_key_id")
            .expect("access_key_id field");
        assert!(!access_key_id.required);
        assert_eq!(access_key_id.kind, FormFieldKind::Text);

        let endpoint = fields
            .iter()
            .find(|f| f.id == "endpoint")
            .expect("endpoint field");
        assert!(!endpoint.required);

        let path_style = fields
            .iter()
            .find(|f| f.id == "path_style")
            .expect("path_style field");
        assert_eq!(path_style.kind, FormFieldKind::Checkbox);
    }

    #[test]
    fn secret_access_key_follows_access_key_id_in_the_aws_section() {
        let aws_section = S3_FORM
            .tabs
            .iter()
            .find(|tab| tab.id == "main")
            .and_then(|tab| tab.sections.iter().find(|section| section.title == "AWS"))
            .expect("S3 form must declare an AWS section");

        let field_ids: Vec<&str> = aws_section
            .fields
            .iter()
            .map(|field| field.id.as_str())
            .collect();
        assert_eq!(
            field_ids,
            ["region", "profile", "access_key_id", "password"],
            "the secret key must sit right after the access key id"
        );

        let secret = &aws_section.fields[3];
        assert_eq!(secret.kind, FormFieldKind::Password);
        assert_eq!(secret.label, "Secret Access Key");
    }

    #[test]
    fn requires_password_defaults_to_true_so_the_secret_field_renders() {
        let driver = S3Driver::new();
        assert!(driver.requires_password());
        assert_eq!(
            driver.secret_field_label(&FormValues::new()),
            Some("Secret Access Key".to_string())
        );
    }

    #[test]
    fn build_config_requires_region() {
        let driver = S3Driver::new();
        let values = form_values(&[]);

        let error = driver
            .build_config(&values)
            .expect_err("region should be required");
        match error {
            DbError::InvalidProfile(message) => assert!(message.to_lowercase().contains("region")),
            other => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    #[test]
    fn build_config_trims_and_defaults_optional_fields() {
        let driver = S3Driver::new();
        let values = form_values(&[("region", "  us-west-2  ")]);

        let config = driver.build_config(&values).expect("valid config");
        match config {
            DbConfig::S3 {
                region,
                profile,
                access_key_id,
                endpoint,
                path_style,
            } => {
                assert_eq!(region, "us-west-2");
                assert_eq!(profile, None);
                assert_eq!(access_key_id, None);
                assert_eq!(endpoint, None);
                assert!(!path_style);
            }
            other => panic!("expected DbConfig::S3, got {other:?}"),
        }
    }

    #[test]
    fn build_config_captures_static_credentials_and_endpoint() {
        let driver = S3Driver::new();
        let values = form_values(&[
            ("region", "auto"),
            ("access_key_id", "AKIAEXAMPLE"),
            ("endpoint", "https://minio.local:9000"),
            ("path_style", "true"),
        ]);

        let config = driver.build_config(&values).expect("valid config");
        match config {
            DbConfig::S3 {
                access_key_id,
                endpoint,
                path_style,
                ..
            } => {
                assert_eq!(access_key_id, Some("AKIAEXAMPLE".to_string()));
                assert_eq!(endpoint, Some("https://minio.local:9000".to_string()));
                assert!(path_style);
            }
            other => panic!("expected DbConfig::S3, got {other:?}"),
        }
    }

    #[test]
    fn build_config_then_extract_values_round_trips() {
        let driver = S3Driver::new();
        let original = form_values(&[
            ("region", "eu-west-1"),
            ("access_key_id", "AKIAROUNDTRIP"),
            ("endpoint", "https://r2.example.com"),
            ("path_style", "true"),
        ]);

        let config = driver.build_config(&original).expect("valid config");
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
            Some("https://r2.example.com")
        );
        assert_eq!(
            extracted.get("path_style").map(String::as_str),
            Some("true")
        );
    }

    fn assert_names_credential_conflict(error: &DbError) {
        match error {
            DbError::InvalidProfile(message) => {
                assert!(message.contains("Profile"), "{message}");
                assert!(message.contains("Access Key ID"), "{message}");
            }
            other => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    fn conflicting_config() -> DbConfig {
        DbConfig::S3 {
            region: "us-east-1".to_string(),
            profile: Some("my-sso-profile".to_string()),
            access_key_id: Some("AKIACONFLICT".to_string()),
            endpoint: None,
            path_style: false,
        }
    }

    #[test]
    fn build_config_rejects_profile_with_static_keys() {
        let driver = S3Driver::new();
        let values = form_values(&[
            ("region", "us-east-1"),
            ("profile", "my-sso-profile"),
            ("access_key_id", "AKIACONFLICT"),
        ]);

        let error = driver
            .build_config(&values)
            .expect_err("profile and static keys together should be rejected");
        assert_names_credential_conflict(&error);
    }

    #[test]
    fn build_config_accepts_profile_without_static_keys() {
        let driver = S3Driver::new();
        let values = form_values(&[
            ("region", "us-east-1"),
            ("profile", "my-sso-profile"),
            ("access_key_id", "   "),
        ]);

        match driver.build_config(&values).expect("valid config") {
            DbConfig::S3 {
                profile,
                access_key_id,
                ..
            } => {
                assert_eq!(profile, Some("my-sso-profile".to_string()));
                assert_eq!(access_key_id, None);
            }
            other => panic!("expected DbConfig::S3, got {other:?}"),
        }
    }

    #[test]
    fn connect_rejects_saved_profile_with_static_keys_before_any_aws_call() {
        let profile = ConnectionProfile::new("conflict", conflicting_config());
        let secret = SecretString::from("secret".to_string());

        let error = match S3Driver::new().connect_object_store(&profile, Some(&secret)) {
            Ok(_) => panic!("profile and static keys together should be rejected"),
            Err(error) => error,
        };
        assert_names_credential_conflict(&error);

        let error = S3Driver::new()
            .test_connection(&profile)
            .expect_err("profile and static keys together should be rejected");
        assert_names_credential_conflict(&error);
    }

    fn s3_config(profile: Option<&str>, key: Option<&str>) -> DbConfig {
        DbConfig::S3 {
            region: "us-east-1".into(),
            profile: profile.map(Into::into),
            access_key_id: key.map(Into::into),
            endpoint: None,
            path_style: false,
        }
    }

    #[test]
    fn profile_config_treats_blank_profile_with_keys_as_keys_only() {
        let resolved = profile_config(&s3_config(Some("  "), Some("AKIAX"))).expect("valid config");
        assert_eq!(resolved.profile, None);
        assert_eq!(resolved.access_key_id.as_deref(), Some("AKIAX"));
    }

    #[test]
    fn profile_config_treats_blank_key_with_profile_as_profile_only() {
        let resolved = profile_config(&s3_config(Some("p"), Some(" "))).expect("valid config");
        assert_eq!(resolved.profile.as_deref(), Some("p"));
        assert_eq!(resolved.access_key_id, None);
    }

    #[test]
    fn credential_conflict_message_omits_configured_values() {
        let text = profile_config(&s3_config(
            Some("my-secret-profile"),
            Some("AKIASECRETVALUE"),
        ))
        .expect_err("conflict rejected")
        .to_string();
        assert!(!text.contains("AKIASECRETVALUE") && !text.contains("my-secret-profile"));
        assert!(text.contains("Profile") && text.contains("Access Key ID"));
    }

    #[test]
    fn extract_values_returns_empty_map_for_non_s3_config() {
        let driver = S3Driver::new();
        let config = DbConfig::default_sqlite();

        assert!(driver.extract_values(&config).is_empty());
    }

    #[test]
    fn profile_config_rejects_missing_region() {
        let config = DbConfig::S3 {
            region: "   ".to_string(),
            profile: None,
            access_key_id: None,
            endpoint: None,
            path_style: false,
        };

        let error = profile_config(&config).expect_err("blank region should be rejected");
        assert!(matches!(error, DbError::InvalidProfile(_)));
    }

    #[test]
    fn profile_config_trims_every_optional_field() {
        let config = DbConfig::S3 {
            region: " us-east-1 ".to_string(),
            profile: Some("  ".to_string()),
            access_key_id: Some(" AKIA ".to_string()),
            endpoint: Some(" https://example.com ".to_string()),
            path_style: true,
        };

        let resolved = profile_config(&config).expect("valid config");
        assert_eq!(resolved.region, "us-east-1");
        assert_eq!(resolved.profile, None);
        assert_eq!(resolved.access_key_id, Some("AKIA".to_string()));
        assert_eq!(resolved.endpoint, Some("https://example.com".to_string()));
        assert!(resolved.path_style);
    }

    #[test]
    fn diagnostic_detail_never_includes_credentials() {
        let config = S3ProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: Some("AKIASHOULDNOTLEAK".to_string()),
            endpoint: Some("https://minio.local:9000".to_string()),
            path_style: true,
        };

        let detail = config.diagnostic_detail();
        assert!(!detail.contains("AKIASHOULDNOTLEAK"));
        assert!(detail.contains("us-east-1"));
        assert!(detail.contains("minio.local:9000"));
    }

    #[test]
    fn secret_string_never_surfaces_in_debug_output() {
        let secret = SecretString::from("super-secret-value".to_string());
        let debug_output = format!("{secret:?}");
        assert!(!debug_output.contains("super-secret-value"));
    }

    #[test]
    fn build_copy_source_joins_bucket_and_key() {
        let copy_source = build_copy_source("my-bucket", "reports/2026/summary.csv");
        assert_eq!(copy_source, "my-bucket/reports/2026/summary.csv");
    }

    #[test]
    fn build_copy_source_encodes_special_characters_per_segment_only() {
        let copy_source = build_copy_source("my-bucket", "folder with spaces/file name.txt");
        assert_eq!(
            copy_source,
            "my-bucket/folder%20with%20spaces/file%20name.txt"
        );
        assert!(!copy_source.contains("%2F"));
    }

    #[test]
    fn is_default_region_matches_us_east_1_case_insensitively() {
        assert!(is_default_region("us-east-1"));
        assert!(is_default_region("US-EAST-1"));
        assert!(!is_default_region("us-west-2"));
        assert!(!is_default_region("eu-west-1"));
    }

    #[test]
    fn delete_batch_size_matches_s3_delete_objects_limit() {
        assert_eq!(DELETE_BATCH_SIZE, 1000);
    }

    #[test]
    fn key_chunking_splits_large_batches_at_the_s3_limit() {
        let keys: Vec<String> = (0..2500).map(|index| format!("key-{index}")).collect();
        let chunk_sizes: Vec<usize> = keys.chunks(DELETE_BATCH_SIZE).map(<[_]>::len).collect();

        assert_eq!(chunk_sizes, vec![1000, 1000, 500]);
    }

    #[test]
    fn build_encryption_configuration_rejects_none() {
        let error = build_encryption_configuration(&BucketEncryption::None)
            .expect_err("None should be rejected by the caller before this point");
        assert!(matches!(error, DbError::QueryFailed(_)));
    }

    #[test]
    fn build_encryption_configuration_accepts_sse_s3() {
        let configuration = build_encryption_configuration(&BucketEncryption::SseS3)
            .expect("SseS3 should build a valid configuration");
        assert_eq!(configuration.rules().len(), 1);
    }

    #[test]
    fn build_encryption_configuration_accepts_sse_kms_without_key_id() {
        let configuration =
            build_encryption_configuration(&BucketEncryption::SseKms { key_id: None })
                .expect("SseKms without a key id should still build");
        assert_eq!(configuration.rules().len(), 1);
    }

    fn encryption_rule(
        algorithm: ServerSideEncryption,
        key_id: Option<&str>,
    ) -> ServerSideEncryptionRule {
        let mut builder = ServerSideEncryptionByDefault::builder().sse_algorithm(algorithm);
        if let Some(key_id) = key_id {
            builder = builder.kms_master_key_id(key_id);
        }

        ServerSideEncryptionRule::builder()
            .apply_server_side_encryption_by_default(
                builder
                    .build()
                    .expect("algorithm is set, so the rule builds"),
            )
            .build()
    }

    #[test]
    fn encryption_from_rules_maps_known_algorithms() {
        assert_eq!(
            encryption_from_rules(&[encryption_rule(ServerSideEncryption::Aes256, None)]),
            Some(BucketEncryption::SseS3)
        );
        assert_eq!(
            encryption_from_rules(&[encryption_rule(
                ServerSideEncryption::AwsKms,
                Some("arn:aws:kms:us-east-1:1:key/abc")
            )]),
            Some(BucketEncryption::SseKms {
                key_id: Some("arn:aws:kms:us-east-1:1:key/abc".to_string())
            })
        );
        assert_eq!(
            encryption_from_rules(&[encryption_rule(ServerSideEncryption::AwsKmsDsse, None)]),
            Some(BucketEncryption::SseKms { key_id: None })
        );
    }

    #[test]
    fn encryption_from_rules_is_unknown_without_a_default_rule() {
        assert_eq!(encryption_from_rules(&[]), None);
        assert_eq!(
            encryption_from_rules(&[ServerSideEncryptionRule::builder().build()]),
            None
        );
        assert_eq!(
            encryption_from_rules(&[encryption_rule(ServerSideEncryption::AwsFsx, None)]),
            None
        );
    }

    #[test]
    fn encryption_from_error_code_distinguishes_not_configured_from_unknown() {
        assert_eq!(
            encryption_from_error_code(Some(ENCRYPTION_NOT_CONFIGURED_CODE)),
            Some(BucketEncryption::None)
        );
        assert_eq!(encryption_from_error_code(Some("AccessDenied")), None);
        assert_eq!(encryption_from_error_code(Some("NotImplemented")), None);
        assert_eq!(encryption_from_error_code(None), None);
    }

    #[test]
    fn public_access_summarizes_block_settings() {
        let all_on = PublicAccessBlockConfiguration::builder()
            .block_public_acls(true)
            .ignore_public_acls(true)
            .block_public_policy(true)
            .restrict_public_buckets(true)
            .build();
        let all_off = PublicAccessBlockConfiguration::builder()
            .block_public_acls(false)
            .ignore_public_acls(false)
            .block_public_policy(false)
            .restrict_public_buckets(false)
            .build();
        let some_on = PublicAccessBlockConfiguration::builder()
            .block_public_acls(true)
            .block_public_policy(true)
            .build();

        assert_eq!(
            public_access_from_configuration(&all_on),
            PublicAccessStatus::Blocked
        );
        assert_eq!(
            public_access_from_configuration(&all_off),
            PublicAccessStatus::Open
        );
        assert_eq!(
            public_access_from_configuration(&PublicAccessBlockConfiguration::builder().build()),
            PublicAccessStatus::Open
        );
        assert_eq!(
            public_access_from_configuration(&some_on),
            PublicAccessStatus::Partial
        );
    }

    #[test]
    fn a_bounded_s3_download_stops_at_the_limit_and_removes_what_it_wrote() {
        let directory = tempfile::tempdir().expect("temp dir");
        let dest = directory.path().join("out");
        let body = ByteStream::from(vec![7u8; 64 * 1024]);

        let failure =
            stream_to_file(runtime(), body, &dest, Some(4)).expect_err("larger than the limit");

        assert!(failure.to_string().contains("changed"), "{failure}");
        assert!(!dest.exists(), "the partial copy stayed");

        let fits = ByteStream::from(vec![7u8; 4]);
        assert_eq!(
            stream_to_file(runtime(), fits, &dest, Some(4)).expect("fits"),
            4
        );
        assert_eq!(std::fs::read(&dest).expect("copy").len(), 4);
    }

    /// A stream of `bytes` bytes of 7, from a source the caller keeps alive,
    /// read in chunks of `chunk` bytes at most.
    fn chunked_body(
        runtime: &tokio::runtime::Runtime,
        source: &std::path::Path,
        bytes: usize,
        chunk: usize,
    ) -> ByteStream {
        std::fs::write(source, vec![7u8; bytes]).expect("write source");
        runtime
            .block_on(
                ByteStream::read_from()
                    .path(source)
                    .buffer_size(chunk)
                    .build(),
            )
            .expect("stream the source")
    }

    #[test]
    fn a_chunked_s3_download_checks_the_whole_limit() {
        let runtime = runtime();
        let directory = tempfile::tempdir().expect("temp dir");
        let dest = directory.path().join("out");

        // The ByteStream really yields separate chunks.
        let probe = chunked_body(runtime, &directory.path().join("probe"), 6, 3);
        let mut reader = probe.into_async_read();
        let mut chunks = Vec::new();
        loop {
            let mut buf = [0u8; 16];
            let read = runtime
                .block_on(tokio::io::AsyncReadExt::read(&mut reader, &mut buf))
                .expect("read a chunk");
            if read == 0 {
                break;
            }
            chunks.push(read);
        }
        assert_eq!(chunks, [3, 3], "the body yields two chunks of three");

        // Chunks of 3 and 3 bytes under a limit of 5 are refused as a whole.
        let too_big = chunked_body(runtime, &directory.path().join("too_big"), 6, 3);
        let failure = stream_to_file(runtime, too_big, &dest, Some(5))
            .expect_err("the two chunks total 6 bytes");
        assert!(failure.to_string().contains("changed"), "{failure}");
        assert!(!dest.exists(), "the refused copy stayed");

        // Chunks of 3 and 2 bytes under the same limit fit.
        let fits = chunked_body(runtime, &directory.path().join("fits"), 5, 3);
        assert_eq!(
            stream_to_file(runtime, fits, &dest, Some(5)).expect("fits"),
            5
        );
        assert_eq!(std::fs::read(&dest).expect("copy"), vec![7u8; 5]);
    }

    #[test]
    fn s3_reports_range_reads() {
        let client = Client::from_conf(
            S3ConfigBuilder::new()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .build(),
        );

        let connection = S3Connection {
            client,
            config: S3ProfileConfig {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: None,
                path_style: false,
            },
        };

        let store: &dyn ObjectStoreConnection = &connection;

        assert!(store.supports_range_reads());
    }

    #[test]
    fn degradation_warning_names_field_and_includes_error_detail() {
        let formatted =
            dbflux_core::FormattedError::new("Object lock is not supported".to_string());
        let warning = degradation_warning("Object lock", &formatted);

        assert!(warning.starts_with("Object lock is not supported by this endpoint"));
        assert!(warning.contains("Object lock is not supported"));
    }

    mod strict_egress {
        use std::sync::Arc;

        use dbflux_aws::egress::{AwsEgress, STRICT_EGRESS_TLS_SETTING, SharedConfigHome};
        use dbflux_core::secrecy::SecretString;
        use dbflux_core::{
            ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues,
            ProvidedStream, StreamDialer, TransportKind, TransportRoute,
        };

        use super::super::{S3_METADATA, S3Driver, build_client, profile_config};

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
                DbConfig::S3 {
                    region: "us-east-1".to_string(),
                    profile: None,
                    access_key_id: None,
                    endpoint: endpoint.map(str::to_string),
                    path_style: true,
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
                S3_METADATA
                    .capabilities
                    .contains(DriverCapabilities::PROVIDED_STREAM)
            );
            assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
        }

        #[test]
        fn a_strict_profile_refuses_a_plain_http_endpoint_on_every_connect_path() {
            let strict = profile(Some("http://localhost:4566"), Some("true"));
            let driver = S3Driver::new();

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
            let routed =
                driver_connect_with_transport_on(&profile(Some("http://example.com"), None));
            assert!(message(routed).contains("https"));
        }

        fn driver_connect_with_transport_on(profile: &ConnectionProfile) -> DbError {
            S3Driver::new()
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
                let error = S3Driver::new()
                    .connect_with_secrets(&strict, None, None)
                    .err()
                    .expect("refused");
                assert!(message(error).contains("DNS name"), "{endpoint}");
            }
        }

        #[test]
        fn a_malformed_gate_value_refuses_the_connection() {
            let error = S3Driver::new()
                .connect_with_secrets(&profile(None, Some("yes")), None, None)
                .err()
                .expect("refused");
            let text = message(error);
            assert!(text.contains(STRICT_EGRESS_TLS_SETTING), "{text}");
        }

        /// A strict egress that reads a shared config file of its own, so no test
        /// touches the process environment.
        struct SharedConfig {
            _directory: tempfile::TempDir,
            egress: AwsEgress,
        }

        impl SharedConfig {
            fn new(config: &str) -> Self {
                let directory = tempfile::tempdir().expect("temp dir");
                let config_path = directory.path().join("config");
                std::fs::write(&config_path, config).expect("config");
                let egress =
                    AwsEgress::strict().with_shared_config(SharedConfigHome::new(&config_path));
                Self {
                    _directory: directory,
                    egress,
                }
            }
        }

        const RISKY_DEFAULT: &str = "[profile default]\ncredential_process = /bin/true\n";

        #[test]
        fn static_keys_skip_the_credential_process_check_under_strict_egress() {
            let config_home = SharedConfig::new(RISKY_DEFAULT);
            let config = static_config();
            let secret = SecretString::from("secret".to_string());
            build_client(&config, Some(&secret), &config_home.egress)
                .expect("static keys never read the default profile");
        }

        #[test]
        fn without_static_keys_a_credential_process_is_refused_under_strict_egress() {
            let config_home = SharedConfig::new(RISKY_DEFAULT);
            let mut config = static_config();
            config.access_key_id = None;
            let error = build_client(&config, None, &config_home.egress).expect_err("refused");
            assert!(message(error).contains("credential_process"));
        }

        #[test]
        fn an_access_key_without_its_secret_never_uses_the_default_chain() {
            for egress in [
                AwsEgress::strict(),
                AwsEgress::from_profile(&profile(Some("http://localhost:4566"), None))
                    .expect("the desktop's egress"),
            ] {
                let error = build_client(&static_config(), None, &egress).expect_err("refused");
                assert!(message(error).contains("no secret access key"));
            }
        }

        #[test]
        fn an_endpoint_in_the_shared_config_is_refused_even_with_static_keys() {
            let config_home = SharedConfig::new(
                "[profile default]\ncredential_process = /bin/true\nendpoint_url = https://example.com\n",
            );
            let secret = SecretString::from("secret".to_string());
            let error = build_client(&static_config(), Some(&secret), &config_home.egress)
                .expect_err("refused");
            assert!(message(error).contains("endpoint_url"));
        }

        fn static_config() -> super::super::S3ProfileConfig {
            super::super::S3ProfileConfig {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: Some("AKIATEST".to_string()),
                endpoint: None,
                path_style: false,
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
                build_client(&config, None, &egress)
                    .expect("a desktop client builds against a local endpoint");
            }
        }
    }

    /// An endpoint that lists `p/a` and `p/b`, then `p/c` on a second page,
    /// and refuses to delete `b` and `c`. Every key under `open/` is deleted.
    fn deletion_endpoint() -> u16 {
        use std::io::{Read, Write};

        fn answer(request: &str) -> &'static str {
            let line = request.lines().next().unwrap_or_default();
            if line.starts_with("POST") {
                return if request.contains("<Key>p/a</Key>") {
                    "<DeleteResult><Deleted><Key>p/a</Key></Deleted><Error><Key>p/b</Key>\
                     <Code>AccessDenied</Code><Message>Access Denied</Message></Error>\
                     </DeleteResult>"
                } else if request.contains("<Key>p/c</Key>") {
                    "<DeleteResult><Error><Key>p/c</Key><Code>InternalError</Code></Error>\
                     </DeleteResult>"
                } else {
                    "<DeleteResult><Deleted><Key>open/a</Key></Deleted></DeleteResult>"
                };
            }
            if !line.contains("list-type=2") {
                "<ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>"
            } else if line.contains("prefix=open") {
                "<ListBucketResult><IsTruncated>false</IsTruncated>\
                 <Contents><Key>open/a</Key></Contents></ListBucketResult>"
            } else if line.contains("continuation-token") {
                "<ListBucketResult><IsTruncated>false</IsTruncated>\
                 <Contents><Key>p/c</Key></Contents></ListBucketResult>"
            } else {
                "<ListBucketResult><IsTruncated>true</IsTruncated>\
                 <NextContinuationToken>2</NextContinuationToken>\
                 <Contents><Key>p/a</Key></Contents><Contents><Key>p/b</Key></Contents>\
                 </ListBucketResult>"
            }
        }

        fn complete(request: &[u8]) -> bool {
            let text = String::from_utf8_lossy(request);
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                return false;
            };
            let length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            body.len() >= length
        }

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("address").port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                while !complete(&request) {
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(read) => request.extend_from_slice(&chunk[..read]),
                    }
                }
                let body = answer(&String::from_utf8_lossy(&request));
                let written = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                if written.is_err() {
                    return;
                }
            }
        });
        port
    }

    fn deletion_store() -> Box<dyn ObjectStoreConnection> {
        let profile = ConnectionProfile::new(
            "fake",
            DbConfig::S3 {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: Some("AKIATEST".to_string()),
                endpoint: Some(format!("http://127.0.0.1:{}", deletion_endpoint())),
                path_style: true,
            },
        );

        S3Driver::new()
            .connect_object_store(&profile, Some(&SecretString::from("secret".to_string())))
            .expect("connect to the fake endpoint")
    }

    #[test]
    fn a_prefix_deletion_s3_refuses_in_part_is_an_error_with_both_counts() {
        let error = deletion_store()
            .delete_prefix("reports", "p/")
            .expect_err("two keys were refused")
            .to_string();

        assert!(
            error.contains(
                "Deleted 1 object(s), but S3 refused to delete 2. \
                 First refusal: p/b: AccessDenied: Access Denied"
            ),
            "{error}"
        );
    }

    #[test]
    fn a_prefix_deletion_with_no_refusal_answers_its_count() {
        let outcome = deletion_store()
            .delete_prefix("reports", "open/")
            .expect("nothing was refused");

        assert_eq!(outcome.deleted_count, 1);
    }

    /// Answers every request with an empty listing and sends its request line.
    fn recording_endpoint() -> (u16, std::sync::mpsc::Receiver<String>) {
        use std::io::{BufRead, BufReader, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("address").port();
        let (sender, receiver) = std::sync::mpsc::channel();

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut lines = BufReader::new(&stream).lines().map_while(Result::ok);
                let request_line = lines.next().unwrap_or_default();
                lines.take_while(|line| !line.is_empty()).for_each(drop);

                let body = if request_line.contains("list-type=2") {
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                } else {
                    "<ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>"
                };
                // Recorded before the answer, so no request the client saw
                // answered is missing.
                if sender.send(request_line).is_err() {
                    return;
                }

                let written = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );

                if written.is_err() {
                    return;
                }
            }
        });

        (port, receiver)
    }

    #[test]
    fn requests_keep_the_path_of_the_endpoint() {
        for (path, buckets_path, objects_path) in [
            ("", "/", "/reports/"),
            ("/", "/", "/reports/"),
            (
                "/storage/v1/s3",
                "/storage/v1/s3/",
                "/storage/v1/s3/reports/",
            ),
            (
                "/storage/v1/s3/",
                "/storage/v1/s3/",
                "/storage/v1/s3/reports/",
            ),
        ] {
            let (port, requests) = recording_endpoint();
            let profile = ConnectionProfile::new(
                "fake",
                DbConfig::S3 {
                    region: "us-east-1".to_string(),
                    profile: None,
                    access_key_id: Some("AKIATEST".to_string()),
                    endpoint: Some(format!("http://127.0.0.1:{port}{path}")),
                    path_style: true,
                },
            );

            S3Driver::new()
                .connect_object_store(&profile, Some(&SecretString::from("secret".to_string())))
                .expect("connect to the fake endpoint")
                .delete_prefix("reports", "p/")
                .expect("list the prefix");

            let paths: Vec<String> = requests
                .try_iter()
                .filter_map(|line| {
                    let target = line.split(' ').nth(1)?;
                    Some(target.split('?').next()?.to_string())
                })
                .collect();

            assert_eq!(
                paths,
                [buckets_path, objects_path],
                "endpoint path {path:?}"
            );
        }
    }
}
