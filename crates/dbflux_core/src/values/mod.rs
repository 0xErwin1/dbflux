mod cache;
mod dotenv;
mod resolver;
mod secret_file;
mod source_file;

use std::fmt;
use std::future::Future;

use secrecy::ExposeSecret;
use serde::{Deserialize, Deserializer, Serialize};

use crate::DbError;
use crate::auth::ResolvedCredentials;

pub use cache::{CacheKey as ValueCacheKey, CachedValue, ValueCache};
pub use dotenv::{
    MAX_ENTRIES as DOTENV_MAX_ENTRIES, MAX_FILE_BYTES as DOTENV_MAX_FILE_BYTES, read_dotenv_value,
};
pub use resolver::CompositeValueResolver;
pub use secret_file::{MAX_FILE_BYTES as SECRET_FILE_MAX_FILE_BYTES, read_secret_file};
pub use source_file::expand_home_path;

/// Structured error from a value provider (Secrets Manager, SSM, etc.)
/// with enough context to display actionable diagnostics in the UI.
#[derive(Debug, Clone)]
pub struct ProviderError {
    pub provider: String,
    pub service: String,
    pub operation: String,
    pub code: String,
    pub message: String,
    pub recovery_hint: Option<String>,
    pub retriable: bool,
    pub correlation_id: Option<String>,
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[{}/{}] {} ({}): {}",
            self.provider, self.service, self.operation, self.code, self.message
        )?;

        if let Some(hint) = &self.recovery_hint {
            write!(f, " — {}", hint)?;
        }

        if let Some(correlation_id) = &self.correlation_id {
            write!(f, " [correlation id: {}]", correlation_id)?;
        }

        Ok(())
    }
}

impl From<ProviderError> for DbError {
    fn from(err: ProviderError) -> Self {
        DbError::ValueResolutionFailed(err.to_string())
    }
}

pub trait SecretProvider: Send + Sync {
    fn provider_id(&self) -> &'static str;

    fn display_name(&self) -> &'static str;

    fn get_secret(
        &self,
        locator: &str,
        json_key: Option<&str>,
    ) -> impl Future<Output = Result<secrecy::SecretString, DbError>> + Send;
}

pub trait ParameterProvider: Send + Sync {
    fn provider_id(&self) -> &'static str;

    fn display_name(&self) -> &'static str;

    fn get_parameter(
        &self,
        name: &str,
        json_key: Option<&str>,
    ) -> impl Future<Output = Result<String, DbError>> + Send;
}

#[async_trait::async_trait]
pub trait DynSecretProvider: Send + Sync {
    fn provider_id(&self) -> &str;

    fn display_name(&self) -> &str;

    /// `None` defers to the resolver cache TTL; `Some(Duration::ZERO)` disables caching.
    fn cache_ttl(&self) -> Option<std::time::Duration> {
        None
    }

    async fn get_secret(
        &self,
        locator: &str,
        json_key: Option<&str>,
    ) -> Result<secrecy::SecretString, DbError>;

    /// Resolves a secret with the connection's resolution context; providers that depend on
    /// auth-profile credentials override this, the rest fall back to `get_secret`.
    async fn get_secret_in_context(
        &self,
        locator: &str,
        json_key: Option<&str>,
        _context: &ResolveContext<'_>,
    ) -> Result<secrecy::SecretString, DbError> {
        self.get_secret(locator, json_key).await
    }
}

#[async_trait::async_trait]
impl<T: SecretProvider> DynSecretProvider for T {
    fn provider_id(&self) -> &str {
        SecretProvider::provider_id(self)
    }

    fn display_name(&self) -> &str {
        SecretProvider::display_name(self)
    }

    async fn get_secret(
        &self,
        locator: &str,
        json_key: Option<&str>,
    ) -> Result<secrecy::SecretString, DbError> {
        SecretProvider::get_secret(self, locator, json_key).await
    }
}

#[async_trait::async_trait]
pub trait DynParameterProvider: Send + Sync {
    fn provider_id(&self) -> &'static str;

    fn display_name(&self) -> &'static str;

    async fn get_parameter(&self, name: &str, json_key: Option<&str>) -> Result<String, DbError>;
}

#[async_trait::async_trait]
impl<T: ParameterProvider> DynParameterProvider for T {
    fn provider_id(&self) -> &'static str {
        ParameterProvider::provider_id(self)
    }

    fn display_name(&self) -> &'static str {
        ParameterProvider::display_name(self)
    }

    async fn get_parameter(&self, name: &str, json_key: Option<&str>) -> Result<String, DbError> {
        ParameterProvider::get_parameter(self, name, json_key).await
    }
}

#[derive(Debug, Default)]
pub struct ResolveContext<'a> {
    pub credentials: Option<&'a ResolvedCredentials>,
    pub auth_session: Option<&'a crate::auth::AuthSession>,
    pub profile_name: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum ValueRef {
    Literal {
        value: String,
    },
    Env {
        key: String,
    },
    /// One key of a user-owned dotenv file, read each time the value is used.
    Dotenv {
        path: String,
        key: String,
    },
    /// A secret file owned by another tool (sops-nix, secretspec, systemd
    /// credentials), read each time the value is used. `json_key` selects one
    /// top-level field of a JSON object; without it the whole file minus one
    /// trailing newline is the value.
    File {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        json_key: Option<String>,
    },
    Secret {
        provider: String,
        locator: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        json_key: Option<String>,
    },
    Parameter {
        provider: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        json_key: Option<String>,
    },
    Auth {
        field: String,
    },
}

impl ValueRef {
    pub fn literal(value: impl Into<String>) -> Self {
        Self::Literal {
            value: value.into(),
        }
    }

    pub fn env(key: impl Into<String>) -> Self {
        Self::Env { key: key.into() }
    }

    pub fn dotenv(path: impl Into<String>, key: impl Into<String>) -> Self {
        Self::Dotenv {
            path: path.into(),
            key: key.into(),
        }
    }

    pub fn file(path: impl Into<String>, json_key: Option<String>) -> Self {
        Self::File {
            path: path.into(),
            json_key,
        }
    }

    pub fn secret(
        provider: impl Into<String>,
        locator: impl Into<String>,
        json_key: Option<String>,
    ) -> Self {
        Self::Secret {
            provider: provider.into(),
            locator: locator.into(),
            json_key,
        }
    }

    pub fn parameter(provider: impl Into<String>, name: impl Into<String>) -> Self {
        Self::Parameter {
            provider: provider.into(),
            name: name.into(),
            json_key: None,
        }
    }

    pub fn parameter_with_key(
        provider: impl Into<String>,
        name: impl Into<String>,
        json_key: Option<String>,
    ) -> Self {
        Self::Parameter {
            provider: provider.into(),
            name: name.into(),
            json_key,
        }
    }

    pub fn auth(field: impl Into<String>) -> Self {
        Self::Auth {
            field: field.into(),
        }
    }

    pub fn try_literal(&self) -> Option<&str> {
        match self {
            Self::Literal { value } => Some(value),
            _ => None,
        }
    }

    pub fn needs_resolution(&self) -> bool {
        !matches!(self, Self::Literal { .. })
    }
}

impl Default for ValueRef {
    fn default() -> Self {
        Self::Literal {
            value: String::new(),
        }
    }
}

/// Backward-compatible wrapper that deserializes bare JSON strings as
/// `ValueRef::Literal` while still accepting the full tagged-object form.
#[derive(Debug, Clone, Serialize)]
pub struct FieldValue(pub ValueRef);

impl<'de> Deserialize<'de> for FieldValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;

        match &raw {
            serde_json::Value::String(s) => Ok(FieldValue(ValueRef::Literal { value: s.clone() })),
            serde_json::Value::Object(_) => {
                let value_ref: ValueRef =
                    serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
                Ok(FieldValue(value_ref))
            }
            other => Err(serde::de::Error::custom(format!(
                "expected string or object for FieldValue, got {}",
                value_type_name(other),
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ValueOrigin {
    Literal,
    EnvVar {
        name: String,
    },
    DotenvFile {
        path: String,
        key: String,
    },
    SecretFile {
        path: String,
    },
    SecretProvider {
        provider: String,
        locator_summary: String,
    },
    ParameterProvider {
        provider: String,
        name: String,
    },
    AuthCredential {
        field: String,
    },
}

#[derive(Clone)]
pub struct ResolvedValue {
    value: secrecy::SecretString,
    origin: ValueOrigin,
}

impl ResolvedValue {
    pub fn new(value: impl Into<String>, origin: ValueOrigin) -> Self {
        Self {
            value: secrecy::SecretString::from(value.into()),
            origin,
        }
    }

    pub fn expose_secret(&self) -> &str {
        self.value.expose_secret()
    }

    pub fn origin(&self) -> &ValueOrigin {
        &self.origin
    }

    pub fn into_secret(self) -> secrecy::SecretString {
        self.value
    }
}

impl fmt::Debug for ResolvedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedValue")
            .field("value", &"[REDACTED]")
            .field("origin", &self.origin)
            .finish()
    }
}

fn value_type_name(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_value_from_bare_string() {
        let fv: FieldValue = serde_json::from_str(r#""hello""#).expect("deserialize string");
        assert_eq!(fv.0.try_literal(), Some("hello"));
        assert!(!fv.0.needs_resolution());
    }

    #[test]
    fn dotenv_ref_round_trips_through_serde() {
        let json = r#"{"source":"dotenv","path":"~/.config/app.env","key":"DB_PASSWORD"}"#;
        let fv: FieldValue = serde_json::from_str(json).expect("deserialize dotenv ref");

        assert!(matches!(
            &fv.0,
            ValueRef::Dotenv { path, key } if path == "~/.config/app.env" && key == "DB_PASSWORD"
        ));
        assert!(fv.0.needs_resolution());
        assert_eq!(serde_json::to_string(&fv.0).expect("serialize"), json);
    }

    #[test]
    fn file_ref_round_trips_through_serde() {
        let json = r#"{"source":"file","path":"/run/secrets/db"}"#;
        let fv: FieldValue = serde_json::from_str(json).expect("deserialize file ref");

        assert!(matches!(
            &fv.0,
            ValueRef::File { path, json_key: None } if path == "/run/secrets/db"
        ));
        assert!(fv.0.needs_resolution());
        assert_eq!(serde_json::to_string(&fv.0).expect("serialize"), json);

        let json = r#"{"source":"file","path":"~/.config/db.json","json_key":"password"}"#;
        let fv: FieldValue = serde_json::from_str(json).expect("deserialize keyed file ref");

        assert!(matches!(
            &fv.0,
            ValueRef::File { path, json_key: Some(key) }
                if path == "~/.config/db.json" && key == "password"
        ));
        assert_eq!(serde_json::to_string(&fv.0).expect("serialize"), json);
    }

    #[test]
    fn field_value_from_tagged_object() {
        let json = r#"{"source":"env","key":"DB_HOST"}"#;
        let fv: FieldValue = serde_json::from_str(json).expect("deserialize object");
        assert!(fv.0.needs_resolution());
        match &fv.0 {
            ValueRef::Env { key } => assert_eq!(key, "DB_HOST"),
            other => panic!("expected Env, got {:?}", other),
        }
    }

    #[test]
    fn value_ref_default_is_empty_literal() {
        let v = ValueRef::default();
        assert_eq!(v.try_literal(), Some(""));
        assert!(!v.needs_resolution());
    }

    #[test]
    fn provider_error_display_includes_all_fields() {
        let err = ProviderError {
            provider: "aws".to_string(),
            service: "secretsmanager".to_string(),
            operation: "GetSecretValue".to_string(),
            code: "ResourceNotFoundException".to_string(),
            message: "Secret not found".to_string(),
            recovery_hint: Some("Check the secret name or ARN".to_string()),
            retriable: false,
            correlation_id: None,
        };

        let display = err.to_string();
        assert!(display.contains("aws"));
        assert!(display.contains("secretsmanager"));
        assert!(display.contains("GetSecretValue"));
        assert!(display.contains("ResourceNotFoundException"));
        assert!(display.contains("Secret not found"));
        assert!(display.contains("Check the secret name or ARN"));
    }

    #[test]
    fn provider_error_converts_to_db_error() {
        let err = ProviderError {
            provider: "aws".to_string(),
            service: "ssm".to_string(),
            operation: "GetParameter".to_string(),
            code: "ParameterNotFound".to_string(),
            message: "Parameter does not exist".to_string(),
            recovery_hint: None,
            retriable: false,
            correlation_id: None,
        };

        let db_err: DbError = err.into();
        match db_err {
            DbError::ValueResolutionFailed(msg) => {
                assert!(msg.contains("ParameterNotFound"));
            }
            other => panic!("expected ValueResolutionFailed, got {:?}", other),
        }
    }

    #[test]
    fn provider_error_display_without_hint() {
        let err = ProviderError {
            provider: "aws".to_string(),
            service: "ssm".to_string(),
            operation: "GetParameter".to_string(),
            code: "InternalError".to_string(),
            message: "Internal server error".to_string(),
            recovery_hint: None,
            retriable: true,
            correlation_id: None,
        };

        let display = err.to_string();
        assert!(!display.contains("—"));
    }

    #[test]
    fn provider_error_display_includes_correlation_id() {
        let err = ProviderError {
            provider: "vault".to_string(),
            service: "rpc".to_string(),
            operation: "GetSecret".to_string(),
            code: "Locked".to_string(),
            message: "Provider is locked".to_string(),
            recovery_hint: None,
            retriable: false,
            correlation_id: Some("0192-abcd".to_string()),
        };

        assert_eq!(
            err.to_string(),
            "[vault/rpc] GetSecret (Locked): Provider is locked [correlation id: 0192-abcd]"
        );
    }

    #[test]
    fn provider_error_display_omits_missing_correlation_id() {
        let err = ProviderError {
            provider: "aws".to_string(),
            service: "ssm".to_string(),
            operation: "GetParameter".to_string(),
            code: "InternalError".to_string(),
            message: "Internal server error".to_string(),
            recovery_hint: None,
            retriable: true,
            correlation_id: None,
        };

        assert!(!err.to_string().contains("correlation id"));
    }
}
