//! RDS signs the database endpoint, even when the socket uses a local forward.
#![allow(
    clippy::result_large_err,
    reason = "The driver boundary returns DBFlux database errors."
)]

use aws_sdk_rds::auth_token::{AuthTokenGenerator, Config};
use dbflux_core::{DbError, secrecy::SecretString};

/// Remote database identity and optional AWS credential and region overrides.
pub struct TokenRequest<'a> {
    pub host: &'a str,
    pub port: u16,
    pub user: &'a str,
    pub profile_name: Option<&'a str>,
    pub region: Option<&'a str>,
}

pub fn generate_token(endpoint: &TokenRequest<'_>) -> Result<SecretString, DbError> {
    // The synchronous driver is also called from MCP's Tokio runtime.
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        DbError::connection_failed(format!("Could not start RDS IAM signer: {e}"))
                    })?;
                runtime.block_on(load_and_sign(endpoint))
            })
            .join()
            .map_err(|_| DbError::connection_failed("RDS IAM signer stopped unexpectedly."))?
    })
}

async fn load_and_sign(endpoint: &TokenRequest<'_>) -> Result<SecretString, DbError> {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(name) = endpoint.profile_name {
        loader = loader.profile_name(name);
    }
    if let Some(region) = endpoint.region {
        loader = loader.region(aws_config::Region::new(region.to_owned()));
    }
    let config = crate::egress::process_egress()
        .load_configured(loader, endpoint.profile_name)
        .await?;
    if config.region().is_none() {
        return Err(DbError::InvalidProfile(
            "Set the RDS region in the selected AWS profile or SDK environment.".into(),
        ));
    }
    // A named profile must not be shadowed by credentials exported for another account.
    let config = if let Some(name) = endpoint.profile_name {
        let provider_config = crate::egress::process_egress()
            .provider_config()?
            .with_region(config.region().cloned());
        let provider = aws_config::profile::ProfileFileCredentialsProvider::builder()
            .configure(&provider_config)
            .profile_name(name)
            .build();
        config
            .into_builder()
            .credentials_provider(aws_sdk_rds::config::SharedCredentialsProvider::new(
                provider,
            ))
            .build()
    } else {
        config
    };
    sign(endpoint, &config).await
}

async fn sign(
    endpoint: &TokenRequest<'_>,
    config: &aws_config::SdkConfig,
) -> Result<SecretString, DbError> {
    // The SDK interpolates the username directly into the presigned URL's DBUser query parameter.
    let options = Config::builder()
        .hostname(endpoint.host)
        .port(u64::from(endpoint.port))
        .username(urlencoding::encode(endpoint.user).as_ref())
        .build()
        .map_err(|_| DbError::InvalidProfile("Invalid RDS IAM signing parameters.".into()))?;
    AuthTokenGenerator::new(options)
        .auth_token(config)
        .await
        .map(|token| SecretString::from(token.to_string()))
        .map_err(|error| {
            let profile = endpoint.profile_name.unwrap_or("default credential chain");
            // Credential-process stderr can contain secrets. Show the SDK's error category
            // without traversing provider-specific sources.
            DbError::connection_failed(format!(
                "Could not sign the RDS IAM token ({profile}): {error}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::secrecy::ExposeSecret;

    #[tokio::test]
    async fn rds_iam_signs_remote_port_and_encodes_database_user() {
        let credentials = aws_sdk_rds::config::Credentials::new(
            "EXAMPLE",
            "test-only",
            Some("session".into()),
            None,
            "test",
        );
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .credentials_provider(credentials)
            .region(aws_config::Region::new("us-west-2"))
            .load()
            .await;
        let endpoint = TokenRequest {
            host: "private.example",
            port: 5433,
            user: "reader+one & two",
            region: None,
            profile_name: None,
        };
        let token = sign(&endpoint, &sdk).await.unwrap();
        let token = token.expose_secret();
        assert!(
            token.starts_with(
                "private.example:5433/?Action=connect&DBUser=reader%2Bone%20%26%20two&"
            )
        );
        assert!(token.contains("%2Fus-west-2%2Frds-db%2Faws4_request"));
        assert!(token.contains("X-Amz-Expires=900"));
        assert!(token.contains("X-Amz-Security-Token=session"));
    }
}
