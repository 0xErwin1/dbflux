use crate::{AccessKind, ConnectionProfile, DbConfig, DbError, auth::AuthProfile};

/// Connect-time state. The saved connection always keeps the original database endpoint.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct RdsIamRuntime {
    pub profile_name: Option<String>,
    pub region: Option<String>,
    pub local_port: Option<u16>,
}

#[derive(Debug, PartialEq)]
pub struct RdsIamEndpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub root_cert: Option<String>,
    pub profile_name: Option<String>,
    pub region: Option<String>,
}

impl ConnectionProfile {
    /// The driver supplies a fresh password on each physical database connection.
    pub fn generates_database_password(&self) -> bool {
        self.uses_rds_iam()
    }

    pub fn uses_rds_iam(&self) -> bool {
        let DbConfig::Postgres { use_uri, uri, .. } = &self.config else {
            return false;
        };
        self.connection_settings
            .as_ref()
            .and_then(|s| s.get("rds_iam"))
            .is_some_and(|v| v == "true")
            || (*use_uri && uri.as_deref().is_some_and(RdsIamEndpoint::requested_in_uri))
    }

    /// Resolve the database identity independently of the identity used to open managed access.
    pub fn bind_database_auth_profile(
        &mut self,
        access_auth: Option<&AuthProfile>,
        profiles: &[AuthProfile],
    ) -> Result<Option<AuthProfile>, DbError> {
        if !self.uses_rds_iam() {
            return Ok(None);
        }
        if let Some(id) = self.auth_profile_id
            && access_auth.is_none_or(|auth| auth.id != id)
        {
            let database_auth = profiles.iter().find(|auth| auth.id == id);
            self.bind_rds_iam_profile(database_auth)?;
            return Ok(database_auth.cloned());
        }
        // An explicit URI identity takes precedence over an implicit SSM identity.
        if self.auth_profile_id.is_some()
            || !matches!(
                &self.config,
                DbConfig::Postgres { use_uri: true, uri: Some(uri), .. }
                    if RdsIamEndpoint::parse_uri(uri)?.profile_name.is_some()
            )
        {
            self.bind_rds_iam_profile(access_auth)?;
        }
        Ok(None)
    }

    fn bind_rds_iam_profile(&mut self, auth: Option<&AuthProfile>) -> Result<(), DbError> {
        let Some(auth) = auth else {
            if self.auth_profile_id.is_some() {
                return Err(invalid("The selected RDS IAM auth profile is unavailable."));
            }
            return Ok(());
        };
        if !auth.enabled
            || auth.dangling_origin.is_some()
            || !matches!(
                auth.provider_id.as_str(),
                "aws-sso" | "aws-shared-credentials"
            )
        {
            return Err(invalid(
                "Select an enabled AWS SSO or shared credentials profile for RDS IAM.",
            ));
        }
        let name = auth
            .aws_profile_name()
            .ok_or_else(|| invalid("The selected AWS auth profile has no SDK profile name."))?;
        self.rds_iam_runtime.profile_name = Some(name.to_owned());
        self.rds_iam_runtime.region = auth
            .fields
            .get("region")
            .filter(|r| !r.trim().is_empty())
            .cloned();
        Ok(())
    }

    pub fn rds_iam_endpoint(&self) -> Result<RdsIamEndpoint, DbError> {
        let DbConfig::Postgres {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            ssl_root_cert_path,
            ..
        } = &self.config
        else {
            return Err(invalid("RDS IAM requires PostgreSQL."));
        };
        let mut endpoint = if *use_uri {
            RdsIamEndpoint::parse_uri(uri.as_deref().unwrap_or_default())?
        } else {
            RdsIamEndpoint {
                host: host.clone(),
                port: *port,
                user: user.clone(),
                database: database.clone(),
                root_cert: None,
                region: None,
                profile_name: None,
            }
        };
        if !database.is_empty() {
            endpoint.database.clone_from(database);
        }
        if endpoint.root_cert.is_none() {
            endpoint.root_cert.clone_from(ssl_root_cert_path);
        }
        if endpoint.user.is_empty()
            || endpoint.user.contains('\0')
            || endpoint.port == 0
            || !endpoint
                .host
                .split('.')
                .all(|p| !p.is_empty() && p.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'))
        {
            return Err(invalid(
                "RDS IAM requires a database DNS hostname, port and username.",
            ));
        }
        if self.auth_profile_id.is_some() && self.rds_iam_runtime.profile_name.is_none() {
            return Err(invalid(
                "Resolve the selected AWS auth profile before connecting.",
            ));
        }
        if let Some(name) = &self.rds_iam_runtime.profile_name {
            if endpoint.profile_name.as_ref().is_some_and(|p| p != name) {
                return Err(invalid(
                    "The URI AWS profile conflicts with the selected auth profile.",
                ));
            }
            endpoint.profile_name = Some(name.clone());
        }
        if endpoint.region.is_none() {
            endpoint.region = rds_region(&endpoint.host.to_ascii_lowercase())
                .map(str::to_owned)
                .or_else(|| self.rds_iam_runtime.region.clone());
        }
        if self.config.has_ssh_tunnel() || self.proxy_profile_id.is_some() {
            return Err(invalid("RDS IAM supports direct and AWS SSM access."));
        }
        match &self.access_kind {
            None | Some(AccessKind::Direct) => {}
            Some(AccessKind::Managed { provider, params }) if provider == "aws-ssm" => {
                if crate::access::SsmAccessParams::from_params(params)?.remote_port != endpoint.port
                {
                    return Err(invalid(
                        "The SSM remote port must match the RDS endpoint port.",
                    ));
                }
            }
            _ => return Err(invalid("RDS IAM supports direct and AWS SSM access.")),
        }
        Ok(endpoint)
    }

    pub fn redirect_to_tunnel(&mut self, port: u16) {
        if self.uses_rds_iam() {
            self.rds_iam_runtime.local_port = Some(port);
        } else {
            self.config.redirect_to_tunnel(port);
        }
    }
}

/// RDS uses region.rds in the standard partitions and rds.region in China.
fn rds_region(host: &str) -> Option<&str> {
    let prefix = host
        .strip_suffix(".amazonaws.com.cn")
        .or_else(|| host.strip_suffix(".amazonaws.com"))?;
    let (_, region) = if let Some(prefix) = prefix.strip_suffix(".rds") {
        prefix.rsplit_once('.')?
    } else {
        prefix.rsplit_once(".rds.")?
    };
    (!region.contains('.') && region.contains('-')).then_some(region)
}

fn invalid(message: &str) -> DbError {
    DbError::InvalidProfile(message.to_owned())
}

impl RdsIamEndpoint {
    pub fn requested_in_uri(uri: &str) -> bool {
        uri.split_once('?').is_some_and(|(_, q)| {
            url::form_urlencoded::parse(q.as_bytes()).any(|(key, value)| {
                key.eq_ignore_ascii_case("dbfluxAuth") && value.eq_ignore_ascii_case("rds-iam")
            })
        })
    }

    pub fn parse_uri(uri: &str) -> Result<Self, DbError> {
        let bad_uri = || {
            invalid(
                "RDS IAM requires a PostgreSQL URI with a DNS endpoint, a username and no password.",
            )
        };
        let url = url::Url::parse(uri).map_err(|_| bad_uri())?;
        if !matches!(url.scheme(), "postgresql" | "postgres")
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(bad_uri());
        }
        let user = urlencoding::decode(url.username())
            .map_err(|_| bad_uri())?
            .into_owned();
        let database =
            urlencoding::decode(url.path().trim_start_matches('/')).map_err(|_| bad_uri())?;
        let mut endpoint = Self {
            host: url.domain().ok_or_else(bad_uri)?.to_owned(),
            port: url.port().unwrap_or(5432),
            database: if database.is_empty() {
                user.clone()
            } else {
                database.into_owned()
            },
            user,
            region: None,
            profile_name: None,
            root_cert: None,
        };
        let mut seen = std::collections::HashSet::new();
        for (key, value) in url.query_pairs() {
            let key = key.to_ascii_lowercase();
            if !seen.insert(key.clone()) {
                return Err(invalid("Duplicate RDS IAM URI option."));
            }
            match key.as_str() {
                "dbfluxauth" if value.eq_ignore_ascii_case("rds-iam") => {}
                "sslmode" if value == "verify-full" => {}
                "sslrootcert" => endpoint.root_cert = Some(value.into_owned()),
                "awsprofile" if !value.trim().is_empty() => {
                    endpoint.profile_name = Some(value.into_owned())
                }
                "awsregion" if !value.trim().is_empty() => {
                    endpoint.region = Some(value.into_owned())
                }
                _ => {
                    return Err(invalid(
                        "Unsupported RDS IAM URI option. Use verify-full TLS and supply credentials through AWS.",
                    ));
                }
            }
        }
        Ok(endpoint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn profile() -> ConnectionProfile {
        let mut config = DbConfig::default_postgres();
        if let DbConfig::Postgres {
            use_uri,
            uri,
            database,
            ..
        } = &mut config
        {
            *use_uri = true;
            *uri =
                Some("postgresql://db%20reader@private.example:5433/app?dbfluxAuth=rds-iam".into());
            database.clear();
        }
        ConnectionProfile::new("db", config)
    }

    #[test]
    fn rds_iam_keeps_the_endpoint_across_ssm_redirect_and_database_switch() {
        let mut p = profile();
        let auth = AuthProfile::new(
            "Team",
            "aws-sso",
            HashMap::from([
                ("profile_name".into(), "rds-reader".into()),
                ("region".into(), "eu-west-1".into()),
            ]),
        );
        p.auth_profile_id = Some(auth.id);
        assert!(p.rds_iam_endpoint().is_err());
        p.bind_rds_iam_profile(Some(&auth)).unwrap();
        p.access_kind = Some(AccessKind::Managed {
            provider: "aws-ssm".into(),
            params: HashMap::from([
                ("instance_id".into(), "i-test".into()),
                ("region".into(), "eu-west-1".into()),
                ("remote_port".into(), "5433".into()),
            ]),
        });
        let endpoint = p.rds_iam_endpoint().unwrap();
        assert_eq!(endpoint.host, "private.example");
        assert_eq!(endpoint.port, 5433);
        assert_eq!(endpoint.user, "db reader");
        assert_eq!(endpoint.profile_name.as_deref(), Some("rds-reader"));
        let saved = serde_json::to_value(&p).unwrap();
        p.redirect_to_tunnel(49152);
        assert_eq!(p.rds_iam_endpoint().unwrap(), endpoint);
        assert_eq!(serde_json::to_value(&p).unwrap(), saved);
        p.config = p.config.with_database("other").unwrap();
        assert_eq!(p.rds_iam_endpoint().unwrap().database, "other");
        if let Some(AccessKind::Managed { params, .. }) = &mut p.access_kind {
            params.insert("remote_port".into(), "5432".into());
        }
        assert!(p.rds_iam_endpoint().is_err());
    }

    #[test]
    fn rds_iam_region_uses_the_database_endpoint_ahead_of_credential_defaults() {
        let mut p = profile();
        p.rds_iam_runtime.region = Some("us-east-1".into());
        if let DbConfig::Postgres {
            use_uri,
            host,
            user,
            ..
        } = &mut p.config
        {
            *use_uri = false;
            *host = "Instance.xyz.EU-WEST-1.RDS.AMAZONAWS.COM".into();
            *user = "reader".into();
        }
        assert_eq!(
            p.rds_iam_endpoint().unwrap().region.as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(
            rds_region("instance.xyz.rds.cn-north-1.amazonaws.com.cn"),
            Some("cn-north-1")
        );
        assert_eq!(rds_region("alias.internal.example"), None);
    }

    #[test]
    fn rds_iam_authenticates_a_distinct_database_profile_once() {
        let access = AuthProfile::new("ssm", "aws-sso", HashMap::new());
        let database = AuthProfile::new("reader", "aws-sso", HashMap::new());
        let mut p = profile();
        p.auth_profile_id = Some(database.id);
        let extra = p
            .bind_database_auth_profile(Some(&access), std::slice::from_ref(&database))
            .unwrap()
            .unwrap();
        assert_eq!(extra.id, database.id);
        assert_eq!(
            p.rds_iam_endpoint().unwrap().profile_name.as_deref(),
            Some("reader")
        );
        assert!(
            p.bind_database_auth_profile(Some(&database), &[])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn rds_iam_uri_identity_takes_precedence_over_the_access_profile() {
        let mut p = profile();
        if let DbConfig::Postgres { uri: Some(uri), .. } = &mut p.config {
            uri.push_str("&awsProfile=reader");
        }
        let access = AuthProfile::new("ssm", "aws-sso", HashMap::new());
        assert!(
            p.bind_database_auth_profile(Some(&access), &[])
                .unwrap()
                .is_none()
        );
        assert_eq!(
            p.rds_iam_endpoint().unwrap().profile_name.as_deref(),
            Some("reader")
        );
    }

    #[test]
    fn rds_iam_rejects_conflicting_uri_options_and_unavailable_auth_profiles() {
        for option in [
            "hostaddr=127.0.0.1",
            "sslmode=require",
            "password=secret",
            "awsProfile=a&awsProfile=b",
        ] {
            assert!(RdsIamEndpoint::parse_uri(&format!("postgres://u@host/db?{option}")).is_err());
        }
        assert!(RdsIamEndpoint::parse_uri("postgres://u:password@host/db").is_err());
        let mut p = profile();
        p.auth_profile_id = Some(uuid::Uuid::new_v4());
        assert!(p.bind_rds_iam_profile(None).is_err());
        let mut auth = AuthProfile::new("other", "custom-oidc", HashMap::new());
        assert!(p.bind_rds_iam_profile(Some(&auth)).is_err());
        auth.provider_id = "aws-sso".into();
        auth.enabled = false;
        assert!(p.bind_rds_iam_profile(Some(&auth)).is_err());
    }
}
