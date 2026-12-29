mod accounts;
mod auth;
pub mod child_process;
mod config;
mod edit;
pub mod egress;
mod parameters;
#[cfg(feature = "rds-iam")]
pub mod rds_iam;
mod secrets;
mod sso_copy;
mod sso_login;

pub use accounts::{
    AwsSsoAccount, list_sso_account_roles, list_sso_account_roles_blocking, list_sso_accounts,
    list_sso_accounts_blocking,
};
pub use auth::{
    AwsSharedCredentialsAuthProvider, AwsSsoAuthProvider, AwsSsoSessionAuthProvider,
    abort_sso_login, aws_profile_name, default_chain_credentials, login_sso_blocking,
    named_profile_credentials, wait_for_sso_session_blocking,
};
pub use config::{
    AwsProfileInfo, CachedAwsConfig, append_aws_shared_credentials_profile, append_aws_sso_profile,
    append_aws_sso_session_profile, restore_aws_config_backup,
};
pub use parameters::AwsSsmParameterProvider;
pub use secrets::AwsSecretsManagerProvider;
pub use sso_copy::{
    ConfigUndo, PlacedSsoProfile, SsoProfileSpec, find_sso_profile, place_sso_profile,
};
pub use sso_login::{
    DaemonSsoLogin, RunningSsoLogin, SsoLoginError, SsoLoginExit, SsoLoginHandle, SsoLoginStep,
    prepare_daemon_sso_login, start_sso_login_blocking,
};

/// Serializes the tests of this crate that bind a listening TCP socket or
/// compare the process's listening sockets: the count is process-wide, so a
/// listener another test holds would change it between two reads.
#[cfg(test)]
pub(crate) static SOCKET_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
