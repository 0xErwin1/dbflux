use aws_credential_types::provider::ProvideCredentials;
use dbflux_aws::named_profile_credentials;
use std::process::Command;

// Run the SDK with an isolated environment so parallel tests and developer credentials are untouched.
#[test]
fn selected_profile_refreshes_and_wins_over_exported_keys() -> Result<(), Box<dyn std::error::Error>>
{
    const CHILD: &str = "DBFLUX_TEST_NAMED_PROFILE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let dir = tempfile::tempdir()?;
        let status = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "selected_profile_refreshes_and_wins_over_exported_keys",
            ])
            .env(CHILD, "1")
            .env("AWS_CONFIG_FILE", dir.path().join("config"))
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                dir.path().join("credentials"),
            )
            .env("AWS_ACCESS_KEY_ID", "other-account")
            .env("AWS_SECRET_ACCESS_KEY", "example")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .current_dir(dir.path())
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let provider = named_profile_credentials("reader", Some("us-east-1"));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    for token in ["first-session", "second-session"] {
        std::fs::write(
            "credentials",
            format!(
                "[reader]\naws_access_key_id = selected-account\naws_secret_access_key = example\naws_session_token = {token}\n"
            ),
        )?;
        let credentials = runtime.block_on(provider.provide_credentials())?;
        assert_eq!(credentials.access_key_id(), "selected-account");
        assert_eq!(credentials.session_token(), Some(token));
    }
    Ok(())
}
