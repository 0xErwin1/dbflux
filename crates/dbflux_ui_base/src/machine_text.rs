//! What the desktop says about a linked machine in more than one window: a
//! reference that cannot cross the link, the files that travel and why a
//! sign-in did not happen.

use dbflux_app::machine_links::SignInFailure;
use dbflux_core::PipelineState;
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_machine_link::{AdminRefusal, ReferenceKind, Refusal};
use gpui::App;

use crate::user_error::{ErrorKind, UserFacingError, report_error};

/// The provider the sign-in dialog names. A machine's login is AWS SSO, and
/// its reply names only the auth profile.
const SIGN_IN_PROVIDER: &str = "AWS SSO";

pub fn sign_in_failure_text(failure: SignInFailure, machine: &str) -> String {
    match failure {
        SignInFailure::AwsCliMissing => {
            dbflux_i18n::t!("login.error.aws_cli_missing", machine = machine)
        }
        SignInFailure::Denied => dbflux_i18n::t!("login.error.denied"),
        SignInFailure::Expired => dbflux_i18n::t!("login.error.expired"),
        SignInFailure::Ended => dbflux_i18n::t!("login.error.ended", machine = machine),
        SignInFailure::LinkLost => dbflux_i18n::t!("login.error.link_lost", machine = machine),
        SignInFailure::UntrustedAddress => {
            dbflux_i18n::t!("login.error.untrusted_url", machine = machine)
        }
        SignInFailure::Refused(reason) => reason,
    }
}

/// The state the sign-in dialog shows while a machine waits for its login.
pub fn waiting_for_login(url: Option<&str>) -> PipelineState {
    PipelineState::WaitingForLogin {
        provider_name: SIGN_IN_PROVIDER.to_string(),
        verification_url: url.map(str::to_string),
    }
}

/// What a refused reference says, from the field and what it reads from.
pub fn refusal_text(refusal: &Refusal) -> (String, String) {
    let field = refusal.field.clone();
    let subject = refusal.subject.clone();
    let detail = refusal.detail.clone().unwrap_or_default();
    match refusal.kind {
        ReferenceKind::EnvironmentVariable => (
            dbflux_i18n::t!("machines.copy.refusal.env.title", field = field),
            dbflux_i18n::t!("machines.copy.refusal.env.body", key = subject),
        ),
        ReferenceKind::DotenvFile => (
            dbflux_i18n::t!("machines.copy.refusal.dotenv.title", field = field),
            dbflux_i18n::t!(
                "machines.copy.refusal.dotenv.body",
                key = detail,
                path = subject
            ),
        ),
        ReferenceKind::File => (
            dbflux_i18n::t!("machines.copy.refusal.file.title", field = field),
            dbflux_i18n::t!("machines.copy.refusal.file.body", path = subject),
        ),
        ReferenceKind::SecretProvider => (
            dbflux_i18n::t!("machines.copy.refusal.secret_provider.title", field = field),
            dbflux_i18n::t!(
                "machines.copy.refusal.secret_provider.body",
                provider = subject,
                locator = detail
            ),
        ),
        ReferenceKind::ParameterProvider => (
            dbflux_i18n::t!(
                "machines.copy.refusal.parameter_provider.title",
                field = field
            ),
            dbflux_i18n::t!(
                "machines.copy.refusal.parameter_provider.body",
                provider = subject,
                name = detail
            ),
        ),
        ReferenceKind::AuthProfile => (
            dbflux_i18n::t!("machines.copy.refusal.auth.title"),
            dbflux_i18n::t!("machines.copy.refusal.auth.body", name = subject),
        ),
        ReferenceKind::ManagedAccess => (
            dbflux_i18n::t!("machines.copy.refusal.managed.title"),
            dbflux_i18n::t!("machines.copy.refusal.managed.body"),
        ),
        ReferenceKind::SshConfigAlias => (
            dbflux_i18n::t!("machines.copy.refusal.alias.title"),
            dbflux_i18n::t!("machines.copy.refusal.alias.body", alias = subject),
        ),
        ReferenceKind::ClearProxyLogin => (
            dbflux_i18n::t!("machines.copy.refusal.proxy_login.title", name = subject),
            dbflux_i18n::t!("machines.copy.refusal.proxy_login.body", scheme = detail),
        ),
        ReferenceKind::UnreadableFile => (
            file_refusal_title(&field),
            dbflux_i18n::t!(
                "machines.copy.refusal.file_unreadable.body",
                path = subject,
                reason = detail
            ),
        ),
        ReferenceKind::FileTooLarge => (
            file_refusal_title(&field),
            dbflux_i18n::t!(
                "machines.copy.refusal.file_too_large.body",
                path = subject,
                limit = dbflux_core::MAX_CARRIED_FILE_BYTES / 1024
            ),
        ),
        ReferenceKind::FileNotPem => (
            file_refusal_title(&field),
            dbflux_i18n::t!("machines.copy.refusal.file_not_pem.body", path = subject),
        ),
    }
}

/// The title of a refused file, naming the file as its row does.
fn file_refusal_title(field: &str) -> String {
    let file = dbflux_core::CarriedFileKind::ALL
        .into_iter()
        .find(|kind| dbflux_machine_link::field_of(*kind) == field)
        .map_or_else(
            || field.to_string(),
            |kind| dbflux_i18n::t!(file_in_sentence_key(kind)),
        );
    dbflux_i18n::t!("machines.copy.refusal.file_title", file = file)
}

/// How a file that travels is named inside a sentence: the row title in the
/// case the sentence needs ("the proxy CA certificate", not "the Proxy CA
/// certificate").
pub fn file_in_sentence_key(kind: dbflux_core::CarriedFileKind) -> &'static str {
    match kind {
        dbflux_core::CarriedFileKind::SshPrivateKey => {
            "machines.copy.file_in_sentence.ssh_private_key"
        }
        dbflux_core::CarriedFileKind::TlsClientKey => {
            "machines.copy.file_in_sentence.tls_client_key"
        }
        dbflux_core::CarriedFileKind::TlsClientCert => {
            "machines.copy.file_in_sentence.tls_client_cert"
        }
        dbflux_core::CarriedFileKind::TlsRootCa => "machines.copy.file_in_sentence.tls_root_ca",
        dbflux_core::CarriedFileKind::ProxyCa => "machines.copy.file_in_sentence.proxy_ca",
    }
}

/// The row title of a file that travels, by what it is.
pub fn file_title_key(kind: dbflux_core::CarriedFileKind) -> &'static str {
    match kind {
        dbflux_core::CarriedFileKind::SshPrivateKey => "machines.copy.file.ssh_private_key",
        dbflux_core::CarriedFileKind::TlsClientKey => "machines.copy.file.tls_client_key",
        dbflux_core::CarriedFileKind::TlsClientCert => "machines.copy.file.tls_client_cert",
        dbflux_core::CarriedFileKind::TlsRootCa => "machines.copy.file.tls_root_ca",
        dbflux_core::CarriedFileKind::ProxyCa => "machines.copy.file.proxy_ca",
    }
}

/// What a machine said to a read, a change or a test, as lines: the first
/// says what happened.
pub fn refusal_lines(refusal: &AdminRefusal, machine: &str) -> Vec<String> {
    match refusal {
        AdminRefusal::StoreLocked => vec![
            dbflux_i18n::t!(
                "machines.admin.refused.store_locked_title",
                machine = machine
            ),
            dbflux_i18n::t!("machines.admin.refused.store_locked_cause"),
        ],
        AdminRefusal::StoreNotInitialized => vec![
            dbflux_i18n::t!("machines.copy.state.no_store"),
            dbflux_i18n::t!("machines.copy.reason.no_store"),
        ],
        AdminRefusal::UnknownProfile => vec![dbflux_i18n::t!("machines.admin.refused.gone")],
        AdminRefusal::NotSupported => {
            vec![dbflux_i18n::t!("machines.admin.refused.not_supported")]
        }
        AdminRefusal::Unreachable { detail } => vec![
            dbflux_i18n::t!(
                "machines.admin.refused.unreachable_title",
                machine = machine
            ),
            sanitize_machine_text(detail),
        ],
        AdminRefusal::AuditUnavailable { message }
        | AdminRefusal::InvalidValue { message }
        | AdminRefusal::Other { message, .. } => vec![sanitize_machine_text(message)],
        // Not an answer to a read, a save or a test.
        AdminRefusal::ApprovalsPending { .. }
        | AdminRefusal::ConfirmationRequired { .. }
        | AdminRefusal::ConfirmationRefused { .. }
        | AdminRefusal::NotCarried => {
            vec![dbflux_i18n::t!("machines.admin.refused.other_title")]
        }
    }
}

/// Reports what went wrong with a machine: the first line says what happened,
/// the others are its cause.
pub fn report_machine_lines(kind: ErrorKind, lines: Vec<String>, cx: &mut App) {
    let mut lines = lines.into_iter();
    let summary = lines.next().unwrap_or_default();
    let cause = lines.collect::<Vec<_>>().join(" ");
    report_error(UserFacingError::new(kind, summary).with_cause(cause), cx);
}
