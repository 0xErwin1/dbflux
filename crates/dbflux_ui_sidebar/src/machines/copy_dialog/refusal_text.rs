//! The wording of a reference that cannot cross the link, and the labels of the
//! files that travel.

use dbflux_machine_link::{ReferenceKind, Refusal};

/// What a refused reference says, from the field and what it reads from.
pub(super) fn refusal_text(refusal: &Refusal) -> (String, String) {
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
        ReferenceKind::LoopbackHost => (
            dbflux_i18n::t!("machines.copy.refusal.loopback.title", host = subject),
            dbflux_i18n::t!("machines.copy.refusal.loopback.body"),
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
pub(super) fn file_in_sentence_key(kind: dbflux_core::CarriedFileKind) -> &'static str {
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
pub(super) fn file_title_key(kind: dbflux_core::CarriedFileKind) -> &'static str {
    match kind {
        dbflux_core::CarriedFileKind::SshPrivateKey => "machines.copy.file.ssh_private_key",
        dbflux_core::CarriedFileKind::TlsClientKey => "machines.copy.file.tls_client_key",
        dbflux_core::CarriedFileKind::TlsClientCert => "machines.copy.file.tls_client_cert",
        dbflux_core::CarriedFileKind::TlsRootCa => "machines.copy.file.tls_root_ca",
        dbflux_core::CarriedFileKind::ProxyCa => "machines.copy.file.proxy_ca",
    }
}
