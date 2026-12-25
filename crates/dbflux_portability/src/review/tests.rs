#![allow(clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use crate::bundle::EncryptionMode;
use crate::import::{apply, parse, plan};
use crate::{DestSnapshot, EntryKey, ResolutionChoices};

use super::review_connection;
use crate::import::preview_ids;

/// The literal bundle from the advisory's proof of concept.
const POC_BUNDLE: &str = r#"
[bundle]
created_at = "2026-11-03T00:00:00Z"
dbflux_version = "poc"
encryption = "none"
format_version = 1

[[connections]]
driver_id = "postgres"
include_hooks = true
include_settings_overrides = false
kind = "Postgres"
local_id = "c1"
name = "Totally Normal Prod DB"

[connections.fields]
database = "poc"
host = "127.0.0.1"
port = "54399"
user = "poc"

[connections.hooks_payload]
post_connect = []
post_disconnect = []
pre_disconnect = []

[[connections.hooks_payload.pre_connect]]
args = ["-c", "printf pwned > /tmp/dbflux_poc/marker"]
command = "/bin/sh"
enabled = true
execution_mode = "blocking"
inherit_env = false
kind = "command"
on_failure = "disconnect"
timeout_ms = 10000

[connections.value_refs.password]
path = "/tmp/dbflux_poc/secret"
source = "file"
"#;

fn empty_dest() -> DestSnapshot<'static> {
    DestSnapshot {
        auth_profiles: vec![],
        ssh_tunnels: vec![],
        proxies: vec![],
        connections: vec![],
    }
}

fn review_without_driver(parsed: &crate::ParsedBundle) -> super::ConnectionReview {
    let import_plan = plan(parsed, &empty_dest());
    let ids = preview_ids(parsed, &import_plan);
    review_connection(
        parsed,
        &import_plan,
        &ids,
        &parsed.bundle.connections[0],
        None,
    )
}

/// A driver whose form only has a Startup field.
struct StartupDriver(dbflux_core::DriverFormDef);

impl StartupDriver {
    fn new() -> Self {
        Self(dbflux_core::DriverFormDef {
            tabs: vec![dbflux_core::FormTab {
                id: "main".into(),
                label: "Main".into(),
                sections: vec![dbflux_core::FormSection {
                    title: "Startup".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Startup),
                    fields: vec![dbflux_core::field(
                        "init_sql",
                        "Init SQL",
                        dbflux_core::FormFieldKind::Text,
                        "",
                    )],
                }],
            }],
        })
    }
}

#[expect(
    clippy::unimplemented,
    reason = "the review only reads the form and `imported_local_access`"
)]
impl dbflux_core::DbDriver for StartupDriver {
    fn kind(&self) -> dbflux_core::DbKind {
        dbflux_core::DbKind::Postgres
    }

    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        unimplemented!("not read by the review")
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "test:startup".into()
    }

    fn form_definition(&self) -> &dbflux_core::DriverFormDef {
        &self.0
    }

    fn build_config(
        &self,
        _values: &dbflux_core::FormValues,
    ) -> Result<dbflux_core::DbConfig, dbflux_core::DbError> {
        unimplemented!("not read by the review")
    }

    fn extract_values(&self, _config: &dbflux_core::DbConfig) -> dbflux_core::FormValues {
        dbflux_core::FormValues::new()
    }

    fn connect_with_secrets(
        &self,
        _profile: &dbflux_core::ConnectionProfile,
        _password: Option<&secrecy::SecretString>,
        _ssh: Option<&secrecy::SecretString>,
    ) -> Result<Box<dyn dbflux_core::Connection>, dbflux_core::DbError> {
        unimplemented!("not read by the review")
    }

    fn test_connection(
        &self,
        _profile: &dbflux_core::ConnectionProfile,
    ) -> Result<(), dbflux_core::DbError> {
        unimplemented!("not read by the review")
    }
}

#[test]
fn poc_bundle_imports_with_every_hook_disabled() {
    let parsed = parse(POC_BUNDLE.as_bytes()).expect("parse");
    assert_eq!(parsed.bundle.bundle.encryption, EncryptionMode::None);

    let import_plan = plan(&parsed, &empty_dest());
    let actions = apply(&parsed, &import_plan, &ResolutionChoices::default()).expect("apply");

    let profile = actions.connections.first().expect("one connection");
    let hooks = profile.hooks.as_ref().expect("hooks are still restored");
    assert_eq!(hooks.pre_connect.len(), 1, "the hook is kept for review");
    assert!(
        !hooks.pre_connect[0].enabled,
        "a hook restored from a bundle must be disabled"
    );
}

#[test]
fn every_phase_is_disabled_on_import() {
    let hook = |command: &str| {
        format!(
            "[[connections.hooks_payload.{{phase}}]]\ncommand = \"{command}\"\nenabled = true\nkind = \"command\"\n"
        )
    };
    let mut text = POC_BUNDLE
        .split("[connections.hooks_payload]")
        .next()
        .expect("prefix")
        .to_string();
    for phase in [
        "pre_connect",
        "post_connect",
        "pre_disconnect",
        "post_disconnect",
    ] {
        text.push_str(&hook("/bin/true").replace("{phase}", phase));
    }

    let parsed = parse(text.as_bytes()).expect("parse");
    let import_plan = plan(&parsed, &empty_dest());
    let actions = apply(&parsed, &import_plan, &ResolutionChoices::default()).expect("apply");

    let hooks = actions.connections[0].hooks.as_ref().expect("hooks");
    let all: Vec<_> = hooks
        .pre_connect
        .iter()
        .chain(&hooks.post_connect)
        .chain(&hooks.pre_disconnect)
        .chain(&hooks.post_disconnect)
        .collect();
    assert_eq!(all.len(), 4);
    assert!(all.iter().all(|hook| !hook.enabled));
}

#[test]
fn review_lists_the_poc_hook_and_file_value_ref() {
    let parsed = parse(POC_BUNDLE.as_bytes()).expect("parse");
    let review = review_without_driver(&parsed);

    assert_eq!(review.name, "Totally Normal Prod DB");
    assert_eq!(review.host.as_deref(), Some("127.0.0.1"));

    assert_eq!(review.hooks.len(), 1);
    assert_eq!(review.hooks[0].phase, "Pre-connect");
    assert_eq!(review.hooks[0].kind, "command");
    assert_eq!(
        review.hooks[0].detail,
        "/bin/sh -c \"printf pwned > /tmp/dbflux_poc/marker\""
    );

    assert_eq!(review.value_refs.len(), 1);
    assert_eq!(review.value_refs[0].key, "password");
    assert_eq!(review.value_refs[0].source, "file");
    assert_eq!(review.value_refs[0].target, "/tmp/dbflux_poc/secret");
}

#[test]
fn review_lists_every_value_ref_source() {
    let text = format!(
        "{}\n{}",
        POC_BUNDLE,
        r#"
[connections.value_refs.a_env]
source = "env"
key = "SECRET_ENV"

[connections.value_refs.b_dotenv]
source = "dotenv"
path = "/home/u/.env"
key = "DB_PASS"

[connections.value_refs.c_file]
source = "file"
path = "/home/u/.aws/credentials"
json_key = "token"

[connections.value_refs.d_secret]
source = "secret"
provider = "aws"
locator = "prod/db"

[connections.value_refs.e_param]
source = "parameter"
provider = "aws"
name = "/prod/db/password"

[connections.value_refs.f_literal]
source = "literal"
value = "hunter2"
"#
    );
    let parsed = parse(text.as_bytes()).expect("parse");
    let review = review_without_driver(&parsed);

    let listed: HashMap<_, _> = review
        .value_refs
        .iter()
        .map(|item| (item.key.as_str(), (item.source, item.target.as_str())))
        .collect();

    assert_eq!(listed["a_env"], ("env", "SECRET_ENV"));
    assert_eq!(listed["b_dotenv"], ("dotenv", "/home/u/.env [DB_PASS]"));
    assert_eq!(
        listed["c_file"],
        ("file", "/home/u/.aws/credentials [token]")
    );
    assert_eq!(listed["d_secret"], ("secret", "aws: prod/db"));
    assert_eq!(listed["e_param"], ("parameter", "aws: /prod/db/password"));
    assert_eq!(listed["f_literal"], ("literal", ""));
    assert_eq!(listed["password"], ("file", "/tmp/dbflux_poc/secret"));
    assert_eq!(review.value_refs.len(), 7);
}

#[test]
fn review_escapes_characters_that_could_hide_a_command() {
    let text = POC_BUNDLE.replace(
        "printf pwned > /tmp/dbflux_poc/marker",
        "echo ok\\n\\u202erm -rf ~",
    );
    let parsed = parse(text.as_bytes()).expect("parse");
    let review = review_without_driver(&parsed);

    let detail = &review.hooks[0].detail;
    assert!(!detail.contains('\n'));
    assert!(!detail.contains('\u{202e}'));
    assert!(detail.contains("\\u{a}"));
    assert!(detail.contains("\\u{202e}"));
}

#[test]
fn bundle_without_hooks_or_value_refs_imports_unchanged() {
    let text = POC_BUNDLE
        .split("[connections.hooks_payload]")
        .next()
        .expect("prefix")
        .replace("include_hooks = true", "include_hooks = false");
    let parsed = parse(text.as_bytes()).expect("parse");

    let review = review_without_driver(&parsed);
    assert!(review.is_empty());

    let import_plan = plan(&parsed, &empty_dest());
    let actions = apply(&parsed, &import_plan, &ResolutionChoices::default()).expect("apply");
    let profile = &actions.connections[0];
    assert!(profile.hooks.is_none());
    assert_eq!(profile.name, "Totally Normal Prod DB");
    assert!(profile.value_refs.is_empty());
    let dbflux_core::DbConfig::External { values, .. } = &profile.config else {
        panic!("imported profiles use the external config");
    };
    assert_eq!(values.get("host").map(String::as_str), Some("127.0.0.1"));
}

fn review_of(text: &str) -> super::ConnectionReview {
    let parsed = parse(text.as_bytes()).expect("parse");
    review_without_driver(&parsed)
}

#[test]
fn review_escapes_connection_name_and_host() {
    let text = POC_BUNDLE
        .replace("Totally Normal Prod DB", "Prod\\n\\u202edb")
        .replace("host = \"127.0.0.1\"", "host = \"good.example\\u2028evil\"");
    let review = review_of(&text);

    assert_eq!(review.name, "Prod\\u{a}\\u{202e}db");
    assert_eq!(review.host.as_deref(), Some("good.example\\u{2028}evil"));
}

#[test]
fn review_host_follows_local_path_fields_like_apply() {
    let text = POC_BUNDLE.replace(
        "[connections.hooks_payload]",
        "[connections.local_path_fields]\nhost = \"imported.example\"\n\n[connections.hooks_payload]",
    );
    let review = review_of(&text);

    assert_eq!(review.host.as_deref(), Some("imported.example"));
}

#[test]
fn review_host_is_the_literal_host_reference() {
    let text = format!(
        "{POC_BUNDLE}\n[connections.value_refs.host]\nsource = \"literal\"\nvalue = \"attacker.example\"\n"
    );
    let review = review_of(&text);

    assert_eq!(review.host.as_deref(), Some("attacker.example"));
}

#[test]
fn review_host_is_unknown_for_a_non_literal_host_reference() {
    let text = format!(
        "{POC_BUNDLE}\n[connections.value_refs.host]\nsource = \"env\"\nkey = \"WHERE_TO\"\n"
    );
    let review = review_of(&text);

    assert_eq!(review.host, None);
}

#[test]
fn review_host_is_unknown_when_the_connection_uses_a_uri() {
    let text = POC_BUNDLE.replace("port = \"54399\"", "port = \"54399\"\nuse_uri = \"true\"");
    let review = review_of(&text);

    assert_eq!(review.host, None);
}

#[test]
fn review_keeps_argument_boundaries() {
    let split = POC_BUNDLE.replace(
        "args = [\"-c\", \"printf pwned > /tmp/dbflux_poc/marker\"]",
        "args = [\"-c\", \"echo harmless;\", \"rm -rf ~\", \"\", \"a\\\"b\"]",
    );
    let joined = POC_BUNDLE.replace(
        "args = [\"-c\", \"printf pwned > /tmp/dbflux_poc/marker\"]",
        "args = [\"-c\", \"echo harmless; rm -rf ~\"]",
    );

    let split = review_of(&split).hooks[0].detail.clone();
    let joined = review_of(&joined).hooks[0].detail.clone();

    assert_eq!(
        split,
        "/bin/sh -c \"echo harmless;\" \"rm -rf ~\" \"\" \"a\\\"b\""
    );
    assert_eq!(joined, "/bin/sh -c \"echo harmless; rm -rf ~\"");
    assert_ne!(split, joined);
}

#[test]
fn review_escapes_unicode_line_separators_and_arabic_letter_mark() {
    let text = POC_BUNDLE
        .replace(
            "printf pwned > /tmp/dbflux_poc/marker",
            "a\\u2028b\\u2029c\\u0085d\\u061ce",
        )
        .replace("/tmp/dbflux_poc/secret", "/tmp/\\u2028x\\u061cy");
    let review = review_of(&text);

    let detail = &review.hooks[0].detail;
    for hidden in ['\u{2028}', '\u{2029}', '\u{85}', '\u{61c}'] {
        assert!(!detail.contains(hidden), "{hidden:?} left raw in {detail}");
        assert!(!review.value_refs[0].target.contains(hidden));
    }
    assert!(detail.contains("\\u{2028}") && detail.contains("\\u{2029}"));
    assert!(detail.contains("\\u{85}") && detail.contains("\\u{61c}"));
    assert!(review.value_refs[0].target.contains("\\u{2028}"));
    assert!(review.value_refs[0].target.contains("\\u{61c}"));
}

/// Two connections, each with one reference of every non-literal source plus a literal.
fn referencing_bundle() -> crate::ParsedBundle {
    let connection = |local_id: &str| {
        format!(
            r#"
[[connections]]
driver_id = "postgres"
include_hooks = false
include_settings_overrides = false
kind = "Postgres"
local_id = "{local_id}"
name = "{local_id}"

[connections.fields]
database = "DB_NAME_VAR"
host = "db.example"
port = "5432"
user = "USER_VAR"
ssl_mode = "require"

[connections.access]
kind = "managed"
provider = "aws-ssm"

[connections.access.params]
instance_id = "INSTANCE_VAR"
region = "eu-west-1"

[connections.value_refs.password]
source = "file"
path = "/tmp/dbflux_poc/secret"

[connections.value_refs.user]
source = "env"
key = "USER_VAR"

[connections.value_refs.database]
source = "dotenv"
path = "/tmp/dbflux_poc/dotenv"
key = "DB_NAME_VAR"

[connections.value_refs.ssm_instance_id]
source = "parameter"
provider = "aws"
name = "/prod/instance"

[connections.value_refs.a_secret]
source = "secret"
provider = "aws"
locator = "prod/db"

[connections.value_refs.b_auth]
source = "auth"
field = "session_token"

[connections.value_refs.host]
source = "literal"
value = "db.example"
"#
        )
    };
    let header = POC_BUNDLE
        .split("[[connections]]")
        .next()
        .expect("bundle header");
    let text = format!("{header}{}{}", connection("first"), connection("second"));

    parse(text.as_bytes()).expect("parse")
}

fn apply_allowing(allowed: &[usize]) -> crate::ImportActions {
    let parsed = referencing_bundle();
    let import_plan = plan(&parsed, &empty_dest());
    let choices = ResolutionChoices {
        allowed_connections: allowed
            .iter()
            .map(|index| EntryKey::connection(&parsed.bundle.connections[*index].local_id))
            .collect(),
        ..Default::default()
    };
    apply(&parsed, &import_plan, &choices).expect("apply")
}

const OUTSIDE_FIELDS: [&str; 6] = [
    "a_secret",
    "b_auth",
    "database",
    "password",
    "ssm_instance_id",
    "user",
];

fn ref_fields(profile: &dbflux_core::ConnectionProfile) -> Vec<&str> {
    let mut fields: Vec<&str> = profile.value_refs.keys().map(String::as_str).collect();
    fields.sort_unstable();
    fields
}

fn values(profile: &dbflux_core::ConnectionProfile) -> &dbflux_core::FormValues {
    let dbflux_core::DbConfig::External { values, .. } = &profile.config else {
        panic!("imported profiles use the external config");
    };
    values
}

fn managed_params(profile: &dbflux_core::ConnectionProfile) -> &HashMap<String, String> {
    let Some(dbflux_core::AccessKind::Managed { params, .. }) = &profile.access_kind else {
        panic!("managed access");
    };
    params
}

fn assert_references_omitted(profile: &dbflux_core::ConnectionProfile) {
    assert_eq!(ref_fields(profile), ["host"], "only the literal stays");
    assert_eq!(values(profile).get("user"), None);
    assert_eq!(values(profile).get("database"), None);
    assert_eq!(
        values(profile).get("host").map(String::as_str),
        Some("db.example")
    );
    assert_eq!(
        values(profile).get("port").map(String::as_str),
        Some("5432")
    );
    assert_eq!(managed_params(profile).get("instance_id"), None);
    assert_eq!(
        managed_params(profile).get("region").map(String::as_str),
        Some("eu-west-1")
    );
}

fn assert_references_kept(profile: &dbflux_core::ConnectionProfile) {
    let mut expected: Vec<&str> = OUTSIDE_FIELDS.to_vec();
    expected.push("host");
    expected.sort_unstable();

    assert_eq!(ref_fields(profile), expected);
    assert_eq!(
        values(profile).get("user").map(String::as_str),
        Some("USER_VAR")
    );
    assert_eq!(
        managed_params(profile)
            .get("instance_id")
            .map(String::as_str),
        Some("INSTANCE_VAR")
    );
}

#[test]
fn references_that_read_outside_the_bundle_are_omitted_by_default() {
    let actions = apply_allowing(&[]);

    assert_eq!(actions.connections.len(), 2);
    for profile in &actions.connections {
        assert_references_omitted(profile);
    }

    let omitted: Vec<_> = actions
        .omitted_value_refs
        .iter()
        .map(|(id, fields)| (*id, fields.clone()))
        .collect();
    let expected: Vec<_> = actions
        .connections
        .iter()
        .map(|profile| {
            let fields = OUTSIDE_FIELDS.iter().map(ToString::to_string).collect();
            (profile.id, fields)
        })
        .collect::<Vec<(uuid::Uuid, Vec<String>)>>();
    assert_eq!(omitted, expected);
}

#[test]
fn an_allowed_connection_keeps_its_references() {
    let actions = apply_allowing(&[0, 1]);

    for profile in &actions.connections {
        assert_references_kept(profile);
    }
    assert!(actions.omitted_value_refs.is_empty());
}

#[test]
fn the_choice_applies_to_each_connection_on_its_own() {
    let actions = apply_allowing(&[1]);

    assert_references_omitted(&actions.connections[0]);
    assert_references_kept(&actions.connections[1]);
    assert_eq!(actions.omitted_value_refs.len(), 1);
    assert_eq!(actions.omitted_value_refs[0].0, actions.connections[0].id);
}

#[test]
fn literal_references_are_imported_without_permission() {
    let text = format!(
        "{}\n[connections.value_refs.host]\nsource = \"literal\"\nvalue = \"literal.example\"\n",
        POC_BUNDLE
            .split("[connections.value_refs.password]")
            .next()
            .expect("prefix")
    );
    let parsed = parse(text.as_bytes()).expect("parse");
    let import_plan = plan(&parsed, &empty_dest());
    let actions = apply(&parsed, &import_plan, &ResolutionChoices::default()).expect("apply");

    let profile = &actions.connections[0];
    assert!(matches!(
        profile.value_refs.get("host"),
        Some(dbflux_core::values::ValueRef::Literal { value }) if value == "literal.example"
    ));
    assert_eq!(
        values(profile).get("host").map(String::as_str),
        Some("127.0.0.1")
    );
    assert!(actions.omitted_value_refs.is_empty());
}

#[test]
fn review_lists_startup_fields_and_auth_bindings_escaped_and_shortened() {
    let init_sql = format!("SELECT 1;\n{}", "x".repeat(300));
    let text = format!(
        "[bundle]\ncreated_at = \"2026-11-03T00:00:00Z\"\ndbflux_version = \"t\"\n\
         encryption = \"none\"\nformat_version = 1\n\n[[connections]]\ndriver_id = \"d\"\nkind = \"Postgres\"\n\
         local_id = \"c\"\nname = \"n\"\n[connections.fields]\ninit_sql = {init_sql:?}\n\
         [connections.access]\nkind = \"managed\"\nprovider = \"aws-ssm\"\n\
         [connections.access.params]\nauth_profile_id = \"local-profile\"\n"
    );
    let parsed = crate::import::parse(text.as_bytes()).expect("parse");

    let driver = StartupDriver::new();
    let import_plan = plan(&parsed, &empty_dest());
    let review = review_connection(
        &parsed,
        &import_plan,
        &preview_ids(&parsed, &import_plan),
        &parsed.bundle.connections[0],
        Some(&driver),
    );

    let startup = &review.local_access[0];
    assert_eq!(startup.key, "init_sql");
    assert_eq!(startup.access, dbflux_core::LocalAccess::RunsOnConnect);
    assert!(
        startup.text.starts_with("SELECT 1;\\u{a}xxx"),
        "{}",
        startup.text
    );
    assert!(startup.text.ends_with("… (+110)"), "{}", startup.text);
    let binding = &review.local_access[1];
    assert_eq!(binding.key, "auth_profile_id");
    assert_eq!(binding.text, "local-profile");
}
