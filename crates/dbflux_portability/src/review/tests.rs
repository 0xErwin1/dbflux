#![allow(clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use crate::bundle::EncryptionMode;
use crate::import::{apply, parse, plan};
use crate::{DestSnapshot, ResolutionChoices};

use super::review_connection;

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
    let review = review_connection(&parsed.bundle.connections[0]);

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
    let review = review_connection(&parsed.bundle.connections[0]);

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
    let review = review_connection(&parsed.bundle.connections[0]);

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

    let review = review_connection(&parsed.bundle.connections[0]);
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
    review_connection(&parsed.bundle.connections[0])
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
