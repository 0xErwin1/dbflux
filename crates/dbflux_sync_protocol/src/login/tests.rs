#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use super::{Login, Origin, UnsignedLogin};
use crate::{
    Challenge, Error, Signer,
    test_support::{account, cat, device, hex_of, positional, signature, string, uuid_bytes, wire},
};

const ORIGIN: &str = "https://sync.example.com";

fn origin() -> Origin {
    Origin::new(ORIGIN).unwrap()
}

fn login(signer: Signer) -> Login {
    Login {
        account_id: account(),
        signer,
        challenge: Challenge::new([0x77; 32]),
        signature: signature(),
    }
}

fn device_signer() -> Signer {
    Signer::Device {
        device_id: device(),
    }
}

fn expected_input(origin: &str, signer: Vec<u8>) -> Vec<u8> {
    cat(vec![
        string("dbflux-sync/v1/login-sig"),
        string(origin),
        uuid_bytes(0x1a),
        signer,
        vec![0x77; 32],
    ])
}

#[test]
fn signature_input_vectors_for_each_signer() {
    let cases = [
        (device_signer(), cat(vec![vec![1], uuid_bytes(0x44)])),
        (Signer::Recovery, vec![2]),
    ];

    for (signer, signer_bytes) in cases {
        let actual = login(signer).signature_input(&origin()).unwrap();
        assert_eq!(
            hex_of(&actual),
            hex_of(&expected_input(ORIGIN, signer_bytes))
        );
    }
}

#[test]
fn the_origin_is_part_of_the_signature_input() {
    let other = Origin::new("https://sync.example.org").unwrap();
    let message = login(Signer::Recovery);

    assert_eq!(
        message.signature_input(&other).unwrap(),
        expected_input("https://sync.example.org", vec![2])
    );
    assert_ne!(
        message.signature_input(&other).unwrap(),
        message.signature_input(&origin()).unwrap()
    );
}

#[test]
fn unsigned_form_agrees_with_the_signed_form() {
    let signed = login(device_signer());
    let unsigned = UnsignedLogin {
        account_id: signed.account_id,
        signer: signed.signer.clone(),
        challenge: signed.challenge,
    };

    assert_eq!(
        unsigned.signature_input(&origin()).unwrap(),
        signed.signature_input(&origin()).unwrap()
    );
    assert_eq!(unsigned.with_signature(signature()), signed);
}

fn json_values() -> Vec<String> {
    vec![
        r#""1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a""#.to_owned(),
        r#"{"type":"recovery"}"#.to_owned(),
        format!(r#""{}d3c=""#, "d3d3".repeat(10)),
        format!(r#""{}Zg==""#, "ZmZm".repeat(21)),
    ]
}

fn json() -> String {
    let [account_id, signer, challenge, signature] =
        <[String; 4]>::try_from(json_values()).unwrap();
    format!(
        r#"{{"account_id":{account_id},"signer":{signer},"challenge":{challenge},"signature":{signature}}}"#
    )
}

#[test]
fn json_form_is_pinned() {
    let value = login(Signer::Recovery);
    assert_eq!(wire(&value), json());
    assert_eq!(serde_json::from_str::<Login>(&json()).unwrap(), value);
}

#[test]
fn json_parsing_is_strict() {
    let good = json();
    let bad = [
        positional(json_values()),
        good.replacen('{', r#"{"origin":"https://sync.example.com","#, 1),
        good.replacen(
            '{',
            r#"{"account_id":"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a","#,
            1,
        ),
        good.replace(&format!(r#","signature":{}"#, json_values()[3]), ""),
        good.replace(&json_values()[2], r#""d3c=""#),
        good.replace(&json_values()[1], r#""recovery""#),
    ];

    for text in bad {
        assert!(serde_json::from_str::<Login>(&text).is_err(), "{text}");
    }
}

#[test]
fn accepted_origins() {
    let accepted = [
        ORIGIN,
        "https://localhost",
        "https://example.com:8443",
        "https://example.com:80",
        "https://example.com:1",
        "https://example.com:65535",
        "https://xn--bcher-kva.example",
        "https://my_host.internal",
        "https://10.0.0.7",
        "https://[2001:db8::1]",
        "https://[::ffff:192.0.2.1]:8443",
        "http://localhost",
        "http://localhost:443",
        "http://127.0.0.1:8080",
        "http://127.255.255.254",
        "http://[::1]",
        "http://[::1]:8080",
    ];

    for text in accepted {
        let parsed = Origin::new(text).map(|origin| origin.as_str().to_owned());
        assert_eq!(parsed.as_deref(), Ok(text), "{text}");
    }
}

fn assert_rejected(reason: &'static str, cases: &[&str]) {
    for text in cases {
        assert_eq!(
            Origin::new(*text),
            Err(Error::InvalidOrigin { reason }),
            "{text:?}"
        );
    }
}

#[test]
fn the_scheme_is_https_or_http() {
    assert_rejected(
        "the scheme must be https or http",
        &[
            "",
            "example.com",
            "ws://example.com",
            "ftp://localhost",
            "https:example.com",
            "//example.com",
            " https://example.com",
        ],
    );
}

#[test]
fn an_origin_is_lowercase() {
    assert_rejected(
        "it must be lowercase",
        &[
            "HTTPS://example.com",
            "https://Example.com",
            "https://[2001:DB8::1]",
        ],
    );
}

#[test]
fn nothing_but_scheme_host_and_port() {
    assert_rejected(
        "a trailing slash, path, query or fragment is not allowed",
        &[
            "https://example.com/",
            "https://example.com/sync",
            "https://example.com?x=1",
            "https://example.com#top",
        ],
    );
    assert_rejected(
        "user info is not allowed",
        &["https://user@example.com", "https://user:pw@example.com"],
    );
}

#[test]
fn a_host_is_a_name_of_ascii_labels() {
    assert_rejected("the host is empty", &["https://", "https://:8443"]);
    assert_rejected(
        "a host name label is empty",
        &[
            "https://.example.com",
            "https://example..com",
            "https://example.com.",
        ],
    );
    assert_rejected(
        "a host name holds only a-z, 0-9, '-' and '_'; write an international name in its xn-- form",
        &[
            "https://bücher.example",
            "https://exa mple.com",
            "https://ex%41mple.com",
            "https://example.com\n",
        ],
    );
    assert_rejected("the host is empty", &["https://::1"]);
}

#[test]
fn a_numeric_host_is_a_dotted_quad() {
    assert_rejected(
        "a numeric host must be an IPv4 address in dotted-quad form",
        &[
            "https://127.1",
            "https://256.0.0.1",
            "https://127.0.0.01",
            "https://1.2.3.4.5",
            "https://2130706433",
            "https://0x7f000001",
            "https://example.123",
            "https://h.0x",
            "https://h.0x1f",
        ],
    );
}

#[test]
fn an_ipv6_literal_is_bracketed_and_in_its_shortest_form() {
    assert_rejected(
        "an IPv6 literal must be a bracketed address in RFC 5952 form",
        &[
            "https://[::1",
            "https://[]",
            "https://[0:0:0:0:0:0:0:1]",
            "https://[2001:db8:0::1]",
            "https://[fe80::1%25eth0]",
            "https://[127.0.0.1]",
            "https://[::1]x",
        ],
    );
}

#[test]
fn a_port_is_a_number_from_1_to_65535_without_leading_zeros() {
    assert_rejected(
        "the port must be 1 to 65535 without a leading zero",
        &[
            "https://example.com:",
            "https://example.com:0",
            "https://example.com:08443",
            "https://example.com:65536",
            "https://example.com:+80",
            "https://example.com:8a",
            "https://example.com:1:2",
        ],
    );
}

#[test]
fn the_default_port_is_left_out() {
    assert_rejected(
        "the default port must be left out",
        &[
            "https://example.com:443",
            "http://localhost:80",
            "http://[::1]:80",
        ],
    );
}

#[test]
fn http_is_only_for_a_loopback_host() {
    assert_rejected(
        "http is only allowed for a loopback host",
        &[
            "http://example.com",
            "http://10.0.0.7",
            "http://128.0.0.1",
            "http://0.0.0.0",
            "http://[2001:db8::1]",
            "http://[::]",
            "http://[::ffff:127.0.0.1]",
            "http://app.localhost",
            "http://localhost.example.com",
        ],
    );
}

#[test]
fn an_origin_is_at_most_255_bytes() {
    let at_limit = format!("https://{}", "a".repeat(247));
    assert_eq!(at_limit.len(), 255);
    assert!(Origin::new(at_limit.clone()).is_ok());

    assert_eq!(
        Origin::new(format!("{at_limit}a")),
        Err(Error::OriginTooLong {
            len: 256,
            limit: 255
        })
    );
}

#[test]
fn an_origin_error_does_not_repeat_the_input() {
    let error = Origin::new("https://someone:hunter2@example.com").unwrap_err();
    assert!(!format!("{error} {error:?}").contains("hunter2"));
}
