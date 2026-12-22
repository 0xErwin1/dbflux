#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use std::fs;
use tempfile::TempDir;

const KEY_A: &[u8] = b"host-key-a";
const KEY_B: &[u8] = b"host-key-b";
const HOST: &str = "bastion.internal";
const PORT: u16 = 22;

/// A fresh known-hosts file in a temp directory, so no test touches the
/// user's data directory.
fn scratch_store() -> (TempDir, std::path::PathBuf) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ssh_known_hosts");
    (dir, path)
}

fn fingerprint_of(key: &[u8]) -> String {
    sha256_base64_fingerprint(key)
}

fn read_store(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

// ---------------------------------------------------------------------------
// C1 policy: connect / changed / unknown / pinned
// ---------------------------------------------------------------------------

#[test]
fn known_host_with_matching_key_connects() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A))).unwrap();

    verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect("a known host with a matching key connects");
}

#[test]
fn known_host_with_matching_key_leaves_the_store_unchanged() {
    let (_dir, store) = scratch_store();
    let before = format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A));
    fs::write(&store, &before).unwrap();

    verify_host_key_at(&store, HOST, PORT, KEY_A, None).unwrap();

    assert_eq!(read_store(&store), before);
}

#[test]
fn changed_key_refuses_with_a_typed_error_naming_the_host_and_the_change() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A))).unwrap();

    // The typed refusal.
    assert_eq!(
        decide_host_key(Some(&fingerprint_of(KEY_A)), KEY_B, None, HOST, PORT),
        HostKeyDecision::Refuse(SshHostKeyError::Changed {
            host: HOST.to_string(),
            port: PORT,
            recorded: fingerprint_of(KEY_A),
            presented: fingerprint_of(KEY_B),
        }),
        "a changed key must refuse with the typed Changed error"
    );

    let message = verify_host_key_at(&store, HOST, PORT, KEY_B, None)
        .expect_err("a changed key must refuse the connection")
        .to_string();
    assert!(
        message.contains(&format!("{HOST}:{PORT}")),
        "the refusal must name the host: {message}"
    );
    assert!(
        message.contains("has changed"),
        "the refusal must say the key changed: {message}"
    );

    // A refusal must leave the stored entry untouched.
    assert!(read_store(&store).contains(&fingerprint_of(KEY_A)));
}

#[test]
fn unknown_host_refuses_without_an_expected_key() {
    let (_dir, store) = scratch_store();

    // The typed refusal.
    assert_eq!(
        decide_host_key(None, KEY_A, None, HOST, PORT),
        HostKeyDecision::Refuse(SshHostKeyError::Unknown {
            host: HOST.to_string(),
            port: PORT,
            presented: fingerprint_of(KEY_A),
        }),
        "an unknown host must refuse with the typed Unknown error"
    );

    let message = verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect_err("an unknown host must refuse without a pin")
        .to_string();
    assert!(
        message.contains(&format!("{HOST}:{PORT}")),
        "the refusal must name the host: {message}"
    );
    assert!(
        message.contains("never trusted on first use"),
        "the refusal must say first use is not trusted: {message}"
    );

    // Nothing was enrolled by the refused connection.
    assert_eq!(read_store(&store), "", "no key may be stored by a refusal");
}

#[test]
fn unknown_host_with_matching_expected_key_connects_and_records_the_verified_key() {
    let (_dir, store) = scratch_store();

    // The typed decision.
    assert_eq!(
        decide_host_key(None, KEY_A, Some(&fingerprint_of(KEY_A)), HOST, PORT),
        HostKeyDecision::Record {
            fingerprint: fingerprint_of(KEY_A),
        },
        "a matching pin connects and records the verified key"
    );

    verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_A)))
        .expect("an unknown host connects when the caller pinned the presented key");

    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A)),
        "the verified key is recorded so later changes are caught"
    );
}

#[test]
fn unknown_host_with_wrong_expected_key_refuses() {
    let (_dir, store) = scratch_store();

    // The typed refusal.
    assert_eq!(
        decide_host_key(None, KEY_A, Some(&fingerprint_of(KEY_B)), HOST, PORT),
        HostKeyDecision::Refuse(SshHostKeyError::Mismatch {
            host: HOST.to_string(),
            port: PORT,
            expected: fingerprint_of(KEY_B),
            presented: fingerprint_of(KEY_A),
        }),
        "a pin that does not match must refuse with the typed Mismatch error"
    );

    let message = verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_B)))
        .expect_err("a pin that does not match must refuse")
        .to_string();
    assert!(
        message.contains(&format!("{HOST}:{PORT}")),
        "the refusal must name the host: {message}"
    );

    assert_eq!(read_store(&store), "", "no key may be stored by a refusal");
}

#[test]
fn expected_key_lets_a_rotated_key_replace_a_stale_recorded_entry() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A))).unwrap();

    // The operator re-pinned after a legitimate rotation: the pin, not the
    // older store entry, is the trust anchor.
    verify_host_key_at(&store, HOST, PORT, KEY_B, Some(&fingerprint_of(KEY_B)))
        .expect("a matching pin connects even against a stale recorded entry");

    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_B)),
        "the recorded entry must be updated to the pinned key"
    );
}

#[test]
fn expected_fingerprint_comparison_ignores_whitespace_and_prefix_case() {
    // Whitespace and the prefix's case are the only tolerated differences:
    // `=` padding is not one of them, because `ssh-keygen` never prints it
    // and the payload is compared as an exact string.
    let (_dir, padded_store) = scratch_store();
    let padded = format!("{}=", fingerprint_of(KEY_A));
    verify_host_key_at(&padded_store, HOST, PORT, KEY_A, Some(&padded))
        .expect_err("a padded fingerprint is not the key's fingerprint");

    let (_dir, store) = scratch_store();
    let pasted = format!(
        "  sha256:{}  ",
        fingerprint_of(KEY_A).trim_start_matches("SHA256:")
    );

    verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&pasted)).expect(
        "a pasted fingerprint with a lowercase prefix and surrounding whitespace must match",
    );
}

#[test]
fn a_stale_recorded_entry_with_no_matching_pin_still_refuses_as_changed() {
    let decision = decide_host_key(
        Some(&fingerprint_of(KEY_A)),
        KEY_B,
        Some(&fingerprint_of(KEY_A)),
        HOST,
        PORT,
    );

    assert_eq!(
        decision,
        HostKeyDecision::Refuse(SshHostKeyError::Changed {
            host: HOST.to_string(),
            port: PORT,
            recorded: fingerprint_of(KEY_A),
            presented: fingerprint_of(KEY_B),
        }),
        "a presented key matching neither the pin nor the record must refuse as Changed"
    );
}

// ---------------------------------------------------------------------------
// C1 explicit enrollment
// ---------------------------------------------------------------------------

#[test]
fn explicit_enrollment_stores_the_key_and_the_next_connection_succeeds() {
    let (_dir, store) = scratch_store();

    let enrolled =
        enroll_host_key_at(&store, HOST, PORT, KEY_A, None).expect("enrollment stores the key");

    assert_eq!(enrolled.fingerprint, fingerprint_of(KEY_A));
    assert_eq!(enrolled.host, HOST);
    assert_eq!(enrolled.port, PORT);
    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A))
    );

    // The "next connection" on the same store connects.
    verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect("the connection after enrollment succeeds");
}

#[test]
fn enrollment_is_idempotent_for_the_same_key() {
    let (_dir, store) = scratch_store();

    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).unwrap();
    let enrolled = enroll_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect("enrolling the same key again is a no-op");

    assert_eq!(enrolled.fingerprint, fingerprint_of(KEY_A));
    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A))
    );
}

#[test]
fn enrollment_refuses_to_replace_a_different_recorded_key() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A))).unwrap();

    let message = enroll_host_key_at(&store, HOST, PORT, KEY_B, None)
        .expect_err("enrollment must never silently replace a different key")
        .to_string();

    assert!(
        message.contains("has changed") && message.contains(&format!("{HOST}:{PORT}")),
        "the refusal must be the typed Changed refusal naming the host: {message}"
    );
    assert!(read_store(&store).contains(&fingerprint_of(KEY_A)));
}

#[test]
fn enrollment_with_a_wrong_expected_fingerprint_refuses_and_stores_nothing() {
    let (_dir, store) = scratch_store();

    let message = enroll_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_B)))
        .expect_err("an expected fingerprint that does not match must refuse enrollment")
        .to_string();

    assert!(
        message.contains("does not match") && message.contains(&format!("{HOST}:{PORT}")),
        "the refusal must be the typed Mismatch refusal naming the host: {message}"
    );
    assert_eq!(read_store(&store), "");
}

#[test]
fn enrollment_with_a_matching_expected_fingerprint_stores_the_key() {
    let (_dir, store) = scratch_store();

    let enrolled = enroll_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_A)))
        .expect("an expected fingerprint that matches enrolls the key");

    assert_eq!(enrolled.fingerprint, fingerprint_of(KEY_A));
    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A))
    );
}

// ---------------------------------------------------------------------------
// Preserved behavior: fingerprint format, legacy-hex migration, store layout
// ---------------------------------------------------------------------------

#[test]
fn sha256_base64_fingerprint_matches_ssh_keygen_format() {
    // Known input: 4 zero bytes.  Expected: SHA256-base64-nopad of [0,0,0,0].
    // base64-std-nopad of SHA256([0,0,0,0]) = 3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk
    // (standard alphabet, no '=' padding)
    let key: &[u8] = &[0u8; 4];
    let fp = sha256_base64_fingerprint(key);
    assert!(fp.starts_with("SHA256:"), "must start with 'SHA256:': {fp}");
    assert!(!fp.contains('='), "must not contain '=' padding: {fp}");
    assert_eq!(fp, "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk");
}

#[test]
fn legacy_hex_entry_is_recognized_and_upgraded() {
    const KEY: &[u8] = b"test-key-bytes";
    let legacy = hex_encode(KEY);
    let new_fp = sha256_base64_fingerprint(KEY);

    assert_eq!(
        host_key_matches_stored(&legacy, KEY),
        HostKeyMatch::LegacyHex,
        "stored legacy-hex of same key must be LegacyHex"
    );
    assert_eq!(
        host_key_matches_stored(&new_fp, KEY),
        HostKeyMatch::NewFormat,
        "stored SHA256: of same key must be NewFormat"
    );
}

#[test]
fn genuine_key_change_is_mismatch() {
    const KEY_A: &[u8] = b"key-a";
    const KEY_B: &[u8] = b"key-b";

    let legacy_a = hex_encode(KEY_A);
    let new_a = sha256_base64_fingerprint(KEY_A);

    assert_eq!(
        host_key_matches_stored(&legacy_a, KEY_B),
        HostKeyMatch::Mismatch,
        "legacy hex of key_A must not match key_B"
    );
    assert_eq!(
        host_key_matches_stored(&new_a, KEY_B),
        HostKeyMatch::Mismatch,
        "SHA256 fingerprint of key_A must not match key_B"
    );
}

#[test]
fn a_legacy_hex_known_host_still_connects_and_migrates_in_place() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", hex_encode(KEY_A))).unwrap();

    verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect("a legacy-hex entry for the same key still connects");

    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A)),
        "the legacy entry must be migrated to the fingerprint format"
    );
}

#[test]
fn known_hosts_path_parent_is_data_dir() {
    let path = tofu_known_hosts_path().expect("must resolve known hosts path");
    let data_dir = dbflux_storage::paths::data_dir().expect("must resolve data dir");

    assert_eq!(
        path.parent().expect("known hosts path must have a parent"),
        data_dir,
        "ssh_known_hosts must be located under the data directory"
    );
    assert_eq!(
        path.file_name().and_then(|n| n.to_str()),
        Some("ssh_known_hosts"),
        "known hosts file must be named 'ssh_known_hosts'"
    );
}

// ---------------------------------------------------------------------------
// Known-hosts path + migration tests
// ---------------------------------------------------------------------------

#[test]
fn migration_moves_old_file_to_new() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let old_path = dir.path().join("old_known_hosts");
    let new_path = dir.path().join("new_known_hosts");

    let content = "host\t22\tSHA256:abc";
    std::fs::write(&old_path, content).expect("write old file");

    migrate_known_hosts_paths(&old_path, &new_path);

    assert!(new_path.exists(), "new file must exist after migration");
    assert!(
        !old_path.exists(),
        "old file must be removed after migration"
    );
    let new_content = std::fs::read_to_string(&new_path).expect("read new file");
    assert_eq!(new_content, content, "new file must have the same content");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&new_path)
            .expect("metadata readable")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "migrated file must be 0o600, got {:o}",
            mode & 0o777
        );
    }
}

#[test]
fn migration_noop_when_new_exists() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let old_path = dir.path().join("old_known_hosts");
    let new_path = dir.path().join("new_known_hosts");

    std::fs::write(&old_path, "old content").expect("write old file");
    std::fs::write(&new_path, "new content").expect("write new file");

    migrate_known_hosts_paths(&old_path, &new_path);

    let new_content = std::fs::read_to_string(&new_path).expect("read new file");
    assert_eq!(
        new_content, "new content",
        "new file must remain unchanged when it already exists"
    );
    assert!(
        old_path.exists(),
        "old file must remain when new already exists"
    );
}

#[test]
fn migration_noop_when_old_absent() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let old_path = dir.path().join("old_known_hosts");
    let new_path = dir.path().join("new_known_hosts");

    migrate_known_hosts_paths(&old_path, &new_path);

    assert!(
        !new_path.exists(),
        "new file must not be created when old is absent"
    );
}

#[test]
fn migration_failure_tolerated() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let old_path = dir.path().join("old_known_hosts");
    // Point new_path at a location whose parent does not exist.
    let new_path = dir
        .path()
        .join("nonexistent_parent")
        .join("new_known_hosts");

    std::fs::write(&old_path, "content").expect("write old file");

    // Must not panic; rename and copy both fail due to missing parent.
    migrate_known_hosts_paths(&old_path, &new_path);

    assert!(
        !new_path.exists(),
        "new file must not exist after a failed migration"
    );
}

// ---------------------------------------------------------------------------
// T5b: listing and removal of recorded host keys, and the refused pin
// ---------------------------------------------------------------------------

#[test]
fn listing_reports_recorded_keys_sorted_by_host_then_port() {
    let (_dir, store) = scratch_store();
    enroll_host_key_at(&store, "zed.internal", 22, KEY_A, None).unwrap();
    enroll_host_key_at(&store, "alpha.internal", 2222, KEY_B, None).unwrap();
    enroll_host_key_at(&store, "alpha.internal", 22, KEY_A, None).unwrap();

    let listed = list_recorded_host_keys_at(&store).expect("listing reads the store");

    assert_eq!(
        listed,
        vec![
            RecordedHostKey {
                host: "alpha.internal".to_string(),
                port: 22,
                fingerprint: fingerprint_of(KEY_A),
            },
            RecordedHostKey {
                host: "alpha.internal".to_string(),
                port: 2222,
                fingerprint: fingerprint_of(KEY_B),
            },
            RecordedHostKey {
                host: "zed.internal".to_string(),
                port: 22,
                fingerprint: fingerprint_of(KEY_A),
            },
        ],
        "listing sorts by host then port, not by the raw store key"
    );
}

#[test]
fn a_missing_store_lists_no_keys() {
    let (_dir, store) = scratch_store();

    let listed = list_recorded_host_keys_at(&store).expect("a missing store lists no keys");

    assert!(listed.is_empty());
}

#[test]
fn removal_deletes_only_the_named_entry_and_the_next_connection_refuses() {
    let (_dir, store) = scratch_store();
    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).unwrap();
    enroll_host_key_at(&store, "other.internal", PORT, KEY_B, None).unwrap();

    let removed =
        remove_recorded_host_key_at(&store, HOST, PORT).expect("removal rewrites the store");

    assert!(removed, "the named entry existed and was removed");
    let listed = list_recorded_host_keys_at(&store).unwrap();
    assert_eq!(listed.len(), 1, "only the named entry is gone");
    assert_eq!(listed[0].host, "other.internal");

    // The next connection to the removed host refuses as unknown: the
    // recorded key is gone, so nothing vouches for the server.
    let message = verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect_err("a removed key must make the next connection refuse")
        .to_string();
    assert!(
        message.contains("is unknown"),
        "the refusal must be the unknown-host refusal: {message}"
    );
}

#[test]
fn removing_an_unrecorded_host_changes_nothing_and_reports_no_removal() {
    let (_dir, store) = scratch_store();
    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).unwrap();
    let before = read_store(&store);

    let removed = remove_recorded_host_key_at(&store, "ghost.internal", PORT)
        .expect("removing an unrecorded host is not an error");

    assert!(!removed, "nothing was recorded for that host");
    assert_eq!(read_store(&store), before, "the store is unchanged");
}

/// The show-then-pin race closure, at the store level: a pin whose expected
/// fingerprint does not match the presented key refuses and stores nothing,
/// so the host stays untrusted.
#[test]
fn a_refused_pin_leaves_the_host_untrusted() {
    let (_dir, store) = scratch_store();

    let message = enroll_host_key_at(&store, HOST, PORT, KEY_B, Some(&fingerprint_of(KEY_A)))
        .expect_err("a pin that does not match the presented key must refuse")
        .to_string();
    assert!(
        message.contains("does not match"),
        "the refusal must say the fingerprint does not match: {message}"
    );

    assert_eq!(
        read_store(&store),
        "",
        "a refused pin must store nothing: the host stays untrusted"
    );
    let next = verify_host_key_at(&store, HOST, PORT, KEY_B, None)
        .expect_err("the host must still refuse as unknown")
        .to_string();
    assert!(
        next.contains("is unknown"),
        "the host is unknown after the refused pin: {next}"
    );
}

// ---------------------------------------------------------------------------
// The pin outranks a stored match
// ---------------------------------------------------------------------------

/// A pin that names a different key than the peer presented refuses even
/// when a recorded key matches the peer: the pin — what the caller verified
/// out of band — is the connection's trust anchor, and a stored match must
/// never override it. The legacy-hex record is refused the same way, before
/// its in-place migration could accept the key.
#[test]
fn a_conflicting_pin_refuses_even_when_the_recorded_key_matches() {
    let refusal = HostKeyDecision::Refuse(SshHostKeyError::Mismatch {
        host: HOST.to_string(),
        port: PORT,
        expected: fingerprint_of(KEY_B),
        presented: fingerprint_of(KEY_A),
    });

    assert_eq!(
        decide_host_key(
            Some(&fingerprint_of(KEY_A)),
            KEY_A,
            Some(&fingerprint_of(KEY_B)),
            HOST,
            PORT
        ),
        refusal,
        "a new-format stored match must not override a conflicting pin"
    );

    assert_eq!(
        decide_host_key(
            Some(&hex_encode(KEY_A)),
            KEY_A,
            Some(&fingerprint_of(KEY_B)),
            HOST,
            PORT
        ),
        refusal,
        "a legacy-hex stored match must not override a conflicting pin"
    );

    // Through the store: the typed refusal leaves the recorded key in place.
    let (_dir, store) = scratch_store();
    let before = format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A));
    fs::write(&store, &before).unwrap();

    let message = verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_B)))
        .expect_err("a conflicting pin must refuse even against a stored match")
        .to_string();
    assert!(
        message.contains("does not match"),
        "the refusal must say the pin does not match: {message}"
    );
    assert_eq!(read_store(&store), before, "the refusal stores nothing");
}

/// Rotation stays possible: a pin that matches the peer still replaces a
/// stale record (covered by `expected_key_lets_a_rotated_key_replace_a_stale_
/// recorded_entry`), and a stored match with no pin still connects.
#[test]
fn a_matching_pin_still_rotates_a_stale_record_and_an_unpinned_match_still_connects() {
    let (_dir, store) = scratch_store();
    fs::write(&store, format!("{HOST}\t{PORT}\t{}", fingerprint_of(KEY_A))).unwrap();

    verify_host_key_at(&store, HOST, PORT, KEY_A, None)
        .expect("an unpinned stored match still connects");

    verify_host_key_at(&store, HOST, PORT, KEY_B, Some(&fingerprint_of(KEY_B)))
        .expect("a matching pin rotates the stale record");
    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_B)),
        "the record now carries the pinned key"
    );
}

// ---------------------------------------------------------------------------
// The store survives a failed write
// ---------------------------------------------------------------------------

/// Every store write names its temporary after the complete store file
/// name plus a per-write suffix, so two stores in one directory can never
/// share a temporary: `hosts.one` and `hosts.two` collapsing onto the same
/// `hosts.tmp-<pid>` is what let one write rename another's contents onto
/// its store.
#[test]
fn distinct_stores_never_share_a_replacement_temporary() {
    let dir = tempfile::TempDir::new().unwrap();
    let one = dir.path().join("hosts.one");
    let two = dir.path().join("hosts.two");

    let one_temp = replacement_temp_path(&one);
    let two_temp = replacement_temp_path(&two);

    assert_ne!(
        one_temp, two_temp,
        "two stores in one directory must not share a temporary"
    );
    assert_eq!(
        one_temp.parent(),
        one.parent(),
        "the temporary is a sibling of its own store"
    );
    assert_eq!(
        two_temp.parent(),
        two.parent(),
        "the temporary is a sibling of its own store"
    );
}

/// Two writes to the same store get different temporaries, so a write that
/// crashed before its rename leaves a stale temporary that cannot wedge the
/// next write.
#[test]
fn successive_writes_to_one_store_get_distinct_temporaries() {
    let (_dir, store) = scratch_store();

    assert_ne!(
        replacement_temp_path(&store),
        replacement_temp_path(&store),
        "each write names its own temporary"
    );
}

/// A replacement that cannot be prepared leaves the recorded keys intact:
/// the write goes to a temporary sibling and the live store is replaced
/// only after that write succeeds. A store directory that cannot be
/// written makes the preparation fail the way a full disk or a full quota
/// does.
#[cfg(unix)]
#[test]
fn a_failed_store_write_leaves_the_recorded_keys_intact() {
    use std::os::unix::fs::PermissionsExt;

    let (dir, store) = scratch_store();
    let before = format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A));
    fs::write(&store, &before).unwrap();

    let read_only = std::fs::Permissions::from_mode(0o555);
    fs::set_permissions(dir.path(), read_only).expect("make the store directory unwritable");

    let error = remove_recorded_host_key_at(&store, HOST, PORT)
        .expect_err("a failed replacement must surface its error");
    assert!(
        error.to_string().contains("known hosts"),
        "the error must name the store: {error}"
    );
    assert_eq!(
        read_store(&store),
        before,
        "the store must survive a failed write without losing a key"
    );

    // Once the failure is gone, the next mutation works again.
    fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755))
        .expect("make the store directory writable again");
    remove_recorded_host_key_at(&store, HOST, PORT).expect("the next write succeeds");
    assert_eq!(
        read_store(&store),
        "",
        "the entry is gone once writes work again"
    );
}

/// Concurrent writes to two stores in one directory each keep their own
/// contents: with a shared temporary the second write deletes the first's
/// file mid-flight and the first can rename the second's contents onto its
/// own store.
#[test]
fn concurrent_writes_to_two_stores_keep_their_own_contents() {
    let dir = tempfile::TempDir::new().unwrap();
    let one = dir.path().join("hosts.one");
    let two = dir.path().join("hosts.two");

    let writers: Vec<_> = [(one.clone(), HOST), (two.clone(), "other.internal")]
        .into_iter()
        .map(|(store, host)| {
            std::thread::spawn(move || {
                for _ in 0..20 {
                    enroll_host_key_at(&store, host, PORT, KEY_A, None).unwrap();
                    remove_recorded_host_key_at(&store, host, PORT).unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().expect("no thread panics");
    }

    let listed_one = list_recorded_host_keys_at(&one).expect("the first store reads");
    let listed_two = list_recorded_host_keys_at(&two).expect("the second store reads");
    assert!(
        listed_one.iter().all(|key| key.host == HOST),
        "the first store holds only its own host's entries: {listed_one:?}"
    );
    assert!(
        listed_two.iter().all(|key| key.host == "other.internal"),
        "the second store holds only its own host's entries: {listed_two:?}"
    );
    let strays: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read the store directory")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name())
        .filter(|name| name != "hosts.one" && name != "hosts.two")
        .filter(|name| name != "hosts.one.lock" && name != "hosts.two.lock")
        .collect();
    assert!(
        strays.is_empty(),
        "no temporary survives a finished write: {strays:?}"
    );
}

/// The first write creates the store, and a store that records which keys
/// this installation trusts is readable by its owner only.
#[cfg(unix)]
#[test]
fn the_first_write_creates_the_store_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let (_dir, store) = scratch_store();
    assert!(
        !store.exists(),
        "the test needs a store that does not exist"
    );

    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).expect("enrollment writes the store");

    let mode = fs::metadata(&store).unwrap().permissions().mode();
    assert_eq!(
        mode & 0o777,
        0o600,
        "a first write must create the store 0600"
    );
}

/// The first write by a connect path (a matching pin on an unknown host)
/// creates the store the same way.
#[cfg(unix)]
#[test]
fn the_first_write_of_a_pinned_connection_creates_the_store_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let (_dir, store) = scratch_store();

    verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&fingerprint_of(KEY_A)))
        .expect("a matching pin connects and records");

    let mode = fs::metadata(&store).unwrap().permissions().mode();
    assert_eq!(
        mode & 0o777,
        0o600,
        "a first write must create the store 0600"
    );
}

/// The replacement keeps the store's file mode, so a store the platform or
/// the user restricted stays restricted.
#[cfg(unix)]
#[test]
fn a_store_replacement_preserves_the_files_mode() {
    use std::os::unix::fs::PermissionsExt;

    let (_dir, store) = scratch_store();
    fs::write(&store, "").unwrap();
    let restricted = std::fs::Permissions::from_mode(0o600);
    fs::set_permissions(&store, restricted).unwrap();

    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).expect("enrollment writes the store");

    let mode = fs::metadata(&store).unwrap().permissions().mode();
    assert_eq!(
        mode & 0o777,
        0o600,
        "the replacement must keep the store's mode"
    );
}

// ---------------------------------------------------------------------------
// Mutations of one store are serialized within and across processes
// ---------------------------------------------------------------------------

/// Concurrent mutations of one store all land: each mutation holds the
/// store's lock from its read through its commit, so one thread's write can
/// no longer resurrect entries another thread already removed, or drop
/// entries another thread enrolled.
#[test]
fn concurrent_mutations_of_one_store_all_land() {
    let (_dir, store) = scratch_store();
    let initial: String = (0..10)
        .map(|index| format!("host{index}\t{PORT}\t{}\n", fingerprint_of(KEY_A)))
        .collect();
    fs::write(&store, &initial).unwrap();

    let threads: Vec<_> = (0..8)
        .map(|index| {
            let store = store.clone();
            std::thread::spawn(move || {
                for _ in 0..3 {
                    remove_recorded_host_key_at(&store, &format!("host{index}"), PORT).unwrap();
                    enroll_host_key_at(&store, &format!("extra{index}"), PORT, KEY_B, None)
                        .unwrap();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("no thread panics");
    }

    let mut listed: Vec<String> = list_recorded_host_keys_at(&store)
        .expect("the store stays readable")
        .into_iter()
        .map(|key| key.host)
        .collect();
    listed.sort();
    let mut expected: Vec<String> = (8..10)
        .map(|index| format!("host{index}"))
        .chain((0..8).map(|index| format!("extra{index}")))
        .collect();
    expected.sort();
    assert_eq!(
        listed, expected,
        "no removal or enrollment may be lost to an interleaved write"
    );
}

/// Takes the store's lock the way another process sharing the store does:
/// through a descriptor of its own on the sibling lock file.
fn lock_as_another_process(store: &Path) -> fs::File {
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(store.with_file_name("ssh_known_hosts.lock"))
        .unwrap();
    file.lock().unwrap();
    file
}

#[test]
fn a_mutation_waits_for_another_process_that_holds_the_store() {
    let (_dir, store) = scratch_store();
    let other_process = lock_as_another_process(&store);
    let (sender, receiver) = std::sync::mpsc::channel();
    let enrolling = std::thread::spawn({
        let store = store.clone();
        move || {
            let enrolled = enroll_host_key_at(&store, HOST, PORT, KEY_A, None);
            sender.send(()).unwrap();
            enrolled
        }
    });

    assert_eq!(
        receiver.recv_timeout(std::time::Duration::from_millis(300)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout),
        "the enrollment must wait for the lock"
    );
    let from_the_other = format!("other\t{PORT}\t{}\n", fingerprint_of(KEY_B));
    fs::write(&store, from_the_other).unwrap();
    drop(other_process);

    enrolling.join().expect("no panic").expect("enrolled");
    let hosts: Vec<String> = list_recorded_host_keys_at(&store)
        .unwrap()
        .into_iter()
        .map(|key| key.host)
        .collect();
    assert_eq!(hosts, [HOST, "other"], "both processes' keys are kept");
}

#[test]
fn connecting_with_a_recorded_key_does_not_wait_for_the_lock() {
    let (_dir, store) = scratch_store();
    enroll_host_key_at(&store, HOST, PORT, KEY_A, None).unwrap();
    let _other_process = lock_as_another_process(&store);

    verify_host_key_at(&store, HOST, PORT, KEY_A, None).expect("the recorded key connects");
}

#[test]
fn removing_an_unrecorded_key_needs_no_store_directory() {
    let (dir, _store) = scratch_store();
    let store = dir.path().join("absent").join("known_hosts");

    let removed = remove_recorded_host_key_at(&store, HOST, PORT).expect("nothing to remove");

    assert!(!removed);
    assert!(!dir.path().join("absent").exists());
}

// ---------------------------------------------------------------------------
// The pin setting drives the same decision (F8 plumbing)
// ---------------------------------------------------------------------------

/// A pin as the connection setting spells it, pasted with a lowercase prefix
/// and whitespace, goes through the validator and then the policy: an unknown
/// host with a matching pin connects and the key is recorded.
#[test]
fn a_pin_setting_on_an_unknown_host_connects_and_records_the_key() {
    let (_dir, store) = scratch_store();
    let setting = format!(
        " sha256:{} ",
        fingerprint_of(KEY_A).trim_start_matches("SHA256:")
    );
    let pin = parse_host_key_pin("ssh_host_key_pin", &setting).expect("a pasted pin is valid");

    verify_host_key_at(&store, HOST, PORT, KEY_A, Some(&pin))
        .expect("an unknown host with a matching pin connects");

    assert_eq!(
        read_store(&store),
        format!("{HOST}\t{PORT}\t{}\n", fingerprint_of(KEY_A)),
        "the verified key must be recorded as an explicit decision"
    );
}

#[test]
fn a_pin_setting_that_names_another_key_refuses_and_records_nothing() {
    let (_dir, store) = scratch_store();
    let pin = parse_host_key_pin("ssh_host_key_pin", &fingerprint_of(KEY_B)).expect("valid");

    let error = verify_host_key_at_typed(&store, HOST, PORT, KEY_A, Some(&pin))
        .expect("the store is readable")
        .expect_err("a mismatched pin must refuse");

    assert!(
        matches!(error, SshHostKeyError::Mismatch { .. }),
        "{error:?}"
    );
    assert_eq!(read_store(&store), "", "a refusal must not write the store");
}

#[test]
fn no_pin_setting_keeps_the_unknown_host_refusal() {
    let (_dir, store) = scratch_store();

    let error = verify_host_key_at_typed(&store, HOST, PORT, KEY_A, None)
        .expect("the store is readable")
        .expect_err("an unknown host without a pin must refuse");

    assert!(
        matches!(error, SshHostKeyError::Unknown { .. }),
        "{error:?}"
    );
    assert_eq!(read_store(&store), "");
}

#[test]
fn a_stale_pin_on_a_changed_host_refuses_and_keeps_the_store() {
    let (_dir, store) = scratch_store();
    enroll_host_key_at(&store, HOST, PORT, KEY_B, None).unwrap();
    let before = read_store(&store);
    let pin = fingerprint_of(KEY_B);

    let error = verify_host_key_at_typed(&store, HOST, PORT, KEY_A, Some(&pin))
        .unwrap()
        .unwrap_err();

    assert!(
        matches!(error, SshHostKeyError::Changed { .. }),
        "{error:?}"
    );
    assert_eq!(read_store(&store), before);
}

#[test]
fn pins_with_padding_or_a_mixed_case_prefix_are_invalid() {
    let fingerprint = fingerprint_of(KEY_A);
    let payload = fingerprint.trim_start_matches("SHA256:");
    for value in [
        format!("{fingerprint}="),
        format!("Sha256:{payload}"),
        format!("SHA256: {payload}"),
        payload.to_string(),
    ] {
        assert!(
            parse_host_key_pin("ssh_host_key_pin", &value).is_err(),
            "{value}"
        );
    }
}
