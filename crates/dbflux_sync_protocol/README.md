# dbflux_sync_protocol

Wire contract of DBFlux sync: the messages a client and a sync server exchange,
and the exact bytes a client signs or authenticates.

**Status: draft 0, not wired into the application.** Nothing in DBFlux uses this
crate yet. The design has not had an external cryptographic review, and it must
have one before it protects real secrets. Sections marked *Draft* describe the
intended direction and are expected to change; the crate does not implement
them yet.

This crate is a leaf: it depends on no other DBFlux crate, performs no
cryptography and no I/O, and can be used from another repository.

## Contents

- [Goals](#goals)
- [Threat model](#threat-model)
- [Terms](#terms)
- [Suite](#suite)
- [Canonical encoding](#canonical-encoding)
- [Wire format](#wire-format)
- [Records](#records)
- [Record feed](#record-feed)
- [Identity chain](#identity-chain)
- [Key wraps](#key-wraps)
- [Limits](#limits)
- [Draft: enrollment, recovery and rotation](#draft-enrollment-recovery-and-rotation)
- [Draft: audit stream](#draft-audit-stream)
- [Draft: approvals](#draft-approvals)
- [Open questions](#open-questions)
- [Test vectors](#test-vectors)

## Goals

- The server stores data it cannot read. A copy of its database reveals no
  configuration, no credential and no query text.
- A client detects a server that alters, swaps or replays stored data.
- The contract is language-neutral: every signed or authenticated byte string
  is specified here, with test vectors in this crate, so another implementation
  can reproduce it.
- There is one algorithm suite per version and no negotiation. A client accepts
  only the suites compiled into it.

## Threat model

| Adversary | Can do | Must not be able to do |
|---|---|---|
| Reader of a server database copy | See account ids, device ids and public keys, collection names, record ids, versions, sizes rounded up by padding, and timestamps | Read any record body, key or audit event |
| Malicious or compromised server | Refuse service, withhold the newest changes, and delete data | Forge or modify a record, move a ciphertext to another record or version, add a device, substitute a key, or present an older state to a client that has already seen a newer one |
| Network attacker | Nothing beyond the server row above; transport is TLS 1.3 | |

Out of scope:

- A compromised enrolled device. It holds the account key and reads everything
  it can fetch.
- A revoked device keeps what it downloaded before it was revoked. Revocation
  stops future access; credentials the device held must be changed where they
  are used.
- Traffic analysis beyond the padding rule in [Records](#records).

## Terms

| Term | Meaning |
|---|---|
| Account | One user's data. Identified by `account_id` (UUID). |
| Device | One installation of a client on one machine and release channel. Identified by `device_id` (UUID) and holds its own key pairs. |
| Collection | A named set of records of one kind, such as `connection_profile`. |
| Record | One encrypted value in a collection, identified by its collection and `record_id` (UUID) together, and replaced as a whole on every change. |
| Head | The last entry of a chain: its `seq` and its hash. The record feed and the identity chain each have one. |
| Format | The version of a record's plaintext layout, per collection. |
| Key id | Identifies one symmetric key (UUID). |
| Record feed | The ordered, hash-linked list of commits that wrote records. |
| Identity chain | The ordered, hash-linked list of entries that add and revoke devices and introduce keys. |

## Suite

A suite fixes every algorithm. Suite ids are one byte.

| Suite id | Record encryption | Signature | Key wrap to a device | Key derivation | Hash |
|---|---|---|---|---|---|
| `1` | XChaCha20-Poly1305, 24-byte random nonce | Ed25519 | HPKE (RFC 9180), DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, ChaCha20-Poly1305 | HKDF-SHA256 | SHA-256 |

Rules:

- A message with an unknown suite id is rejected. A client never falls back to
  another suite because a server or a stored message names one.
- A suite is removed only by a client release. There is no unauthenticated
  suite and there will not be one.
- A device has two key pairs, one Ed25519 for signatures and one X25519 for key
  wraps. Neither is derived from the other.

## Canonical encoding

Signatures, associated data and hashes are computed over the byte strings
defined here, never over JSON. The encoding is write-only: nothing parses it.

| Type | Encoding |
|---|---|
| `u8` | 1 byte |
| `bool` | `u8`, `0` or `1` |
| `u32`, `u64` | Big-endian, fixed width |
| `i64` | Big-endian two's complement, 8 bytes |
| `uuid` | 16 bytes, in the order of RFC 4122 |
| `fixed[N]` | `N` raw bytes |
| `bytes`, `string` | `u32` length, then the bytes. A string is UTF-8. |
| `list<T>` | `u32` count, then each item |
| tagged union | `u8` tag, then the fields of that variant |

Every input starts with a `string` label that is unique per message type, so
the bytes of one message type are never valid bytes of another. Fields follow
in the order listed in this document. There are no optional fields; a value
that may be absent is a tagged union.

Labels:

| Label | Used for |
|---|---|
| `dbflux-sync/v1/record-aad` | Associated data of a record |
| `dbflux-sync/v1/record-sig` | Signature of a record |
| `dbflux-sync/v1/record-hash` | Hash of a record envelope |
| `dbflux-sync/v1/commit-sig` | Signature of a commit |
| `dbflux-sync/v1/commit-hash` | Hash of a commit |
| `dbflux-sync/v1/identity-sig` | Signature of an identity entry |
| `dbflux-sync/v1/identity-hash` | Hash of an identity entry |
| `dbflux-sync/v1/key-wrap-sig` | Signature of a key wrap |

The hash of a message is SHA-256 over its hash input, which is the hash label,
the fields of its signature input (without the signature label) and then the
signature as `fixed[64]`.

## Wire format

Messages travel as JSON over HTTPS.

- Field names are `snake_case`.
- Byte strings are standard base64 with padding (RFC 4648 section 4).
- UUIDs are lowercase hyphenated strings.
- Integers are JSON numbers written without a fraction or an exponent. Every
  `seq`, `identity_seq`, `last_feed_seq` and `version` stays below 2^53, and
  every `created_at_ms` stays strictly between -2^53 and 2^53. A receiver
  rejects a value outside those bounds. The bounds keep a number exact in a
  parser that reads it as a double; without them two implementations could
  compute different signature bytes for the same message.
- Tagged unions carry a `type` field with the variant name in `snake_case`.
- Parsing is strict. A receiver rejects a message with an unknown field, a
  repeated field, a field of the wrong type or length, or a value that is not
  in the one form this section gives for it. `-0` is not an integer.

The HTTP routes are specified with the server and are not part of this draft.

## Records

A record envelope:

| Field | Type | Meaning |
|---|---|---|
| `suite` | `u8` | Suite id |
| `collection` | `string` | Collection name |
| `record_id` | `uuid` | |
| `version` | `u64` | `1` for a new record, then the previous version plus one |
| `format` | `u32` | Plaintext format of this collection |
| `key_id` | `uuid` | Key that sealed the body |
| `deleted` | `bool` | The record is a tombstone |
| `device_id` | `uuid` | Device that wrote this version |
| `nonce` | `fixed[24]` | |
| `ciphertext` | `bytes` | Sealed body, including the 16-byte tag |
| `signature` | `fixed[64]` | By `device_id` |

**Associated data** (`record-aad`): `suite`, `account_id`, `collection`,
`record_id`, `version`, `format`, `key_id`, `deleted`.

The account id is not a field of the envelope; both sides know it. Binding it,
the collection, the record id and the version means a ciphertext is valid only
in its own slot: a server cannot move it to another record, another account or
an earlier or later version.

**Signature input** (`record-sig`): the associated-data fields, then
`device_id`, `nonce`, `ciphertext`.

**Plaintext.** The sealed plaintext is `u32` body length, the body, then zero
bytes up to the next multiple of 256. The padding hides the exact size of a
body; without it the length of a ciphertext reveals, for example, the length
of a password. A receiver rejects a plaintext whose padding is not zero or
whose length field does not fit.

A ciphertext is therefore the 16-byte tag plus a non-zero multiple of 256
bytes. A receiver rejects any other length before it tries to open it.

**Body.** The body is the JSON of the collection's value in the given
`format`. A client that reads a record whose `format` is newer than it
supports treats the record as read-only and never writes it back.

**Tombstone.** A deleted record is a new version with `deleted` set and an
empty body, sealed and signed like any other. Deletion is a write, so it is
ordered in the feed and other devices learn of it. A receiver that opens a
tombstone and finds a body that is not empty rejects it.

**Collection names** match `[a-z][a-z0-9_]{0,63}`. The server treats them as
opaque. The names in use:

`connection_profile`, `auth_profile`, `proxy_profile`, `ssh_tunnel_profile`,
`hook_definition`, `connection_folders`, `saved_visual_query`,
`saved_document_query`, `saved_sql_query`, `snippet`, `saved_chart`,
`dashboard`, `governance`, `preferences`, `keybindings`, `secret`,
`device_info`.

## Record feed

Records are written in commits. A commit is atomic: the server stores all of
its records or none.

| Field | Type | Meaning |
|---|---|---|
| `seq` | `u64` | `1` for the first commit, then the previous plus one |
| `prev` | `fixed[32]` | Hash of the previous commit; 32 zero bytes exactly when `seq` is 1 |
| `identity_seq` | `u64` | Length of the identity chain the writer knew; at least 1 |
| `identity_head` | `fixed[32]` | Hash of the identity entry at `identity_seq` |
| `device_id` | `uuid` | Writer |
| `created_at_ms` | `i64` | Writer's clock, informational only |
| `records` | `list<RecordRef>` | Between 1 and 256 entries |
| `signature` | `fixed[64]` | By `device_id` |

`RecordRef`: `collection` (`string`), `record_id` (`uuid`), `version` (`u64`),
`envelope_hash` (`fixed[32]`). No two entries of a commit name the same
record.

A head travels as `seq` (`u64`) and `hash` (`fixed[32]`). The head of an
empty feed is `seq` 0 with a hash of 32 zero bytes; any other hash with
`seq` 0 is rejected. A client sends a
commit as a push: `commit`, and `records`, the
list of the record envelopes the commit refers to, one per `RecordRef`.

**Signature input** (`commit-sig`): `account_id`, then the fields above in
order, without the signature.

**Writing.** A client builds a commit on the head it knows: `seq` is the head's
`seq` plus one and `prev` is the head's hash. The server accepts the commit
only if that is still the head, and otherwise answers with the current head.
The client then pulls, applies what it missed and tries again. This single
comparison is the whole concurrency rule; there are no locks.

**Reading.** A client remembers the last `seq` and hash it applied. For each
new commit, in order, it checks that:

1. `seq` is the remembered `seq` plus one and `prev` is the remembered hash.
2. `identity_seq` is not lower than in the previous commit, and
   `identity_head` is the hash of the entry at `identity_seq` in the identity
   chain the client has verified. A length alone would not say which chain a
   commit was written under if a server showed two clients different ones.
3. `device_id` is an active device at `identity_seq`, it has not been revoked
   with a `last_feed_seq` lower than this commit's `seq`, and the signature is
   valid.
4. Each record matches its `RecordRef` (same collection, record id and
   version, and `envelope_hash` is the hash of the envelope), was written by
   the commit's `device_id`, has a valid signature, and its `version` is the
   stored version plus one (or `1`).
5. Each record's `key_id` names a key of purpose records that was introduced
   at or before `identity_seq` and not retired at or before it.

A commit that fails any check is not applied and the client stops syncing and
reports it. A client never applies a feed that does not extend what it has
already seen; this is what detects a server that presents an older state.

**Compaction.** A server may drop old commits. A client that is further behind
than the server retains fetches a snapshot: the current version of every
record and the head. It accepts a snapshot only if the head's `seq` is not
lower than the one it remembers. A snapshot is weaker than the feed: the
client cannot check the commits it skipped. See
[Open questions](#open-questions).

Timestamps are never used for a security decision.

## Identity chain

The identity chain says which devices belong to an account and which keys
exist. It is separate from the record feed and is never compacted.

| Field | Type | Meaning |
|---|---|---|
| `seq` | `u64` | `1` for the genesis entry, then the previous plus one |
| `prev` | `fixed[32]` | Hash of the previous entry; 32 zero bytes for `seq` 1 |
| `signer` | union | `1` device (`device_id`), `2` recovery |
| `created_at_ms` | `i64` | Informational only |
| `op` | union | See below |
| `signature` | `fixed[64]` | By the signer |

Operations:

| Tag | Operation | Fields | Allowed signer |
|---|---|---|---|
| `1` | `genesis` | `first_device` (`DeviceEntry`), `recovery_sign_public` (`fixed[32]`) | The first device; only at `seq` 1 |
| `2` | `add_device` | `device` (`DeviceEntry`) | An active device, or recovery |
| `3` | `revoke_device` | `device_id`, `last_feed_seq` (`u64`) | An active device, or recovery |
| `4` | `set_recovery` | `recovery_sign_public` (`fixed[32]`) | An active device |
| `5` | `introduce_key` | `key_id`, `purpose` (`u8`) | An active device |
| `6` | `retire_key` | `key_id` | An active device |

`DeviceEntry`: `device_id` (`uuid`), `sign_public` (`fixed[32]`), `kem_public`
(`fixed[32]`), `role` (`u8`; `1` is a full device).

Key purposes: `1` records, `2` audit.

**Signature input** (`identity-sig`): `account_id`, `seq`, `prev`, `signer`,
`created_at_ms`, `op`.

`last_feed_seq` is the `seq` of the record feed head that the revoking device
knew, or `0` if the feed was empty. Commits by the revoked device above it are
rejected by every client, whatever `identity_seq` they claim. This ties the
revocation to a point in the record feed; without it a revoked device and a
server acting together could keep adding commits that claim an older identity
chain.

The server accepts a new entry only if it extends the current head of the
chain, as it does for commits.

A client verifies the chain from the genesis entry and applies each operation
only if its signer is allowed at that point. The server cannot add a device:
it has no key that an entry would accept. A device is active from the entry
that adds it until the entry that revokes it. A device id is never reused.

The name a user gives a device is not in the chain. It is a record in the
`device_info` collection, so it is encrypted like other data.

## Key wraps

A symmetric key reaches a device as a key wrap.

| Field | Type | Meaning |
|---|---|---|
| `key_id` | `uuid` | |
| `purpose` | `u8` | As in `introduce_key` |
| `recipient` | union | `1` device (`device_id`), `2` recovery |
| `identity_seq` | `u64` | Identity chain length the sender knew; at least 1 |
| `identity_head` | `fixed[32]` | Hash of the identity entry at `identity_seq` |
| `sender` | `uuid` | Device that produced the wrap |
| `wrapped` | `bytes` | Opaque to this crate; not empty |
| `signature` | `fixed[64]` | By `sender` |

**Signature input** (`key-wrap-sig`): `account_id`, then the fields above in
order, without the signature.

A recipient accepts a wrap only if `key_id` was introduced in the identity
chain with the same `purpose` and has not been retired, `identity_head` is the
hash of the entry at `identity_seq`, `sender` is an active device at
`identity_seq`, and the signature is valid. Without the signature a server could hand a device a key of its own and
read everything that device writes afterwards.

## Limits

| Limit | Value |
|---|---|
| Ciphertext of one record | 1 MiB |
| Records in one commit | 256 |
| Collection name | 64 bytes |
| Wrapped key | 1 KiB |

## Draft: enrollment, recovery and rotation

Not implemented in this crate.

**Keys.** An account has a random 32-byte records key and a random 32-byte
audit key, each with a key id. Record and audit encryption keys are derived
from them with HKDF and a label per use. The audit key is separate so that
sharing audit data never gives access to credentials.

**Recovery.** A recovery phrase of 24 words encodes 32 random bytes. HKDF
derives two values from it under different labels: a symmetric key that wraps
a copy of the account keys, and the seed of an Ed25519 key pair whose public
half is `recovery_sign_public`. The phrase is not the root of the account
keys, so the account keys can be rotated without changing the phrase.

**Adding a device with another device at hand.** The new device creates its
key pairs and a one-time enrollment code, and sends an enrollment request
authenticated with a key derived from the code. The user enters the code on an
existing device, which checks the request, appends `add_device`, wraps the
keys to the new device, and sends it the heads of both chains in a signed
reply.

The enrollment code must carry at least 128 bits. A short code compared
against a hash of the request would let a server search for a request of its
own that matches. A short code is possible only with a commitment or
password-authenticated exchange, which this draft does not include.

**Adding a device with the recovery phrase.** The device derives the recovery
keys, verifies the identity chain from genesis, checks that the newest
`recovery_sign_public` is the derived one, appends `add_device` signed by
recovery, and unwraps the account keys.

**Rotation.** A device appends `introduce_key`, wraps the new key to every
active device and to recovery, rewrites every record under the new key, and
then appends `retire_key`. Both keys are valid in between.

**Revocation.** `revoke_device` followed by a rotation.

## Draft: audit stream

Not implemented in this crate.

Audit events are append-only and are not records. Each device keeps its own
hash-linked sequence: `device_id`, `device_seq`, `prev`, `ts_ms`, a key epoch,
`nonce`, `ciphertext` and a signature. Only the device id, the sequence number
and the timestamp are readable by the server. Events are sealed with a key
derived from the audit key and the epoch, so one epoch can be shared without
the others.

A server deletes events older than its retention. A client verifies a
device's sequence from the oldest event the server still holds.

## Draft: approvals

Not implemented in this crate.

Two signed messages relay an approval between the device that runs a tool
call and the device that decides it:

| Message | Readable by the server | Sealed | Signed by |
|---|---|---|---|
| Request | Id, creation and expiry time, requesting device | The execution plan | The requesting device |
| Decision | Request id, approved or rejected | The reason | The deciding device, over the request id, the hash of the plan, the decision and the expiry time |

The device that runs the call verifies the decision against the identity
chain before it consumes it. Binding the decision to the hash of the plan
prevents a server from attaching a valid approval to a different request.

## Open questions

1. **Snapshots after compaction.** A client that takes a snapshot cannot check
   the commits it skipped, and a record in a snapshot may be signed by a
   device that has since been revoked. The rule for accepting such a record
   while a rotation is in progress is not decided.
2. **Recovery and truncation.** A device that joins with only the recovery
   phrase has no earlier state. A server can show it a shorter, older prefix
   of the identity chain that ends before a revocation, as long as the
   recovery key did not change in between.
3. **Withheld changes.** No client can tell that a server is holding back the
   newest commits.
4. **Enrollment code.** Whether the user types a long code or the protocol
   gains an exchange that makes a short one safe.
5. **Server authentication of a device.** The challenge a device signs to log
   in, and what it binds to (server identity, time).
6. **Context of a wrapped key.** The signature binds a wrap to its key id,
   purpose and recipient. Whether the sealed bytes also bind them, through the
   HPKE `info`, is decided with the key-wrap implementation.
7. **Per-account head contention.** Every write to an account competes for one
   head. This is acceptable for one user with a few devices and needs
   revisiting for shared accounts.

## Test vectors

One worked example, asserted by `record::tests::readme_worked_example`. More
vectors, one or more per label, are in the `tests.rs` of each module.

Associated data (`dbflux-sync/v1/record-aad`) of a record envelope with these
inputs. Every uuid is 16 repetitions of one byte, shown as that byte.

| Field | Value |
|---|---|
| `suite` | `1` |
| `account_id` | `11111111-1111-1111-1111-111111111111` |
| `collection` | `connection_profile` |
| `record_id` | `22222222-2222-2222-2222-222222222222` |
| `version` | `3` |
| `format` | `2` |
| `key_id` | `33333333-3333-3333-3333-333333333333` |
| `deleted` | `false` |

Result, 113 bytes:

```text
000000196462666c75782d73796e632f76312f7265636f72642d616164  label: u32 25, "dbflux-sync/v1/record-aad"
01                                                          suite
11111111111111111111111111111111                            account_id
00000012636f6e6e656374696f6e5f70726f66696c65                collection: u32 18, "connection_profile"
22222222222222222222222222222222                            record_id
0000000000000003                                            version
00000002                                                    format
33333333333333333333333333333333                            key_id
00                                                          deleted
```

Without the annotations, as one hex string:

```text
000000196462666c75782d73796e632f76312f7265636f72642d616164011111111111111111111111111111111100000012636f6e6e656374696f6e5f70726f66696c65222222222222222222222222222222220000000000000003000000023333333333333333333333333333333300
```
