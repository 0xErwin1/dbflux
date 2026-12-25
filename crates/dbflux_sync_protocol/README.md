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
- [Authors](#authors)
- [Records](#records)
- [Record feed](#record-feed)
- [Identity chain](#identity-chain)
- [Space chain](#space-chain)
- [Key wraps](#key-wraps)
- [Recovery phrase and space keys](#recovery-phrase-and-space-keys)
- [Login](#login)
- [Enrollment](#enrollment)
- [Limits](#limits)
- [Draft: keys, recovery and rotation](#draft-keys-recovery-and-rotation)
- [Draft: members of a space](#draft-members-of-a-space)
- [Draft: audit stream](#draft-audit-stream)
- [Draft: approvals](#draft-approvals)
- [Open questions](#open-questions)
- [Test vectors](#test-vectors)

## Goals

- The server stores data it cannot read. A copy of its database reveals no
  configuration, no credential and no query text, and no field that says what
  kind a record is. Sizes and write patterns still allow guesses.
- A client detects a server that alters, swaps or replays stored data.
- Data belongs to a space, not to a person, so a space can later have several
  members without re-encrypting or moving what it holds.
- The contract is language-neutral: every signed or authenticated byte string
  is specified here, with test vectors in this crate, so another implementation
  can reproduce it.
- There is one algorithm suite per version and no negotiation. A client accepts
  only the suites compiled into it.

## Threat model

| Adversary | Can do | Must not be able to do |
|---|---|---|
| Reader of a server database copy | See everything listed under [What the server sees](#what-the-server-sees) that is stored | Read any record body, key or audit event, or learn the collection or local id of a record |
| Malicious or compromised server | Refuse service, withhold the newest changes, and delete data | Forge or modify a record, move a ciphertext to another record or version, add or revoke a device, order a device to wipe its data, substitute a key, or present an older state to a client that has already seen a newer one |
| Network attacker | Nothing beyond the server row above; transport is TLS 1.3 | |

### What the server sees

- **Accounts and devices:** account ids, device ids, roles and public keys, the
  recovery public keys, and when devices were added, revoked or told to wipe,
  with the cutoffs.
- **Spaces:** which accounts and devices write to which spaces, the ids and
  purposes of keys, when they were introduced and retired, and who wrapped a
  key to whom. Each introduced key comes with its
  [commitment](#key-commitment), which gives no way to find a key of 32 random
  bytes.
- **Records:** opaque record ids, versions, the device behind each version,
  the key that sealed it, which records are written together, which are
  deleted, sizes rounded up by padding, and timestamps.
- **Access:** the email of each account, its logins, and the id, size and time of
  each enrollment.
- **While running:** the network address of each device, when it is online and
  how far it has synced.
- **In the draft sections:** the device, number and time of each audit event,
  and whether an approval was granted.

### Out of scope

- A revoked device and a malicious server acting together against a device
  that has not learned of the revocation. The server can hide the revocation
  and show that device a chain in which the revoked device is still active, so
  the revoked device can write, or order that device to wipe. This can
  affect every device that has not seen the revocation: its synced copy and
  its changes not yet synced can be lost, and what it writes can be read. A
  device that accepted the false chain stops when it sees the real one, and
  must be enrolled again.
- A compromised enrolled device. It holds the keys of its spaces and reads
  everything it can fetch. It can also take the account over: revoke and wipe
  the other devices and replace the recovery key. The owner has to revoke it
  first.
- A revoked device keeps what it downloaded before it was revoked. Revocation
  stops future access; credentials the device held must be changed where they
  are used. A wipe order does not change this: a device that never connects
  again, a modified client or an earlier copy escapes it.
- Permissions inside a space. Whoever holds the keys of a space reads all of
  it. Data that needs a different audience goes in a different space.
- Traffic analysis beyond the padding rule in [Records](#records).

## Terms

| Term | Meaning |
|---|---|
| Account | One person: their devices and recovery key. Identified by `account_id` (UUID). |
| Space | One set of records with its own feed and keys. Identified by `space_id` (UUID). In this version a space has one member, the account that created it, and an account may have several spaces. |
| Device | One installation of a client on one machine and release channel. Identified by `device_id` (UUID) and holds its own key pairs. |
| Collection | A named set of records of one kind, such as `connection_profile`. Only members of the space learn it. |
| Local id | The id a client gives a record inside its collection. Only members of the space learn it. |
| Record | One encrypted value in a space, identified by its `record_id` (UUID), and replaced as a whole on every change. |
| Head | The last entry of a chain: its `seq` and its hash. Each record feed, identity chain and space chain has one. |
| Format | The version of a record's plaintext layout, per collection. |
| Key id | Identifies one symmetric key (UUID). |
| Record feed | The ordered, hash-linked list of commits that wrote records. One per space. |
| Identity chain | The ordered, hash-linked list of entries that add and revoke devices. One per account. |
| Space chain | The ordered, hash-linked list of entries that create a space and introduce and retire its keys. One per space. |

## Suite

A suite fixes every algorithm. Suite ids are one byte.

| Suite id | Record encryption | Signature | Key wrap | Key derivation | Hash |
|---|---|---|---|---|---|
| `1` | XChaCha20-Poly1305, 24-byte random nonce | Ed25519 | HPKE (RFC 9180), DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, ChaCha20-Poly1305 | HKDF-SHA256 | SHA-256 |

Rules:

- A message with an unknown suite id is rejected. A client never falls back to
  another suite because a server or a stored message names one.
- A signed message without a `suite` field belongs to suite 1. Another suite uses
  other labels.
- A suite is removed only by a client release. There is no unauthenticated
  suite and there will not be one.
- An Ed25519 signature is checked strictly: the public key and `R` are canonical
  encodings of points that are not of small order, `S` is below the group order,
  and the equation without the cofactor holds. Implementations that check less
  could disagree about which messages are valid.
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
| `dbflux-sync/v1/record-id` | Derivation input of a record id |
| `dbflux-sync/v1/commit-sig` | Signature of a commit |
| `dbflux-sync/v1/commit-hash` | Hash of a commit |
| `dbflux-sync/v1/identity-sig` | Signature of an identity entry |
| `dbflux-sync/v1/identity-hash` | Hash of an identity entry |
| `dbflux-sync/v1/recovery-accept-sig` | Signature by which a recovery key accepts an account |
| `dbflux-sync/v1/space-sig` | Signature of a space entry |
| `dbflux-sync/v1/space-hash` | Hash of a space entry |
| `dbflux-sync/v1/key-wrap-info` | HPKE `info` of a key wrap |
| `dbflux-sync/v1/key-wrap-sig` | Signature of a key wrap |
| `dbflux-sync/v1/login-sig` | Signature of a login |
| `dbflux-sync/v1/enroll-id` | Derivation of a request id |
| `dbflux-sync/v1/enroll-request` | Derivation of the request key, and associated data of a request |
| `dbflux-sync/v1/enroll-reply` | Derivation of the reply key, and associated data of a reply |
| `dbflux-sync/v1/recovery-sign` | Derivation of the recovery signing key from a phrase |
| `dbflux-sync/v1/recovery-kem` | Derivation of the recovery KEM key from a phrase |
| `dbflux-sync/v1/record-key` | Derivation of the key that seals records |
| `dbflux-sync/v1/record-ids-key` | Derivation of the HMAC key of record ids |
| `dbflux-sync/v1/key-commitment` | Derivation of the commitment to a space key |

The hash of a message is SHA-256 over its hash input, which is the hash label,
the fields of its signature input (without the signature label) and then the
signature as `fixed[64]`.

## Wire format

Messages travel as JSON over HTTPS.

- Field names are `snake_case`.
- Byte strings are standard base64 with padding (RFC 4648 section 4).
- UUIDs are lowercase hyphenated strings.
- Integers are JSON numbers written without a fraction or an exponent. Every
  `seq`, `identity_seq`, `space_seq`, `last_space_seq`, `last_feed_seq` and
  `version` stays below 2^53, and every `created_at_ms` stays strictly between -2^53 and 2^53. A receiver
  rejects a value outside those bounds. The bounds keep a number exact in a
  parser that reads it as a double; without them two implementations could
  compute different signature bytes for the same message.
- Tagged unions carry a `type` field with the variant name in `snake_case`.
- Parsing is strict. A receiver rejects a message with an unknown field, a
  repeated field, a field of the wrong type or length, or a value that is not
  in the one form this section gives for it. `-0` is not an integer.

The HTTP routes are specified with the server and are not part of this draft.

## Authors

A commit, a space entry and a key wrap name who wrote them with an `Author`:

| Field | Type | Meaning |
|---|---|---|
| `account_id` | `uuid` | The writer's account |
| `device_id` | `uuid` | The device that signed |
| `identity_seq` | `u64` | Length of that account's identity chain the writer knew; at least 1 |
| `identity_head` | `fixed[32]` | Hash of the identity entry at `identity_seq` |

Its canonical form is these fields in order. A length alone would not say
which chain a message was written under if a server showed two clients
different ones.

A reader never goes back to a shorter identity chain: it uses one that contains
every head it has already relied on for that space.

An author is valid when `identity_head` is the hash of the entry at
`identity_seq` in the identity chain the reader has verified for that account,
`device_id` is an active device at `identity_seq`, and the account is a member
of the space. In this version the only member is the author of the space's
`create` entry, and a client rejects a space whose `create` entry was not
written by its own account. Without that rule a server could invent an account
and a space, hand the client a key it knows, and read what the client writes
there.

## Records

A record body is sealed with XChaCha20-Poly1305 under the key
[derived](#space-keys) from the records key that `key_id` names, with a random
24-byte nonce. Every sealing draws a new nonce, also when a rotation or a retry
seals the same bytes again.

A record envelope:

| Field | Type | Meaning |
|---|---|---|
| `suite` | `u8` | Suite id |
| `record_id` | `uuid` | See [Record ids](#record-ids) |
| `version` | `u64` | `1` for a new record, then the previous version plus one |
| `key_id` | `uuid` | Key that sealed the body |
| `deleted` | `bool` | The record is a tombstone |
| `account_id` | `uuid` | Account that wrote this version |
| `device_id` | `uuid` | Device that wrote this version |
| `nonce` | `fixed[24]` | |
| `ciphertext` | `bytes` | Sealed body, including the 16-byte tag |
| `signature` | `fixed[64]` | By `device_id` |

**Associated data** (`record-aad`): `suite`, `space_id`, `record_id`,
`version`, `key_id`, `deleted`.

The space id is not a field of the envelope; both sides know it. Binding it,
the record id and the version means a ciphertext is valid only in its own
slot: a server cannot move it to another record, another space or an earlier
or later version.

**Signature input** (`record-sig`): the associated-data fields, then
`account_id`, `device_id`, `nonce`, `ciphertext`.

**Plaintext.** The sealed plaintext is `u32` header length, the header, `u32`
body length, the body, then zero bytes up to the next multiple of 256, and none
if what comes before is already a multiple of 256. The
padding hides the exact size of a body; without it the length of a ciphertext
reveals, for example, the length of a password. A receiver rejects a plaintext
whose padding is not zero or whose length fields do not fit, and one with more
padding than that: it is invalid even if every extra byte is zero.

A ciphertext is therefore the 16-byte tag plus a non-zero multiple of 256
bytes. A receiver rejects any other length before it tries to open it.

**Header.** The header is JSON in the form of [Wire format](#wire-format):

| Field | Type | Meaning |
|---|---|---|
| `collection` | `string` | Collection name |
| `local_id` | `string` | Id of the record in its collection, 1 to 128 bytes |
| `format` | `u32` | Version of the body layout of this collection |

A receiver accepts any JSON form of a header that the strict parser of
[Wire format](#wire-format) accepts: the order of the fields, white space and
string escapes are free. A rotation therefore keeps the bytes it found, not the
ones it would have written.

A tombstone carries its header, so a device learns which local record to
delete. A client that does not know a collection keeps the record and never
changes it.

**Body.** The body is the JSON of the collection's value in the given
`format`. A client that reads a record whose `format` is newer than it
supports treats the record as read-only and never changes it.

A rotation is the one exception to both rules: a client may seal the same
header and body again under a new key, byte for byte, without understanding
them.

**Records that do not open.** A record that passes every check of the feed but
cannot be opened, has bad padding, or breaks a rule of this section is not
used and is reported. It does not stop the feed: the commit itself is valid,
and only an enrolled device can have written it. A rotation cannot rewrite
such a record; it leaves it under its old key, and the record stays unusable.

**Tombstone.** A deleted record is a new version with `deleted` set and an
empty body, sealed and signed like any other. Deletion is a write, so it is
ordered in the feed and other devices learn of it. A receiver that opens a
tombstone and finds a body that is not empty rejects it.

**Collection names** match `[a-z][a-z0-9_]{0,63}`. The names in use:

`connection_profile`, `auth_profile`, `proxy_profile`, `ssh_tunnel_profile`,
`hook_definition`, `connection_folders`, `saved_visual_query`,
`saved_document_query`, `saved_sql_query`, `snippet`, `saved_chart`,
`dashboard`, `governance`, `preferences`, `keybindings`, `secret`,
`device_info`.

**References to another space.** A value may refer to a record in another
space by `space_id`, `collection` and `local_id`, for example a connection whose password is
in a space with a smaller audience. A client without that space treats the
reference as unavailable and asks for a credential of its own. The layout is
part of each collection's `format`.

### Record ids

A local id is not sent in clear, because it can say what a record is: some
clients ship built-in records with well-known ids, and a time-ordered UUID
contains its creation time. The `record_id` is derived from it:

1. The input (`record-id`) is `space_id`, `collection` (`string`), `local_id`
   (`string`).
2. Compute HMAC-SHA256 of the input with the key
   [derived](#space-keys) from the space's key of purpose record ids.
3. Take the first 16 bytes, and set the version (`8`) and variant bits of
   RFC 9562.

The same record has the same id on every device, whichever one writes it
first. A receiver that opens a record computes the id again from the header.
If it differs, the record breaks a rule of this section, as in *Records that
do not open* above.

## Record feed

Records are written in commits. A commit is atomic: the server stores all of
its records or none.

| Field | Type | Meaning |
|---|---|---|
| `seq` | `u64` | `1` for the first commit, then the previous plus one |
| `prev` | `fixed[32]` | Hash of the previous commit; 32 zero bytes exactly when `seq` is 1 |
| `author` | `Author` | Writer |
| `space_seq` | `u64` | Length of the space chain the writer knew; at least 1 |
| `space_head` | `fixed[32]` | Hash of the space entry at `space_seq` |
| `created_at_ms` | `i64` | Writer's clock, informational only |
| `records` | `list<RecordRef>` | Between 1 and 256 entries |
| `signature` | `fixed[64]` | By the author's device |

`RecordRef`: `record_id` (`uuid`), `version` (`u64`), `envelope_hash`
(`fixed[32]`). No two entries of a commit name the same
record.

A head travels as `seq` (`u64`) and `hash` (`fixed[32]`). The head of an
empty feed is `seq` 0 with a hash of 32 zero bytes; any other hash with
`seq` 0 is rejected. A client sends a
commit as a push: `commit`, and `records`, the
list of the record envelopes the commit refers to, one per `RecordRef`.

**Signature input** (`commit-sig`): `space_id`, then the fields above in
order, without the signature.

**Writing.** A client builds a commit on the head it knows: `seq` is the head's
`seq` plus one and `prev` is the head's hash. The server accepts the commit
only if that is still the head, and otherwise answers with the current head.
It also refuses a commit whose `space_seq` is not the head of the space chain,
and answers with that head: otherwise a device could keep sealing under a key that was retired since, which
a device that joins later cannot get.

A commit seals its records only under the newest records key of the space at its
`space_seq`, and the server refuses any other. Otherwise a device that has not
noticed a rotation could write under the old key after its records were
rewritten, and lose that record when the key is retired. If the entry that
introduced that key has an `identity_seq` lower than the `seq` of the account's
newest revocation, the server refuses the commit until a new key is introduced.

The server also runs the checks of a reader below, none of which needs a key, so
that a commit no client would accept never becomes the head and blocks the space.

A client never writes a new version of a record whose current envelope it has not
accepted and opened: it would silently undo what it has not read.

A client whose commit is refused for its position pulls, applies what it missed
and tries again. This single comparison is the whole concurrency rule; there are
no locks.

**Reading.** A client reads the commits first and the envelopes after. It
remembers the `seq`, hash and author of every commit it applied, and for each
record the version, the envelope hash, and the commit that wrote it. For each
new commit, in order, it checks that:

1. `seq` is the remembered `seq` plus one and `prev` is the remembered hash.
2. The author is valid, and `identity_seq` is not lower than in the previous
   commit of the same account.
3. `space_seq` is not lower than in the previous commit, `space_head` is the
   hash of the entry at `space_seq` in the space chain the client has verified,
   and the space had a key of purpose record ids at `space_seq`.
4. If the device has been revoked, the revocation has a cutoff for this space
   whose `last_feed_seq` is not lower than this commit's `seq`. The signature
   is valid.
5. The `version` of each `RecordRef` is the version the client knows plus one,
   or `1` if it knows none.
6. For every cutoff of this space the client knows, the commit whose `seq` is
   `last_feed_seq` has the hash `last_feed_head`. A client that has not reached
   that commit applies nothing below it until it has checked the commits up to
   it. A client that learns of a cutoff later checks it, and check 4, against
   the commits it applied.

Then it asks for the envelope of each record whose version changed. It accepts
an envelope only if:

- it is the version the client knows for that record, and its hash is the
  `envelope_hash` of the commit that wrote it;
- it was written by the account and device of that commit, and its signature is
  valid;
- its `key_id` names the newest key of purpose records introduced at or before the
  `space_seq` of that commit, and not retired at or before it.

No envelope is accepted while a cutoff of the space is broken or not reached.

A server checks a push the same way, both parts at once, before it accepts it.

These checks apply to what a client receives. A client may keep the signed
messages it accepted and verify them again, from the first one, when it starts:
it then needs no saved state of its own to reject a server that goes back.

Reads race with other devices. If a commit or an entry names a position beyond a
chain the client has, or an envelope is newer than the version it knows, the
client fetches the identity chain, the space chain and the commits again before
it judges. The same holds for a key wrap, and for an enrollment reply that names
a head beyond the chains it was shown. Only what still fails then is a failure.

A commit that fails any check is not applied and the client stops syncing and
reports it. A client never applies a feed that does not extend what it has
already seen; this is what detects a server that presents an older state. A
client that cannot get an accepted envelope for a version it knows keeps what it
had for that record, reports it, and goes on: the server is withholding data,
which it can always do, but it cannot pass an older version off as the newest.

**Compaction.** A server keeps every commit. It may drop the envelope of a
version once a newer version of the same record is stored, so what it keeps
forever is small: a commit is about 300 bytes plus 56 for each record it names.
There is no snapshot: a device that joins, or that was away for long, verifies
the same chain as everyone else and downloads only the current envelopes.

Timestamps are never used for a security decision.

## Identity chain

The identity chain says which devices belong to an account. It is separate
from every record feed and is never compacted.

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
| `1` | `genesis` | `first_device` (`DeviceEntry`), `recovery_sign_public` (`fixed[32]`), `recovery_kem_public` (`fixed[32]`), `recovery_acceptance` (`fixed[64]`) | The first device; only at `seq` 1 |
| `2` | `add_device` | `device` (`DeviceEntry`) | An active device, or recovery |
| `3` | `revoke_device` | `device_id`, `wipe` (`bool`), `cutoffs` (`list<SpaceCutoff>`, at most 256) | An active device, or recovery |
| `4` | `set_recovery` | `recovery_sign_public` (`fixed[32]`), `recovery_kem_public` (`fixed[32]`), `recovery_acceptance` (`fixed[64]`) | An active device |

`DeviceEntry`: `device_id` (`uuid`), `sign_public` (`fixed[32]`), `kem_public`
(`fixed[32]`), `role` (`u8`; `1` is a full device).

`SpaceCutoff`: `space_id` (`uuid`), `last_space_seq` (`u64`, at least 1),
`last_space_head` (`fixed[32]`), `last_feed_seq` (`u64`), `last_feed_head`
(`fixed[32]`, 32 zero bytes if `last_feed_seq` is 0). No two cutoffs of a
revocation name the same space.

**Signature input** (`identity-sig`): `account_id`, `seq`, `prev`, `signer`,
`created_at_ms`, `op`.

**Recovery acceptance.** `recovery_acceptance` is a signature by the recovery key
that the entry names. Its input (`recovery-accept-sig`) is that of the entry's
signature, `account_id` to `op`, with `op` ending before `recovery_acceptance`.
The app has the recovery phrase in memory whenever it writes such an entry, so
it can sign with it. An entry whose acceptance is not valid is rejected.

A recovery key is public, so without this anyone could name it in an account of
their own. A server could then show that account to a device that has only the
phrase, and read everything the device writes there.

**Cutoffs.** A cutoff names the heads of a space chain and of its record feed
that the revoking device has verified, each with its `seq` and its hash. Space
entries and commits by the revoked device above them are rejected by every
client, whatever `identity_seq` they claim. The hashes fix the history below
the cutoff as well: a client rejects a space chain or a feed that has a
different hash at that point. Without the cutoff a revoked device and a server
acting together could keep adding entries that claim an older identity chain;
without the hashes they could replace the newest ones it had written.

A revoking device never takes a head from the server's word. It uses a head it
reached entry by entry.

A revocation carries a cutoff for every space the account is a member of. For
a space it does not name, every space entry and commit by the revoked device
is rejected. An account has at most 256 spaces, so one revocation can name all
of them; the server refuses to create more.

The server accepts a revocation only if it leaves out no space the device
wrote to, every cutoff names a space entry and a commit the server has, and
the device being revoked wrote nothing above them. Writes by other devices do
not get in the way. Otherwise the revoking device pulls and tries again, and
the server may refuse new writes from the device being revoked in the
meantime. A client that finds it already applied
an entry or a commit that a cutoff rejects stops syncing and reports it: with
a correct server this does not happen.

**What a device left.** The chain says who signed the entry that added each
device and the one that set the recovery key in force, so a client that revokes
a device shows the devices it added that are still active, and says if it set
the recovery phrase: whoever held it can use them after the revocation.

**Wipe.** With `wipe` set, the revoked device deletes what it synced; see
[Revocation](#revocation).

The server accepts a new entry only if it extends the current head of the
chain and a client would accept it.

A client verifies the chain from the genesis entry and applies each operation
only if its signer is allowed at that point. The server cannot add a device:
it has no key that an entry would accept. A device is active from the entry
that adds it until the entry that revokes it, and only an active device can be
revoked. A device id is never reused.

The name a user gives a device is not in the chain. It is a record in the
`device_info` collection, so it is encrypted like other data.

### Revocation

**Before.** Key wraps sent by a device stop being valid when it is revoked, so
the revoking device first:

1. unwraps every key of the account's spaces that is not retired and that it
   can unwrap; a key it cannot get does not prevent the revocation;
2. wraps again, as their sender, each of those keys that the device to be
   revoked had wrapped to another active device or to recovery;
3. appends `revoke_device` once the server has stored those wraps.

In another order the account can lose its keys: if the only laptop is stolen
and had sent every recovery wrap, revoking it first leaves nothing the new
device may accept.

**After.** The keys of every space the device could read are rotated; see
[Draft: keys, recovery and rotation](#draft-keys-recovery-and-rotation).
A client that knows of a revocation seals records only under a key whose
`introduce_key` entry has an `identity_seq` that is not lower than the `seq`
of the revocation, because the revoked device holds every older one.

**On the revoked device.** A server refuses it everything except the identity
chain of its account, so it can learn why.

A device that finds, in the identity chain of its own account, a
`revoke_device` entry with its own device id verifies it like any other:
the entry extends the chain the device already verified and is signed by an
active device or by recovery. The answer of a server alone, such as a refused
login, never causes a wipe. Then:

- With `wipe` set, it deletes the local copy of every space of the account,
  the keys of those spaces, the credentials those records placed in the
  operating system's keyring, and its own device keys. It keeps data that
  never belonged to a space.
- Without `wipe`, it deletes the keys of the spaces and its device keys, and
  keeps the local copy as data that is no longer synced.

## Space chain

The space chain says who created a space and which keys it has. It is never
compacted.

| Field | Type | Meaning |
|---|---|---|
| `seq` | `u64` | `1` for the `create` entry, then the previous plus one |
| `prev` | `fixed[32]` | Hash of the previous entry; 32 zero bytes exactly when `seq` is 1 |
| `author` | `Author` | Writer |
| `created_at_ms` | `i64` | Informational only |
| `op` | union | See below |
| `signature` | `fixed[64]` | By the author's device |

Operations:

| Tag | Operation | Fields | Allowed |
|---|---|---|---|
| `1` | `create` | none | Only at `seq` 1 |
| `2` | `introduce_key` | `key_id`, `purpose` (`u8`), `commitment` (`fixed[32]`) | After `seq` 1 |
| `3` | `retire_key` | `key_id` | After `seq` 1 |

Key purposes: `1` records, `2` audit, `3` record ids.

`commitment` is the [key commitment](#key-commitment) of the key being
introduced. It is part of the operation, so the signature and the hash of the
entry cover it. A chain verifier has no key: it takes the 32 bytes as they are
and hands them to whoever unwraps the key.

**Signature input** (`space-sig`): `space_id`, then the fields above in order,
without the signature.

A client verifies the chain from the `create` entry. It accepts an entry only
if the author is valid, `identity_seq` is not lower than in the previous entry
of the same account, and the signature is valid. If the device has been
revoked, the revocation must have a cutoff for this space whose
`last_space_seq` is not lower than the entry's `seq`. For every cutoff of the
space the client knows, the entry at `last_space_seq` must have the hash
`last_space_head`; a chain that does not reach it is rejected.

The server accepts a new entry only if it extends the current head and passes
the same checks.

A key id is introduced once, and `retire_key` names a key that was introduced
and is not retired. A space has at most one key of purpose record
ids, and an entry that introduces a second one or retires it is rejected:
replacing it would change the id of every record. No record can be written
until that key and a records key exist, so the device that creates a space
introduces both, and wraps them to recovery and to every active device, before
its first commit.

## Key wraps

A symmetric key reaches a device as a key wrap.

| Field | Type | Meaning |
|---|---|---|
| `suite` | `u8` | Suite id |
| `key_id` | `uuid` | |
| `purpose` | `u8` | As in `introduce_key` |
| `recipient` | union | `1` device (`account_id`, `device_id`), `2` recovery (`account_id`, `recovery_kem_public`) |
| `sender` | `Author` | Device that produced the wrap |
| `space_seq` | `u64` | Space chain length the sender knew; at least 1 |
| `space_head` | `fixed[32]` | Hash of the space entry at `space_seq` |
| `wrapped` | `bytes` | Opaque to this crate; not empty |
| `signature` | `fixed[64]` | By the sender's device |

`wrapped` is the output of HPKE in base mode to the recipient's KEM key: the
encapsulated key, then the ciphertext of the 32-byte key, 80 bytes in suite 1.
The key inside is the space key itself, not one derived from it. Its `info`
(`key-wrap-info`) is `space_id`, then the fields of the table before `wrapped`,
and its associated data is empty. A wrap opened as something other than what it
says therefore fails. Recovery is a recipient like any device, so a device can
wrap a key to it without knowing the phrase.

**Signature input** (`key-wrap-sig`): `space_id`, then the fields above in
order, without the signature.

A recipient accepts a wrap only if:

- `recipient` is the reader itself: its own account and device, or, when it holds
  the phrase, its own account and the newest `recovery_kem_public` of the chain;
- `key_id` was introduced in the space chain at or before `space_seq` with the
  same `purpose`, and has not been retired;
- `space_head` is the hash of the entry at `space_seq` in the space chain the
  recipient has verified;
- the sender is a valid author, and its device has not been revoked in the
  newest identity chain the recipient has verified;
- the signature is valid.

A wrap that passes these checks is then opened, and the key inside is used only
if it matches the [commitment](#key-commitment) of its `key_id`.

Without the signature a server could hand a device a key of its own and read
everything that device writes afterwards. Without the check for a later
revocation, a revoked device and a server acting together could do the same
with a wrap that claims an older identity chain.

## Recovery phrase and space keys

Every derivation in this section is HKDF-SHA256 with an empty salt and 32 bytes
of output. Its `info` is a canonical input.

### Space keys

A space key is 32 random bytes with a key id and a purpose. It is what a key
wrap carries, and it is never used as it is. What is used is derived from it,
with `info` = the label, `space_id`, `key_id`:

| Purpose | Label | Use of the output |
|---|---|---|
| records | `record-key` | Seals records |
| record ids | `record-ids-key` | HMAC key of [record ids](#record-ids) |

A key of one purpose is never used for another. A key that a server moves to
another space derives nothing that opens anything there. What an audit key
derives is still a [draft](#draft-audit-stream).

### Key commitment

The `commitment` of `introduce_key` is derived from the space key itself, with
`info` = `key-commitment`, `space_id`, `key_id`, `purpose` (`u8`). It ties a
`key_id` to the bytes of one key, so that whoever opens a wrap knows it got the
key the chain introduced. A space key is 32 random bytes, so the commitment
gives no way to find it. The server stores it and cannot check it.

A reader that opens a wrap derives the commitment of what it got and compares
it, in constant time, with that of the entry that introduced `key_id`, before it
uses or stores the key. On a mismatch it does not use the key, and reports it:
an enrolled device signed something wrong. A device that holds the right key may
wrap it again to that recipient, and otherwise it may introduce a new key and
rotate. If the commitment in the entry is the wrong part, every wrap of that key
fails and only a new key helps. The record-ids key cannot be replaced, so a
space whose record-ids commitment is wrong cannot be written to.

A wrap to recovery opens only with the phrase. A client that has the phrase
opens those wraps and checks each commitment before it trusts that recovery
holds the keys: when it sets the recovery keys of an account, and when it uses
them. A device without the phrase cannot check them, so a faulty sender can
still leave recovery without a key, which shows when the phrase is next used.

### Recovery phrase

A recovery phrase encodes 32 random bytes as 24 words of the English list of
BIP-39: the 256 bits, then the first 8 bits of their SHA-256, cut into 24
numbers of 11 bits, each the position of a word in the list. This is the
encoding of BIP-39 for 256 bits of entropy. The seed function of BIP-39 and its
passphrase are not used.

A reader accepts any ASCII white space between words (space, tab, line feed,
form feed, carriage return), around them too, and any ASCII case, and nothing
else. It needs 24 full words. It rejects a phrase with a word that is not in the
list or with a checksum that does not match, and its error carries no word.

### Recovery keys

The 32 bytes are the input key. `info` is the canonical input that holds only
the label.

| Label | Output |
|---|---|
| `recovery-sign` | The Ed25519 private key (RFC 8032) of `recovery_sign_public` |
| `recovery-kem` | The X25519 private key (RFC 7748) of `recovery_kem_public` |

### Derivation vectors

The phrase of the 32 bytes `00 01 02 ... 1f` is:

```text
abandon amount liar amount expire adjust cage candy arch gather drum bullet absurd math era live bid rhythm alien crouch range attend journey unaware
```

| Label | Output for those 32 bytes |
|---|---|
| `recovery-sign` | `7da0c9c17fbddf43e9ad06fef0ce5af2def7fe20e48e332db6d93bc672b5cf1b` |
| `recovery-kem` | `d0c046ad78e15d8320d1b8d80397da37fe9dabea9956f1031cb928228ba66c48` |

For a space key of the bytes `20 21 22 ... 3f`, a `space_id` of 16 bytes `0x11`
and a `key_id` of 16 bytes `0x33`:

| Label | Output |
|---|---|
| `record-key` | `0c93eba38d81898354904839cbcbdacd83c9c8dd5f993606152f75259f93eeec` |
| `record-ids-key` | `9addc451c4d3bc1c937d22ee0ceb2200b5679ccd25fd9c34b02012437451e68e` |

The `key-commitment` of the same key, space and key id:

| `purpose` | Commitment |
|---|---|
| `1` records | `0a37d6c92920e566859314e18d114a3da23e36ab07f62f45291d32a0cdd36ca0` |
| `2` audit | `a86e7e14210eb26ab0973a085d82fee5165a09e29e71784b0f44e16a884c2f89` |
| `3` record ids | `979b8be1b23d23c52c06ca56f236d6e2483091553e1ac995eab1a6de46623b3c` |

Under that record-ids key, the record of collection `connection_profile` and
local id `primary` in that space has the id
`bf451e4a-a18c-8009-a97e-32e76ea17743`.

## Login

A device proves to a server that it holds a key of an account. There is no
password. The first device needs no login: it creates the account by sending the
account id and its genesis entry, and how a server admits that is its own policy.
A server refuses an account id or a space id that exists.

The server gives out a challenge of 32 bytes that nobody can predict. It works
once and expires within a minute. The client treats it as opaque. The client answers with a login:

| Field | Type | Meaning |
|---|---|---|
| `account_id` | `uuid` | |
| `signer` | union | `1` device (`device_id`), `2` recovery, as in the identity chain |
| `challenge` | `fixed[32]` | |
| `signature` | `fixed[64]` | By the signer |

**Signature input** (`login-sig`): `origin` (`string`), then the fields above in
order, without the signature.

`origin` is not a field of the message. It is the scheme, host and port of the
server, in the ASCII form of RFC 6454 section 6.2: lowercase, without a trailing
slash, and without the port if it is the default one. The client takes it from
its own configuration, never from the server's answer, and the server from its
own. A login relayed to another server is therefore invalid there. The scheme is
`https`, or `http` only for a loopback host: `localhost`, an address in
127.0.0.0/8, or `[::1]`.

A host is a name of non-empty labels of `a-z`, `0-9`, `-` and `_`, with
international names in their `xn--` form; a dotted-quad IPv4 address; or a
bracketed IPv6 address in the form of RFC 5952. A trailing dot is rejected, and
so is a name whose last label is a number, also a hexadecimal one such as `0x1f`, or a bare `0x`.

The server accepts a login if the challenge is one it gave out for that account,
unused and not expired, and the signature is valid under the key of a device
that is or was in the identity chain, or under the newest recovery key. A
challenge is used up by the first attempt, valid or not. The server gives out a challenge
in the same way for an account id it does not know, so that asking does not tell
which accounts exist, and lets several be open for one account, so that a
stranger cannot take the place of the owner's.

What a session allows depends on the signer. It is checked again on every
request, so a revocation or a new recovery key takes effect at once:

- an active device: everything its account may do;
- a revoked device: only reading the identity chain of its account;
- recovery: only reading the chains and the key wraps addressed to recovery, and
  appending one `add_device` entry per session.

A device that holds only the recovery phrase does not know its account id. It
asks for a challenge by email, and the answer names the account. A server gives
an answer of the same form, stable for that email, when it does not know the
email. A false account id does not help the server: the client accepts an
identity chain only if its newest recovery key is the one its phrase derives,
and that key signed its acceptance of that account.

## Enrollment

A device joins an account with the help of an active one. The two share a
one-time code that the user carries from the new device to the active one and
that the server never sees.

**Code.** 16 random bytes, written as 26 characters of Crockford's base32
without a check symbol: the 128 bits, then two zero bits. It is written in
uppercase without separators; an app may group it for display. A reader ignores
hyphens, spaces (U+0020) and case, reads `O` as `0` and `I` or `L` as `1`, and rejects a
code whose last two bits are not zero. The new device makes a new code for each
attempt and forgets it after 10 minutes.

**Derivation.** HKDF-SHA256 with the 16 bytes as input key and an empty salt.
The `info` is the canonical input that holds only the label.

| Label | Output |
|---|---|
| `enroll-id` | `request_id`: 16 bytes, with the version (`8`) and variant bits of RFC 9562 |
| `enroll-request` | 32-byte key that seals the request |
| `enroll-reply` | 32-byte key that seals the reply |

Both messages travel as a sealed enrollment:

| Field | Type | Meaning |
|---|---|---|
| `suite` | `u8` | Suite id |
| `request_id` | `uuid` | |
| `nonce` | `fixed[24]` | Random |
| `ciphertext` | `bytes` | Sealed JSON, including the 16-byte tag |

**Associated data** (`enroll-request` or `enroll-reply`): `suite`, `request_id`.
Each message has its own key and label, so a server cannot return a request as
its reply.

**Request.** A JSON object:

| Field | Type | Meaning |
|---|---|---|
| `device` | `DeviceEntry` | |
| `name` | `string` | Name the device gives itself, 1 to 64 bytes |
| `system` | `string` | `linux`, `macos`, `windows` or `other` |

The sealed plaintext is `u32` JSON length, the JSON, then zero bytes up to 512
bytes, so the ciphertext of every request has 528 bytes and the server does not
learn the length of the name. A receiver rejects any other length before it
tries to open it, and then a plaintext whose padding is not zero or whose
length field does not fit.

The sender writes the JSON in UTF-8 without white space between tokens and
escapes only `"` and `\`. Every valid request then fits in the 512 bytes; with
other escapes, such as `\u003c` for `<`, a long name might not. A receiver
accepts any JSON form that the strict parser of [Wire format](#wire-format)
accepts.

The name must not contain control characters, start or end with white space, or
contain U+00AD, U+061C, U+180E, U+200B to U+200F, U+2028 to U+202E, U+2060 to
U+206F, U+FEFF, U+FFF9 to U+FFFB or U+E0000 to U+E007F. Those are invisible or
change how the text around them reads, and an app shows the name where a person
decides whether to trust the device. A receiver rejects a request whose name or
system breaks these rules.

The new device leaves its request with the server, without a login. The server stores at most one request and one reply
per `request_id`, does not replace either, and deletes both after 10 minutes.

**Approval.** On an active device the user enters the code. The device derives
the id and the keys, fetches the request and opens it. If it does not open, the
code was mistyped or the server changed the request, and nothing is added. The
device shows the name, the system and the `device_id`, and the user confirms.
The name and the system are only what the other side says: the user compares the
`device_id` with the one the new device shows. Then the device appends
`add_device` with that `DeviceEntry`, wraps the keys of every space of the
account to it, and leaves the reply. An approval that was
interrupted is repeated with the same code: a device that is already active with
exactly that `DeviceEntry` is not added again, and a stored reply that opens and
names this account with heads of its own chains is the device's own, so the
approval is complete. The new device uses a new
`device_id` and new keys with each new code.

**Reply.** The JSON of:

| Field | Type | Meaning |
|---|---|---|
| `account_id` | `uuid` | |
| `identity_head` | head | Head of the identity chain, with the new device in it |
| `spaces` | `list<SpaceHeads>` | Every space of the account, at most 256 |

`SpaceHeads`: `space_id` (`uuid`), `space_head` (head), `feed_head` (head). No
two entries name the same space. A head is `seq` and `hash` as in
[Record feed](#record-feed); `identity_head` and `space_head` have a `seq` of at
least 1.

**Joining.** The new device opens the reply, logs in, and accepts what the server
shows only if:

- the identity chain is the one of `account_id`, and its entry at the `seq` of
  `identity_head` has that hash;
- that chain adds the new device with exactly the keys it generated, and does not
  revoke it;
- for each space, the space chain and the feed have the named hashes at the
  named `seq`. A chain that still ends before it, after fetching again, fails. A `feed_head` with `seq` 0
  names an empty feed and holds for any.

Before the new device uploads anything or mixes in data it already had, it asks
the user whether the active device says that this device was added. The active
device says so only once the server has stored its reply.

Without the reply the server could place the new device in an account it
invented, or show it a chain that ends before a revocation. What protects both
messages is the code, so whoever learns it can act:

- By putting their own device in a request, they would join the user's account.
  The new device therefore shows the code only after the server has stored its
  request, and gives up if the server refuses it.
- By answering the genuine request first, they would add the user's new device
  to an account of theirs. The user's active device then finds a reply that
  is not its own, says that it failed, and offers to revoke the device it may
  have added. That is why the new device asks.

The app says that a code is entered only on the user's own device. A malicious
server can ignore the 10 minutes, so a code must stay secret after that too.

If another device revokes the approving one before the new device has read its
key wraps, those wraps are no longer valid, and an active device wraps the keys
to it again.

## Limits

| Limit | Value |
|---|---|
| Ciphertext of one record | 1 MiB |
| Records in one commit | 256 |
| Collection name | 64 bytes |
| Local id | 128 bytes |
| Cutoffs in one revocation | 256 |
| Spaces of one account | 256 |
| Wrapped key | 1 KiB |
| Origin of a login | 255 bytes |
| Ciphertext of an enrollment request | exactly 528 bytes |
| Device name | 64 bytes |
| Ciphertext of an enrollment reply | 17 bytes to 64 KiB |
| Spaces in an enrollment reply | 256 |

## Draft: keys, recovery and rotation

Not implemented in this crate.

The phrase, the derivation of the recovery keys and of the space keys are
specified in [Recovery phrase and space keys](#recovery-phrase-and-space-keys).

**Keys.** A space has a records key, an audit key and a record-ids key. The
audit key is separate so that sharing audit data never gives access to
credentials.

**Recovery.** The keys of the account's spaces are wrapped to
`recovery_kem_public`, so they can be rotated without the phrase, and no device
keeps anything of it. A phrase is used
for one account and one `recovery_sign_public`: an app always generates it and
never accepts one the user brings to a new account or to `set_recovery`.

**Changing the phrase.** Before it appends `set_recovery`, a device wraps every
key that is not retired to the new recovery key. If the old phrase may have been
seen, it rotates the keys of every space afterwards.

**Adding a device with the recovery phrase.** The device derives the recovery
keys, verifies the identity chain from genesis, checks that the newest
`recovery_sign_public` is the derived one, appends `add_device` signed by
recovery, and unwraps the keys of its spaces, checking each against its
commitment.

**Rotation.** For one space, a device appends `introduce_key`, wraps the new
key to every active device and to recovery, and rewrites under it every record
it can open. The record-ids key is not rotated. What has to happen before and
after a revocation is in [Revocation](#revocation).

A device retires only a key it holds, and only when every current envelope under
that key has been rewritten, except those that do not open with it. It never
retires a key while the server withholds an envelope. A retired key can no longer
be wrapped to anyone, so a record left under it would be lost to every device
that joins later, and to recovery.

**Missing wraps.** A key can be introduced while another device adds a device or
changes the recovery phrase, and then lacks a wrap. A device that holds a key
that is not retired wraps it to every active device and to the newest recovery
key that has none. A device that lacks the newest records key cannot write to
the space; it waits for that wrap, or introduces a newer key itself.

## Draft: members of a space

Not implemented in this crate.

A space of an organization is a space whose chain has more operations: add a
member account with a role, remove one with its own cutoffs and `wipe` for
that space, and change a role. Records, commits and key wraps already name the
account of their author and recipient, so they do not change.

An organization, and the workspaces it shows its users, are groups of spaces.
Roles can limit who writes to a chain or a feed, because every client checks
that. They cannot limit what a member reads inside a space.

A reference to a credential in another space needs one more rule by then: a
member who can edit a connection in a shared space could point it at a host of
their own and receive the credential another member keeps in a private space.
A client must ask before it uses such a credential with a connection that
someone else changed.

## Draft: audit stream

Not implemented in this crate.

Audit events are append-only and are not records. They belong to a space. Each
device keeps its own hash-linked sequence: `device_id`, `device_seq`, `prev`, `ts_ms`, a key epoch,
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

1. **Recovery and truncation.** A device that joins with only the recovery
   phrase has no earlier state. A server can show it a shorter, older prefix
   of the identity chain that ends before a revocation, as long as the
   recovery key did not change in between, and can leave out a whole space.
2. **Withheld changes.** No client can tell that a server is holding back the
   newest commits or identity entries. If what it holds back is a revocation,
   the revoked device can still act on that client, including ordering a wipe;
   see [Threat model](#threat-model). Asking for a confirmation on the device,
   or accepting a wipe only from recovery, would close the second part.
3. **Head contention.** Every write to a space competes for one head. This is
   acceptable for one person with a few devices and needs revisiting for a
   space with many members.
4. **Record ids after a revocation.** A revoked device keeps the record-ids
   key. With a copy of the server's data it could tell whether a record it can
   name exists and how often it changes, but not read it.
5. **Removing a space.** Nothing removes a space. A malicious enrolled device
   could create spaces up to the limit, and the user could then add none.
6. **Spaces visible to other members.** A revocation lists every space of the
   account. Once spaces have several members, a member who verifies another
   account's chain would see the ids of its other spaces.

## Test vectors

One worked example, asserted by `record::tests::readme_worked_example`. More
vectors, one or more per label, are in the `tests.rs` of each module.

Associated data (`dbflux-sync/v1/record-aad`) of a record envelope with these
inputs. Every uuid is 16 repetitions of one byte, shown as that byte.

| Field | Value |
|---|---|
| `suite` | `1` |
| `space_id` | `11111111-1111-1111-1111-111111111111` |
| `record_id` | `22222222-2222-2222-2222-222222222222` |
| `version` | `3` |
| `key_id` | `33333333-3333-3333-3333-333333333333` |
| `deleted` | `false` |

Result, 87 bytes:

```text
000000196462666c75782d73796e632f76312f7265636f72642d616164  label: u32 25, "dbflux-sync/v1/record-aad"
01                                                          suite
11111111111111111111111111111111                            space_id
22222222222222222222222222222222                            record_id
0000000000000003                                            version
33333333333333333333333333333333                            key_id
00                                                          deleted
```

Without the annotations, as one hex string:

```text
000000196462666c75782d73796e632f76312f7265636f72642d61616401111111111111111111111111111111112222222222222222222222222222222200000000000000033333333333333333333333333333333300
```
