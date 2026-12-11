//! The store's on-disk layout: fixed header plus a records region, parsed with
//! checked reads only (a tampered file can never make this code index out of
//! bounds or overflow).

use super::{Argon2Params, StoreError};

/// The file's magic.
pub(super) const MAGIC: &[u8; 8] = b"DBFLXSTR";
/// The only format version this build reads and writes.
///
/// Version 3 seals, inside the header, the SHA-256 of the whole entries region
/// and a generation counter that every publication increments, so a record
/// spliced in from an older file changes the region and is refused as
/// corruption, and a daemon can tell an older generation from the one it has
/// already read. Version 2 bound each entry's associated data to its name and
/// profile lengths but not the entry to the file's current state; version 1
/// had neither. Neither was ever released, so both are refused as unsupported
/// instead of being migrated: recreating the store is a
/// `dbflux-server store init` away.
pub(super) const FORMAT_VERSION: u16 = 3;
/// Suite 1: Argon2id (64-byte output, split into a verifier and an entry key)
/// with ChaCha20-Poly1305.
pub(super) const SUITE_ARGON2ID_CHACHA20POLY1305: u16 = 1;

pub(super) const SALT_LEN: usize = 16;
pub(super) const NONCE_LEN: usize = 12;
pub(super) const TAG_LEN: usize = 16;
pub(super) const DIGEST_LEN: usize = 32;
/// The sealed copy of the header fields: the same length as its plaintext,
/// because ChaCha20 is a stream cipher. `suite | memory | time | lanes | salt |
/// entries_len | generation | entries digest`.
pub(super) const SEALED_LEN: usize = 2 + 4 + 4 + 4 + SALT_LEN + 8 + 8 + DIGEST_LEN;

/// `magic | version | suite | memory_kib | time_cost | parallelism | salt |
/// verifier nonce | verifier sealed copy | verifier tag | entries_len |
/// generation | entries digest`.
pub(super) const HEADER_LEN: usize =
    8 + 2 + 2 + 4 + 4 + 4 + SALT_LEN + NONCE_LEN + SEALED_LEN + TAG_LEN + 8 + 8 + DIGEST_LEN;
/// Where the entries region's byte length sits in the file.
pub(super) const ENTRIES_LEN_OFFSET: usize = HEADER_LEN - 8 - 8 - DIGEST_LEN;
/// Where the publication generation sits in the file.
pub(super) const GENERATION_OFFSET: usize = HEADER_LEN - 8 - DIGEST_LEN;
/// Where the entries region's SHA-256 sits in the file.
pub(super) const DIGEST_OFFSET: usize = HEADER_LEN - DIGEST_LEN;

/// The longest name or profile id a record may carry.
pub(super) const MAX_NAME_BYTES: usize = 256;
/// The longest plaintext a secret entry may hold: the store carries
/// credentials, not blobs.
pub const MAX_SECRET_BYTES: usize = 64 * 1024;
/// The largest entries region this build reads, so a tampered length cannot
/// make it buffer an arbitrary file.
pub(super) const MAX_ENTRIES_BYTES: u64 = 4 * 1024 * 1024;

/// Reads fixed-size little-endian integers at a cursor that cannot run past
/// the slice it walks.
struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let rest = self.bytes.get(self.offset..)?;
        let taken = rest.get(..len)?;
        self.offset += len;
        Some(taken)
    }

    fn u16(&mut self) -> Option<u16> {
        let bytes: [u8; 2] = self.take(2)?.try_into().ok()?;
        Some(u16::from_le_bytes(bytes))
    }

    fn u32(&mut self) -> Option<u32> {
        let bytes: [u8; 4] = self.take(4)?.try_into().ok()?;
        Some(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Option<u64> {
        let bytes: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(u64::from_le_bytes(bytes))
    }

    /// Takes exactly `N` bytes as a fixed-size array, refusing a short region
    /// instead of filling a zeroed buffer first: the parse never hand-builds
    /// a salt or a nonce it then overwrites.
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let bytes = self.take(N)?;
        let array: [u8; N] = bytes.try_into().ok()?;
        Some(array)
    }
}

/// The header of a store file, everything an unlock needs before it can derive
/// a key, plus the region length, generation and digest the verifier seals a
/// copy of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Header {
    pub version: u16,
    pub suite: u16,
    pub params: Argon2Params,
    pub kdf_salt: [u8; SALT_LEN],
    pub verifier_nonce: [u8; NONCE_LEN],
    /// The header parameters, sealed under the verifier key.
    pub verifier_sealed: [u8; SEALED_LEN],
    pub verifier_tag: [u8; TAG_LEN],
    pub entries_len: u64,
    /// How many times this store was published; a publication adds one.
    pub generation: u64,
    /// SHA-256 of the entries region, so every record is bound to this header.
    pub entries_digest: [u8; DIGEST_LEN],
}

impl Header {
    /// A fresh header with random salts and an empty entries region.
    pub(super) fn new(params: Argon2Params) -> Result<Self, StoreError> {
        params.validate()?;
        Ok(Self {
            version: FORMAT_VERSION,
            suite: SUITE_ARGON2ID_CHACHA20POLY1305,
            params,
            kdf_salt: super::crypto::random_bytes()?,
            verifier_nonce: super::crypto::random_bytes()?,
            verifier_sealed: [0; SEALED_LEN],
            verifier_tag: [0; TAG_LEN],
            entries_len: 0,
            generation: 0,
            entries_digest: digest_region(&[]),
        })
    }

    /// The bytes as they are laid out on disk.
    pub(super) fn to_bytes(&self) -> [u8; HEADER_LEN] {
        let mut bytes = [0u8; HEADER_LEN];
        let mut writer = Writer::new(&mut bytes);
        writer.write(MAGIC);
        writer.write(&self.version.to_le_bytes());
        writer.write(&self.suite.to_le_bytes());
        writer.write(&self.params.memory_kib.to_le_bytes());
        writer.write(&self.params.time_cost.to_le_bytes());
        writer.write(&self.params.parallelism.to_le_bytes());
        writer.write(&self.kdf_salt);
        writer.write(&self.verifier_nonce);
        writer.write(&self.verifier_sealed);
        writer.write(&self.verifier_tag);
        writer.write(&self.entries_len.to_le_bytes());
        writer.write(&self.generation.to_le_bytes());
        writer.write(&self.entries_digest);
        bytes
    }

    /// Parses and validates a header, refusing unknown versions, unknown
    /// suites, parameters this format would not have written, and an entries
    /// region no honest file would declare. Nothing here allocates for the KDF.
    pub(super) fn parse(bytes: &[u8]) -> Result<Self, StoreError> {
        let mut reader = Reader::new(bytes);
        if bytes.len() < HEADER_LEN {
            return Err(StoreError::Corrupted {
                reason: format!(
                    "the file is {} bytes, shorter than the {}-byte header",
                    bytes.len(),
                    HEADER_LEN
                ),
            });
        }

        let magic = reader.take(8).unwrap_or_default();
        if magic != MAGIC {
            return Err(StoreError::Corrupted {
                reason: "the file does not carry the store magic".to_string(),
            });
        }

        let version = reader.u16().unwrap_or_default();
        if version != FORMAT_VERSION {
            return Err(StoreError::UnsupportedVersion { version });
        }
        let suite = reader.u16().unwrap_or_default();
        if suite != SUITE_ARGON2ID_CHACHA20POLY1305 {
            return Err(StoreError::UnsupportedSuite { suite });
        }

        let params = Argon2Params {
            memory_kib: reader.u32().unwrap_or_default(),
            time_cost: reader.u32().unwrap_or_default(),
            parallelism: reader.u32().unwrap_or_default(),
        };
        params.validate()?;

        let kdf_salt = reader
            .array::<SALT_LEN>()
            .ok_or_else(|| corrupted("the header ends inside the KDF salt"))?;
        let verifier_nonce = reader
            .array::<NONCE_LEN>()
            .ok_or_else(|| corrupted("the header ends inside the verifier nonce"))?;
        let verifier_sealed = reader
            .array::<SEALED_LEN>()
            .ok_or_else(|| corrupted("the header ends inside the sealed verifier"))?;
        let verifier_tag = reader
            .array::<TAG_LEN>()
            .ok_or_else(|| corrupted("the header ends inside the verifier tag"))?;
        let entries_len = reader.u64().unwrap_or_default();
        if entries_len > MAX_ENTRIES_BYTES {
            return Err(StoreError::Corrupted {
                reason: format!(
                    "the entries region declares {entries_len} bytes, more than the \
                     {MAX_ENTRIES_BYTES} this format accepts"
                ),
            });
        }

        let generation = reader.u64().unwrap_or_default();
        let entries_digest = reader
            .array::<DIGEST_LEN>()
            .ok_or_else(|| corrupted("the header ends inside the entries digest"))?;

        Ok(Self {
            version,
            suite,
            params,
            kdf_salt,
            verifier_nonce,
            verifier_sealed,
            verifier_tag,
            entries_len,
            generation,
            entries_digest,
        })
    }

    /// The canonical bytes the verifier seals: every header field that must
    /// round-trip unchanged, so a modified cleartext header is detectable after
    /// the sealed copy opens.
    pub(super) fn sealed_plaintext(&self) -> [u8; SEALED_LEN] {
        let mut bytes = [0u8; SEALED_LEN];
        let mut writer = Writer::new(&mut bytes);
        writer.write(&self.suite.to_le_bytes());
        writer.write(&self.params.memory_kib.to_le_bytes());
        writer.write(&self.params.time_cost.to_le_bytes());
        writer.write(&self.params.parallelism.to_le_bytes());
        writer.write(&self.kdf_salt);
        writer.write(&self.entries_len.to_le_bytes());
        writer.write(&self.generation.to_le_bytes());
        writer.write(&self.entries_digest);
        bytes
    }

    /// The associated data of the verifier's seal: the magic and the nonce the
    /// seal itself uses, nothing a wrong passphrase could be blamed for.
    pub(super) fn verifier_aad(&self) -> Vec<u8> {
        let mut aad = Vec::with_capacity(MAGIC.len() + NONCE_LEN);
        aad.extend_from_slice(MAGIC);
        aad.extend_from_slice(&self.verifier_nonce);
        aad
    }

    /// The associated data every entry is sealed with: the file's identity and
    /// the entry's own name and profile binding, which is what makes a moved
    /// blob fail to open. The two lengths are part of the binding, so a record
    /// whose name/profile boundary was moved fails the seal even when the
    /// concatenated bytes are unchanged.
    pub(super) fn entry_aad(&self, name: &[u8], profile_id: &[u8]) -> Vec<u8> {
        let name_len = u16::try_from(name.len()).unwrap_or(u16::MAX);
        let profile_len = u16::try_from(profile_id.len()).unwrap_or(u16::MAX);
        let mut aad = Vec::with_capacity(
            MAGIC.len() + 2 + 2 + 2 + 2 + SALT_LEN + name.len() + profile_id.len(),
        );
        aad.extend_from_slice(MAGIC);
        aad.extend_from_slice(&self.version.to_le_bytes());
        aad.extend_from_slice(&self.suite.to_le_bytes());
        aad.extend_from_slice(&self.kdf_salt);
        aad.extend_from_slice(&name_len.to_le_bytes());
        aad.extend_from_slice(&profile_len.to_le_bytes());
        aad.extend_from_slice(name);
        aad.extend_from_slice(profile_id);
        aad
    }
}

/// The SHA-256 of an entries region: the value the sealed header pins.
pub(super) fn digest_region(region: &[u8]) -> [u8; DIGEST_LEN] {
    use sha2::Digest;
    sha2::Sha256::digest(region).into()
}

/// Writes at a cursor over a fixed buffer; every write fits by construction,
/// which keeps the serializers panic-free without silent truncation.
struct Writer<'a> {
    bytes: &'a mut [u8],
    offset: usize,
}

impl<'a> Writer<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn write(&mut self, bytes: &[u8]) {
        if let Some(destination) = self
            .bytes
            .get_mut(self.offset..)
            .and_then(|rest| rest.get_mut(..bytes.len()))
        {
            destination.copy_from_slice(bytes);
        }
        self.offset += bytes.len();
    }
}

/// One entry as it lies in the file: lengths, binding and the sealed
/// ciphertext, which still carries its Poly1305 tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RawEntry {
    pub name: Vec<u8>,
    pub profile_id: Vec<u8>,
    pub nonce: [u8; NONCE_LEN],
    pub ciphertext: Vec<u8>,
}

impl RawEntry {
    /// The record's bytes: `name_len | profile_len | ciphertext_len | name | profile |
    /// nonce | ciphertext`. The callers have already validated the lengths
    /// against this format's bounds; a length that no longer fits is refused
    /// instead of truncated.
    pub(super) fn to_bytes(&self) -> Result<Vec<u8>, StoreError> {
        let name_len = u16::try_from(self.name.len()).map_err(|_| StoreError::InvalidEntry {
            reason: format!("the name is {} bytes long", self.name.len()),
        })?;
        let profile_len =
            u16::try_from(self.profile_id.len()).map_err(|_| StoreError::InvalidEntry {
                reason: format!("the profile id is {} bytes long", self.profile_id.len()),
            })?;
        let ciphertext_len =
            u32::try_from(self.ciphertext.len()).map_err(|_| StoreError::InvalidEntry {
                reason: format!("the ciphertext is {} bytes long", self.ciphertext.len()),
            })?;

        let mut bytes = Vec::with_capacity(
            8 + self.name.len() + self.profile_id.len() + NONCE_LEN + self.ciphertext.len(),
        );
        bytes.extend_from_slice(&name_len.to_le_bytes());
        bytes.extend_from_slice(&profile_len.to_le_bytes());
        bytes.extend_from_slice(&ciphertext_len.to_le_bytes());
        bytes.extend_from_slice(&self.name);
        bytes.extend_from_slice(&self.profile_id);
        bytes.extend_from_slice(&self.nonce);
        bytes.extend_from_slice(&self.ciphertext);
        Ok(bytes)
    }
}

/// Parses the entries region. Every length field is validated against the
/// region it sits in and the sizes this format accepts, so a tampered file is
/// refused instead of misread.
pub(super) fn parse_entries(bytes: &[u8]) -> Result<Vec<RawEntry>, StoreError> {
    let mut entries = Vec::new();
    let mut reader = Reader::new(bytes);

    while reader.offset < bytes.len() {
        let name_len = reader
            .u16()
            .ok_or_else(|| corrupted("the entries region ends inside a record header"))?
            as usize;
        let profile_len = reader
            .u16()
            .ok_or_else(|| corrupted("the entries region ends inside a record header"))?
            as usize;
        let ciphertext_len = reader
            .u32()
            .ok_or_else(|| corrupted("the entries region ends inside a record header"))?
            as usize;

        if name_len == 0 || name_len > MAX_NAME_BYTES {
            return Err(corrupted("a record declares an impossible name length"));
        }
        if profile_len == 0 || profile_len > MAX_NAME_BYTES {
            return Err(corrupted(
                "a record declares an impossible profile id length",
            ));
        }
        // The ciphertext always carries the 16-byte tag on top of the plaintext.
        if !(TAG_LEN..=MAX_SECRET_BYTES + TAG_LEN).contains(&ciphertext_len) {
            return Err(corrupted(
                "a record declares an impossible ciphertext length",
            ));
        }

        let name = reader
            .take(name_len)
            .ok_or_else(|| corrupted("the entries region ends inside a name"))?
            .to_vec();
        let profile_id = reader
            .take(profile_len)
            .ok_or_else(|| corrupted("the entries region ends inside a profile id"))?
            .to_vec();
        let nonce = reader
            .array::<NONCE_LEN>()
            .ok_or_else(|| corrupted("the entries region ends inside a nonce"))?;
        let ciphertext = reader
            .take(ciphertext_len)
            .ok_or_else(|| corrupted("the entries region ends inside a ciphertext"))?
            .to_vec();

        entries.push(RawEntry {
            name,
            profile_id,
            nonce,
            ciphertext,
        });
    }

    Ok(entries)
}

fn corrupted(reason: &str) -> StoreError {
    StoreError::Corrupted {
        reason: reason.to_string(),
    }
}
