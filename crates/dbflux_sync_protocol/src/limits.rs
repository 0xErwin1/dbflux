//! Limits from the README "Limits" table.

/// Ciphertext of one record: 1 MiB.
pub const MAX_CIPHERTEXT_BYTES: usize = 1024 * 1024;

/// Authentication tag appended to every sealed body.
pub const CIPHERTEXT_TAG_BYTES: usize = 16;

/// Plaintext is padded to a multiple of this many bytes before sealing.
pub const PADDING_BLOCK_BYTES: usize = 256;

/// Records in one commit.
pub const MAX_RECORDS_PER_COMMIT: usize = 256;

/// Collection name, in bytes.
pub const MAX_COLLECTION_NAME_BYTES: usize = 64;

/// Wrapped key: 1 KiB.
pub const MAX_WRAPPED_KEY_BYTES: usize = 1024;

/// Sequence numbers and versions stay below 2^53 so JSON numbers hold them exactly.
pub const WIRE_INTEGER_LIMIT: u64 = 1 << 53;
