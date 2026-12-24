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

/// Local id of a record, in bytes.
pub const MAX_LOCAL_ID_BYTES: usize = 128;

/// Space cutoffs in one device revocation.
pub const MAX_CUTOFFS_PER_REVOCATION: usize = 256;

/// Wrapped key: 1 KiB.
pub const MAX_WRAPPED_KEY_BYTES: usize = 1024;

/// Origin of a login, in bytes.
pub const MAX_ORIGIN_BYTES: usize = 255;

/// Ciphertext of every enrollment request: two padding blocks and the tag.
pub const ENROLLMENT_REQUEST_CIPHERTEXT_BYTES: usize =
    2 * PADDING_BLOCK_BYTES + CIPHERTEXT_TAG_BYTES;

/// Name a device gives itself, in bytes.
pub const MAX_DEVICE_NAME_BYTES: usize = 64;

/// Ciphertext of an enrollment reply: 64 KiB.
pub const MAX_ENROLLMENT_REPLY_CIPHERTEXT_BYTES: usize = 64 * 1024;

/// Spaces in an enrollment reply.
pub const MAX_SPACES_PER_ENROLLMENT_REPLY: usize = 256;

/// Sequence numbers and versions stay below 2^53 so JSON numbers hold them exactly.
pub const WIRE_INTEGER_LIMIT: u64 = 1 << 53;
