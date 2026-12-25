//! How large each answer may be, from the limits of the protocol and the page
//! size of the API.

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

/// Entries and commits come in pages of at most this many.
pub(crate) const PAGE_ITEMS: usize = 100;

/// A revocation with a cutoff for each of 256 spaces is about 70 KiB.
pub(crate) const IDENTITY_PAGE: usize = PAGE_ITEMS * 96 * KIB;
pub(crate) const SPACE_PAGE: usize = PAGE_ITEMS * 4 * KIB;
/// A commit of 256 record refs is about 40 KiB.
pub(crate) const COMMIT_PAGE: usize = PAGE_ITEMS * 48 * KIB;
/// The heads of 256 spaces.
pub(crate) const HEADS: usize = 256 * KIB;
/// Active devices: an identity chain adds at most 1 000.
pub(crate) const DEVICES: usize = 256 * KIB;
/// Wraps come in pages of at most this many.
pub(crate) const WRAPS_PAGE_ITEMS: usize = 1000;
pub(crate) const KEY_WRAPS: usize = 16 * MIB;
/// The server answers at most 16 MiB of envelopes.
pub(crate) const ENVELOPES: usize = 16 * MIB + 64 * KIB;
/// A ciphertext of 64 KiB in base64.
pub(crate) const ENROLLMENT_REPLY: usize = 96 * KIB;
/// Ids, a challenge, a token, or a sealed request of 528 bytes.
pub(crate) const SMALL: usize = 4 * KIB;
/// `recovery_keys_missing` lists keys of up to 256 spaces.
pub(crate) const ERROR: usize = MIB;
/// The envelopes of one push: the server takes a body of 16 MiB, and the commit
/// with its 256 refs is under 64 KiB of it.
pub(crate) const PUSH_ENVELOPES: usize = 16 * MIB - 64 * KIB;
