//! Enrollment (README "Enrollment").

mod code;
mod device;

pub use code::{EnrollmentCode, check_code_text};
pub use device::{DeviceName, DeviceSystem};

use std::collections::HashSet;

use crate::{
    bytes::{Ciphertext, Nonce},
    encoding::{Writer, labels},
    error::Error,
    feed::Head,
    identity::DeviceEntry,
    ids::{AccountId, RequestId, SpaceId},
    limits::{
        CIPHERTEXT_TAG_BYTES, ENROLLMENT_REQUEST_CIPHERTEXT_BYTES,
        MAX_ENROLLMENT_REPLY_CIPHERTEXT_BYTES, MAX_SPACES_PER_ENROLLMENT_REPLY,
    },
    suite::Suite,
};

/// Which of the two messages of an enrollment: each has its own key and label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrollmentKind {
    Request,
    Reply,
}

impl EnrollmentKind {
    fn label(self) -> &'static str {
        match self {
            EnrollmentKind::Request => labels::ENROLL_REQUEST,
            EnrollmentKind::Reply => labels::ENROLL_REPLY,
        }
    }

    /// The HKDF `info` of the key that seals this message.
    pub fn key_info(self) -> Result<Vec<u8>, Error> {
        Ok(Writer::new(self.label())?.finish())
    }

    /// The associated data this message is sealed with.
    pub fn associated_data(self, suite: Suite, request_id: &RequestId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(self.label())?;
        writer.u8(suite.id());
        writer.uuid(request_id.as_uuid());
        Ok(writer.finish())
    }
}

/// The HKDF `info` of the request id.
pub fn request_id_info() -> Result<Vec<u8>, Error> {
    Ok(Writer::new(labels::ENROLL_ID)?.finish())
}

object_struct! {
    /// A request or a reply as the server holds it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SealedEnrollment {
        pub suite: Suite,
        pub request_id: RequestId,
        pub nonce: Nonce,
        pub ciphertext: Ciphertext,
    }
}

impl SealedEnrollment {
    /// The length of the ciphertext follows the rule of `kind`, which the
    /// reader knows from where it fetched the message.
    pub fn validate(&self, kind: EnrollmentKind) -> Result<(), Error> {
        let len = self.ciphertext.len();

        match kind {
            EnrollmentKind::Request => check_request_length(len),
            EnrollmentKind::Reply => check_reply_length(len),
        }
    }

    pub fn associated_data(&self, kind: EnrollmentKind) -> Result<Vec<u8>, Error> {
        kind.associated_data(self.suite, &self.request_id)
    }
}

/// A request is padded to one size, so its length says nothing about the name.
fn check_request_length(len: usize) -> Result<(), Error> {
    if len != ENROLLMENT_REQUEST_CIPHERTEXT_BYTES {
        return Err(Error::WrongLength {
            what: "enrollment request ciphertext",
            expected: ENROLLMENT_REQUEST_CIPHERTEXT_BYTES,
            actual: len,
        });
    }

    Ok(())
}

fn check_reply_length(len: usize) -> Result<(), Error> {
    let limit = MAX_ENROLLMENT_REPLY_CIPHERTEXT_BYTES;

    if len > limit {
        return Err(Error::CiphertextTooLarge { len, limit });
    }

    if len <= CIPHERTEXT_TAG_BYTES {
        return Err(Error::EnrollmentCiphertextTooShort { len });
    }

    Ok(())
}

object_struct! {
    /// The JSON of a request. Its name and system are claims of the device.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct EnrollmentRequest {
        pub device: DeviceEntry,
        pub name: DeviceName,
        pub system: DeviceSystem,
    }
}

object_struct! {
    /// The heads of one space.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SpaceHeads {
        pub space_id: SpaceId,
        pub space_head: Head,
        pub feed_head: Head,
    }
}

impl SpaceHeads {
    /// The space exists, so its chain has an entry; its feed may be empty.
    pub fn validate(&self) -> Result<(), Error> {
        check_chain_head("space_head", &self.space_head)?;
        self.feed_head.validate()
    }
}

object_struct! {
    /// The plaintext of a reply.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct EnrollmentReply {
        pub account_id: AccountId,
        pub identity_head: Head,
        pub spaces: Vec<SpaceHeads>,
    }
}

impl EnrollmentReply {
    /// The canonical input of the account check code (README "Check codes"):
    /// the whole reply, with its spaces in the order of their ids. A reply that
    /// is not valid has none.
    pub fn check_input(&self) -> Result<Vec<u8>, Error> {
        self.validate()?;

        let mut spaces: Vec<&SpaceHeads> = self.spaces.iter().collect();
        spaces.sort_by_key(|space| space.space_id.as_uuid().as_bytes());

        let mut writer = Writer::new(labels::CHECK_ACCOUNT)?;
        writer.uuid(self.account_id.as_uuid());
        write_head(&mut writer, &self.identity_head);
        writer.list_count(spaces.len())?;

        for space in spaces {
            writer.uuid(space.space_id.as_uuid());
            write_head(&mut writer, &space.space_head);
            write_head(&mut writer, &space.feed_head);
        }

        Ok(writer.finish())
    }

    /// Shape only; whether the heads match what the server shows needs the chains.
    pub fn validate(&self) -> Result<(), Error> {
        check_chain_head("identity_head", &self.identity_head)?;

        if self.spaces.len() > MAX_SPACES_PER_ENROLLMENT_REPLY {
            return Err(Error::TooManySpaces {
                count: self.spaces.len(),
                limit: MAX_SPACES_PER_ENROLLMENT_REPLY,
            });
        }

        let mut seen = HashSet::new();

        for space in &self.spaces {
            space.validate()?;

            if !seen.insert(space.space_id) {
                return Err(Error::DuplicateSpaceHeads {
                    space_id: *space.space_id.as_uuid(),
                });
            }
        }

        Ok(())
    }
}

fn write_head(writer: &mut Writer, head: &Head) {
    writer.u64(head.seq);
    writer.fixed(head.hash.as_bytes());
}

/// The head of a chain that has at least one entry.
fn check_chain_head(field: &'static str, head: &Head) -> Result<(), Error> {
    if head.seq == 0 {
        return Err(Error::HeadSeqZero { field });
    }

    head.validate()
}

#[cfg(test)]
mod tests;
