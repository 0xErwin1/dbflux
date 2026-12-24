//! Who wrote a message (README "Authors").

use crate::{
    bytes::Hash,
    encoding::Writer,
    error::Error,
    ids::{AccountId, DeviceId},
    validate::check_wire_integer,
};

object_struct! {
    /// A device and the point of its account's identity chain it wrote from.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Author {
        pub account_id: AccountId,
        pub device_id: DeviceId,
        pub identity_seq: u64,
        /// Hash of the identity entry at `identity_seq`.
        pub identity_head: Hash,
    }
}

impl Author {
    /// Shape only; whether the device was active needs the identity chain.
    pub fn validate(&self) -> Result<(), Error> {
        if self.identity_seq == 0 {
            return Err(Error::IdentitySeqZero);
        }

        check_wire_integer("identity_seq", self.identity_seq)
    }

    pub(crate) fn write(&self, writer: &mut Writer) {
        writer.uuid(self.account_id.as_uuid());
        writer.uuid(self.device_id.as_uuid());
        writer.u64(self.identity_seq);
        writer.fixed(self.identity_head.as_bytes());
    }
}

#[cfg(test)]
mod tests;
