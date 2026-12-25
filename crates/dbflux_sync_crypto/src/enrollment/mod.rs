//! The two sealed messages of an enrollment (README "Enrollment").

use std::fmt;

use dbflux_sync_protocol::{
    Ciphertext, EnrollmentCode, EnrollmentKind, EnrollmentReply, EnrollmentRequest, RequestId,
    SealedEnrollment, Suite,
    enrollment::request_id_info,
    limits::{
        CIPHERTEXT_TAG_BYTES, ENROLLMENT_REQUEST_CIPHERTEXT_BYTES,
        MAX_ENROLLMENT_REPLY_CIPHERTEXT_BYTES,
    },
};
use uuid::Builder;
use zeroize::Zeroizing;

use crate::{
    aead::{self, fresh_nonce},
    error::Error,
    kdf::derive_key,
    layout::{LENGTH_BYTES, join_fields, split_fields, write_json},
    random::{Entropy, OsEntropy},
    wiped::Wiped,
};

const REQUEST_PLAINTEXT_BYTES: usize = ENROLLMENT_REQUEST_CIPHERTEXT_BYTES - CIPHERTEXT_TAG_BYTES;
const REPLY_PLAINTEXT_BYTES: usize = MAX_ENROLLMENT_REPLY_CIPHERTEXT_BYTES - CIPHERTEXT_TAG_BYTES;

/// A new random code, shown by the new device.
pub fn generate_enrollment_code() -> Result<EnrollmentCode, Error> {
    generate_enrollment_code_with(&mut OsEntropy)
}

pub(crate) fn generate_enrollment_code_with(
    entropy: &mut impl Entropy,
) -> Result<EnrollmentCode, Error> {
    let mut bytes = Zeroizing::new([0; 16]);
    entropy.fill(bytes.as_mut_slice())?;

    Ok(EnrollmentCode::from_bytes(*bytes))
}

/// What both devices derive from a code.
pub struct EnrollmentKeys {
    request_id: RequestId,
    request_key: Wiped<32>,
    reply_key: Wiped<32>,
}

impl EnrollmentKeys {
    pub fn from_code(code: &EnrollmentCode) -> Result<Self, Error> {
        let derive = |info: Vec<u8>| derive_key(code.as_bytes(), &info);
        let id_bytes = derive(request_id_info()?)?;
        let (id_bytes, _) = id_bytes
            .expose()
            .split_first_chunk::<16>()
            .ok_or(Error::Derivation)?;

        Ok(Self {
            request_id: RequestId::new(Builder::from_custom_bytes(*id_bytes).into_uuid()),
            request_key: derive(EnrollmentKind::Request.key_info()?)?,
            reply_key: derive(EnrollmentKind::Reply.key_info()?)?,
        })
    }

    /// Under which id the server holds the request and the reply.
    pub fn request_id(&self) -> RequestId {
        self.request_id
    }

    pub fn seal_request(&self, request: &EnrollmentRequest) -> Result<SealedEnrollment, Error> {
        let mut json = Zeroizing::new([0; REQUEST_PLAINTEXT_BYTES - LENGTH_BYTES]);
        let json = write_json(request, json.as_mut_slice()).ok_or(Error::EnrollmentMessage)?;
        let plaintext =
            join_fields(&[json], REQUEST_PLAINTEXT_BYTES).ok_or(Error::EnrollmentMessage)?;

        self.seal(EnrollmentKind::Request, plaintext)
    }

    pub fn open_request(&self, sealed: &SealedEnrollment) -> Result<EnrollmentRequest, Error> {
        let plaintext = self.open(EnrollmentKind::Request, sealed)?;
        let ([json], _) = split_fields::<1>(&plaintext).ok_or(Error::EnrollmentMessage)?;

        serde_json::from_slice(json).map_err(|_| Error::EnrollmentMessage)
    }

    pub fn seal_reply(&self, reply: &EnrollmentReply) -> Result<SealedEnrollment, Error> {
        reply.validate().map_err(|_| Error::EnrollmentMessage)?;

        let mut buffer = Zeroizing::new(vec![0; REPLY_PLAINTEXT_BYTES]);
        let json = write_json(reply, &mut buffer).ok_or(Error::EnrollmentMessage)?;

        self.seal(EnrollmentKind::Reply, Zeroizing::new(json.to_vec()))
    }

    /// Whether the heads of the reply match what the server shows is for
    /// `dbflux_sync_verify::verify_join`.
    pub fn open_reply(&self, sealed: &SealedEnrollment) -> Result<EnrollmentReply, Error> {
        let plaintext = self.open(EnrollmentKind::Reply, sealed)?;
        let reply: EnrollmentReply =
            serde_json::from_slice(&plaintext).map_err(|_| Error::EnrollmentMessage)?;
        reply.validate().map_err(|_| Error::EnrollmentMessage)?;

        Ok(reply)
    }

    fn sealing_key(&self, kind: EnrollmentKind) -> &Wiped<32> {
        match kind {
            EnrollmentKind::Request => &self.request_key,
            EnrollmentKind::Reply => &self.reply_key,
        }
    }

    fn seal(
        &self,
        kind: EnrollmentKind,
        mut plaintext: Zeroizing<Vec<u8>>,
    ) -> Result<SealedEnrollment, Error> {
        let nonce = fresh_nonce(&mut OsEntropy)?;
        let associated_data = kind.associated_data(Suite::V1, &self.request_id)?;
        aead::seal(
            self.sealing_key(kind),
            &nonce,
            &associated_data,
            &mut plaintext,
        )?;

        Ok(SealedEnrollment {
            suite: Suite::V1,
            request_id: self.request_id,
            nonce,
            ciphertext: Ciphertext::new(std::mem::take(&mut *plaintext)),
        })
    }

    fn open(
        &self,
        kind: EnrollmentKind,
        sealed: &SealedEnrollment,
    ) -> Result<Zeroizing<Vec<u8>>, Error> {
        sealed.validate(kind)?;

        if sealed.request_id != self.request_id {
            return Err(Error::RequestIdMismatch);
        }

        aead::open(
            self.sealing_key(kind),
            &sealed.nonce,
            &sealed.associated_data(kind)?,
            sealed.ciphertext.as_bytes(),
        )
    }
}

impl fmt::Debug for EnrollmentKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EnrollmentKeys(redacted)")
    }
}

#[cfg(test)]
mod tests;
