//! Checks shared by the record feed and the chains.

use crate::{bytes::Hash, error::Error, limits::WIRE_INTEGER_LIMIT};

/// `seq` is at least 1, and `prev` is all zero exactly when `seq` is 1.
pub(crate) fn validate_chain_link(seq: u64, prev: &Hash) -> Result<(), Error> {
    if seq == 0 {
        return Err(Error::SequenceZero);
    }

    check_wire_integer("seq", seq)?;

    match (seq == 1, prev.is_zero()) {
        (true, false) => Err(Error::FirstPrevNotZero),
        (false, true) => Err(Error::PrevZeroAfterFirst),
        _ => Ok(()),
    }
}

/// A pointer into a space chain: at least 1 and below 2^53.
pub(crate) fn check_space_seq(field: &'static str, value: u64) -> Result<(), Error> {
    if value == 0 {
        return Err(Error::SpaceSeqZero { field });
    }

    check_wire_integer(field, value)
}

/// `created_at_ms` lies strictly between -2^53 and 2^53.
pub(crate) fn check_timestamp(field: &'static str, value: i64) -> Result<(), Error> {
    let limit = WIRE_INTEGER_LIMIT as i64;

    if value <= -limit || value >= limit {
        return Err(Error::TimestampOutOfRange { field, value });
    }

    Ok(())
}

pub(crate) fn check_wire_integer(field: &'static str, value: u64) -> Result<(), Error> {
    if value >= WIRE_INTEGER_LIMIT {
        return Err(Error::IntegerOutOfRange { field, value });
    }

    Ok(())
}
