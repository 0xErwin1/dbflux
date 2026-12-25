//! The only source of randomness: the operating system.

use crate::error::Error;

/// Crate-private, so no other crate can replace the source.
pub(crate) trait Entropy {
    fn fill(&mut self, buffer: &mut [u8]) -> Result<(), Error>;
}

pub(crate) struct OsEntropy;

impl Entropy for OsEntropy {
    fn fill(&mut self, buffer: &mut [u8]) -> Result<(), Error> {
        getrandom::fill(buffer).map_err(|_| Error::Randomness)
    }
}

#[cfg(test)]
pub(crate) mod tests;
