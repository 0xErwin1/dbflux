//! Fixed-size bytes that must not stay in memory.

use std::fmt;

use zeroize::Zeroize;

use crate::{error::Error, random::Entropy};

/// `N` bytes, wiped when dropped. They live on the heap, so moving the value
/// does not copy them.
pub(crate) struct Wiped<const N: usize>(Box<[u8; N]>);

impl<const N: usize> Wiped<N> {
    pub(crate) fn zeroed() -> Self {
        Self(Box::new([0; N]))
    }

    pub(crate) fn random(entropy: &mut impl Entropy) -> Result<Self, Error> {
        let mut wiped = Self::zeroed();
        entropy.fill(wiped.expose_mut())?;
        Ok(wiped)
    }

    pub(crate) fn expose(&self) -> &[u8; N] {
        &self.0
    }

    pub(crate) fn expose_mut(&mut self) -> &mut [u8; N] {
        &mut self.0
    }
}

impl<const N: usize> Drop for Wiped<N> {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl<const N: usize> fmt::Debug for Wiped<N> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Wiped(redacted)")
    }
}
