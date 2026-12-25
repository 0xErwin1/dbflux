use super::{Entropy, OsEntropy};
use crate::error::Error;

/// Hands out the given bytes in order and fails once they run out.
pub(crate) struct Script(Vec<u8>);

impl Script {
    pub(crate) fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub(crate) fn remaining(&self) -> usize {
        self.0.len()
    }
}

impl Entropy for Script {
    fn fill(&mut self, buffer: &mut [u8]) -> Result<(), Error> {
        if buffer.len() > self.0.len() {
            return Err(Error::Randomness);
        }

        let rest = self.0.split_off(buffer.len());
        buffer.copy_from_slice(&self.0);
        self.0 = rest;
        Ok(())
    }
}

#[test]
fn the_operating_system_fills_the_buffer() {
    let mut first = [0; 32];
    let mut second = [0; 32];
    OsEntropy.fill(&mut first).unwrap();
    OsEntropy.fill(&mut second).unwrap();

    assert_ne!(first, [0; 32]);
    assert_ne!(first, second);
}
