//! New words: shown once, and some asked back, before anything is made or
//! signed with them. `F` is the flow that goes on then.

use dbflux_sync_crypto::RecoveryPhrase;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::FlowError;

/// How many words are asked back, of 24.
const ASKED: usize = 3;
const WORDS: usize = 24;

/// A flow that holds new words.
pub trait NewWords {
    fn phrase(&self) -> Option<&RecoveryPhrase>;
}

/// The 24 words are on screen. Nothing was made or signed with them.
pub struct ShowWords<F> {
    flow: F,
}

impl<F: NewWords> ShowWords<F> {
    pub(crate) fn new(flow: F) -> Self {
        Self { flow }
    }

    /// The words, to show and for nothing else.
    pub fn words(&self) -> Result<Zeroizing<String>, FlowError> {
        self.flow
            .phrase()
            .map(RecoveryPhrase::words)
            .ok_or(FlowError::NeedsPhrase)
    }

    /// The person wrote them down: they are not shown again.
    pub fn written(self) -> CheckWords<F> {
        CheckWords {
            positions: random_positions(),
            flow: self.flow,
        }
    }
}

/// Some words are asked back.
pub struct CheckWords<F> {
    flow: F,
    positions: [usize; ASKED],
}

/// The words that are not the ones at their positions.
pub struct WrongWords<F> {
    /// Positions, counted from 1.
    pub wrong: Vec<usize>,
    pub check: CheckWords<F>,
}

impl<F: NewWords> CheckWords<F> {
    /// Counted from 1, in order.
    pub fn positions(&self) -> [usize; ASKED] {
        self.positions
    }

    /// The words at [`CheckWords::positions`], in that order.
    pub fn answer(self, words: [&str; ASKED]) -> Result<F, Box<WrongWords<F>>> {
        let phrase = self.flow.phrase().map(RecoveryPhrase::words);
        let wrong: Vec<usize> = self
            .positions
            .iter()
            .zip(words)
            .filter(|(position, word)| {
                let expected = phrase.as_ref().and_then(|phrase| {
                    phrase
                        .split_ascii_whitespace()
                        .nth(position.saturating_sub(1))
                });

                !expected.is_some_and(|expected| word.trim().eq_ignore_ascii_case(expected))
            })
            .map(|(position, _)| *position)
            .collect();

        if wrong.is_empty() {
            Ok(self.flow)
        } else {
            Err(Box::new(WrongWords { wrong, check: self }))
        }
    }
}

/// Three different positions of the 24, in order.
fn random_positions() -> [usize; ASKED] {
    let random = Uuid::new_v4().into_bytes();
    let mut left: Vec<usize> = (1..=WORDS).collect();
    let mut chosen = [0; ASKED];

    for (slot, byte) in chosen.iter_mut().zip(random) {
        let index = usize::from(byte) % left.len();
        *slot = left.swap_remove(index);
    }
    chosen.sort_unstable();

    chosen
}

impl<F> std::fmt::Debug for ShowWords<F> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ShowWords").finish_non_exhaustive()
    }
}

impl<F> std::fmt::Debug for CheckWords<F> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CheckWords").finish_non_exhaustive()
    }
}

impl<F> std::fmt::Debug for WrongWords<F> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WrongWords")
            .field("wrong", &self.wrong)
            .finish_non_exhaustive()
    }
}
