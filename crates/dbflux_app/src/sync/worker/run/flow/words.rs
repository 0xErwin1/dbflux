//! The 24 words are replaced.

use dbflux_sync_client::{
    FlowError,
    flow::{
        change::{self, Changing, LoseKeys, Pending, Start},
        create::{CheckWords, ShowWords, WrongWords},
    },
};

use super::{Advanced, At, Outcome, failed, is_over, refused};
use crate::sync::worker::{
    answer::{Reason, Refused},
    request::{RequestId, Secret},
    run::Runner,
    state::FlowStep,
};

impl Runner {
    pub(super) fn change_words(
        &mut self,
        id: RequestId,
        words: &Secret,
        seen_by_others: bool,
    ) -> Outcome {
        self.ready_account()?;
        let Some(account) = &mut self.account else {
            return Err(failed(Reason::TryAgain));
        };
        let start = change::start(
            account.host.clone(),
            words.expose(),
            seen_by_others,
            &mut account.replica,
            &mut account.session,
        )
        .map_err(|error| self.flow_failed(&error))?;

        let (at, outcome) = match start {
            Start::Ready(shown) => self.show_new_words(id, shown),
            Start::KeysNotHeld(lose) => {
                self.show(id, FlowStep::LoseKeys(lose.keys().len()));
                (Some(At::ChangeKeys(Box::new(lose))), Ok(()))
            }
            Start::Running => return Err(refused(Refused::FlowOpen)),
        };
        self.keep(id, at);

        outcome
    }

    fn show_new_words(&mut self, id: RequestId, shown: ShowWords<Changing>) -> Advanced {
        match shown.words() {
            Ok(words) => {
                self.show(id, FlowStep::Words(words.into()));
                (Some(At::ChangeShown(shown)), Ok(()))
            }
            Err(error) => (None, Err(self.flow_failed(&error))),
        }
    }

    pub(super) fn give_up_before_the_words(&mut self, id: RequestId, lose: LoseKeys) -> Advanced {
        self.show_new_words(id, lose.give_up())
    }

    pub(super) fn new_words_written(
        &mut self,
        id: RequestId,
        shown: ShowWords<Changing>,
    ) -> Advanced {
        let check = shown.written();
        self.show(id, FlowStep::AskWords(check.positions()));

        (Some(At::ChangeAsked(check)), Ok(()))
    }

    pub(super) fn new_words_answered(
        &mut self,
        id: RequestId,
        check: CheckWords<Changing>,
        words: &[Secret; 3],
    ) -> Advanced {
        match check.answer([words[0].expose(), words[1].expose(), words[2].expose()]) {
            Ok(changing) => self.run_change(id, Box::new(changing)),
            Err(refusal) => {
                let WrongWords { wrong, check } = *refusal;
                (
                    Some(At::ChangeAsked(check)),
                    Err(failed(Reason::WrongWords(wrong))),
                )
            }
        }
    }

    /// Sends the change. Once the chain says which words are in force it is
    /// told and forgotten.
    pub(super) fn run_change(&mut self, id: RequestId, mut changing: Box<Changing>) -> Advanced {
        if let Err(answer) = self.account_again() {
            return (Some(At::Changing(changing)), Err(answer));
        }
        let Some(account) = &mut self.account else {
            let answer = failed(Reason::TryAgain);
            return (Some(At::Changing(changing)), Err(answer));
        };

        match changing.run(&mut account.replica, &mut account.session) {
            Ok(changed) => {
                self.show(id, FlowStep::WordsOutcome(changed.words));
                let closed = changing.close().map_err(|error| self.flow_failed(&error));

                (None, closed)
            }
            Err(error) => {
                let step = match &error {
                    FlowError::KeysNotHeld(keys) => FlowStep::LoseKeys(keys.len()),
                    _ => FlowStep::Working,
                };
                let answer = self.flow_failed(&error);
                if is_over(&error) {
                    return (None, Err(answer));
                }
                self.show(id, step);
                (Some(At::Changing(changing)), Err(answer))
            }
        }
    }

    pub(super) fn continue_change(&mut self, id: RequestId) -> Outcome {
        self.account_again()?;
        let Some(account) = &self.account else {
            return Err(failed(Reason::TryAgain));
        };
        let host = account.host.clone();
        let changing = match change::resumed(host).map_err(|error| self.flow_failed(&error))? {
            Pending::Change(changing) => changing,
            Pending::Nothing | Pending::Running => return Err(refused(Refused::NotNow)),
        };
        let (at, outcome) = self.run_change(id, changing);
        self.keep(id, at);

        outcome
    }
}
