//! H10 to H12: turning a kind on or off.

use dbflux_storage::{KindChoice, SyncCollection};
use dbflux_sync_client::{
    ApiError, CopyStore, FlowError,
    records::{Change, NotSent, Outgoing, Why},
};

use super::{Choice, ChoiceError};
use crate::body::{Body, PREFERENCES, PREFERENCES_ID};
use crate::choice::{KindPreference, Preferences};
use crate::round::{
    PASSES, Run, again_for_keys,
    delete::left_to_delete,
    header,
    pull::Pulled,
    saved::{SavedChoice, SavedCommit},
};

/// What the account's choice is to become.
enum Next {
    Done,
    Write(Preferences),
}

impl<S: CopyStore> Run<'_, S> {
    /// Builds the new choice on the one the account has, and builds again when
    /// the account moved.
    pub(super) fn set(
        &mut self,
        collection: SyncCollection,
        choice: Choice,
    ) -> Result<(), ChoiceError> {
        // Ending a deletion asks the server nothing, so a full space or a
        // choice that cannot be read does not keep the person from it.
        if choice == Choice::Off && self.end_deletion(collection)? {
            return Ok(());
        }
        self.find_choice()?;

        for _ in 0..PASSES {
            let account = self.current_choice()?;
            // The deletion may only now be known to be stored.
            if choice == Choice::Off && self.end_deletion(collection)? {
                return Ok(());
            }
            // What is chosen next is built on this version and on no other,
            // whatever is followed before it is sent.
            let built_on = self.choice_version;
            let chosen = match self.next_choice(account, collection, choice)? {
                Next::Write(chosen) => chosen,
                // An earlier choice of this device, whose answer was lost,
                // could still be stored and undo this one. Writing what the
                // account says already takes its place in the feed.
                Next::Done if self.choice_may_be_open()? => account,
                Next::Done => return Ok(()),
            };
            // A device deletes what it has read, so it reads all there is
            // before the choice takes its place in the feed.
            let deletes = choice == Choice::OffAndDelete;
            if deletes && !matches!(self.pull()?, Pulled::Head) {
                return Err(ChoiceError::NotCaughtUp);
            }
            if self.send_choice(chosen, built_on, deletes)? {
                return Ok(());
            }
        }

        Err(ChoiceError::ChangedElsewhere)
    }

    /// Turns a kind that is being deleted off here, and leaves the rest of it
    /// on the server. `false` if it is not being deleted.
    fn end_deletion(&mut self, collection: SyncCollection) -> Result<bool, ChoiceError> {
        if !self.deleting()?.contains(&collection) {
            return Ok(false);
        }
        self.round.left_on_server = left_to_delete(self.tracking, collection)?;
        let off = KindChoice::Disable { collection };
        self.tracking
            .choose(&self.space_id.to_string(), &[off], None)?;

        Ok(true)
    }

    /// The choice the account has now, after this device followed it.
    pub(super) fn current_choice(&mut self) -> Result<Preferences, ChoiceError> {
        self.ask_choice()?;
        if !self.choice_understood {
            return Err(self.why_not_understood());
        }

        Ok(self.account.unwrap_or_default())
    }

    fn next_choice(
        &mut self,
        mut account: Preferences,
        collection: SyncCollection,
        choice: Choice,
    ) -> Result<Next, ChoiceError> {
        let theirs = account.of(collection);
        let here = self
            .tracking
            .enabled()?
            .into_iter()
            .find(|kind| kind.collection == collection);
        let next = |on, generation| KindPreference { on, generation };
        let chosen = match choice {
            Choice::On if theirs.on => return Ok(Next::Done),
            Choice::On => next(true, theirs.generation + 1),
            Choice::Off if !theirs.on => return Ok(Next::Done),
            Choice::Off => next(false, theirs.generation),
            Choice::OffAndDelete => match here {
                None => return Err(ChoiceError::NotSyncedHere(collection)),
                // It is being deleted already.
                Some(_) if !theirs.on => return Ok(Next::Done),
                Some(_) => next(false, theirs.generation + 1),
            },
        };
        match collection {
            SyncCollection::SavedSqlQuery => account.saved_sql_query = chosen,
            SyncCollection::Snippet => account.snippet = chosen,
        }
        // A counter past its limit would make a choice that nobody reads.
        if !account.has_valid_counters() {
            return Err(ChoiceError::CounterAtLimit(collection));
        }

        Ok(Next::Write(account))
    }

    /// Sends the choice as a commit of its own, saved before it is sent, over
    /// the version it was built on. `false` if the account moved and it has to
    /// be built again.
    pub(super) fn send_choice(
        &mut self,
        chosen: Preferences,
        built_on: u64,
        deletes: bool,
    ) -> Result<bool, ChoiceError> {
        let body = Body::Preferences(chosen);
        let changes = [Change {
            header: header(PREFERENCES, PREFERENCES_ID)?,
            body: Some(body.encode()?),
            base: built_on,
        }];
        let prepared =
            again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
        self.settle()?;
        if self.choice_moved() || (deletes && self.feed_grew()) {
            return Ok(false);
        }
        match prepared.refused.first() {
            None => {}
            Some((_, NotSent::Conflict { .. }))
            | Some((_, NotSent::Unreadable(Why::WrittenMeanwhile))) => return Ok(false),
            Some((_, NotSent::NewerFormat)) => return Err(ChoiceError::Newer),
            Some(_) => return Err(ChoiceError::Unreadable),
        }
        let Some(commit) = prepared.commit else {
            return Ok(false);
        };
        self.save_choice(&commit, &body)?;

        match self.records.send(commit, self.replica, self.session) {
            Ok(_) => {
                self.settle()?;
                Ok(true)
            }
            Err(FlowError::Api(ApiError::PullFirst { .. })) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// With every kind off there are no tables to save it in: it is then found
    /// in the feed by what it says.
    fn save_choice(&mut self, commit: &Outgoing, body: &Body) -> Result<(), ChoiceError> {
        if self.tracking.enabled()?.is_empty() {
            return Ok(());
        }
        let version = commit
            .pending()
            .records()
            .first()
            .map_or(0, |record| record.version);
        let text = serde_json::to_string(&SavedCommit {
            pending: commit.pending().clone(),
            preferences: Some(SavedChoice {
                version: i64::try_from(version).unwrap_or(i64::MAX),
                digest: body.digest()?,
                body: String::from_utf8_lossy(&body.encode()?).into_owned(),
            }),
        })?;
        self.make_room()?;
        self.tracking.save_sent(&text, &[])?;

        Ok(())
    }
}
