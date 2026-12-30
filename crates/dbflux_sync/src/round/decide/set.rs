//! H10 to H12: turning a kind on or off.

use dbflux_storage::{KindChoice, SyncCollection};
use dbflux_sync_client::{
    ApiError, CopyStore, FlowError,
    records::{Change, NotSent, Outgoing, Why},
};

use super::{Choice, ChoiceError};
use crate::body::{Body, PREFERENCES};
use crate::choice::{
    Choices, KindPreference, Preferences, is_shared, kind_of_record_id, record_id_for_kind,
};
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
    Write { record_id: String, body: Body },
}

impl<S: CopyStore> Run<'_, S> {
    /// Builds the new choice on the one the account has, and builds again when
    /// the account moved.
    pub(super) fn set(
        &mut self,
        collection: SyncCollection,
        choice: Choice,
    ) -> Result<(), ChoiceError> {
        self.set_kind_named(collection.name(), Some(collection), choice)
    }

    pub(super) fn set_kind_named(
        &mut self,
        kind: &str,
        collection: Option<SyncCollection>,
        choice: Choice,
    ) -> Result<(), ChoiceError> {
        // Ending a deletion asks the server nothing, so a full space or a
        // choice that cannot be read does not keep the person from it.
        if choice == Choice::Off
            && let Some(collection) = collection
            && self.end_deletion(collection)?
        {
            return Ok(());
        }
        self.find_choice()?;

        for _ in 0..PASSES {
            let account = self.current_choice()?;
            // The deletion may only now be known to be stored.
            if choice == Choice::Off
                && let Some(collection) = collection
                && self.end_deletion(collection)?
            {
                return Ok(());
            }
            // What is chosen next is built on this version and on no other,
            // whatever is followed before it is sent.
            let record_id = record_id_for_kind(kind);
            let built_on = self.choice_version_of(&record_id);
            let mut next_account = account.clone();
            let (record_id, body) =
                match self.next_choice(&mut next_account, kind, collection, choice)? {
                    Next::Write { record_id, body } => (record_id, body),
                    // An earlier choice of this device, whose answer was lost,
                    // could still be stored and undo this one. Writing what the
                    // account says already takes its place in the feed.
                    Next::Done if self.choice_may_be_open()? => {
                        let record_id = record_id_for_kind(kind);
                        let body = choice_body(kind, &account);
                        (record_id, body)
                    }
                    Next::Done => return Ok(()),
                };
            // A device deletes what it has read, so it reads all there is
            // before the choice takes its place in the feed.
            let deletes = choice == Choice::OffAndDelete;
            if deletes && !matches!(self.pull()?, Pulled::Head) {
                return Err(ChoiceError::NotCaughtUp);
            }
            if self.send_choice_record(&record_id, &body, built_on, deletes)? {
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
    pub(super) fn current_choice(&mut self) -> Result<Choices, ChoiceError> {
        self.ask_choice()?;
        if !self.choice_understood {
            return Err(self.why_not_understood());
        }

        Ok(self.account.clone())
    }

    fn choice_version_of(&self, record_id: &str) -> u64 {
        if record_id == crate::body::PREFERENCES_ID {
            return self.choice_version;
        }
        kind_of_record_id(record_id)
            .and_then(|kind| self.own_choice_versions.get(kind).copied())
            .unwrap_or(0)
    }

    fn next_choice(
        &self,
        account: &mut Choices,
        kind: &str,
        collection: Option<SyncCollection>,
        choice: Choice,
    ) -> Result<Next, ChoiceError> {
        let theirs = account.of_kind(kind);
        let here = match collection {
            Some(collection) => self
                .tracking
                .enabled()?
                .into_iter()
                .find(|enabled| enabled.collection == collection),
            None => None,
        };
        let next = |on, generation| KindPreference { on, generation };
        let chosen = match choice {
            Choice::On if theirs.on => return Ok(Next::Done),
            Choice::On => next(true, theirs.generation + 1),
            Choice::Off if !theirs.on => return Ok(Next::Done),
            Choice::Off => next(false, theirs.generation),
            Choice::OffAndDelete => match here {
                None => {
                    return Err(match collection {
                        Some(collection) => ChoiceError::NotSyncedHere(collection),
                        None => ChoiceError::ChangedElsewhere,
                    });
                }
                // It is being deleted already.
                Some(_) if !theirs.on => return Ok(Next::Done),
                Some(_) => next(false, theirs.generation + 1),
            },
        };
        account.set_kind(kind, chosen);
        // A counter past its limit would make a choice that nobody reads.
        if !chosen.has_valid_counter() {
            return Err(ChoiceError::CounterAtLimit(
                collection.unwrap_or(SyncCollection::SavedSqlQuery),
            ));
        }
        let record_id = record_id_for_kind(kind);
        let body = choice_body(kind, account);

        Ok(Next::Write { record_id, body })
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
        self.send_choice_record(crate::body::PREFERENCES_ID, &body, built_on, deletes)
    }

    fn send_choice_record(
        &mut self,
        record_id: &str,
        body: &Body,
        built_on: u64,
        deletes: bool,
    ) -> Result<bool, ChoiceError> {
        let changes = [Change {
            header: header(PREFERENCES, record_id)?,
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
        self.save_choice(&commit, body, record_id)?;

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
    fn save_choice(
        &mut self,
        commit: &Outgoing,
        body: &Body,
        record_id: &str,
    ) -> Result<(), ChoiceError> {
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
                record_id: record_id.to_string(),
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

fn choice_body(kind: &str, account: &Choices) -> Body {
    if is_shared(kind) {
        Body::Preferences(account.legacy())
    } else {
        Body::KindChoice {
            kind: kind.to_string(),
            choice: account.of_kind(kind),
        }
    }
}
