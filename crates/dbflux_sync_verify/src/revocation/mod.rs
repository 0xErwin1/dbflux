//! A server's acceptance of an identity entry (README "Identity chain",
//! "Cutoffs").

use dbflux_sync_protocol::{DeviceId, IdentityEntry, IdentityOp, SpaceCutoff};

use crate::{
    Feed, IdentityChain, SpaceChain,
    error::{Error, Subject},
};

impl IdentityChain {
    /// Whether a server accepts `entry` as the next one, without changing the
    /// chain; [`IdentityChain::extend`] applies it afterwards. `spaces` is every
    /// space of the account with its feed, as the server holds them.
    ///
    /// An entry that revokes a device must also leave out no space the device
    /// wrote to, name in every cutoff a space entry and a commit the server has,
    /// and have no write of the device above them.
    pub fn check_server_entry(
        &self,
        entry: &IdentityEntry,
        spaces: &[(&SpaceChain, &Feed)],
    ) -> Result<(), Error> {
        self.clone().extend(entry)?;

        let IdentityOp::RevokeDevice {
            device_id, cutoffs, ..
        } = &entry.op
        else {
            return Ok(());
        };

        for (space, feed) in spaces {
            if space.member() != self.account_id() {
                return Err(Error::OtherAccount {
                    expected: self.account_id(),
                    found: space.member(),
                });
            }
            feed.check_space(space.space_id())?;
        }

        for cutoff in cutoffs {
            check_held(entry.seq, cutoff, spaces)?;
        }

        for (space, feed) in spaces {
            let cutoff = cutoffs
                .iter()
                .find(|cutoff| cutoff.space_id == space.space_id());
            check_writes(entry.seq, *device_id, cutoff, space, feed)?;
        }

        Ok(())
    }
}

/// The cutoff names a space entry and a commit the server has.
fn check_held(
    seq: u64,
    cutoff: &SpaceCutoff,
    spaces: &[(&SpaceChain, &Feed)],
) -> Result<(), Error> {
    let space_id = cutoff.space_id;
    let not_held = |subject, cutoff_seq| Error::CutoffNotHeld {
        seq,
        space_id,
        subject,
        cutoff_seq,
    };
    let (space, feed) = spaces
        .iter()
        .find(|(space, _)| space.space_id() == space_id)
        .ok_or_else(|| not_held(Subject::SpaceEntry, cutoff.last_space_seq))?;

    if space.hash_at(cutoff.last_space_seq) != Some(cutoff.last_space_head) {
        return Err(not_held(Subject::SpaceEntry, cutoff.last_space_seq));
    }

    if feed.hash_at(cutoff.last_feed_seq) != Some(cutoff.last_feed_head) {
        return Err(not_held(Subject::Commit, cutoff.last_feed_seq));
    }

    Ok(())
}

/// The device wrote nothing above the cutoff of the space, and nothing at all
/// without one.
fn check_writes(
    seq: u64,
    device_id: DeviceId,
    cutoff: Option<&SpaceCutoff>,
    space: &SpaceChain,
    feed: &Feed,
) -> Result<(), Error> {
    let space_id = space.space_id();
    let entry_seq = space.last_written_by(&device_id);
    let commit_seq = feed
        .applied()
        .iter()
        .rev()
        .find(|commit| commit.author.device_id == device_id)
        .map(|commit| commit.seq);

    let Some(cutoff) = cutoff else {
        if entry_seq.is_some() || commit_seq.is_some() {
            return Err(Error::RevocationLeavesOutSpace { seq, space_id });
        }
        return Ok(());
    };

    for (subject, written, limit) in [
        (Subject::SpaceEntry, entry_seq, cutoff.last_space_seq),
        (Subject::Commit, commit_seq, cutoff.last_feed_seq),
    ] {
        if let Some(written_seq) = written.filter(|written| *written > limit) {
            return Err(Error::WritesAboveCutoff {
                seq,
                space_id,
                subject,
                written_seq,
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests;
