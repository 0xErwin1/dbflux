//! Chains read page by page, each page verified before the next is asked for,
//! so that junk costs one page and not the chain it claims.

use super::{
    PullError,
    budget::{Meter, Weighed},
};
use crate::{
    client::PAGE_ITEMS,
    copy::Chain,
    error::{ApiError, ServerFault},
};

/// One page of the messages above `after`, none above `to`. What a server gives
/// above `to` was written since the heads and waits for the next pull.
pub(super) fn next_page<T: Weighed>(
    meter: &mut Meter,
    chain: Chain,
    after: u64,
    to: u64,
    fetch: impl FnOnce(u64) -> Result<Vec<T>, ApiError>,
) -> Result<Vec<T>, PullError> {
    meter.ask().map_err(PullError::OverBudget)?;
    let mut page = fetch(after)?;

    if page.len() > PAGE_ITEMS {
        return Err(ApiError::Server(ServerFault::Unexpected).into());
    }

    page.truncate(usize::try_from(to.saturating_sub(after)).unwrap_or(usize::MAX));

    if !(after + 1..)
        .zip(&page)
        .all(|(seq, message)| message.seq() == seq)
    {
        return Err(PullError::Contradiction(chain));
    }

    meter.hold(&page).map_err(PullError::OverBudget)?;
    Ok(page)
}

/// The messages from `from` up to the head at `to`, each page given to `accept`.
pub(super) fn read_pages<T: Weighed>(
    meter: &mut Meter,
    chain: Chain,
    from: u64,
    to: u64,
    mut fetch: impl FnMut(u64) -> Result<Vec<T>, ApiError>,
    mut accept: impl FnMut(&[T]) -> Result<(), PullError>,
) -> Result<Vec<T>, PullError> {
    let mut read = Vec::new();
    let mut at = from;

    while at < to {
        let page = next_page(meter, chain, at, to, &mut fetch)?;

        if page.is_empty() {
            return Err(PullError::Behind(chain));
        }

        accept(&page)?;
        at += page.len() as u64;
        read.extend(page);
    }

    Ok(read)
}
