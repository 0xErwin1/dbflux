//! Follows one connected session's pushed events for the link: forwards them
//! on the link's own stream, which outlives the session, and keeps the
//! machine's store status up to date.

use std::sync::Arc;

use dbflux_ipc::daemon_socket::{OperatorCapability, OperatorEvent, OperatorOp};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::client::OperatorClient;
use crate::events::LinkEvent;
use crate::unlock::StoreView;

pub(super) fn spawn(
    client: Arc<OperatorClient>,
    events: broadcast::Sender<LinkEvent>,
    store: Arc<watch::Sender<Option<StoreView>>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Subscribed before anything is asked, so no event falls between the
        // status read and the first frame.
        let mut frames = client.events();
        events.send(LinkEvent::Resync).ok();
        read_store(&client, &store).await;

        loop {
            match frames.recv().await {
                Ok(frame) => {
                    let store_changed =
                        matches!(frame.event, OperatorEvent::StoreStatusChanged { .. });
                    let applied = store.send_if_modified(|current| match current {
                        Some(view) => view.apply(&frame.event),
                        None => false,
                    });
                    if store_changed && !applied && store.borrow().is_none() {
                        read_store(&client, &store).await;
                    }
                    events.send(LinkEvent::Frame(frame)).ok();
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    events.send(LinkEvent::Resync).ok();
                    read_store(&client, &store).await;
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    })
}

/// How long a status read may hold a request slot. A machine that does not
/// answer in this time is the keepalive's to judge: a read waiting beside its
/// probe would make a silent connection look busy.
const STATUS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn read_store(client: &OperatorClient, store: &watch::Sender<Option<StoreView>>) {
    if !client.supports(OperatorCapability::StoreStatus) {
        return;
    }
    match tokio::time::timeout(STATUS_TIMEOUT, client.request(OperatorOp::StoreStatus)).await {
        Ok(Ok(reply)) => {
            if let Some(view) = StoreView::from_reply(&reply) {
                store.send_replace(Some(view));
            }
        }
        Ok(Err(error)) => log::debug!("the machine's store status could not be read: {error}"),
        Err(_) => log::debug!("the machine did not report its store status in time"),
    }
}
