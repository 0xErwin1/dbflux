//! A build without the AWS auth providers has nothing to sign in to.

use std::time::Duration;

use dbflux_ipc::daemon_socket::{OperatorReply, OperatorResponse, error_code};

use super::super::dispatch::ConnectionRefs;
use super::super::{ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, send};

const UNAVAILABLE: &str = "this daemon was built without AWS authentication";

#[derive(Default)]
pub(crate) struct SsoLogins;

impl SsoLogins {
    pub(crate) fn connection_has_pending(&self, _connection_id: u64) -> bool {
        false
    }

    pub(crate) fn leave(&self, _connection_id: u64) {}

    pub(crate) async fn stop_all(&self, _timeout: Duration) -> Vec<String> {
        Vec::new()
    }
}

impl OperatorServer {
    pub(in crate::operator) async fn serve_sso_login_start(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        _auth_profile: String,
    ) -> bool {
        let refusal = OperatorResponse::error(id, error_code::NOT_SUPPORTED, UNAVAILABLE);
        send(connection.writer, refusal).await
    }

    pub(in crate::operator) fn cancel_sso_login(
        &self,
        _identity: ConnectionIdentity,
        _features: ClientFeatures,
        _auth_profile: String,
    ) -> Result<OperatorReply, ChannelError> {
        Err(ChannelError::new(error_code::NOT_SUPPORTED, UNAVAILABLE))
    }
}
