//! What a driver tells the user when the egress client refused or failed a
//! call.
//!
//! The SDK reports every transport fault as `dispatch failure`, which the
//! drivers' formatters read as a transient error worth retrying. A certificate
//! that does not verify for the service's host name, a plain-http endpoint and
//! a hop that refused to open a stream are not transient and each has a cause
//! the operator must see, so the drivers ask this function first.

use std::error::Error;

use dbflux_core::FormattedError;
use dbflux_egress_http::EgressHttpError;

/// The user-facing error for a call the egress client refused or failed, or
/// `None` when `error` has no such cause in its source chain.
pub fn egress_failure(error: &(dyn Error + 'static)) -> Option<FormattedError> {
    let mut current: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(candidate) = current {
        if let Some(failure) = candidate.downcast_ref::<EgressHttpError>() {
            let retriable = matches!(
                failure,
                EgressHttpError::Dial(_) | EgressHttpError::Io(_) | EgressHttpError::TimedOut
            );
            let hint = if retriable {
                "The hop or the network did not open a connection to the service. Try again, \
                 and check the proxy or SSH hop the profile uses."
            } else {
                "Daemon mode talks to AWS only over TLS verified against the service's host \
                 name; see docs/HEADLESS_SERVER.md, section AWS drivers."
            };
            return Some(
                FormattedError::new(failure.to_string())
                    .with_hint(hint)
                    .with_retriable(retriable),
            );
        }
        current = candidate.source();
    }
    None
}
