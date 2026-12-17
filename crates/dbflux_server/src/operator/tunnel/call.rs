//! The connection call a tunnelled request makes, with the driver protocol's
//! own answer.
//!
//! The mapping from a request to its call is the driver host's, and it is the
//! same function: `dbflux_ipc::call_connection`. What this side chooses is the
//! answer's shape (every result set of a browse, driver failures in the
//! daemon's mapping) and the read-only enforcement of the raw SQL the request
//! carries, decided by the policy and never by the peer. What differs from the
//! host is on purpose too: a statement here runs under the daemon's read-only
//! enforcement and its rows are paged by the operator channel, never sent as
//! the driver protocol's chunks, so statements never arrive here.

use dbflux_core::{Connection, ReadOnlyEnforcement};
use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};
use dbflux_ipc::{ConnectionCallOptions, call_connection};

pub(super) use dbflux_ipc::db_error_response;

/// Makes the connection call a request stands for under `read_only` and
/// answers with the driver protocol's response. Blocking: it runs on the
/// blocking pool.
///
/// Statements, the handshake, the session lifecycle and the cancels never
/// arrive here; the pipeline answers them itself, so reaching their arms is
/// a bug, answered as an internal error instead of a call.
pub(super) fn call(
    connection: &dyn Connection,
    body: DriverRequestBody,
    read_only: ReadOnlyEnforcement,
) -> DriverResponseBody {
    call_connection(
        connection,
        body,
        ConnectionCallOptions {
            read_only,
            browse_result_sets: true,
            error_response: |error| db_error_response(&error),
        },
    )
}
