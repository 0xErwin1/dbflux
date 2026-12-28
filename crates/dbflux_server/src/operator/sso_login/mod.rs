//! Signing the daemon's user in to AWS SSO for its operator.
//!
//! This is the only way a daemon starts a login: a connect, an agent call and a
//! value ref fail with `LoginRequired` instead, and the agent socket has none
//! of these operations.
//!
//! One login runs per SSO session. It lives in a task of its own, so the
//! dispatch loop and the connection's other operations go on while it waits for
//! the person at the browser. It ends when the CLI does, when it is cancelled,
//! when the last connection waiting for it ends, when its code runs out and at
//! shutdown, and each way the CLI is killed and reaped.

#[cfg(feature = "aws")]
mod running;
#[cfg(not(feature = "aws"))]
mod unavailable;

use std::time::Duration;

#[cfg(feature = "aws")]
pub(super) use running::SsoLogins;
#[cfg(not(feature = "aws"))]
pub(super) use unavailable::SsoLogins;

/// How long a login waits for its code to be approved: the lifetime AWS gives
/// a device code, which the CLI does not print.
pub(super) const SSO_LOGIN_LIFETIME: Duration = Duration::from_secs(600);
