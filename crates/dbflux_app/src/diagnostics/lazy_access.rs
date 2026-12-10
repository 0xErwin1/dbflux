use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use dbflux_core::DbError;
use dbflux_core::access::{AccessHandle, AccessKind, AccessManager};

type Build = Box<dyn FnOnce() -> Arc<dyn AccessManager> + Send>;

/// An access manager that is built the first time something opens an access.
///
/// Building the app's manager reads the tunnel and proxy credentials from the
/// keyring, and each read can block. The run opens the access on its own
/// thread, so the build happens there and the foreground never waits on it.
pub struct LazyAccessManager {
    build: Mutex<Option<Build>>,
    manager: OnceLock<Arc<dyn AccessManager>>,
}

impl LazyAccessManager {
    pub fn new(build: impl FnOnce() -> Arc<dyn AccessManager> + Send + 'static) -> Self {
        Self {
            build: Mutex::new(Some(Box::new(build))),
            manager: OnceLock::new(),
        }
    }

    fn manager(&self) -> Arc<dyn AccessManager> {
        self.manager
            .get_or_init(|| {
                let build = self
                    .build
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                match build {
                    Some(build) => build(),
                    None => Arc::new(Unavailable),
                }
            })
            .clone()
    }
}

/// Stands in if the build function was already taken, which `OnceLock` rules
/// out; failing the open is the honest answer should that ever change.
struct Unavailable;

#[async_trait::async_trait]
impl AccessManager for Unavailable {
    async fn open(&self, _: &AccessKind, _: &str, _: u16) -> Result<AccessHandle, DbError> {
        Err(DbError::connection_failed(
            "The access manager could not be built",
        ))
    }
}

#[async_trait::async_trait]
impl AccessManager for LazyAccessManager {
    async fn open(
        &self,
        access_kind: &AccessKind,
        remote_host: &str,
        remote_port: u16,
    ) -> Result<AccessHandle, DbError> {
        self.manager()
            .open(access_kind, remote_host, remote_port)
            .await
    }
}
