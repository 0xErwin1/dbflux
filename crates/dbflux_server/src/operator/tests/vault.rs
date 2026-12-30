//! The fake stores behind the harness's connection: one shaped like AWS
//! Secrets Manager and one like Parameter Store, recording what reaches them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::secrecy::ExposeSecret;
use dbflux_core::{
    DbError, SecretCreateRequest, SecretCreated, SecretDeleteRequest, SecretDeletion,
    SecretDescriptionChange, SecretDescriptionUpdate, SecretDetails, SecretListPage,
    SecretListRequest, SecretPayload, SecretPutRequest, SecretRollback, SecretRollbackRequest,
    SecretRotationChange, SecretRotationStart, SecretRotationUpdate, SecretStoreCapabilities,
    SecretStoreDescriptor, SecretStoreSource, SecretSummary, SecretTagsUpdate, SecretValue,
    SecretVersionInfo,
};

/// The value every fake secret holds and every test write submits. It may
/// appear in the answer to a value read and nowhere else.
pub(super) const MARKER: &str = "marker-7Qx9-only-the-value";

pub(super) const FLAT: &str = "secrets-manager";
pub(super) const TREE: &str = "parameter-store";

struct Store {
    descriptor: SecretStoreDescriptor,
    calls: Mutex<Vec<String>>,
    /// Set when a store call fails because its hop died: the call toggles it
    /// before failing, as a dead hop does mid-request.
    trip: Mutex<Option<Arc<AtomicBool>>>,
}

impl Store {
    fn new(id: &str, capabilities: SecretStoreCapabilities) -> Self {
        Self {
            descriptor: SecretStoreDescriptor::new(id, id, capabilities),
            calls: Mutex::new(Vec::new()),
            trip: Mutex::new(None),
        }
    }

    fn trip_hop(&self) {
        if let Some(trip) = self
            .trip
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            trip.store(true, Ordering::SeqCst);
        }
    }

    fn record(&self, call: impl Into<String>) {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call.into());
    }
}

/// The text of a payload, so a test can tell the value arrived intact.
fn intact(payload: &SecretPayload) -> bool {
    match payload {
        SecretPayload::Text(text) => text.expose_secret() == MARKER,
        SecretPayload::Binary(bytes) => bytes.expose_secret() == MARKER.as_bytes(),
    }
}

impl SecretStoreSource for Store {
    fn descriptor(&self) -> &SecretStoreDescriptor {
        &self.descriptor
    }

    fn list(&self, request: &SecretListRequest) -> Result<SecretListPage, DbError> {
        self.record("list");
        if request.name_filter.as_deref() == Some("panic") {
            panic!("the store panicked listing {MARKER}");
        }
        let count = if request.name_filter.as_deref() == Some("busy") {
            10_001
        } else {
            1
        };
        Ok(SecretListPage {
            entries: (0..count).map(|_| SecretSummary::new("app/db")).collect(),
            child_paths: Vec::new(),
            next_page_token: request.page_token.is_none().then(|| "page-2".to_string()),
        })
    }

    fn describe(&self, name: &str) -> Result<SecretDetails, DbError> {
        self.record(format!("describe:{name}"));
        if name == "panic" {
            panic!("the store panicked describing {MARKER}");
        }
        Ok(SecretDetails {
            summary: SecretSummary::new(name),
            ..SecretDetails::default()
        })
    }

    fn get_value(&self, name: &str, version: Option<&str>) -> Result<SecretValue, DbError> {
        self.record(format!("get_value:{name}"));
        if name == "denied" {
            return Err(DbError::permission_denied("no decrypt on the key"));
        }
        if name == "hop" {
            self.trip_hop();
            return Err(DbError::query_failed("the store stopped answering"));
        }
        if name == "panic" {
            panic!("the store panicked reading {MARKER}");
        }
        if name == "leaky" {
            let error = dbflux_core::FormattedError::new(format!("cannot read the value {MARKER}"))
                .with_detail("app key detail")
                .with_hint("ask the key owner")
                .with_code("AccessDeniedException")
                .with_retriable(true);
            return Err(DbError::PermissionDenied(error));
        }
        Ok(SecretValue::text(
            Some(version.unwrap_or("v2").to_string()),
            MARKER,
        ))
    }

    fn put_value(&self, request: &SecretPutRequest) -> Result<SecretValue, DbError> {
        self.record(format!(
            "put_value:{}:{}",
            request.name,
            intact(&request.payload)
        ));
        if request.name == "echo" {
            return Err(DbError::query_failed(format!(
                "the service refused the value {MARKER}"
            )));
        }
        if request.name == "hop" {
            self.trip_hop();
            return Err(DbError::query_failed("the service stopped answering"));
        }
        if request.name == "panic" {
            panic!("the store panicked holding {MARKER}");
        }
        Ok(SecretValue::text(Some("v3".to_string()), MARKER))
    }

    fn list_versions(&self, name: &str) -> Result<Vec<SecretVersionInfo>, DbError> {
        self.record(format!("list_versions:{name}"));
        if name == "panic" {
            panic!("the store panicked listing versions of {MARKER}");
        }
        Ok(vec![SecretVersionInfo {
            id: "v2".to_string(),
            is_current: true,
            ..SecretVersionInfo::default()
        }])
    }

    fn roll_back(&self, request: &SecretRollbackRequest) -> Result<SecretRollback, DbError> {
        self.record(format!("roll_back:{}", request.name));
        if request.version_id == "missing" {
            return Err(DbError::object_not_found("no such version"));
        }
        Ok(SecretRollback {
            current_version: request.version_id.clone(),
            previous_version: Some("v2".to_string()),
        })
    }

    fn delete_secret(&self, request: &SecretDeleteRequest) -> Result<SecretDeletion, DbError> {
        self.record(format!("delete_secret:{}", request.name()));
        if request.name() == "hop" {
            self.trip_hop();
            return Err(DbError::query_failed("the service stopped answering"));
        }
        if request.name() == "panic" {
            panic!("the store panicked after it may have deleted");
        }
        Ok(SecretDeletion::default())
    }

    fn restore_secret(&self, name: &str) -> Result<(), DbError> {
        self.record(format!("restore_secret:{name}"));
        Ok(())
    }

    fn rotate_now(&self, name: &str) -> Result<SecretRotationStart, DbError> {
        self.record(format!("rotate_now:{name}"));
        Ok(SecretRotationStart {
            version: Some("v4".to_string()),
        })
    }

    fn update_rotation(
        &self,
        update: &SecretRotationUpdate,
    ) -> Result<SecretRotationChange, DbError> {
        self.record(format!("update_rotation:{}", update.name));
        Ok(SecretRotationChange::default())
    }

    fn create_secret(&self, request: &SecretCreateRequest) -> Result<SecretCreated, DbError> {
        self.record(format!(
            "create_secret:{}:{}",
            request.name,
            intact(&request.payload)
        ));
        if request.name == "echo" {
            return Err(DbError::query_failed(format!(
                "the service refused the value {MARKER}"
            )));
        }
        if request.name == "panic" {
            panic!("the store panicked holding {MARKER}");
        }
        Ok(SecretCreated {
            version: Some("v1".to_string()),
            resource_id: None,
        })
    }

    fn update_tags(&self, update: &SecretTagsUpdate) -> Result<(), DbError> {
        self.record(format!("update_tags:{}", update.name));
        Ok(())
    }

    fn update_description(
        &self,
        update: &SecretDescriptionUpdate,
    ) -> Result<SecretDescriptionChange, DbError> {
        self.record(format!("update_description:{}", update.name));
        Ok(SecretDescriptionChange::default())
    }
}

pub(super) struct Vault {
    enabled: AtomicBool,
    region: Mutex<Option<String>>,
    panic_stores: AtomicBool,
    panic_regions: AtomicBool,
    flat: Store,
    tree: Store,
}

impl Default for Vault {
    fn default() -> Self {
        use SecretStoreCapabilities as Can;

        let common = Can::WRITE | Can::DELETE | Can::TAGS | Can::DESCRIPTION | Can::CREATE;
        Self {
            enabled: AtomicBool::new(false),
            region: Mutex::new(None),
            panic_stores: AtomicBool::new(false),
            panic_regions: AtomicBool::new(false),
            flat: Store::new(
                FLAT,
                common | Can::VERSIONS | Can::VERSION_LABELS | Can::ROTATION | Can::SOFT_DELETE,
            ),
            tree: Store::new(TREE, common | Can::VERSIONS | Can::HIERARCHICAL),
        }
    }
}

impl Vault {
    /// Makes a store call that fails (a `hop` put or delete) report the hop
    /// as dead from then on, as a hop dying mid-request does.
    pub(super) fn dying_hop(&self, flag: Arc<AtomicBool>) {
        *self
            .flat
            .trip
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(flag);
    }

    pub(super) fn enable(&self, region: &str) {
        self.enabled.store(true, Ordering::SeqCst);
        *self.region.lock().unwrap_or_else(PoisonError::into_inner) = Some(region.to_string());
    }

    pub(super) fn region(&self) -> Option<String> {
        self.region
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn panic_stores(&self) {
        self.panic_stores.store(true, Ordering::SeqCst);
    }

    pub(super) fn panic_regions(&self) {
        self.panic_regions.store(true, Ordering::SeqCst);
    }

    pub(super) fn stores(&self) -> Vec<&dyn SecretStoreSource> {
        if self.panic_stores.load(Ordering::SeqCst) {
            panic!("the connection panicked listing stores {MARKER}");
        }
        if !self.enabled.load(Ordering::SeqCst) {
            return Vec::new();
        }
        vec![&self.flat, &self.tree]
    }

    pub(super) fn regions(&self) -> Vec<String> {
        if self.panic_regions.load(Ordering::SeqCst) {
            panic!("the connection panicked listing regions {MARKER}");
        }
        vec!["eu-west-1".to_string(), "us-east-1".to_string()]
    }

    /// What reached the two stores, in order within each.
    pub(super) fn calls(&self) -> Vec<String> {
        [&self.flat, &self.tree]
            .into_iter()
            .flat_map(|store| {
                store
                    .calls
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
            })
            .collect()
    }
}
