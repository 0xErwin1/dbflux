//! The secret store requests of the driver protocol (v1.13): what
//! `SecretStoreSource` asks of a driver that runs in another process.
//!
//! A value travels only in [`SecretStoreRequest::PutValue`],
//! [`SecretStoreRequest::Create`] and the answer to
//! [`SecretStoreRequest::GetValue`], always as a [`WirePayload`]. No other
//! request or reply has a field that can hold one. The enums are only ever
//! appended to.

mod call;
mod failure;
mod payload;

use dbflux_core::{
    SecretCreated, SecretDeleteRequest, SecretDeletion, SecretDescriptionChange,
    SecretDescriptionUpdate, SecretDetails, SecretListPage, SecretListRequest, SecretRollback,
    SecretRollbackRequest, SecretRotationChange, SecretRotationStart, SecretRotationUpdate,
    SecretStoreDescriptor, SecretTag, SecretTagsUpdate, SecretVersionInfo, SecretVersionStage,
};
use serde::{Deserialize, Serialize};

pub use call::call_secret_store;
pub use failure::{FailureKind, SecretFailure};
pub use payload::WirePayload;

/// The most entries and sub-paths one listing reply carries.
pub const MAX_LISTED_ENTRIES: usize = 10_000;

/// The most versions of one secret a reply lists.
pub const MAX_SECRET_VERSIONS: usize = 10_000;

/// The most regions a reply lists.
pub const MAX_REGIONS: usize = 1_000;

/// The largest value a request or a reply carries, well above what a store
/// accepts.
pub const MAX_VALUE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SecretStoreRequest {
    /// Opens the session's connection in `region` instead of the profile's
    /// own, and answers as `OpenSession` does. Nothing else of the profile
    /// can be changed by it.
    OpenInRegion {
        region: String,
    },
    /// The stores of the connection and the region it reaches.
    Stores,
    /// The regions the connection's credentials can move to.
    Regions,
    List {
        store_id: String,
        request: SecretListRequest,
    },
    Describe {
        store_id: String,
        name: String,
    },
    Versions {
        store_id: String,
        name: String,
    },
    /// The only request answered with a value.
    GetValue {
        store_id: String,
        name: String,
        version: Option<String>,
    },
    PutValue {
        store_id: String,
        name: String,
        payload: WirePayload,
        stage: Option<SecretVersionStage>,
    },
    RollBack {
        store_id: String,
        request: SecretRollbackRequest,
    },
    Delete {
        store_id: String,
        request: SecretDeleteRequest,
    },
    Restore {
        store_id: String,
        name: String,
    },
    RotateNow {
        store_id: String,
        name: String,
    },
    UpdateRotation {
        store_id: String,
        update: SecretRotationUpdate,
    },
    Create {
        store_id: String,
        request: CreateRequest,
    },
    UpdateTags {
        store_id: String,
        update: SecretTagsUpdate,
    },
    UpdateDescription {
        store_id: String,
        update: SecretDescriptionUpdate,
    },
}

/// `SecretCreateRequest` with its value as a [`WirePayload`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateRequest {
    pub name: String,
    pub payload: WirePayload,
    pub description: Option<String>,
    pub value_type: Option<String>,
    pub tier: Option<String>,
    pub encryption_key: Option<String>,
    pub tags: Vec<SecretTag>,
}

impl SecretStoreRequest {
    /// The request by name with the store and the secret it acts on, for a
    /// confirmation dialog. It is built from names only, so it cannot show a
    /// value, a description or a tag.
    pub fn summary(&self) -> String {
        let (operation, store_id, name) = self.subject();
        let base = match (store_id, name) {
            (Some(store_id), Some(name)) => format!("{operation} {store_id}: {name}"),
            (Some(store_id), None) => format!("{operation} {store_id}"),
            _ => operation.to_string(),
        };
        match self {
            Self::OpenInRegion { region } => format!("{base} {region}"),
            Self::GetValue {
                version: Some(version),
                ..
            } => format!("{base} (version {version})"),
            Self::RollBack { request, .. } => format!("{base} (version {})", request.version_id),
            Self::Delete { request, .. } => match request {
                dbflux_core::SecretDeleteRequest::Scheduled {
                    recovery_window_days,
                    ..
                } => format!("{base} (recovery window {recovery_window_days} days)"),
                dbflux_core::SecretDeleteRequest::Irreversible { .. } => {
                    format!("{base} (without recovery)")
                }
            },
            _ => base,
        }
    }

    /// The operation's name, and the store and secret it names.
    pub fn subject(&self) -> (&'static str, Option<&str>, Option<&str>) {
        match self {
            Self::OpenInRegion { .. } => ("OpenInRegion", None, None),
            Self::Stores => ("Stores", None, None),
            Self::Regions => ("Regions", None, None),
            Self::List { store_id, .. } => ("List", Some(store_id), None),
            Self::Describe { store_id, name } => ("Describe", Some(store_id), Some(name)),
            Self::Versions { store_id, name } => ("Versions", Some(store_id), Some(name)),
            Self::GetValue { store_id, name, .. } => ("GetValue", Some(store_id), Some(name)),
            Self::PutValue { store_id, name, .. } => ("PutValue", Some(store_id), Some(name)),
            Self::RollBack { store_id, request } => {
                ("RollBack", Some(store_id), Some(&request.name))
            }
            Self::Delete { store_id, request } => ("Delete", Some(store_id), Some(request.name())),
            Self::Restore { store_id, name } => ("Restore", Some(store_id), Some(name)),
            Self::RotateNow { store_id, name } => ("RotateNow", Some(store_id), Some(name)),
            Self::UpdateRotation { store_id, update } => {
                ("UpdateRotation", Some(store_id), Some(&update.name))
            }
            Self::Create { store_id, request } => ("Create", Some(store_id), Some(&request.name)),
            Self::UpdateTags { store_id, update } => {
                ("UpdateTags", Some(store_id), Some(&update.name))
            }
            Self::UpdateDescription { store_id, update } => {
                ("UpdateDescription", Some(store_id), Some(&update.name))
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SecretStoreResponse {
    Stores {
        stores: Vec<SecretStoreDescriptor>,
        region: Option<String>,
    },
    Regions {
        regions: Vec<String>,
    },
    Page {
        page: SecretListPage,
    },
    Details {
        details: Box<SecretDetails>,
    },
    Versions {
        versions: Vec<SecretVersionInfo>,
    },
    /// The answer to `GetValue`.
    Value {
        version: Option<String>,
        payload: WirePayload,
    },
    /// The answer to `PutValue`: the client already holds what it wrote.
    Written {
        version: Option<String>,
    },
    Done,
    RolledBack {
        rollback: SecretRollback,
    },
    Deleted {
        deletion: SecretDeletion,
    },
    RotationStarted {
        start: SecretRotationStart,
    },
    RotationChanged {
        change: SecretRotationChange,
    },
    Created {
        created: SecretCreated,
    },
    DescriptionChanged {
        change: SecretDescriptionChange,
    },
    /// The request failed, with the kind of the error so the client gives the
    /// window the same one a local store would. `refused` says a rule turned
    /// it down before the store was called.
    Failed {
        failure: SecretFailure,
        refused: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{SecretDeleteRequest, SecretRollbackRequest};

    #[test]
    fn a_summary_names_only_non_secret_fields() {
        let cases = [
            (
                SecretStoreRequest::OpenInRegion {
                    region: "eu-west-1".to_string(),
                },
                ["eu-west-1"].as_slice(),
            ),
            (
                SecretStoreRequest::GetValue {
                    store_id: "flat".to_string(),
                    name: "app/db".to_string(),
                    version: Some("v1".to_string()),
                },
                ["version v1"].as_slice(),
            ),
            (
                SecretStoreRequest::RollBack {
                    store_id: "flat".to_string(),
                    request: SecretRollbackRequest::new("app/db", "v1"),
                },
                ["version v1"].as_slice(),
            ),
            (
                SecretStoreRequest::Delete {
                    store_id: "flat".to_string(),
                    request: SecretDeleteRequest::scheduled("app/db", 7),
                },
                ["recovery window 7 days"].as_slice(),
            ),
            (
                SecretStoreRequest::Delete {
                    store_id: "flat".to_string(),
                    request: SecretDeleteRequest::irreversible("app/db", "app/db"),
                },
                ["without recovery"].as_slice(),
            ),
        ];

        let sentinel = "sentinel-9d4e-value";
        let sentinels = [
            SecretStoreRequest::Create {
                store_id: "flat".to_string(),
                request: CreateRequest {
                    name: "app/db".to_string(),
                    payload: WirePayload(dbflux_core::SecretPayload::Text(
                        sentinel.to_string().into(),
                    )),
                    description: Some(sentinel.to_string()),
                    value_type: None,
                    tier: None,
                    encryption_key: None,
                    tags: vec![dbflux_core::SecretTag::new("team", sentinel)],
                },
            },
            SecretStoreRequest::PutValue {
                store_id: "flat".to_string(),
                name: "app/db".to_string(),
                payload: WirePayload(dbflux_core::SecretPayload::Text(
                    sentinel.to_string().into(),
                )),
                stage: None,
            },
            SecretStoreRequest::UpdateTags {
                store_id: "flat".to_string(),
                update: dbflux_core::SecretTagsUpdate::new("app/db")
                    .set("team", sentinel)
                    .remove("old"),
            },
            SecretStoreRequest::UpdateDescription {
                store_id: "flat".to_string(),
                update: dbflux_core::SecretDescriptionUpdate::new("app/db", sentinel),
            },
        ];
        for request in sentinels {
            let summary = request.summary();
            assert!(
                !summary.contains(sentinel),
                "{summary} must not carry the submitted sentinel"
            );
        }

        for (request, expected) in cases {
            let summary = request.summary();
            for part in expected {
                assert!(summary.contains(part), "{summary} must name `{part}`");
            }
        }
    }
}
