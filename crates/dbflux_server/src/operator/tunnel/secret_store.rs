//! What the daemon makes of one secret store request: its classification,
//! what its audit row names, and for a value read or a write the desktop's own
//! audit action. Nothing here ever reads a value, a description or a tag value.

use dbflux_core::observability::types::{EventCategory, EventOutcome, EventRecord};
use dbflux_core::{ConnectionProfile, ExecutionClassification, SecretDeleteRequest};
use dbflux_ipc::driver_protocol::DriverResponseBody;
use dbflux_ipc::secret_store::{SecretStoreRequest, SecretStoreResponse};
use serde_json::{Map, Value as Json, json};

use super::super::audit::AuditTarget;

const MAX_REGION_LENGTH: usize = 32;

/// The partition a region belongs to. The same explicit prefix rule the AWS
/// drivers of this repository use; the AWS crates carry no partition table.
pub(super) fn partition_of(region: &str) -> &'static str {
    match region {
        region if region.starts_with("cn-") => "aws-cn",
        region if region.starts_with("us-gov-") => "aws-us-gov",
        region if region.starts_with("us-isob-") => "aws-iso-b",
        region if region.starts_with("us-isof-") => "aws-iso-f",
        region if region.starts_with("us-iso-") => "aws-iso",
        region if region.starts_with("eu-isoe-") => "aws-iso-e",
        _ => "aws",
    }
}

/// The name an audit row records; a blank name is refused and still audited.
fn audit_name(name: &str) -> &str {
    if name.trim().is_empty() {
        "(blank name)"
    } else {
        name
    }
}

/// Whether `region` is shaped like a cloud region name. A driver puts it into
/// the host name of the service, so nothing that could name another host gets
/// that far.
pub(super) fn is_region_name(region: &str) -> bool {
    region.len() <= MAX_REGION_LENGTH
        && region.starts_with(|first: char| first.is_ascii_lowercase())
        && region
            .chars()
            .all(|each| each.is_ascii_lowercase() || each.is_ascii_digit() || each == '-')
}

/// The profile as it connects in `region`: the driver moves it, keeping the
/// endpoint, the credential source and everything else of the stored profile.
pub(in crate::operator) fn in_region(
    driver: Option<&dyn dbflux_core::DbDriver>,
    profile: &ConnectionProfile,
    region: &str,
) -> Option<ConnectionProfile> {
    let config = driver?.with_region(&profile.config, region)?;
    let mut moved = profile.clone();
    moved.config = config;
    // A value reference for `region` resolves after the move and would
    // overwrite the region asked for; every other reference still resolves.
    moved.value_refs.remove("region");
    Some(moved)
}

pub(super) struct SecretRating {
    pub(super) class: ExecutionClassification,
    pub(super) kind: &'static str,
}

/// Rates one request as the desktop rates the operation on a local connection.
/// No catch-all arm: a request added to the protocol does not compile until it
/// is rated here.
pub(super) fn rate(request: &SecretStoreRequest) -> SecretRating {
    use ExecutionClassification::{AdminDestructive, Destructive, Metadata, Read, Write};
    use SecretStoreRequest as Request;

    let (class, kind) = match request {
        Request::OpenInRegion { .. } => (Metadata, "secret_open_in_region"),
        Request::Stores => (Metadata, "secret_stores"),
        Request::Regions => (Metadata, "secret_regions"),
        Request::List { .. } => (Read, "secret_list"),
        Request::Describe { .. } => (Read, "secret_describe"),
        Request::Versions { .. } => (Read, "secret_versions"),
        Request::GetValue { .. } => (Read, "secret_get_value"),
        Request::PutValue { .. } => (Write, "secret_put_value"),
        Request::RollBack { .. } => (Write, "secret_roll_back"),
        Request::Delete { request, .. } => match request {
            SecretDeleteRequest::Scheduled { .. } => (Destructive, "secret_delete"),
            SecretDeleteRequest::Irreversible { .. } => (AdminDestructive, "secret_delete"),
        },
        Request::Restore { .. } => (Write, "secret_restore"),
        Request::RotateNow { .. } => (Write, "secret_rotate"),
        Request::UpdateRotation { .. } => (Write, "secret_update_rotation"),
        Request::Create { .. } => (Write, "secret_create"),
        Request::UpdateTags { .. } => (Write, "secret_update_tags"),
        Request::UpdateDescription { .. } => (Write, "secret_update_description"),
    };

    SecretRating { class, kind }
}

/// What the row names: the store and the secret, and the region when the
/// session is not in the profile's own.
pub(super) fn target(request: &SecretStoreRequest, region: Option<&str>) -> AuditTarget {
    let (_, store_id, name) = request.subject();
    let mut details = Map::new();
    let mut resource = store_id.unwrap_or_default().to_string();
    if let Some(store_id) = store_id {
        details.insert("store_id".to_string(), json!(store_id));
    }
    if let Some(name) = name {
        let name = audit_name(name);
        details.insert("name".to_string(), json!(name));
        resource = format!("{resource}/{name}");
    }
    if let Some(region) = region {
        details.insert("region".to_string(), json!(region));
        resource = format!("{resource} in {region}");
    }

    AuditTarget {
        resource,
        details: Json::Object(details),
    }
}

/// The desktop's audit row of a value read or a write: its three actions, what
/// it acts on and the fields it records about the request.
pub(super) struct StoreEvent {
    done: &'static str,
    refused: &'static str,
    failed: &'static str,
    store_id: String,
    name: String,
    /// Whether the request changes stored data, so a failure after the store
    /// was reached must say the change may have been made.
    changes: bool,
    fields: Map<String, Json>,
}

/// `None` for listing and describing, which the desktop does not audit and the
/// machine records as any other read.
pub(super) fn event_of(request: &SecretStoreRequest) -> Option<StoreEvent> {
    use SecretStoreRequest as Request;

    let [done, refused, failed] = actions(request)?;
    let (_, store_id, name) = request.subject();

    let mut fields = Map::new();
    let mut set = |key: &str, value: Json| {
        fields.insert(key.to_string(), value);
    };
    match request {
        Request::GetValue {
            version: Some(version),
            ..
        } => set("version", json!(version)),
        Request::PutValue {
            stage: Some(dbflux_core::SecretVersionStage::Pending),
            ..
        } => set("stage", json!("pending")),
        Request::RollBack { request, .. } => set("version", json!(request.version_id)),
        Request::Delete { request, .. } => match request {
            SecretDeleteRequest::Scheduled {
                recovery_window_days,
                ..
            } => set("recovery_window_days", json!(recovery_window_days)),
            SecretDeleteRequest::Irreversible { .. } => set("irreversible", json!(true)),
        },
        Request::UpdateRotation { update, .. } => {
            set("enabled", json!(update.enabled));
            for (key, value) in [
                ("schedule", &update.schedule),
                ("window", &update.window),
                ("function", &update.function),
            ] {
                if let Some(value) = value {
                    set(key, json!(value));
                }
            }
        }
        Request::UpdateTags { update, .. } => {
            let keys: Vec<&str> = update.set.iter().map(|tag| tag.key.as_str()).collect();
            set("set_keys", json!(keys));
            set("removed_keys", json!(update.remove));
        }
        Request::UpdateDescription { update, .. } => {
            set("cleared", json!(update.description.is_empty()));
        }
        Request::Create { request, .. } => {
            for (key, value) in [
                ("value_type", &request.value_type),
                ("tier", &request.tier),
                ("encryption_key", &request.encryption_key),
            ] {
                if let Some(value) = value {
                    set(key, json!(value));
                }
            }
            set("has_description", json!(request.description.is_some()));
            let keys: Vec<&str> = request.tags.iter().map(|tag| tag.key.as_str()).collect();
            set("tag_keys", json!(keys));
        }
        _ => {}
    }

    Some(StoreEvent {
        done,
        refused,
        failed,
        changes: !matches!(request, Request::GetValue { .. }),
        store_id: store_id.unwrap_or_default().to_string(),
        name: audit_name(name.unwrap_or_default()).to_string(),
        fields,
    })
}

/// The desktop's action names: accepted, refused before the store, failed.
fn actions(request: &SecretStoreRequest) -> Option<[&'static str; 3]> {
    use SecretStoreRequest as Request;

    Some(match request {
        Request::OpenInRegion { .. }
        | Request::Stores
        | Request::Regions
        | Request::List { .. }
        | Request::Describe { .. }
        | Request::Versions { .. } => return None,
        Request::GetValue { .. } => [
            "secret_value_retrieved",
            "secret_value_retrieve_failed",
            "secret_value_retrieve_failed",
        ],
        Request::PutValue { .. } => [
            "secret_value_written",
            "secret_value_write_refused",
            "secret_value_write_failed",
        ],
        Request::RollBack { .. } => [
            "secret_rolled_back",
            "secret_rollback_refused",
            "secret_rollback_failed",
        ],
        Request::Delete { request, .. } => [
            if request.is_irreversible() {
                "secret_deleted"
            } else {
                "secret_delete_scheduled"
            },
            "secret_delete_refused",
            "secret_delete_failed",
        ],
        Request::Restore { .. } => [
            "secret_restored",
            "secret_restore_refused",
            "secret_restore_failed",
        ],
        Request::RotateNow { .. } => [
            "secret_rotation_started",
            "secret_rotate_refused",
            "secret_rotate_failed",
        ],
        Request::UpdateRotation { .. } => [
            "secret_rotation_updated",
            "secret_rotation_update_refused",
            "secret_rotation_update_failed",
        ],
        Request::UpdateTags { .. } => [
            "secret_tags_updated",
            "secret_tags_update_refused",
            "secret_tags_update_failed",
        ],
        Request::UpdateDescription { .. } => [
            "secret_description_updated",
            "secret_description_update_refused",
            "secret_description_update_failed",
        ],
        Request::Create { .. } => [
            "secret_created",
            "secret_create_refused",
            "secret_create_failed",
        ],
    })
}

impl StoreEvent {
    pub(super) fn changes(&self) -> bool {
        self.changes
    }

    /// Adds what the store's answer says about the change: versions and dates,
    /// never a value.
    pub(super) fn note_answer(&mut self, body: &DriverResponseBody) {
        use SecretStoreResponse as Response;

        let DriverResponseBody::SecretStore(response) = body else {
            return;
        };
        let mut set = |key: &str, value: Option<&str>| {
            if let Some(value) = value {
                self.fields.insert(key.to_string(), json!(value));
            }
        };
        match response {
            Response::Value { version, .. } | Response::Written { version } => {
                set("version", version.as_deref());
            }
            Response::Created { created } => {
                set("version", created.version.as_deref());
                set("resource_id", created.resource_id.as_deref());
            }
            Response::RolledBack { rollback } => {
                set("version", Some(&rollback.current_version));
                set("previous_version", rollback.previous_version.as_deref());
            }
            Response::Deleted { deletion } => {
                let when = deletion
                    .deletion_scheduled_for
                    .map(|when| when.to_rfc3339());
                set("deletion_scheduled_for", when.as_deref());
            }
            Response::RotationStarted { start } => set("version", start.version.as_deref()),
            Response::RotationChanged { change } => {
                set("unfinished_version", change.unfinished_version.as_deref());
            }
            Response::DescriptionChanged { change } => set("version", change.version.as_deref()),
            _ => {}
        }
    }

    /// Turns the channel's row into the desktop's, keeping who asked, the
    /// rules it met and how it ended.
    pub(super) fn shape(&self, event: &mut EventRecord, refused: bool) {
        let action = if event.outcome == EventOutcome::Success {
            self.done
        } else if refused {
            self.refused
        } else {
            self.failed
        };
        event.category = EventCategory::SecretStore;
        event.action = action.to_string();
        event.object_type = Some(self.store_id.clone());
        event.object_id = Some(self.name.clone());

        let mut details: Map<String, Json> = event
            .details_json
            .as_deref()
            .and_then(|details| serde_json::from_str(details).ok())
            .unwrap_or_default();
        details.extend(self.fields.clone());
        event.details_json = Some(Json::Object(details).to_string());
    }
}

/// The fixed text of a change that reached the store and failed there.
pub(super) const UNKNOWN_OUTCOME_TEXT: &str =
    "the request failed after it reached the store; the change may have been made";

/// The fixed text of a read that reached the store and failed there.
pub(super) const STORE_AFTER_REACH_TEXT: &str =
    "the store request failed after it reached the store";

/// The fixed audit and reply text of a request that reached the store and
/// failed there.
pub(super) fn reached_error_text(changes: bool) -> &'static str {
    if changes {
        UNKNOWN_OUTCOME_TEXT
    } else {
        STORE_AFTER_REACH_TEXT
    }
}

/// One fixed failure answer for a request that reached the store: unknown for
/// a change, a failed read otherwise.
fn fixed_answer(changes: bool) -> super::Answer {
    let text = reached_error_text(changes);
    let failure = if changes {
        dbflux_ipc::secret_store::SecretFailure::from(&dbflux_core::DbError::connection_failed(
            text,
        ))
    } else {
        dbflux_ipc::secret_store::SecretFailure::from(&dbflux_core::DbError::query_failed(text))
    };
    super::Answer {
        body: DriverResponseBody::SecretStore(
            dbflux_ipc::secret_store::SecretStoreResponse::Failed {
                failure,
                refused: false,
            },
        ),
        page: None,
    }
}

/// Replaces only a panic or internal error after the store was reached, with
/// the fixed text and no words of a panic. Every other error — a dead hop, a
/// sign-in that is needed, a locked store, a challenge — keeps its own code
/// and words, for reads and changes. Anything before the store keeps its
/// answer too.
pub(super) fn unknown_outcome(
    outcome: Result<super::Answer, super::ChannelError>,
    reached_store: bool,
    changes: bool,
) -> Result<super::Answer, super::ChannelError> {
    match outcome {
        Err(error)
            if reached_store && error.code == dbflux_ipc::daemon_socket::error_code::INTERNAL =>
        {
            Ok(fixed_answer(changes))
        }
        other => other,
    }
}

/// How a secret store request that the driver answered did not succeed: what
/// failed, and whether a rule turned it down before the store.
pub(super) fn failure_of(body: &DriverResponseBody) -> Option<(&str, bool)> {
    match body {
        DriverResponseBody::SecretStore(SecretStoreResponse::Failed { failure, refused }) => {
            Some((&failure.message, *refused))
        }
        _ => None,
    }
}
