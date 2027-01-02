//! The connections of linked machines in `list_connections`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rmcp::model::CallToolResult;
use serde_json::{Map, Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::session::{CallError, Route};
use super::{RemoteConnection, RemoteProxy, relay};

/// How long one machine may take to say what it has, so that a stalled one
/// does not keep the local connections from being listed.
const LIST_TIMEOUT: Duration = Duration::from_secs(30);

/// The remote entries of a listing, and the machines that could not give
/// theirs.
#[derive(Default)]
struct RemoteListing {
    pub connections: Vec<Value>,
    pub unreachable: Vec<Value>,
}

impl RemoteProxy {
    /// Adds the remote connections to a local listing. A listing with none
    /// stays exactly as the local one.
    pub(crate) async fn add_to_listing(self: &Arc<Self>, client_id: &str, output: &mut Value) {
        let cancel = crate::execution::current()
            .map(|execution| execution.cancellation())
            .unwrap_or_default();
        let listing = self.list(client_id, &cancel).await;

        if let Some(connections) = output.get_mut("connections").and_then(Value::as_array_mut) {
            connections.extend(listing.connections);
        }
        if !listing.unreachable.is_empty()
            && let Some(fields) = output.as_object_mut()
        {
            fields.insert(
                "unreachable_machines".to_string(),
                Value::Array(listing.unreachable),
            );
        }
    }

    /// The connections of linked machines `client_id` is allowed to use. A
    /// machine is contacted only when it has one.
    async fn list(self: &Arc<Self>, client_id: &str, cancel: &CancellationToken) -> RemoteListing {
        let mut listing = RemoteListing::default();

        let connections = match self.current().await {
            Ok(connections) => connections,
            Err(error) => {
                listing
                    .unreachable
                    .push(json!({ "reason": error.to_string() }));
                return listing;
            }
        };

        let mut machines: BTreeMap<String, Vec<RemoteConnection>> = BTreeMap::new();
        for connection in connections {
            let may_see = connection.governance.enabled
                && connection
                    .governance
                    .policy_bindings
                    .iter()
                    .any(|binding| binding.actor_id == client_id);
            if may_see {
                machines
                    .entry(connection.origin.machine_id.clone())
                    .or_default()
                    .push(connection);
            }
        }

        let mut asked = JoinSet::new();
        for (machine_id, allowed) in machines {
            let proxy = Arc::clone(self);
            let client_id = client_id.to_string();
            let cancel = cancel.clone();
            asked.spawn(async move {
                let entries = proxy.machine_entries(&allowed, &client_id, &cancel).await;
                (machine_id, allowed, entries)
            });
        }

        let mut answers = BTreeMap::new();
        while let Some(joined) = asked.join_next().await {
            match joined {
                Ok((machine_id, allowed, entries)) => {
                    answers.insert(machine_id, (allowed, entries));
                }
                Err(error) => {
                    log::warn!("listing a linked machine failed: {error}");
                    listing
                        .unreachable
                        .push(json!({ "reason": "listing a linked machine failed" }));
                }
            }
        }

        for (allowed, entries) in answers.into_values() {
            match entries {
                Ok(entries) => listing.connections.extend(entries),
                Err(reason) => {
                    let machine = allowed
                        .first()
                        .map(|connection| connection.origin.machine_name.clone());
                    listing
                        .unreachable
                        .push(json!({ "machine": machine, "reason": reason }));
                }
            }
        }

        listing
    }

    /// What one machine says about the connections this desktop allows, or why
    /// it could not say.
    async fn machine_entries(
        &self,
        allowed: &[RemoteConnection],
        client_id: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, String> {
        let Some(connection) = allowed.first() else {
            return Ok(Vec::new());
        };
        let route = Route {
            connection,
            client_id,
            cancel,
        };

        let answer = tokio::time::timeout(
            LIST_TIMEOUT,
            self.call(&route, "list_connections", Map::new()),
        )
        .await;
        let result = match answer {
            Ok(Ok(result)) => result,
            Ok(Err(CallError::Link(error))) => return Err(error.to_string()),
            Ok(Err(error)) => return Err(relay::error(error, &[]).message.to_string()),
            Err(_) => {
                self.sessions.forget(&connection.origin.machine_id);
                return Err("the machine did not answer in time".to_string());
            }
        };

        entries_of(&result, allowed)
            .ok_or_else(|| "the machine's connection list cannot be read".to_string())
    }
}

/// The allowed connections the machine lists, under this desktop's ids.
fn entries_of(result: &CallToolResult, allowed: &[RemoteConnection]) -> Option<Vec<Value>> {
    let text = &result.content.first()?.as_text()?.text;
    let answer: Value = serde_json::from_str(text).ok()?;

    let entries = answer
        .get("connections")?
        .as_array()?
        .iter()
        .filter_map(|listed| {
            let id = listed.get("id")?.as_str()?;
            let connection = allowed
                .iter()
                .find(|connection| connection.origin.profile_id == id)?;

            Some(json!({
                "id": connection.origin.local_profile_id().to_string(),
                "name": listed.get("name"),
                "driver_id": listed.get("driver_id"),
                "kind": listed.get("kind"),
                "machine": connection.origin.machine_name,
            }))
        })
        .collect();

    Some(entries)
}
