use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestIdentity {
    pub client_id: String,
    pub issuer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestContext {
    pub identity: RequestIdentity,
    pub tool_id: String,
    pub connection_id: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RequestContextError {
    #[error("missing required request identity field: client_id")]
    MissingClientId,
}

pub fn resolve_request_identity(
    payload: &serde_json::Value,
) -> Result<RequestIdentity, RequestContextError> {
    let client_id = payload
        .get("client_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(RequestContextError::MissingClientId)?;

    let issuer = payload
        .get("issuer")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);

    Ok(RequestIdentity { client_id, issuer })
}

/// The separator between the operator uid and the client in an operator-link
/// actor id. It is the unit separator, which a configured client id can never
/// contain (identity rules reject control characters), so an existing agent's
/// client id can never be mistaken for an operator link.
const OPERATOR_LINK_SEPARATOR: char = '\u{1f}';

/// The audit/state actor id of an agent engine reached through an operator's
/// link: the operator's kernel-attested uid and the trusted client it named.
pub fn operator_link_actor(operator_uid: u32, client: &str) -> String {
    format!("operator-uid-{operator_uid}{OPERATOR_LINK_SEPARATOR}{client}")
}

/// Splits an actor id made by [`operator_link_actor`] back into the operator
/// uid and the client id. `None` for any other actor id.
pub fn parse_operator_link(actor: &str) -> Option<(u32, &str)> {
    let rest = actor.strip_prefix("operator-uid-")?;
    let (uid, client) = rest.split_once(OPERATOR_LINK_SEPARATOR)?;
    let uid = uid.parse::<u32>().ok()?;
    if client.is_empty() {
        return None;
    }
    Some((uid, client))
}

/// The client id policy assignments and trusted-client rows are keyed by: the
/// client part of an operator link, or the actor id itself for every other
/// agent.
pub fn policy_actor_id(actor: &str) -> &str {
    parse_operator_link(actor).map_or(actor, |(_uid, client)| client)
}

/// Whether `actor` names an agent reached through an operator's link.
pub fn is_operator_link(actor: &str) -> bool {
    parse_operator_link(actor).is_some()
}

/// The summary suffix that says how an agent reached the machine, for an
/// actor made by [`operator_link_actor`].
pub fn operator_link_summary_suffix(actor: &str) -> String {
    match parse_operator_link(actor) {
        Some((uid, client)) => {
            format!(" (via operator link: operator uid {uid}, client '{client}')")
        }
        None => String::new(),
    }
}

/// Adds the operator-link facts to a `details_json` object: the operator uid,
/// the client and that it came through the operator's link.
pub fn details_with_operator_link(
    actor: &str,
    mut details: serde_json::Value,
) -> serde_json::Value {
    let Some((uid, client)) = parse_operator_link(actor) else {
        return details;
    };
    if let Some(object) = details.as_object_mut() {
        object.insert("via".to_string(), serde_json::json!("operator_link"));
        object.insert("operator_uid".to_string(), serde_json::json!(uid));
        object.insert("client".to_string(), serde_json::json!(client));
    }
    details
}

/// The same as [`details_with_operator_link`] for an `EventRecord`'s existing
/// details JSON, when it has one.
pub fn with_operator_link_details(
    mut event: dbflux_core::observability::EventRecord,
) -> dbflux_core::observability::EventRecord {
    let Some(actor_id) = event.actor_id.clone() else {
        return event;
    };
    if parse_operator_link(&actor_id).is_none() {
        return event;
    }
    let mut details = event
        .details_json
        .as_deref()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    details = details_with_operator_link(&actor_id, details);
    event.details_json = Some(details.to_string());
    event
        .summary
        .push_str(&operator_link_summary_suffix(&actor_id));
    event
}
