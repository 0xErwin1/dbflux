use uuid::Uuid;

use super::HeadlessError;
use crate::AppState;

/// Finds a saved profile: a UUID matches by id, anything else by exact name.
pub fn resolve_profile(state: &AppState, query: &str) -> Result<Uuid, HeadlessError> {
    if let Ok(id) = Uuid::parse_str(query)
        && state.profiles().iter().any(|profile| profile.id == id)
    {
        return Ok(id);
    }

    let matches: Vec<Uuid> = state
        .profiles()
        .iter()
        .filter(|profile| profile.name == query)
        .map(|profile| profile.id)
        .collect();

    match matches.as_slice() {
        [] => Err(HeadlessError::ProfileNotFound {
            query: query.to_string(),
        }),
        [id] => Ok(*id),
        _ => Err(HeadlessError::AmbiguousProfile {
            query: query.to_string(),
            ids: matches,
        }),
    }
}
