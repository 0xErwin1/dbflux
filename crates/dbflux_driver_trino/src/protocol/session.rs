use std::collections::BTreeMap;

use dbflux_egress_http::client::HeaderMap;

use super::ProtocolFlavor;

/// Client-side session state: what `USE`, `SET SESSION` and transaction
/// statements change on the server, replayed on every statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionState {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    /// Property name to the value exactly as the wire carries it (already
    /// URL-encoded by the server).
    pub properties: BTreeMap<String, String>,
    pub transaction_id: Option<String>,
}

impl SessionState {
    pub(crate) fn new(catalog: Option<String>, schema: Option<String>) -> Self {
        Self {
            catalog,
            schema,
            ..Self::default()
        }
    }

    /// Applies the `Set-*`, `Clear-*` and transaction headers of a response.
    pub(crate) fn apply_response_headers(&mut self, flavor: &ProtocolFlavor, headers: &HeaderMap) {
        if let Some(catalog) = header_text(headers, &flavor.header_name("Set-Catalog")) {
            self.catalog = Some(catalog);
        }
        if let Some(schema) = header_text(headers, &flavor.header_name("Set-Schema")) {
            self.schema = Some(schema);
        }
        for assignment in header_texts(headers, &flavor.header_name("Set-Session")) {
            if let Some((name, value)) = assignment.split_once('=') {
                self.properties
                    .insert(name.trim().to_string(), value.trim().to_string());
            }
        }
        for name in header_texts(headers, &flavor.header_name("Clear-Session")) {
            self.properties.remove(name.trim());
        }
        if let Some(id) = header_text(headers, &flavor.header_name("Started-Transaction-Id")) {
            self.transaction_id = Some(id);
        }
        if headers.contains_key(flavor.header_name("Clear-Transaction-Id").as_str()) {
            self.transaction_id = None;
        }
    }
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn header_texts(headers: &HeaderMap, name: &str) -> Vec<String> {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .map(str::to_string)
        .collect()
}
