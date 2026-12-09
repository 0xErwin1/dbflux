//! Root section tools for the MCP server.
//!
//! Exposes the root sections a driver declares through the generic
//! `RootSectionSource` seam (object-storage buckets today, and later object
//! kinds such as Kafka topics) as governed MCP tools:
//!
//! - `list_root_sections`: the sections a connection declares, with the actions
//!   each one offers and their classifications
//! - `list_root_section_items`: one page of a section's items
//! - `run_root_section_action`: one declared item action, classified by the
//!   action itself so the policy engine and the approval flow see its real risk
//!
//! Nothing here knows a driver id: the sections, their items and their actions
//! come from the connection's declaration, and an id the declaration does not
//! carry is rejected before any action runs.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use dbflux_core::{
    Connection, RootSectionAction, RootSectionDef, RootSectionItem, RootSectionPage,
    RootSectionSource,
};
use dbflux_policy::ExecutionClassification;
use rmcp::{
    ErrorData, handler::server::wrapper::Parameters, model::CallToolResult, schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    execution::DriverWork,
    governance::{AuditDetails, CallBinding},
    helper::to_json_content,
    server::DbFluxServer,
    state::ServerState,
};

/// Reported when a connection implements none of the root section seam.
pub(crate) const NO_ROOT_SECTIONS_MESSAGE: &str =
    "connection declares no root sections (DriverCapabilities::ROOT_SECTIONS)";

/// Upper bound on the pages walked to prove an item id was declared. Every
/// driver today lists one page; the cap keeps a pathological listing from
/// turning one validation into an endless scan.
const MAX_VALIDATION_PAGES: usize = 100;

/// Why a root section call produced no value.
///
/// The distinction decides how the client sees it: an id the declaration does
/// not carry is a client mistake, while a driver failure is a server problem.
#[derive(Debug)]
pub(crate) enum RootSectionCallError {
    Undeclared(String),
    Driver(String),
}

impl RootSectionCallError {
    fn into_error_data(self) -> ErrorData {
        match self {
            Self::Undeclared(message) => ErrorData::invalid_params(message, None),
            Self::Driver(message) => ErrorData::internal_error(message, None),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListRootSectionsParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListRootSectionItemsParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(
        description = "Section ID from list_root_sections, for example 'buckets' on object storage"
    )]
    pub section_id: String,

    #[schemars(
        description = "Opaque page token returned as next_page_token by the previous page. Omit for the first page"
    )]
    pub page_token: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunRootSectionActionParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Section ID from list_root_sections")]
    pub section_id: String,

    #[schemars(description = "Item ID from list_root_section_items")]
    pub item_id: String,

    #[schemars(
        description = "Action ID declared for the section, listed by list_root_sections as actions[].id. \
                       Its classification decides the policy decision, so a destructive action still needs approval"
    )]
    pub action_id: String,
}

/// One item action the connection declared.
#[derive(Debug)]
pub(crate) struct DeclaredAction {
    pub(crate) action: RootSectionAction,
}

impl DeclaredAction {
    pub(crate) fn classification(&self) -> ExecutionClassification {
        self.action.classification
    }
}

/// The declaration's section with `section_id`, or the reason it has none.
pub(crate) fn declared_section(
    source: &dyn RootSectionSource,
    section_id: &str,
) -> Result<RootSectionDef, RootSectionCallError> {
    let sections = source
        .sections()
        .map_err(|error| RootSectionCallError::Driver(error.to_string()))?;

    if let Some(section) = sections.iter().find(|section| section.id == section_id) {
        return Ok(section.clone());
    }

    // This refusal runs before the authorization decision, so it names nothing
    // the client may not be allowed to list: `list_root_sections` reports the
    // declared ids, and only after policy allows it.
    Err(RootSectionCallError::Undeclared(if sections.is_empty() {
        format!(
            "the connection declares no root sections, so section '{section_id}' does not exist"
        )
    } else {
        format!("the connection declares no section '{section_id}'")
    }))
}

/// The declaration's section and item action, or the reason it has no such pair.
///
/// An action id the declaration does not carry never reaches `execute_action`,
/// and the classification this returns is the one the policy engine sees.
///
/// Reading the declaration is itself a driver call, and it happens before the
/// authorization decision because the decision needs the declared class. The
/// refusal therefore describes the mistake without listing what the connection
/// does declare.
pub(crate) fn declared_action(
    source: &dyn RootSectionSource,
    section_id: &str,
    action_id: &str,
) -> Result<DeclaredAction, RootSectionCallError> {
    let section = declared_section(source, section_id)?;

    if let Some(action) = section.item_action(action_id) {
        return Ok(DeclaredAction {
            action: action.clone(),
        });
    }

    Err(RootSectionCallError::Undeclared(
        if section.item_actions.is_empty() {
            format!(
                "section '{section_id}' declares no item actions, so '{action_id}' does not exist"
            )
        } else {
            format!("section '{section_id}' declares no action '{action_id}'")
        },
    ))
}

/// What walking a section's listing proved about one item id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ItemProof {
    /// The listing shows the item.
    Listed,
    /// The listing ended without the item.
    NotListed,
    /// The listing still had a page to read when the walk stopped, so the id was
    /// neither confirmed nor ruled out.
    BeyondValidationLimit,
}

/// Whether `item_id` appears in the section's listing, walking pages until it
/// does or the listing ends.
///
/// Items are driver data, so the only proof that an id is declared is the
/// listing itself. The walk stops at [`MAX_VALIDATION_PAGES`]; a listing that
/// still has pages left then reports [`ItemProof::BeyondValidationLimit`]
/// instead of claiming the item is absent, because it may be on a page the walk
/// never read.
pub(crate) fn item_is_declared(
    source: &dyn RootSectionSource,
    section_id: &str,
    item_id: &str,
) -> Result<ItemProof, RootSectionCallError> {
    let mut page_token: Option<String> = None;

    for _ in 0..MAX_VALIDATION_PAGES {
        let page = source
            .list_items(section_id, page_token.as_deref())
            .map_err(|error| {
                RootSectionCallError::Driver(format!(
                    "could not list items of section '{section_id}': {error}"
                ))
            })?;

        if page.items.iter().any(|item| item.id == item_id) {
            return Ok(ItemProof::Listed);
        }

        match page.next_page_token {
            Some(token) => page_token = Some(token),
            None => return Ok(ItemProof::NotListed),
        }
    }

    Ok(ItemProof::BeyondValidationLimit)
}

fn section_json(section: &RootSectionDef) -> Value {
    let actions: Vec<Value> = section
        .item_actions
        .iter()
        .map(|action| {
            json!({
                "id": action.id,
                "label": action.label.fallback,
                "label_key": action.label.key,
                "description": action.description.as_ref().map(|text| text.fallback.clone()),
                "classification": action.classification,
                "requires_confirmation": action.requires_confirmation(),
                "read_only": action.is_read_only(),
            })
        })
        .collect();

    json!({
        "id": section.id,
        "label": section.label.fallback,
        "label_key": section.label.key,
        "counted_label_key": section.counted_label_key,
        "empty_label": section.empty_label.fallback,
        "empty_label_key": section.empty_label.key,
        "presentation": section.presentation,
        "item_presentation": section.item_presentation,
        "opens_on_profile_activation": section.opens_on_profile_activation,
        "actions": actions,
    })
}

fn item_json(item: &RootSectionItem) -> Value {
    json!({ "id": item.id, "label": item.label })
}

fn listing_json(page: &RootSectionPage, connection_id: &str, section_id: &str) -> Value {
    let items: Vec<Value> = page.items.iter().map(item_json).collect();

    json!({
        "connection_id": connection_id,
        "section_id": section_id,
        "items": items,
        "next_page_token": page.next_page_token,
    })
}

impl DbFluxServer {
    /// Resolves the connection for `connection_id`.
    async fn root_section_connection(
        state: ServerState,
        connection_id: &str,
    ) -> Result<Arc<dyn Connection>, ErrorData> {
        Self::get_or_connect(state, connection_id)
            .await
            .map_err(|error| ErrorData::internal_error(error, None))
    }

    /// Runs one blocking root section call off the async worker.
    ///
    /// `RootSectionSource` methods block, and the source is borrowed from the
    /// connection, so the closure owns the connection and looks the seam up
    /// again inside the driver-work session. `work` follows the call's
    /// classification so a cancel stops a listing and never abandons an action
    /// that is already sent.
    async fn run_root_section_call<T, F>(
        connection: Arc<dyn Connection>,
        work: DriverWork,
        call: F,
    ) -> Result<T, RootSectionCallError>
    where
        F: FnOnce(&dyn RootSectionSource) -> Result<T, RootSectionCallError> + Send + 'static,
        T: Send + 'static,
    {
        // The driver-work session carries the failure as text, so the closure
        // records which kind it was and the mapping below keeps it.
        let undeclared = Arc::new(AtomicBool::new(false));
        let undeclared_in_call = undeclared.clone();

        let outcome = Self::execute_connection_blocking(connection, work, move |connection| {
            let Some(source) = connection.root_section_source() else {
                // A connection that declares no seam is a client mistake, so it
                // takes the same route as an undeclared id.
                undeclared_in_call.store(true, Ordering::SeqCst);
                return Err(NO_ROOT_SECTIONS_MESSAGE.to_string());
            };

            call(source).map_err(|error| match error {
                RootSectionCallError::Undeclared(message) => {
                    undeclared_in_call.store(true, Ordering::SeqCst);
                    message
                }
                RootSectionCallError::Driver(message) => message,
            })
        })
        .await;

        outcome.map_err(|message| match undeclared.load(Ordering::SeqCst) {
            true => RootSectionCallError::Undeclared(message),
            false => RootSectionCallError::Driver(message),
        })
    }

    /// Proves a section and action are declared, so nothing undeclared reaches
    /// `RootSectionSource::execute_action`.
    async fn declared_action_for(
        connection: &Arc<dyn Connection>,
        section_id: &str,
        action_id: &str,
    ) -> Result<DeclaredAction, ErrorData> {
        let connection = connection.clone();
        let wanted_section = section_id.to_string();
        let wanted_action = action_id.to_string();

        Self::run_root_section_call(connection, DriverWork::Cancellable, move |source| {
            declared_action(source, &wanted_section, &wanted_action)
        })
        .await
        .map_err(RootSectionCallError::into_error_data)
    }

    /// Proves the section is declared before a listing is asked for.
    async fn require_declared_section(
        connection: &Arc<dyn Connection>,
        section_id: &str,
    ) -> Result<(), ErrorData> {
        let connection = connection.clone();
        let wanted_section = section_id.to_string();

        Self::run_root_section_call(connection, DriverWork::Cancellable, move |source| {
            declared_section(source, &wanted_section).map(|_| ())
        })
        .await
        .map_err(RootSectionCallError::into_error_data)
    }

    /// Proves the item appears in the section's listing.
    async fn require_declared_item(
        connection: &Arc<dyn Connection>,
        section_id: &str,
        item_id: &str,
    ) -> Result<(), ErrorData> {
        let connection = connection.clone();
        let wanted_section = section_id.to_string();
        let wanted_item = item_id.to_string();

        let declared =
            Self::run_root_section_call(connection, DriverWork::Cancellable, move |source| {
                item_is_declared(source, &wanted_section, &wanted_item)
            })
            .await
            .map_err(RootSectionCallError::into_error_data)?;

        match declared {
            ItemProof::Listed => Ok(()),
            ItemProof::NotListed => Err(ErrorData::invalid_params(
                format!("section '{section_id}' does not list an item '{item_id}'"),
                None,
            )),
            // The id may be listed on a page the walk never read, so this is
            // neither the client's mistake nor proof of absence. Nothing acts,
            // and the message says what to do about it.
            ItemProof::BeyondValidationLimit => Err(ErrorData::internal_error(
                format!(
                    "section '{section_id}' lists more than {MAX_VALIDATION_PAGES} pages, so item \
                     '{item_id}' could not be verified and no action ran. Page through \
                     'list_root_section_items' to confirm the item."
                ),
                None,
            )),
        }
    }
}

#[tool_router(router = root_section_router, vis = "pub")]
impl DbFluxServer {
    #[tool(
        description = "List the root sections a connection declares (for example object-storage buckets), \
                       with the item actions each one offers and their classifications"
    )]
    async fn list_root_sections(
        &self,
        Parameters(params): Parameters<ListRootSectionsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();

        self.governance
            .authorize_and_execute_audited(
                "list_root_sections",
                Some(&params.connection_id),
                ExecutionClassification::Metadata,
                move || async move {
                    let connection = Self::root_section_connection(state, &connection_id).await?;

                    let sections = Self::run_root_section_call(
                        connection,
                        DriverWork::Cancellable,
                        |source| {
                            source
                                .sections()
                                .map_err(|error| RootSectionCallError::Driver(error.to_string()))
                        },
                    )
                    .await
                    .map_err(RootSectionCallError::into_error_data)?;

                    let sections: Vec<Value> = sections.iter().map(section_json).collect();

                    Ok((
                        CallToolResult::success(vec![to_json_content(&json!({
                            "connection_id": connection_id,
                            "sections": sections,
                        }))?]),
                        AuditDetails::default(),
                    ))
                },
            )
            .await
    }

    #[tool(
        description = "Return one page of the items in a root section, for example the buckets of an \
                       object-storage connection"
    )]
    async fn list_root_section_items(
        &self,
        Parameters(params): Parameters<ListRootSectionItemsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let section_id = params.section_id.clone();
        let page_token = params.page_token.clone();

        self.governance
            .authorize_and_execute_audited(
                "list_root_section_items",
                Some(&params.connection_id),
                ExecutionClassification::Metadata,
                move || async move {
                    let connection = Self::root_section_connection(state, &connection_id).await?;

                    Self::require_declared_section(&connection, &section_id).await?;

                    let listing_connection = connection.clone();
                    let wanted_section = section_id.clone();
                    let wanted_token = page_token.clone();

                    let page = Self::run_root_section_call(
                        listing_connection,
                        DriverWork::Cancellable,
                        move |source| {
                            source
                                .list_items(&wanted_section, wanted_token.as_deref())
                                .map_err(|error| RootSectionCallError::Driver(error.to_string()))
                        },
                    )
                    .await
                    .map_err(RootSectionCallError::into_error_data)?;

                    let body = listing_json(&page, &connection_id, &section_id);

                    Ok((
                        CallToolResult::success(vec![to_json_content(&body)?]),
                        AuditDetails::default(),
                    ))
                },
            )
            .await
    }

    #[tool(
        description = "Run one declared item action of a root section, for example deleting an object-storage \
                       bucket. The action's own classification decides the policy decision, so a destructive \
                       action needs approval even when other calls on the connection are allowed"
    )]
    async fn run_root_section_action(
        &self,
        Parameters(params): Parameters<RunRootSectionActionParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let section_id = params.section_id.clone();
        let item_id = params.item_id.clone();
        let action_id = params.action_id.clone();

        // Opening the connection runs PreConnect hooks and reads the keyring, so a
        // client that could not run this action at any class is refused first. The
        // action's exact class needs the connection and is authorized below.
        self.governance
            .refuse_before_connect(
                "run_root_section_action",
                &connection_id,
                &crate::governance::EVERY_CLASSIFICATION,
            )
            .await?;

        let connection = Self::root_section_connection(state, &connection_id).await?;

        // The declaration is read before authorization because the policy decision
        // needs the class the driver declared for this action.
        let declared = Self::declared_action_for(&connection, &section_id, &action_id).await?;
        let classification = declared.classification();

        // Proving the item is listed pages the driver's listing, and its refusal
        // separates a missing item from one policy denies, so it only runs early
        // for a client the policy already lets list items. Any other client gets
        // the same proof inside the authorized call, where a denial cannot observe
        // it.
        //
        // An action above `read` on a read-only connection, or one the
        // environment rule refuses, is denied by the authorization step, so the
        // walk must not answer first: a caller owed `connection_read_only` would
        // receive "no such item" instead.
        let mutates = !matches!(
            classification,
            ExecutionClassification::Metadata | ExecutionClassification::Read
        );
        let read_only_denial_is_due =
            mutates && self.state.is_read_only_connection(&connection_id).await;
        let environment_denial_is_due = matches!(
            self.state
                .environment_decision(&connection_id, classification)
                .await,
            dbflux_core::EnvironmentDecision::Refuse(_)
                | dbflux_core::EnvironmentDecision::ConfirmTyped
        );
        let item_is_checkable_early = !read_only_denial_is_due
            && !environment_denial_is_due
            && crate::governance::may_list_root_section_items(&self.state, &connection_id).await;
        if item_is_checkable_early {
            Self::require_declared_item(&connection, &section_id, &item_id).await?;
        }

        let mut binding = CallBinding::default();
        binding
            .target
            .insert("section_id".to_string(), json!(section_id));
        binding.target.insert("item_id".to_string(), json!(item_id));
        binding
            .target
            .insert("action_id".to_string(), json!(action_id));

        self.governance
            .authorize_and_execute_bound(
                "run_root_section_action",
                Some(&params.connection_id),
                classification,
                binding,
                move || async move {
                    if !item_is_checkable_early {
                        Self::require_declared_item(&connection, &section_id, &item_id).await?;
                    }

                    let run_section = section_id.clone();
                    let run_item = item_id.clone();
                    let run_action = action_id.clone();
                    let executed_section = run_section.clone();
                    let executed_item = run_item.clone();
                    let executed_action = run_action.clone();

                    Self::run_root_section_call(
                        connection,
                        DriverWork::for_classification(classification),
                        move |source| {
                            source
                                .execute_action(&run_section, &run_item, &run_action)
                                .map_err(|error| RootSectionCallError::Driver(error.to_string()))
                        },
                    )
                    .await
                    .map_err(RootSectionCallError::into_error_data)?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&json!({
                            "connection_id": connection_id,
                            "section_id": executed_section,
                            "item_id": executed_item,
                            "action_id": executed_action,
                            "classification": classification,
                            "executed": true,
                        }))?]),
                        AuditDetails::default(),
                    ))
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests;
