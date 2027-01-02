//! Tools over the saved charts of a connection.
//!
//! A chart belongs to one connection, and every tool names it, so the
//! connection's policy applies and a chart of another connection is answered
//! like a missing one.
//!
//! Charts are read and written in the DBFlux database. A headless server has no
//! interface to show them, so it neither lists nor runs these tools.

mod definition;

use dbflux_core::EgressMode;
use dbflux_policy::ExecutionClassification;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::viz_saved_charts::{
    SavedChartDto, SavedChartsRepository, VersionedWrite,
};
use rmcp::{
    ErrorData, handler::server::wrapper::Parameters, model::CallToolResult, schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;
use uuid::Uuid;

use self::definition::{ChartChanges, new_chart};
use crate::{
    execution::{CancelTarget, DriverWork, run_driver_work},
    governance::{AuditDetails, CallBinding},
    helper::to_json_content,
    server::DbFluxServer,
    state::ServerState,
};

/// The tools of this module, for the places that hide or refuse them together.
pub(crate) const SAVED_CHART_TOOLS: [&str; 5] = [
    "list_saved_charts",
    "get_saved_chart",
    "create_saved_chart",
    "update_saved_chart",
    "delete_saved_chart",
];

/// Whether this server serves charts to nobody who could see them.
pub(crate) fn is_headless(state: &ServerState) -> bool {
    matches!(state.egress, EgressMode::Daemon(_))
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListSavedChartsParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetSavedChartParams {
    #[schemars(description = "Connection ID the chart belongs to")]
    pub connection_id: String,

    #[schemars(description = "Chart ID, as list_saved_charts returns it")]
    pub chart_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateSavedChartParams {
    #[schemars(description = "Connection ID the chart belongs to")]
    pub connection_id: String,

    #[schemars(description = "Chart name, not empty")]
    pub name: String,

    #[schemars(
        description = "Query the chart runs on every refresh, in the connection's query language. It must only read"
    )]
    pub query: String,

    #[schemars(description = "line, bar, scatter, area, stacked_bar, pie or number")]
    pub chart_kind: String,

    #[schemars(description = "Zero-based index of the result column on the X axis")]
    pub x_column: i64,

    #[schemars(description = "Zero-based indexes of the result columns to plot, at least one")]
    pub y_columns: Vec<i64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct UpdateSavedChartParams {
    #[schemars(description = "Connection ID the chart belongs to")]
    pub connection_id: String,

    #[schemars(description = "Chart ID")]
    pub chart_id: String,

    #[schemars(
        description = "The updated_at of the chart the change is based on. The update is refused if the chart changed since"
    )]
    pub base_version: i64,

    #[schemars(description = "New name. Omitted fields keep their value")]
    pub name: Option<String>,

    #[schemars(description = "New query, which must only read. Query charts only")]
    pub query: Option<String>,

    #[schemars(
        description = "line, bar, scatter, area, stacked_bar, pie or number. Query charts only"
    )]
    pub chart_kind: Option<String>,

    #[schemars(description = "Zero-based index of the X axis column. Query charts only")]
    pub x_column: Option<i64>,

    #[schemars(description = "Zero-based indexes of the plotted columns. Query charts only")]
    pub y_columns: Option<Vec<i64>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteSavedChartParams {
    #[schemars(description = "Connection ID the chart belongs to")]
    pub connection_id: String,

    #[schemars(description = "Chart ID")]
    pub chart_id: String,

    #[schemars(
        description = "The updated_at of the chart being deleted. The delete is refused if the chart changed since"
    )]
    pub base_version: i64,
}

#[tool_router(router = saved_charts_router, vis = "pub")]
impl DbFluxServer {
    #[tool(description = "List the saved charts of a connection")]
    async fn list_saved_charts(
        &self,
        Parameters(params): Parameters<ListSavedChartsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        self.refuse_headless_charts()?;
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();

        self.governance
            .authorize_and_execute(
                "list_saved_charts",
                Some(&params.connection_id),
                ExecutionClassification::Metadata,
                move || async move {
                    let profile_id = parse_id("connection_id", &connection_id)?;
                    let charts =
                        with_repository(&state, DriverWork::Cancellable, move |repository| {
                            repository
                                .list_by_profile(profile_id)
                                .map_err(storage_error)
                        })
                        .await?;

                    respond(&serde_json::json!({
                        "charts": charts.iter().map(definition::summary).collect::<Vec<_>>(),
                    }))
                },
            )
            .await
    }

    #[tool(description = "Get the definition of one saved chart, with its updated_at version")]
    async fn get_saved_chart(
        &self,
        Parameters(params): Parameters<GetSavedChartParams>,
    ) -> Result<CallToolResult, ErrorData> {
        self.refuse_headless_charts()?;
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let chart_id = params.chart_id.clone();

        self.governance
            .authorize_and_execute_bound(
                "get_saved_chart",
                Some(&params.connection_id),
                ExecutionClassification::Read,
                chart_binding(&params.chart_id, None),
                move || async move {
                    let chart = load_chart(&state, &connection_id, &chart_id).await?;

                    respond(&definition::details(&chart))
                        .map(|result| (result, AuditDetails::default()))
                },
            )
            .await
    }

    #[tool(
        description = "Save a new chart over a read-only query. Columns are zero-based indexes into the query result"
    )]
    async fn create_saved_chart(
        &self,
        Parameters(params): Parameters<CreateSavedChartParams>,
    ) -> Result<CallToolResult, ErrorData> {
        const TOOL: &str = "create_saved_chart";

        self.refuse_headless_charts()?;
        let connection_id = params.connection_id.clone();
        self.governance
            .refuse_before_connect(TOOL, &connection_id, &[ExecutionClassification::Write])
            .await?;

        let chart_id = Uuid::new_v4();
        let binding = chart_binding(&chart_id.to_string(), None);
        let (chart, readable) = match self.created_chart(chart_id, params).await {
            Ok(created) => created,
            Err(error) => {
                return Err(self
                    .refuse_chart_write(TOOL, &connection_id, &binding, error)
                    .await);
            }
        };

        let state = self.state.clone();

        self.governance
            .authorize_and_execute_bound(
                TOOL,
                Some(&connection_id),
                ExecutionClassification::Write,
                binding,
                move || async move {
                    readable?;
                    state.refuse_if_closing().map_err(connection_error)?;

                    let stored =
                        with_repository(&state, DriverWork::PointOfNoReturn, move |repository| {
                            let version = repository.insert_new(&chart).map_err(storage_error)?;

                            Ok(SavedChartDto {
                                created_at: version,
                                updated_at: version,
                                ..chart
                            })
                        })
                        .await?;

                    respond(&definition::details(&stored))
                        .map(|result| (result, AuditDetails::default()))
                },
            )
            .await
    }

    #[tool(
        description = "Change a saved chart, based on the updated_at it was read at. Only the name of a chart that has no query can change"
    )]
    async fn update_saved_chart(
        &self,
        Parameters(params): Parameters<UpdateSavedChartParams>,
    ) -> Result<CallToolResult, ErrorData> {
        const TOOL: &str = "update_saved_chart";

        self.refuse_headless_charts()?;
        let connection_id = params.connection_id.clone();
        let chart_id = params.chart_id.clone();
        let base_version = params.base_version;
        self.governance
            .refuse_before_connect(TOOL, &connection_id, &[ExecutionClassification::Write])
            .await?;

        let binding = chart_binding(&chart_id, Some(base_version));
        let (chart, readable) = match self.changed_chart(params).await {
            Ok(changed) => changed,
            Err(error) => {
                return Err(self
                    .refuse_chart_write(TOOL, &connection_id, &binding, error)
                    .await);
            }
        };

        let state = self.state.clone();

        self.governance
            .authorize_and_execute_bound(
                TOOL,
                Some(&connection_id),
                ExecutionClassification::Write,
                binding,
                move || async move {
                    readable?;
                    state.refuse_if_closing().map_err(connection_error)?;

                    let stored =
                        with_repository(&state, DriverWork::PointOfNoReturn, move |repository| {
                            let outcome = repository
                                .update_if_version(&chart, base_version)
                                .map_err(storage_error)?;
                            let updated_at = written_version(outcome, &chart.id)?;

                            Ok(SavedChartDto {
                                updated_at,
                                ..chart
                            })
                        })
                        .await?;

                    respond(&definition::details(&stored))
                        .map(|result| (result, AuditDetails::default()))
                },
            )
            .await
    }

    #[tool(description = "Delete a saved chart, based on the updated_at it was read at")]
    async fn delete_saved_chart(
        &self,
        Parameters(params): Parameters<DeleteSavedChartParams>,
    ) -> Result<CallToolResult, ErrorData> {
        self.refuse_headless_charts()?;
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let chart_id = params.chart_id.clone();
        let base_version = params.base_version;

        self.governance
            .authorize_and_execute_bound(
                "delete_saved_chart",
                Some(&params.connection_id),
                ExecutionClassification::Destructive,
                chart_binding(&params.chart_id, Some(base_version)),
                move || async move {
                    let profile_id = parse_id("connection_id", &connection_id)?.to_string();
                    let id = parse_id("chart_id", &chart_id)?.to_string();
                    state.refuse_if_closing().map_err(connection_error)?;

                    let deleted = id.clone();
                    with_repository(&state, DriverWork::PointOfNoReturn, move |repository| {
                        let outcome = repository
                            .delete_if_version(&id, &profile_id, base_version)
                            .map_err(storage_error)?;

                        written_version(outcome, &id)
                    })
                    .await?;

                    respond(&serde_json::json!({ "deleted": true, "chart_id": deleted }))
                        .map(|result| (result, AuditDetails::default()))
                },
            )
            .await
    }
}

impl DbFluxServer {
    fn refuse_headless_charts(&self) -> Result<(), ErrorData> {
        if is_headless(&self.state) {
            return Err(ErrorData::invalid_request(
                "Saved charts are not available on a headless server: it has no interface to show them",
                None,
            ));
        }

        Ok(())
    }

    /// Records the refusal of a write that was not authorized yet.
    async fn refuse_chart_write(
        &self,
        tool: &str,
        connection_id: &str,
        binding: &CallBinding,
        error: ErrorData,
    ) -> ErrorData {
        self.governance
            .refuse_call(
                tool,
                connection_id,
                ExecutionClassification::Write,
                binding,
                error,
            )
            .await
    }

    /// The chart a create call describes, and whether its query may be saved, as
    /// [`Self::require_read_query`] tells it.
    async fn created_chart(
        &self,
        chart_id: Uuid,
        params: CreateSavedChartParams,
    ) -> Result<(SavedChartDto, Result<(), ErrorData>), ErrorData> {
        let connection_id = params.connection_id.clone();
        let chart = new_chart(chart_id, params)?;
        let readable = self.require_read_query(&connection_id, &chart).await?;

        Ok((chart, readable))
    }

    /// The stored chart with the changes of an update applied, and whether its
    /// query may be saved, as [`Self::require_read_query`] tells it.
    async fn changed_chart(
        &self,
        params: UpdateSavedChartParams,
    ) -> Result<(SavedChartDto, Result<(), ErrorData>), ErrorData> {
        let connection_id = params.connection_id.clone();
        let mut chart = load_chart(&self.state, &connection_id, &params.chart_id).await?;
        if chart.updated_at != params.base_version {
            return Err(stale_error(chart.updated_at));
        }

        ChartChanges::from(params).apply_to(&mut chart)?;
        let readable = self.require_read_query(&connection_id, &chart).await?;

        Ok((chart, readable))
    }

    /// Refuses the query of a chart that does more than read, since the chart
    /// runs it again on every refresh. Charts without a query pass.
    ///
    /// The outer error is the refusal, returned before the call is authorized so
    /// nobody is asked to approve it. A connection that cannot be opened is the
    /// inner error: it is returned only by an authorized call.
    async fn require_read_query(
        &self,
        connection_id: &str,
        chart: &SavedChartDto,
    ) -> Result<Result<(), ErrorData>, ErrorData> {
        let Some(query) = chart.source_query.as_deref() else {
            return Ok(Ok(()));
        };

        let connection = match Self::get_or_connect(self.state.clone(), connection_id).await {
            Ok(connection) => connection,
            Err(error) => return Ok(Err(connection_error(error))),
        };
        let classification = Self::detect_execution_classification(
            query,
            &connection.metadata().query_language,
            Some(connection.language_service()),
        );

        if !matches!(
            classification,
            ExecutionClassification::Metadata | ExecutionClassification::Read
        ) {
            let label = serde_json::json!(classification);
            return Err(ErrorData::invalid_params(
                format!(
                    "`query`: a saved chart runs its query on every refresh, so it must only read; this one classifies as {}",
                    label.as_str().unwrap_or("unknown")
                ),
                None,
            ));
        }

        Ok(Ok(()))
    }
}

/// What the audit record and the approval of a chart call name.
fn chart_binding(chart_id: &str, base_version: Option<i64>) -> CallBinding {
    let mut binding = CallBinding::default();
    binding
        .target
        .insert("chart_id".to_string(), serde_json::json!(chart_id));
    if let Some(base_version) = base_version {
        binding
            .target
            .insert("base_version".to_string(), serde_json::json!(base_version));
    }

    binding
}

fn respond<T: serde::Serialize>(value: &T) -> Result<CallToolResult, ErrorData> {
    Ok(CallToolResult::success(vec![to_json_content(value)?]))
}

fn parse_id(field: &str, value: &str) -> Result<Uuid, ErrorData> {
    Uuid::parse_str(value)
        .map_err(|_| ErrorData::invalid_params(format!("`{field}`: not a valid ID"), None))
}

/// The chart of `connection_id` with that id. A chart of another connection is
/// reported like a missing one.
async fn load_chart(
    state: &ServerState,
    connection_id: &str,
    chart_id: &str,
) -> Result<SavedChartDto, ErrorData> {
    let profile_id = parse_id("connection_id", connection_id)?.to_string();
    let id = parse_id("chart_id", chart_id)?;

    let chart = with_repository(state, DriverWork::Cancellable, move |repository| {
        repository.get_full_chart(id).map_err(storage_error)
    })
    .await?;

    chart
        .filter(|chart| chart.profile_id == profile_id)
        .ok_or_else(|| not_found_error(&id.to_string()))
}

/// Runs `operation` on the saved charts of the DBFlux database, off the async
/// workers. A write is a point of no return for a cancelled request.
async fn with_repository<T: Send + 'static>(
    state: &ServerState,
    work: DriverWork,
    operation: impl FnOnce(SavedChartsRepository) -> Result<T, ErrorData> + Send + 'static,
) -> Result<T, ErrorData> {
    let Some(path) = state.profile_store_path.clone() else {
        return Err(ErrorData::internal_error(
            "Saved charts need the DBFlux database, and this server has none",
            None,
        ));
    };

    // The database is DBFlux's own, so a cancel has no connection to stop.
    run_driver_work(CancelTarget::default(), work, move || {
        let storage = StorageRuntime::for_path(path).map_err(storage_error)?;
        let repository = storage.saved_charts().map_err(storage_error)?;

        operation(repository)
    })
    .await
    .map_err(storage_error)?
}

fn written_version(outcome: VersionedWrite, chart_id: &str) -> Result<i64, ErrorData> {
    match outcome {
        VersionedWrite::Written { updated_at } => Ok(updated_at),
        VersionedWrite::Stale { current } => Err(stale_error(current)),
        VersionedWrite::Missing => Err(not_found_error(chart_id)),
    }
}

fn not_found_error(chart_id: &str) -> ErrorData {
    ErrorData::invalid_params(format!("Saved chart not found: {chart_id}"), None)
}

fn stale_error(current: i64) -> ErrorData {
    ErrorData::invalid_params(
        format!(
            "`base_version`: the saved chart changed since it was read (current version {current}). Read it again with get_saved_chart"
        ),
        Some(serde_json::json!({ "code": "stale_version" })),
    )
}

fn storage_error(error: impl std::fmt::Display) -> ErrorData {
    ErrorData::internal_error(format!("Saved chart storage failed: {error}"), None)
}

fn connection_error(error: String) -> ErrorData {
    ErrorData::internal_error(error, None)
}
