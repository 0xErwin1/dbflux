//! The body of a machine's call in the approvals view (05): the field grid,
//! the statement the call would run, and a sample of the rows it would touch.

use super::plan_layout::lay_out;
use bolt::primitives::CodeView;
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::modal_frame;
use dbflux_components::primitives::{
    Badge, BadgeTone, Chamfer, EnvTag, Icon, Text, environment_badge_tone,
};
use dbflux_components::tokens::{
    ApprovalsMetrics, ChamferCut, ChromeColors, DocumentMetrics, ModalMetrics,
};
use dbflux_core::{ConnectionEnvironment, QueryLanguage};
use dbflux_ipc::daemon_socket::{ApprovalDetail, RowEstimate, RowSample};
use dbflux_machine_link::{EstimateLine, estimate_line, group_thousands};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use super::{MachineSource, Reach};
use crate::governance::McpApprovalsView;

/// Fields per row of the grid, as the artboard lays them out.
const DETAIL_GRID_COLUMNS: usize = 4;

/// The tag of the environment a machine reports for a connection, in the
/// tone the sidebar gives that environment. An environment the desktop does
/// not know by id is a custom one: it keeps its name in the neutral tone.
pub(in crate::governance) fn environment_tag(environment: &str) -> EnvTag {
    match known_environment(environment) {
        Some(known) => EnvTag::for_environment(known),
        None => EnvTag::new(environment.to_string()).tone(environment_tone(environment)),
    }
}

/// The tone an environment id takes: the sidebar's for a built-in one,
/// neutral for a custom one.
pub(super) fn environment_tone(environment: &str) -> BadgeTone {
    known_environment(environment).map_or(BadgeTone::Neutral, environment_badge_tone)
}

/// The built-in environment a machine names, by id (`development`) or by
/// variant name (`Development`), which is how the approval detail spells it.
pub(super) fn known_environment(environment: &str) -> Option<ConnectionEnvironment> {
    ConnectionEnvironment::from_id(&environment.to_ascii_lowercase())
}

/// A labelled field of the grid. The value wraps instead of truncating, so a
/// long policy sentence is read whole.
fn grid_field(id: &'static str, label: String, value: impl IntoElement, cx: &App) -> Stateful<Div> {
    let theme = cx.theme();

    div()
        .id(id)
        .flex()
        .flex_col()
        .min_w_0()
        .gap(DocumentMetrics::DETAIL_LABEL_GAP)
        .child(
            div()
                .text_size(DocumentMetrics::DETAIL_LABEL_FONT)
                .text_color(theme.muted_foreground)
                .child(label),
        )
        .child(
            div()
                .min_w_0()
                .font_family(dbflux_components::fonts::editor_family(cx))
                .text_size(DocumentMetrics::TABLE_CELL_FONT)
                .text_color(ChromeColors::strong(theme))
                .child(value),
        )
}

fn icon_value(icon: AppIcon, color: Hsla, value: String) -> Div {
    div()
        .flex()
        .items_center()
        .gap(ApprovalsMetrics::VALUE_ICON_GAP)
        .child(
            Icon::new(icon)
                .size(ApprovalsMetrics::VALUE_ICON)
                .color(color),
        )
        .child(value)
}

/// A value with a muted line under it.
fn with_hint(value: impl IntoElement, hint: String, cx: &App) -> Div {
    div().flex().flex_col().child(value).child(
        div()
            .text_size(ApprovalsMetrics::META_FONT)
            .text_color(cx.theme().muted_foreground)
            .child(hint),
    )
}

/// A section under its label and the muted line that says where it comes
/// from.
fn section(title: String, hint: String, body: impl IntoElement) -> Div {
    div()
        .flex()
        .flex_col()
        .gap(ApprovalsMetrics::SECTION_TITLE_GAP)
        .child(
            div()
                .flex()
                .items_baseline()
                .gap(ApprovalsMetrics::TITLE_GAP)
                .child(Text::label(title).font_size(ApprovalsMetrics::SECTION_LABEL_FONT))
                .child(Text::caption(hint)),
        )
        .child(body)
}

impl McpApprovalsView {
    pub(super) fn machine_detail_body(
        &self,
        source: &MachineSource,
        detail: &ApprovalDetail,
        cx: &App,
    ) -> AnyElement {
        let machine = source.name.clone();
        let plan_hint = if detail.plan.text.is_some() {
            dbflux_i18n::t!(
                "document.governance.machine.plan_hint",
                machine = machine.clone()
            )
        } else {
            dbflux_i18n::t!(
                "document.governance.machine.plan_arguments_hint",
                machine = machine.clone()
            )
        };

        div()
            .flex()
            .flex_col()
            .gap(ApprovalsMetrics::SECTION_GAP)
            .child(Self::field_grid(source, detail, cx))
            .child(section(
                dbflux_i18n::t!("document.governance.machine.plan_title"),
                plan_hint,
                Self::plan_block(detail, cx),
            ))
            .when_some(Self::sample_table(detail, &machine, cx), |body, sample| {
                body.child(sample)
            })
            .into_any_element()
    }

    /// The fields of the call in rows of [`DETAIL_GRID_COLUMNS`].
    fn field_grid(source: &MachineSource, detail: &ApprovalDetail, cx: &App) -> Div {
        let fields = Self::detail_fields(source, detail, cx);
        let mut grid_rows = Vec::new();
        let mut fields = fields.into_iter().peekable();
        while fields.peek().is_some() {
            let mut row = div().flex().gap(ApprovalsMetrics::GRID_GAP);
            for _ in 0..DETAIL_GRID_COLUMNS {
                let cell = div().flex_1().min_w_0();
                row = row.child(match fields.next() {
                    Some(field) => cell.child(field),
                    None => cell,
                });
            }
            grid_rows.push(row);
        }

        div()
            .flex()
            .flex_col()
            .gap(ApprovalsMetrics::GRID_GAP)
            .children(grid_rows)
    }

    fn detail_fields(source: &MachineSource, detail: &ApprovalDetail, cx: &App) -> Vec<AnyElement> {
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);
        let machine = source.name.clone();
        let client_name = detail
            .client
            .label
            .clone()
            .unwrap_or_else(|| detail.client.id.clone());
        let machine_state = match &source.reach {
            Reach::Connected { version } => dbflux_i18n::t!(
                "document.governance.machine.connected_line",
                version = version.clone()
            ),
            Reach::Down { .. } => dbflux_i18n::t!("document.governance.machine.down_line"),
        };
        let connection = detail
            .connection
            .profile_name
            .clone()
            .unwrap_or_else(|| detail.connection.id.clone());
        let classification = match super::classification_of(&detail.approval.classification) {
            Some(classification) => Badge::new(
                Self::classification_display(classification),
                Self::classification_tone(classification),
            ),
            None => Badge::new(detail.approval.classification.clone(), BadgeTone::Neutral),
        };
        let transaction = match detail.transaction_mode.as_str() {
            "single_statement" => dbflux_i18n::t!("document.governance.machine.tx_single"),
            _ => dbflux_i18n::t!("document.governance.machine.tx_unknown"),
        };

        vec![
            grid_field(
                "approval-field-client",
                dbflux_i18n::t!("document.governance.machine.client"),
                with_hint(
                    icon_value(AppIcon::Bot, tint, client_name),
                    dbflux_i18n::t!(
                        "document.governance.machine.client_id",
                        id = detail.client.id.clone()
                    ),
                    cx,
                ),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-machine",
                dbflux_i18n::t!("document.governance.machine.machine"),
                with_hint(
                    icon_value(AppIcon::Server, theme.info, machine.clone()),
                    machine_state,
                    cx,
                ),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-connection",
                dbflux_i18n::t!("document.governance.connection"),
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap(ApprovalsMetrics::VALUE_ICON_GAP)
                    .child(icon_value(
                        AppIcon::Database,
                        theme.info,
                        connection.clone(),
                    ))
                    .when_some(
                        detail.connection.environment.clone(),
                        |line, environment| line.child(environment_tag(&environment)),
                    ),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-classification",
                dbflux_i18n::t!("document.governance.classification_label"),
                div()
                    .flex()
                    .child(div().id("approval-classification").child(classification)),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-policy",
                dbflux_i18n::t!("document.governance.machine.policy"),
                detail.rule.summary.clone(),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-rows-affected",
                dbflux_i18n::t!("document.governance.machine.rows_affected"),
                Self::estimate_value(detail, &machine, cx),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-runs-as",
                dbflux_i18n::t!("document.governance.machine.runs_as"),
                Self::runs_as_value(detail, &connection, cx),
                cx,
            )
            .into_any_element(),
            grid_field(
                "approval-field-transaction",
                dbflux_i18n::t!("document.governance.machine.transaction"),
                transaction,
                cx,
            )
            .into_any_element(),
        ]
    }

    fn estimate_value(detail: &ApprovalDetail, machine: &str, cx: &App) -> Div {
        match estimate_line(&detail.estimate) {
            EstimateLine::Rows { rows, exact } => with_hint(
                if exact {
                    group_thousands(rows)
                } else {
                    dbflux_i18n::t!(
                        "document.governance.machine.rows_estimated",
                        rows = group_thousands(rows)
                    )
                },
                dbflux_i18n::t!(
                    "document.governance.machine.rows_source",
                    machine = machine.to_string()
                ),
                cx,
            ),
            EstimateLine::Unavailable { reason } => with_hint(
                dbflux_i18n::t!("document.governance.machine.rows_unavailable"),
                reason,
                cx,
            ),
        }
    }

    fn runs_as_value(detail: &ApprovalDetail, connection: &str, cx: &App) -> Div {
        let value = match &detail.runs_as {
            Some(user) => dbflux_i18n::t!(
                "document.governance.machine.runs_as_value",
                user = user.clone(),
                connection = connection.to_string()
            ),
            None => dbflux_i18n::t!("document.governance.machine.runs_as_unknown"),
        };
        with_hint(
            value,
            dbflux_i18n::t!("document.governance.machine.runs_as_hint"),
            cx,
        )
    }

    /// The statement the machine would run, highlighted in its language, or
    /// the arguments it holds when it could not write one.
    fn plan_block(detail: &ApprovalDetail, cx: &App) -> Div {
        let theme = cx.theme();
        let (statement, language) = plan_source(detail);
        let mut code = CodeView::new("approval-plan", statement);
        if let Some(language) = language {
            code = code.language(language);
        }

        div()
            .relative()
            .px(ApprovalsMetrics::CODE_PADDING_X)
            .py(ApprovalsMetrics::CODE_PADDING_Y)
            .font_family(dbflux_components::fonts::editor_family(cx))
            .line_height(relative(ApprovalsMetrics::CODE_LINE_HEIGHT))
            .text_color(ChromeColors::strong(theme))
            .child(
                Chamfer::new(ChamferCut::INPUT)
                    .fill(theme.background)
                    .border(theme.border),
            )
            .child(code)
    }

    fn sample_table(detail: &ApprovalDetail, machine: &str, cx: &App) -> Option<AnyElement> {
        let title = dbflux_i18n::t!("document.governance.machine.sample_title");
        match &detail.sample {
            RowSample::Available {
                columns,
                rows,
                truncated,
                redacted_columns,
            } => {
                let total = match &detail.estimate {
                    RowEstimate::Available { rows, .. } => group_thousands(*rows),
                    _ => String::from("?"),
                };
                let hint = if *truncated {
                    dbflux_i18n::t!(
                        "document.governance.machine.sample_hint",
                        shown = rows.len(),
                        total = total,
                        machine = machine
                    )
                } else {
                    dbflux_i18n::t!(
                        "document.governance.machine.sample_hint_all",
                        shown = rows.len(),
                        machine = machine
                    )
                };
                let lines: Vec<Vec<String>> = rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .enumerate()
                            .map(|(index, value)| {
                                let hidden = columns
                                    .get(index)
                                    .is_some_and(|column| redacted_columns.contains(column));
                                if hidden {
                                    "[REDACTED]".to_string()
                                } else {
                                    value.as_display_string()
                                }
                            })
                            .collect()
                    })
                    .collect();
                Some(section(title, hint, sample_frame(columns, lines, cx)).into_any_element())
            }
            RowSample::Unavailable { reason } => Some(
                section(
                    title,
                    dbflux_i18n::t!(
                        "document.governance.machine.sample_unavailable",
                        reason = reason.clone()
                    ),
                    div(),
                )
                .into_any_element(),
            ),
        }
    }
}

/// What the plan block shows and the grammar that colors it: the statement in
/// the language the machine named, or the arguments as JSON. A SQL statement
/// is laid out on lines because the machine sends it on one.
pub(super) fn plan_source(detail: &ApprovalDetail) -> (String, Option<String>) {
    match &detail.plan.text {
        Some(text) => {
            let grammar = detail.plan.language.as_deref().and_then(plan_grammar);
            let shown = match grammar.as_deref() {
                Some("sql") => lay_out(text),
                _ => text.clone(),
            };
            (shown, grammar)
        }
        None => (
            serde_json::to_string_pretty(&detail.plan.arguments).unwrap_or_default(),
            Some("json".to_string()),
        ),
    }
}

/// The grammar that colors a plan in `language`, which the machine names by
/// the variant of its query language (`Sql`, `MongoQuery`) or by a grammar
/// (`json`). A language this build does not know stays plain.
fn plan_grammar(language: &str) -> Option<String> {
    let query_language = match language.to_ascii_lowercase().as_str() {
        "sql" => QueryLanguage::Sql,
        "cloudwatchlogsinsightsql" => QueryLanguage::CloudWatchLogsInsightsQl,
        "opensearchppl" => QueryLanguage::OpenSearchPpl,
        "opensearchsql" => QueryLanguage::OpenSearchSql,
        "mongoquery" => QueryLanguage::MongoQuery,
        "rediscommands" => QueryLanguage::RedisCommands,
        "cypher" => QueryLanguage::Cypher,
        "influxquery" => QueryLanguage::InfluxQuery,
        "flux" => QueryLanguage::Flux,
        "cql" => QueryLanguage::Cql,
        "lua" => QueryLanguage::Lua,
        "python" => QueryLanguage::Python,
        "bash" => QueryLanguage::Bash,
        "json" => return Some("json".to_string()),
        _ => return None,
    };
    Some(query_language.editor_mode().to_string())
}

/// The sample rows in the app's framed table: a header row over a row per
/// sampled record, each line under a rule.
fn sample_frame(columns: &[String], lines: Vec<Vec<String>>, cx: &App) -> impl IntoElement {
    let theme = cx.theme();
    let row = |cells: Vec<String>| {
        div()
            .flex()
            .items_center()
            .min_h(ModalMetrics::TABLE_ROW_HEIGHT)
            .px(ModalMetrics::LIST_ROW_PADDING_X)
            .gap(ApprovalsMetrics::GRID_GAP)
            .children(
                cells
                    .into_iter()
                    .map(|cell| div().flex_1().min_w_0().truncate().child(cell)),
            )
    };

    let header = row(columns.to_vec())
        .border_b_1()
        .border_color(theme.input)
        .text_size(ModalMetrics::TABLE_HEADER_FONT)
        .text_color(theme.muted_foreground);
    let body = lines.into_iter().map(|cells| {
        row(cells)
            .border_b_1()
            .border_color(theme.table_row_border)
            .text_color(ChromeColors::strong(theme))
    });

    modal_frame(cx)
        .id("approval-sample")
        .font_family(dbflux_components::fonts::editor_family(cx))
        .text_size(ModalMetrics::CODE_FONT)
        .child(header)
        .children(body)
}
