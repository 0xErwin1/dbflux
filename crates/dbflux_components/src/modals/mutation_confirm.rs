use crate::controls::{Button, ButtonVariant, Checkbox, InputEvent, InputState};
use crate::icons::AppIcon;
use crate::modals::modal::{Modal, ModalFocus, ModalVariant};
use crate::modals::parts::{modal_code, modal_field, modal_lead};
use crate::primitives::{SurfaceRole, surface};
use crate::tokens::{FontSizes, ModalMetrics, Spacing};
use dbflux_core::LogErr;
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, Focusable, SharedString, Subscription, Window, div, px};
use gpui_component::ActiveTheme;

/// Width of the hard (type-to-confirm) mutation dialog.
const HARD_CONFIRM_WIDTH: gpui::Pixels = px(520.0);

/// The text a person typed into the confirmation field of the hard dialog,
/// as the dialog captured it when they confirmed.
///
/// Only the dialog creates one, so a gate that needs proof of typing can tell a
/// confirmation a person gave from one a caller made up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedEntry(String);

impl TypedEntry {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// An entry that no dialog captured, for tests of the code that checks
    /// entries.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(text: impl Into<String>) -> Self {
        Self(text.into())
    }
}

/// The environment a confirmation is about: its tag and the line naming the
/// rule that asked for the confirmation.
#[derive(Clone, Debug)]
pub struct MutationConfirmEnvironment {
    pub definition: dbflux_core::EnvironmentDefinition,
    pub rule_line: String,
}

/// Outcome emitted by both mutation confirmation modals when resolved.
#[derive(Clone, Debug)]
pub enum MutationConfirmOutcome {
    Confirmed,
    Cancelled,
}

// =============================================================================
// ModalMutationConfirm (Default / light confirmation — E-1)
// =============================================================================

/// Request payload for the light mutation confirmation modal.
#[derive(Clone, Debug)]
pub struct MutationConfirmRequest {
    /// Short description of the operation, shown in the body (e.g. "Delete 42 rows from users").
    pub summary: String,
    /// SQL preview text displayed in the code block.
    pub sql_preview: String,
    /// Optional pre-fetched sample rows shown below the SQL preview.
    ///
    /// Each item is a `Vec<String>` — one string per column value.
    pub sample_rows: Option<Vec<Vec<String>>>,
    /// Column headers for the sample-rows table.
    pub sample_columns: Vec<String>,
}

/// Light mutation confirmation modal (E-1).
///
/// Shows summary, SQL preview, and optional sample rows. No type-to-confirm
/// or opt-in checkbox. Used for UPDATE/DELETE where the row count is small
/// and the driver does not require extra confirmation.
pub struct ModalMutationConfirm {
    request: Option<MutationConfirmRequest>,
    visible: bool,
    focus: ModalFocus,
}

impl ModalMutationConfirm {
    pub fn new(_window: &mut Window, cx: &mut Context<Self>) -> Self {
        Self {
            request: None,
            visible: false,
            focus: ModalFocus::new(cx),
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(&mut self, request: MutationConfirmRequest, cx: &mut Context<Self>) {
        self.request = Some(request);
        self.visible = true;
        self.focus.focus_on_next_render();
        cx.notify();
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.request = None;
        self.focus.restore(cx);
        cx.notify();
    }

    /// Run the mutation, as the Confirm button does.
    pub fn confirm(&mut self, cx: &mut Context<Self>) {
        cx.emit(MutationConfirmOutcome::Confirmed);
        self.close(cx);
    }

    /// Dismiss the modal without running the mutation.
    pub fn cancel(&mut self, cx: &mut Context<Self>) {
        cx.emit(MutationConfirmOutcome::Cancelled);
        self.close(cx);
    }
}

impl EventEmitter<MutationConfirmOutcome> for ModalMutationConfirm {}

impl Render for ModalMutationConfirm {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }

        self.focus.apply_pending(window, cx);

        let Some(ref request) = self.request else {
            return div().into_any_element();
        };

        let theme = cx.theme();
        let summary = request.summary.clone();
        let sql = request.sql_preview.trim().to_string();
        let sample_rows = request.sample_rows.clone();
        let sample_columns = request.sample_columns.clone();

        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(summary, cx))
            .child(modal_code(sql, cx));

        // Sample rows preview
        match sample_rows {
            Some(rows) if !rows.is_empty() => {
                let mut table = div().flex().flex_col().gap(Spacing::XS);

                // Header row
                let mut header_row = div().flex().flex_row().gap(Spacing::SM);
                for col in &sample_columns {
                    header_row = header_row.child(
                        div()
                            .flex_1()
                            .text_size(FontSizes::XS)
                            .font_weight(gpui::FontWeight::SEMIBOLD)
                            .text_color(theme.muted_foreground)
                            .child(SharedString::from(col.clone())),
                    );
                }
                table = table.child(header_row);

                for row_vals in rows.iter().take(5) {
                    let mut data_row = div().flex().flex_row().gap(Spacing::SM);
                    for val in row_vals {
                        data_row = data_row.child(
                            div()
                                .flex_1()
                                .text_size(FontSizes::XS)
                                .font_family(crate::fonts::editor_family(cx))
                                .text_color(theme.foreground)
                                .child(SharedString::from(val.clone())),
                        );
                    }
                    table = table.child(data_row);
                }

                body = body.child(
                    surface(SurfaceRole::Raised, cx)
                        .w_full()
                        .p(Spacing::SM)
                        .child(table),
                );
            }
            Some(_) | None => {
                body = body.child(
                    div()
                        .text_size(FontSizes::XS)
                        .text_color(theme.muted_foreground)
                        .child(dbflux_i18n::t!(
                            "modals.mutation_confirm.sample_unavailable"
                        )),
                );
            }
        }

        let footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "mutation-confirm-cancel",
                    dbflux_i18n::t!("modals.mutation_confirm.cancel"),
                )
                .variant(ButtonVariant::Secondary)
                .on_click(cx.listener(|this, _event, _window, cx| {
                    this.cancel(cx);
                })),
            )
            .child(
                Button::new(
                    "mutation-confirm-ok",
                    dbflux_i18n::t!("modals.mutation_confirm.confirm"),
                )
                .variant(ButtonVariant::Primary)
                .icon(AppIcon::Play)
                .on_click(cx.listener(|this, _event, _window, cx| {
                    this.confirm(cx);
                })),
            );

        Modal::new(dbflux_i18n::t!("modals.mutation_confirm.title"))
            .body(body)
            .footer(footer)
            .icon(AppIcon::TriangleAlert)
            .variant(ModalVariant::Default)
            .width(ModalMetrics::WIDTH)
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.cancel(cx)).log_err();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.confirm(cx)).log_err();
                }
            })
            .into_any_element()
    }
}

// =============================================================================
// ModalMutationConfirmHard (Danger + TypeToConfirm + opt-in checkbox — E-2/E-3/E-4/E-6)
// =============================================================================

/// Request payload for the hard mutation confirmation modal.
#[derive(Clone, Debug)]
pub struct MutationConfirmHardRequest {
    /// Short description of the operation shown in the body.
    pub summary: String,
    /// The exact table name the user must type to enable the confirm button (E-3).
    pub type_to_confirm: String,
    /// SQL preview text.
    pub sql_preview: String,
    /// Optional pre-fetched sample rows.
    pub sample_rows: Option<Vec<Vec<String>>>,
    /// Column headers for the sample-rows table.
    pub sample_columns: Vec<String>,
    /// When `true`, the per-execution opt-in checkbox is shown (E-2/E-4).
    pub require_opt_in: bool,
}

/// Hard mutation confirmation modal (E-2, E-3, E-4, E-6).
///
/// Danger variant with a 2 px red top-border accent. The confirm button is
/// disabled until:
/// - The user types the table name exactly (TypeToConfirm gate, E-3).
/// - The opt-in checkbox is checked, if `require_opt_in` is set (E-4).
///
/// The opt-in checkbox is always unchecked on every open (E-4).
pub struct ModalMutationConfirmHard {
    request: Option<MutationConfirmHardRequest>,
    visible: bool,
    confirm_input: Entity<InputState>,
    type_matches: bool,
    opt_in_checked: bool,
    /// The environment of the connection the mutation runs on, when the
    /// confirmation is the environment rule's.
    environment: Option<MutationConfirmEnvironment>,
    /// What was typed when the person last confirmed, until it is taken.
    confirmed_entry: Option<TypedEntry>,
    focus: ModalFocus,
    _subscription: Option<Subscription>,
}

impl ModalMutationConfirmHard {
    pub fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let confirm_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(dbflux_i18n::t!(
                "modals.mutation_confirm.type_to_confirm_placeholder"
            ))
        });
        Self {
            request: None,
            visible: false,
            confirm_input,
            type_matches: false,
            opt_in_checked: false,
            environment: None,
            confirmed_entry: None,
            focus: ModalFocus::new(cx),
            _subscription: None,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(
        &mut self,
        request: MutationConfirmHardRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.open_in_environment(request, None, window, cx);
    }

    /// [`Self::open`] for a confirmation an environment rule asks for: the
    /// dialog shows the environment tag and the rule line.
    pub fn open_in_environment(
        &mut self,
        request: MutationConfirmHardRequest,
        environment: Option<MutationConfirmEnvironment>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // Reset state on every open (E-4).
        self.environment = environment;
        self.confirmed_entry = None;
        self.confirm_input.update(cx, |input, cx| {
            input.set_value(String::new(), window, cx);
        });
        self.type_matches = false;
        self.opt_in_checked = false;

        let expected = request.type_to_confirm.clone();
        let input = self.confirm_input.clone();

        let subscription = cx.subscribe_in(
            &input,
            window,
            move |this, input_state, event: &InputEvent, _, cx| {
                if !matches!(event, InputEvent::Change) {
                    return;
                }
                let typed = input_state.read(cx).value().to_string();
                let matches = typed == expected;
                if this.type_matches != matches {
                    this.type_matches = matches;
                    cx.notify();
                }
            },
        );

        self.request = Some(request);
        self.visible = true;
        self._subscription = Some(subscription);

        let input_focus = self.confirm_input.read(cx).focus_handle(cx);
        self.focus.focus(Some(&input_focus), window, cx);

        cx.notify();
    }

    pub fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.request = None;
        self.type_matches = false;
        self.opt_in_checked = false;
        self.environment = None;
        self._subscription = None;
        self.focus.restore(cx);
        cx.notify();
    }

    /// Run the mutation, as the Confirm button does. Does nothing until the
    /// typed name matches and, when required, the opt-in box is checked.
    pub fn confirm(&mut self, cx: &mut Context<Self>) {
        if !self.confirm_enabled() {
            return;
        }

        // The text is read again here: a change that raised no `Change` event
        // (an IME commit) must not leave a stale match standing.
        let typed = self.confirm_input.read(cx).value().to_string();
        if self
            .request
            .as_ref()
            .is_none_or(|request| request.type_to_confirm != typed)
        {
            return;
        }

        self.confirmed_entry = Some(TypedEntry(typed));
        cx.emit(MutationConfirmOutcome::Confirmed);
        self.close(cx);
    }

    /// What was typed when the person confirmed, once: a later call returns
    /// `None` until the next confirmation, so a confirmation that did not come
    /// through this dialog finds nothing.
    pub fn take_confirmed_entry(&mut self) -> Option<TypedEntry> {
        self.confirmed_entry.take()
    }

    /// Dismiss the modal without running the mutation.
    pub fn cancel(&mut self, cx: &mut Context<Self>) {
        cx.emit(MutationConfirmOutcome::Cancelled);
        self.close(cx);
    }

    fn confirm_enabled(&self) -> bool {
        let require_opt_in = self
            .request
            .as_ref()
            .map(|r| r.require_opt_in)
            .unwrap_or(false);

        self.type_matches && (!require_opt_in || self.opt_in_checked)
    }
}

/// The label above the confirmation field. It names the text the field
/// expects: a table name for a data change, a fixed word for a schema apply.
fn type_to_confirm_label(expected: &str) -> String {
    dbflux_i18n::t!(
        "modals.mutation_confirm.type_to_confirm_label",
        text = expected
    )
}

impl EventEmitter<MutationConfirmOutcome> for ModalMutationConfirmHard {}

impl Render for ModalMutationConfirmHard {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }

        let Some(ref request) = self.request else {
            return div().into_any_element();
        };

        let theme = cx.theme();
        let summary = request.summary.clone();
        let sql = request.sql_preview.trim().to_string();
        let sample_rows = request.sample_rows.clone();
        let sample_columns = request.sample_columns.clone();
        let require_opt_in = request.require_opt_in;
        let expected_text = request.type_to_confirm.clone();
        let confirm_enabled = self.confirm_enabled();
        let opt_in_checked = self.opt_in_checked;
        let environment = self.environment.clone();

        let _ = window;

        let mut body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(summary, cx))
            .child(modal_code(sql, cx));

        if let Some(environment) = &environment {
            body = body.child(
                div()
                    .id("mutation-hard-environment-rule")
                    .debug_selector(|| "mutation-hard-environment-rule".to_string())
                    .text_size(FontSizes::XS)
                    .text_color(theme.muted_foreground)
                    .child(SharedString::from(environment.rule_line.clone())),
            );
        }

        // Sample rows preview
        match sample_rows {
            Some(rows) if !rows.is_empty() => {
                let mut table = div().flex().flex_col().gap(Spacing::XS);

                let mut header_row = div().flex().flex_row().gap(Spacing::SM);
                for col in &sample_columns {
                    header_row = header_row.child(
                        div()
                            .flex_1()
                            .text_size(FontSizes::XS)
                            .font_weight(gpui::FontWeight::SEMIBOLD)
                            .text_color(theme.muted_foreground)
                            .child(SharedString::from(col.clone())),
                    );
                }
                table = table.child(header_row);

                for row_vals in rows.iter().take(5) {
                    let mut data_row = div().flex().flex_row().gap(Spacing::SM);
                    for val in row_vals {
                        data_row = data_row.child(
                            div()
                                .flex_1()
                                .text_size(FontSizes::XS)
                                .font_family(crate::fonts::editor_family(cx))
                                .text_color(theme.foreground)
                                .child(SharedString::from(val.clone())),
                        );
                    }
                    table = table.child(data_row);
                }

                body = body.child(
                    surface(SurfaceRole::Raised, cx)
                        .w_full()
                        .p(Spacing::SM)
                        .child(table),
                );
            }
            Some(_) | None => {
                body = body.child(
                    div()
                        .text_size(FontSizes::XS)
                        .text_color(theme.muted_foreground)
                        .child(dbflux_i18n::t!(
                            "modals.mutation_confirm.sample_unavailable"
                        )),
                );
            }
        }

        // TypeToConfirm input
        body = body.child(modal_field(
            type_to_confirm_label(&expected_text),
            div()
                .font_family(crate::fonts::editor_family(cx))
                .child(crate::controls::Input::new(&self.confirm_input).w_full()),
            cx,
        ));

        // Per-execution opt-in checkbox (E-2/E-4)
        if require_opt_in {
            body = body.child(
                Checkbox::new("mutation-hard-opt-in")
                    .checked(opt_in_checked)
                    .label(dbflux_i18n::t!("modals.mutation_confirm.opt_in_label"))
                    .on_click(cx.listener(|this, checked, _window, cx| {
                        this.opt_in_checked = *checked;
                        cx.notify();
                    })),
            );
        }

        let footer = div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .child(
                Button::new(
                    "mutation-hard-cancel",
                    dbflux_i18n::t!("modals.mutation_confirm.cancel"),
                )
                .variant(ButtonVariant::Secondary)
                .on_click(cx.listener(|this, _event, _window, cx| {
                    this.cancel(cx);
                })),
            )
            .child(
                Button::new(
                    "mutation-hard-confirm",
                    dbflux_i18n::t!("modals.mutation_confirm.confirm"),
                )
                .variant(ButtonVariant::Danger)
                .icon(AppIcon::Play)
                .disabled(!confirm_enabled)
                .on_click(cx.listener(|this, _event, _window, cx| {
                    this.confirm(cx);
                })),
            );

        let mut modal = Modal::new(dbflux_i18n::t!("modals.mutation_confirm.title"))
            .body(body)
            .footer(footer)
            .icon(AppIcon::TriangleAlert)
            .variant(ModalVariant::Danger)
            .width(HARD_CONFIRM_WIDTH);
        if let Some(environment) = &environment {
            modal = modal.header_extra(
                div()
                    .id("mutation-hard-environment-tag")
                    .debug_selector(|| "mutation-hard-environment-tag".to_string())
                    .child(crate::primitives::EnvTag::for_definition(
                        &environment.definition,
                    )),
            );
        }
        modal
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.cancel(cx)).log_err();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.confirm(cx)).log_err();
                }
            })
            .confirm_enabled(confirm_enabled)
            .into_any_element()
    }
}

// ---------------------------------------------------------------------------
// Tests — catalog key resolution
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use gpui::TestAppContext;
    use std::cell::RefCell;
    use std::rc::Rc;

    fn request(expected: &str) -> MutationConfirmHardRequest {
        MutationConfirmHardRequest {
            summary: "Delete rows".to_string(),
            type_to_confirm: expected.to_string(),
            sql_preview: "DELETE FROM t".to_string(),
            sample_rows: None,
            sample_columns: Vec::new(),
            require_opt_in: false,
        }
    }

    struct Opened {
        modal: Entity<ModalMutationConfirmHard>,
        outcomes: Rc<RefCell<Vec<MutationConfirmOutcome>>>,
    }

    fn open_hard<'a>(
        cx: &'a mut TestAppContext,
        expected: &'static str,
    ) -> (Opened, &'a mut gpui::VisualTestContext) {
        cx.update(crate::theme::init);
        let outcomes = Rc::new(RefCell::new(Vec::new()));
        let held: Rc<RefCell<Option<Entity<ModalMutationConfirmHard>>>> = Rc::default();
        let (record, keep) = (outcomes.clone(), held.clone());
        let (_, window) = cx.add_window_view(move |window, cx| {
            let modal = cx.new(|cx| ModalMutationConfirmHard::new(window, cx));
            modal.update(cx, |modal, cx| modal.open(request(expected), window, cx));
            cx.subscribe(&modal, move |_, _, outcome: &MutationConfirmOutcome, _| {
                record.borrow_mut().push(outcome.clone());
            })
            .detach();
            *keep.borrow_mut() = Some(modal.clone());
            gpui_component::Root::new(modal, window, cx)
        });
        let modal = held.borrow().clone().expect("modal");

        (Opened { modal, outcomes }, window)
    }

    fn confirm(opened: &Opened, window: &mut gpui::VisualTestContext) {
        window.update(|_, cx| opened.modal.update(cx, |modal, cx| modal.confirm(cx)));
        window.run_until_parked();
    }

    fn taken(opened: &Opened, window: &mut gpui::VisualTestContext) -> Option<TypedEntry> {
        window.update(|_, cx| {
            opened
                .modal
                .update(cx, |modal, _| modal.take_confirmed_entry())
        })
    }

    #[gpui::test]
    fn the_hard_dialog_refuses_near_misses_and_reports_what_was_typed(cx: &mut TestAppContext) {
        let (opened, window) = open_hard(cx, "shop-prod");

        confirm(&opened, window);
        assert!(opened.outcomes.borrow().is_empty(), "nothing typed");

        window.simulate_input("shop-pro");
        confirm(&opened, window);
        assert!(opened.outcomes.borrow().is_empty(), "a prefix");

        window.simulate_input("d ");
        confirm(&opened, window);
        assert!(opened.outcomes.borrow().is_empty(), "a trailing space");
        assert_eq!(taken(&opened, window), None);

        window.simulate_keystrokes("backspace");
        confirm(&opened, window);

        assert!(matches!(
            opened.outcomes.borrow().as_slice(),
            [MutationConfirmOutcome::Confirmed]
        ));
        let entry = taken(&opened, window).expect("the dialog reports what was typed");
        assert_eq!(entry.as_str(), "shop-prod");
        assert_eq!(taken(&opened, window), None, "an entry is reported once");
    }

    #[gpui::test]
    fn another_case_does_not_confirm(cx: &mut TestAppContext) {
        let (opened, window) = open_hard(cx, "shop-prod");

        window.simulate_input("SHOP-PROD");
        confirm(&opened, window);

        assert!(opened.outcomes.borrow().is_empty());
        assert_eq!(taken(&opened, window), None);
    }

    #[gpui::test]
    fn the_hard_dialog_starts_empty_every_time_it_opens(cx: &mut TestAppContext) {
        let (opened, window) = open_hard(cx, "shop-prod");
        window.simulate_input("shop-prod");
        window.update(|window, cx| {
            opened.modal.update(cx, |modal, cx| {
                modal.close(cx);
                modal.open(request("shop-prod"), window, cx);
            })
        });
        window.run_until_parked();

        confirm(&opened, window);

        assert!(
            opened.outcomes.borrow().is_empty(),
            "the text typed before does not confirm the reopened dialog"
        );
        assert_eq!(taken(&opened, window), None);
    }

    #[test]
    fn mutation_confirm_keys_resolve_in_both_locales() {
        let keys = [
            "modals.mutation_confirm.title",
            "modals.mutation_confirm.sample_unavailable",
            "modals.mutation_confirm.type_to_confirm_label",
            "modals.mutation_confirm.type_to_confirm_placeholder",
            "modals.mutation_confirm.opt_in_label",
            "modals.mutation_confirm.cancel",
            "modals.mutation_confirm.confirm",
        ];

        for key in keys {
            let en = dbflux_i18n::t!(key, locale = "en");
            let es = dbflux_i18n::t!(key, locale = "es");
            assert!(
                !en.is_empty() && !en.starts_with("en."),
                "en missing for {key}, got {en:?}"
            );
            assert!(
                !es.is_empty() && !es.starts_with("es."),
                "es missing for {key}, got {es:?}"
            );
        }
    }

    #[test]
    fn the_confirmation_label_names_the_text_the_field_expects() {
        for expected in ["APPLY", "orders"] {
            for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
                let label = dbflux_i18n::t!(
                    "modals.mutation_confirm.type_to_confirm_label",
                    locale = locale,
                    text = expected
                );
                assert!(
                    label.contains(expected),
                    "{locale} label {label:?} must name {expected:?}"
                );
            }
        }
        assert_eq!(
            super::type_to_confirm_label("APPLY"),
            "Type APPLY to confirm:"
        );
        assert!(
            !super::type_to_confirm_label("APPLY").contains("table name"),
            "a schema apply does not ask for a table name"
        );
    }

    #[test]
    fn mutation_confirm_confirm_differs_between_locales() {
        let en = dbflux_i18n::t!("modals.mutation_confirm.confirm", locale = "en");
        let es = dbflux_i18n::t!("modals.mutation_confirm.confirm", locale = "es");
        assert_eq!(en, "Confirm");
        assert_eq!(es, "Confirmar");
        assert_ne!(en, es);
    }
}
