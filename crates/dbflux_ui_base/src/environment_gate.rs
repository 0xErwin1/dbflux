//! The user-facing side of the environment safety rules.
//!
//! The GUI gates (the SQL editor, the data grid and the query builder) decide
//! with `AppState::environment_decision` and hand the outcome to
//! [`enforce_environment_rule`], so a refusal, a warning and a queued approval
//! read the same wherever the statement comes from.

use dbflux_core::{
    EnvironmentAudit, EnvironmentDecision, EnvironmentDefinition, EnvironmentRef,
    EnvironmentRefusal, EnvironmentRule, ExecutionClassification,
};
use gpui::{App, Entity};
use uuid::Uuid;

use crate::app_state_entity::AppStateEntity;
use crate::toast::{Toast, now_hms};
use crate::user_error::{ErrorKind, UserFacingError, report_error};

/// Proof that the user typed the connection name to confirm one exact
/// operation.
///
/// A gate lets a `ConfirmTyped` operation through only with a token that
/// covers it, so the confirmation is enforced where the operation executes and
/// not only by the dialog's button. A token is made only from text a dialog
/// captured ([`Self::from_dialog`], [`Self::from_input`]), never from a
/// string the caller supplies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedConfirmation {
    subject: String,
}

impl TypedConfirmation {
    /// The token for `subject` (the statement or mutation being confirmed),
    /// or `None` unless the hard dialog captured exactly `expected`.
    pub fn from_dialog(
        expected: &str,
        captured: &dbflux_components::modals::TypedEntry,
        subject: impl Into<String>,
    ) -> Option<Self> {
        Self::matching(expected, captured.as_str(), subject)
    }

    /// [`Self::from_dialog`] for a dialog that keeps its field as an input.
    pub fn from_input(
        expected: &str,
        input: &Entity<dbflux_components::controls::InputState>,
        subject: impl Into<String>,
        cx: &App,
    ) -> Option<Self> {
        Self::matching(expected, input.read(cx).value().as_ref(), subject)
    }

    fn matching(expected: &str, typed: &str, subject: impl Into<String>) -> Option<Self> {
        typed_text_matches(expected, typed).then(|| Self {
            subject: subject.into(),
        })
    }

    /// Whether this token confirms exactly `subject`.
    pub fn covers(&self, subject: &str) -> bool {
        self.subject == subject
    }
}

/// Whether `typed` confirms a connection called `expected`: an exact match,
/// never empty.
pub fn typed_text_matches(expected: &str, typed: &str) -> bool {
    !expected.is_empty() && typed == expected
}

/// What the gate needs to queue the operation when the rule asks for approval.
pub struct EnvironmentGateRequest<'a> {
    pub profile_id: Uuid,
    pub classification: ExecutionClassification,
    /// Tool the queued approval is filed under.
    pub tool_id: &'a str,
    /// What the approval carries; only read when the operation is queued.
    pub payload: serde_json::Value,
    /// Identity of the exact statement or mutation, which a typed
    /// confirmation must cover.
    pub subject: &'a str,
    /// The typed confirmation the user gave, if any.
    pub confirmation: Option<&'a TypedConfirmation>,
}

/// What a gate does when the rule requires approval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalStage {
    /// Use an approved item for this exact operation, or queue it.
    Request,
    /// Proceed when an approved item exists for this exact operation, without
    /// using it; queue otherwise. A later gate uses the approval.
    Peek,
    /// Let it through: a later gate for the same operation requests approval.
    Deferred,
    /// An earlier gate already used the approval.
    Granted,
}

/// What the caller does with the operation after the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvironmentGate {
    /// Refused or queued: the operation must not run.
    Stop,
    /// It may run.
    Proceed,
    /// It may run, using an approval consumed by this gate.
    ProceedApproved,
    /// The rule asks the user to type the connection name and no matching
    /// confirmation was given. Nothing has been reported: a gate that can ask
    /// shows the dialog, a later one calls [`report_unconfirmed`].
    NeedsTypedConfirmation,
}

impl EnvironmentGate {
    pub fn proceeds(self) -> bool {
        matches!(self, Self::Proceed | Self::ProceedApproved)
    }
}

/// Applies the environment safety rule to one operation.
///
/// `warn` is false for a gate that runs after an earlier one for the same
/// operation, so a warning is shown once. Refusals are decided before any
/// approval is looked at, so a rule tightened after an approval wins.
pub fn enforce_environment_rule(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    warn: bool,
    stage: ApprovalStage,
    cx: &mut App,
) -> EnvironmentGate {
    let decision = app_state
        .read(cx)
        .environment_decision(request.profile_id, request.classification);

    match decision {
        EnvironmentDecision::Allow => EnvironmentGate::Proceed,
        EnvironmentDecision::Warn => {
            if warn {
                Toast::warning(dbflux_i18n::t!(
                    "environment_safety.warning_title",
                    rule = rule_label(EnvironmentRule::WarnOnly)
                ))
                .body(dbflux_i18n::t!("environment_safety.warning"))
                .meta_right(now_hms())
                .push(cx);
            }
            EnvironmentGate::Proceed
        }
        EnvironmentDecision::ConfirmTyped => {
            if request
                .confirmation
                .is_some_and(|confirmation| confirmation.covers(request.subject))
            {
                EnvironmentGate::Proceed
            } else {
                EnvironmentGate::NeedsTypedConfirmation
            }
        }
        EnvironmentDecision::RequireApproval => match stage {
            ApprovalStage::Deferred | ApprovalStage::Granted => EnvironmentGate::Proceed,
            ApprovalStage::Request => use_or_queue_approval(app_state, request, false, cx),
            ApprovalStage::Peek => use_or_queue_approval(app_state, request, true, cx),
        },
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => {
            refuse(
                dbflux_i18n::t!("environment_safety.refused_read_only"),
                EnvironmentRule::ReadOnly,
                refused_operation(app_state, &request, cx),
                cx,
            );
            EnvironmentGate::Stop
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => {
            refuse(
                dbflux_i18n::t!("environment_safety.refused_destructive"),
                EnvironmentRule::BlockDestructive,
                refused_operation(app_state, &request, cx),
                cx,
            );
            EnvironmentGate::Stop
        }
    }
}

/// Reports that a statement or action was not run, naming the rule that
/// stopped it.
///
/// The audit row records the environment of the connection and the rule and
/// decision that stopped the operation (`environment`).
fn refuse(
    message: impl Into<String>,
    rule: EnvironmentRule,
    environment: Option<EnvironmentAudit>,
    cx: &mut App,
) {
    report_error(
        UserFacingError::new(
            ErrorKind::User,
            dbflux_i18n::t!("environment_safety.not_run_title"),
        )
        .with_suggested_action(message)
        .with_cause(dbflux_i18n::t!(
            "environment_safety.rule_line",
            rule = rule_label(rule)
        ))
        .with_environment(environment),
        cx,
    );
}

/// What the audit row of a refusal records about the operation `request`.
fn refused_operation(
    app_state: &Entity<AppStateEntity>,
    request: &EnvironmentGateRequest<'_>,
    cx: &App,
) -> Option<EnvironmentAudit> {
    operation_audit(app_state, request.profile_id, request.classification, cx)
}

/// The environment, rule and decision an operation of `classification` on
/// `profile_id` is audited with.
fn operation_audit(
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    classification: ExecutionClassification,
    cx: &App,
) -> Option<EnvironmentAudit> {
    app_state
        .read(cx)
        .environment_audit(profile_id, Some(classification))
}

/// Reports an operation a typed-confirmation rule gates that reached a gate
/// without a confirmation that covers it. Such an operation never runs.
pub fn report_unconfirmed(
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    classification: Option<ExecutionClassification>,
    cx: &mut App,
) {
    let environment = app_state
        .read(cx)
        .environment_audit(profile_id, classification);

    refuse(
        dbflux_i18n::t!("environment_safety.confirmation_missing"),
        EnvironmentRule::TypedConfirmation,
        environment,
        cx,
    );
}

/// Translated name of a rule.
pub fn rule_label(rule: EnvironmentRule) -> String {
    match rule {
        EnvironmentRule::None => dbflux_i18n::t!("components.environment_rule.none"),
        EnvironmentRule::WarnOnly => dbflux_i18n::t!("components.environment_rule.warn_only"),
        EnvironmentRule::TypedConfirmation => {
            dbflux_i18n::t!("components.environment_rule.typed_confirmation")
        }
        EnvironmentRule::RequireApproval => {
            dbflux_i18n::t!("components.environment_rule.require_approval")
        }
        EnvironmentRule::BlockDestructive => {
            dbflux_i18n::t!("components.environment_rule.block_destructive")
        }
        EnvironmentRule::ReadOnly => dbflux_i18n::t!("components.environment_rule.read_only"),
    }
}

/// The short hint shown beside a rule in the rule dropdowns.
pub fn rule_hint(rule: EnvironmentRule) -> String {
    match rule {
        EnvironmentRule::None => dbflux_i18n::t!("components.environment_rule_hint.none"),
        EnvironmentRule::WarnOnly => dbflux_i18n::t!("components.environment_rule_hint.warn_only"),
        EnvironmentRule::TypedConfirmation => {
            dbflux_i18n::t!("components.environment_rule_hint.typed_confirmation")
        }
        EnvironmentRule::RequireApproval => {
            dbflux_i18n::t!("components.environment_rule_hint.require_approval")
        }
        EnvironmentRule::BlockDestructive => {
            dbflux_i18n::t!("components.environment_rule_hint.block_destructive")
        }
        EnvironmentRule::ReadOnly => dbflux_i18n::t!("components.environment_rule_hint.read_only"),
    }
}

/// Full name of an environment: the translated label of a built-in one, the
/// user's name for a custom one.
pub fn environment_name(definition: &EnvironmentDefinition) -> String {
    match definition.reference {
        EnvironmentRef::BuiltIn(environment) => {
            dbflux_components::primitives::environment_label(environment)
        }
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    }
}

/// The saved profile decides, so a change saved while connected shows at
/// once; an unsaved connection falls back to the connected copy.
fn profile_of(
    state: &dbflux_app::AppState,
    profile_id: Uuid,
) -> Option<&dbflux_core::ConnectionProfile> {
    state
        .profiles()
        .iter()
        .find(|profile| profile.id == profile_id)
        .or_else(|| {
            state
                .connections()
                .get(&profile_id)
                .map(|connected| &connected.profile)
        })
}

/// The environment of a connection, as the catalog defines it. `None` when
/// the connection has no environment.
pub fn environment_definition(
    state: &dbflux_app::AppState,
    profile_id: Uuid,
) -> Option<EnvironmentDefinition> {
    let profile = profile_of(state, profile_id)?;

    state
        .environment_catalog()
        .definition(profile.environment_ref()?)
        .cloned()
}

/// What a confirmation shows about the connection's environment.
#[derive(Debug, Clone)]
pub struct EnvironmentNotice {
    /// Drawn as the environment tag.
    pub definition: EnvironmentDefinition,
    /// "<Env> rule: <Rule>" or the no-rule line.
    pub rule_line: String,
}

/// The environment notice of a connection, or `None` when it has no
/// environment.
pub fn environment_notice(
    state: &dbflux_app::AppState,
    profile_id: Uuid,
) -> Option<EnvironmentNotice> {
    let definition = environment_definition(state, profile_id)?;
    let profile = profile_of(state, profile_id)?;
    // The machine applies its own rule, which this catalog does not know, so
    // a line about the local rule would say something untrue.
    if profile.runtime.origin.is_some() {
        return None;
    }
    let connection_rule = profile.environment_rule_override;

    Some(EnvironmentNotice {
        rule_line: environment_rule_line(&definition, connection_rule),
        definition,
    })
}

/// The name a user types to confirm an operation on a connection.
pub fn connection_name(state: &dbflux_app::AppState, profile_id: Uuid) -> Option<String> {
    profile_of(state, profile_id).map(|profile| profile.name.clone())
}

/// The line a confirmation shows about the rule: "<Env> rule: <Rule>" when
/// the environment has one, followed by "Connection rule: <Rule>" when the
/// connection overrides it with another rule; the connection's own rule when
/// only that applies, and "<Env> has no safety rule." otherwise.
pub fn environment_rule_line(
    definition: &EnvironmentDefinition,
    connection_rule: Option<EnvironmentRule>,
) -> String {
    let environment = environment_name(definition);

    let connection_line = connection_rule
        .filter(|rule| *rule != EnvironmentRule::None && *rule != definition.rule)
        .map(|rule| {
            dbflux_i18n::t!(
                "environment_safety.connection_rule_line",
                rule = rule_label(rule)
            )
        });

    if definition.rule != EnvironmentRule::None {
        let environment_line = dbflux_i18n::t!(
            "environment_safety.environment_rule_line",
            environment = environment,
            rule = rule_label(definition.rule)
        );

        return match connection_line {
            Some(connection_line) => format!("{environment_line} · {connection_line}"),
            None => environment_line,
        };
    }

    connection_line.unwrap_or_else(|| {
        dbflux_i18n::t!("environment_safety.no_rule_line", environment = environment)
    })
}

#[cfg(feature = "mcp")]
fn use_or_queue_approval(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    peek: bool,
    cx: &mut App,
) -> EnvironmentGate {
    let connection_id = request.profile_id.to_string();
    let found = app_state.update(cx, |app, _| {
        if peek {
            app.has_approved_mcp_execution(&connection_id, request.tool_id, &request.payload)
        } else {
            app.consume_approved_mcp_execution(
                "user".to_string(),
                connection_id.clone(),
                request.tool_id.to_string(),
                request.classification,
                request.payload.clone(),
            )
        }
    });

    match found {
        Ok(true) => return EnvironmentGate::ProceedApproved,
        Ok(false) => {}
        Err(error) => {
            report_error(
                UserFacingError::new(
                    ErrorKind::Driver,
                    dbflux_i18n::t!(
                        "document.data.mutation.error.approval_queue_failed",
                        error = error
                    ),
                ),
                cx,
            );
            return EnvironmentGate::Stop;
        }
    }

    let queued = app_state.update(cx, |app, _| {
        app.queue_environment_approval(
            connection_id,
            request.tool_id.to_string(),
            request.classification,
            request.payload,
        )
    });

    match queued {
        Ok(_) => Toast::info(dbflux_i18n::t!("environment_safety.queued_title"))
            .body(dbflux_i18n::t!("environment_safety.queued"))
            .meta_right(now_hms())
            .push(cx),
        Err(error) => report_error(
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!(
                    "document.data.mutation.error.approval_queue_failed",
                    error = error
                ),
            ),
            cx,
        ),
    }
    EnvironmentGate::Stop
}

#[cfg(not(feature = "mcp"))]
fn use_or_queue_approval(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    _peek: bool,
    cx: &mut App,
) -> EnvironmentGate {
    let environment = operation_audit(app_state, request.profile_id, request.classification, cx);
    refuse(
        dbflux_i18n::t!("environment_safety.approval_requires_mcp"),
        EnvironmentRule::RequireApproval,
        environment,
        cx,
    );
    EnvironmentGate::Stop
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentTone};

    fn entry(text: &str) -> dbflux_components::modals::TypedEntry {
        dbflux_components::modals::TypedEntry::for_test(text)
    }

    #[test]
    fn only_an_exact_match_of_the_connection_name_confirms() {
        assert!(TypedConfirmation::from_dialog("shop-prod", &entry("shop-prod"), "q").is_some());
        for typed in ["", "shop-pro", "shop-prod ", "SHOP-PROD", "shop-pg"] {
            assert!(
                TypedConfirmation::from_dialog("shop-prod", &entry(typed), "q").is_none(),
                "{typed:?} must not confirm"
            );
        }
        assert!(
            TypedConfirmation::from_dialog("", &entry(""), "q").is_none(),
            "an empty name cannot be confirmed by typing nothing"
        );
    }

    #[test]
    fn a_confirmation_covers_only_its_own_statement() {
        let token =
            TypedConfirmation::from_dialog("a", &entry("a"), "DELETE FROM t").expect("match");

        assert!(token.covers("DELETE FROM t"));
        assert!(!token.covers("DELETE FROM u"));
    }

    #[test]
    fn a_gate_that_needs_typing_does_not_proceed() {
        assert!(!EnvironmentGate::NeedsTypedConfirmation.proceeds());
        assert!(EnvironmentGate::Proceed.proceeds());
        assert!(EnvironmentGate::ProceedApproved.proceeds());
        assert!(!EnvironmentGate::Stop.proceeds());
    }

    #[test]
    fn the_rule_line_names_the_environment_rule_or_says_there_is_none() {
        let catalog = {
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                EnvironmentRule::WarnOnly,
            );
            catalog
        };
        let production = catalog
            .definition(EnvironmentRef::BuiltIn(ConnectionEnvironment::Production))
            .expect("production");
        let staging = catalog
            .definition(EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging))
            .expect("staging");

        assert_eq!(
            environment_rule_line(production, None),
            "Production rule: Warn only"
        );
        assert_eq!(
            environment_rule_line(staging, None),
            "Staging has no safety rule."
        );
        assert_eq!(
            environment_rule_line(staging, Some(EnvironmentRule::ReadOnly)),
            "Connection rule: Read-only"
        );
        assert_eq!(
            environment_rule_line(production, Some(EnvironmentRule::ReadOnly)),
            "Production rule: Warn only · Connection rule: Read-only",
            "a connection override that changes the rule is named"
        );
        assert_eq!(
            environment_rule_line(production, Some(EnvironmentRule::WarnOnly)),
            "Production rule: Warn only",
            "an override equal to the environment's rule adds nothing"
        );
        assert_eq!(
            environment_rule_line(production, Some(EnvironmentRule::None)),
            "Production rule: Warn only"
        );
    }

    #[test]
    fn a_custom_environment_is_named_by_its_own_name() {
        let id = Uuid::from_u128(3);
        let mut catalog = EnvironmentCatalog::default();
        catalog.upsert_custom(
            id,
            "QA".to_string(),
            EnvironmentTone::Success,
            EnvironmentRule::TypedConfirmation,
        );
        let qa = catalog
            .definition(EnvironmentRef::Custom(id))
            .expect("custom");

        assert_eq!(
            environment_rule_line(qa, None),
            "QA rule: Require typed confirmation"
        );
    }

    #[test]
    fn every_new_string_resolves_in_every_locale() {
        let keys = [
            "environment_safety.not_run_title",
            "environment_safety.warning_title",
            "environment_safety.queued_title",
            "environment_safety.rule_line",
            "environment_safety.confirmation_missing",
            "environment_safety.environment_rule_line",
            "environment_safety.connection_rule_line",
            "environment_safety.no_rule_line",
            "document.code.dangerous_query.typed_title",
            "document.code.dangerous_query.typed_title_schema",
            "document.code.dangerous_query.typed_body",
            "document.code.dangerous_query.typed_label",
            "document.code.dangerous_query.typed_placeholder",
            "document.code.dangerous_query.typed_mismatch",
        ];
        for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
            for key in keys {
                let value = dbflux_i18n::t!(key, locale = locale);
                assert!(
                    !value.is_empty() && value != key,
                    "{key} missing for {locale}"
                );
            }
        }
    }
}
