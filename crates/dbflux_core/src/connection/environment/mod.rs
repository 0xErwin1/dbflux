//! Environment safety rules.
//!
//! Each environment (the built-in development, staging and production ones,
//! plus any custom environment the user defines) carries a [`EnvironmentRule`].
//! A connection profile may add its own override, which can only make the
//! outcome stricter: both rules are evaluated and the stricter
//! [`EnvironmentDecision`] wins. Every environment starts with
//! [`EnvironmentRule::None`], so nothing changes until the user opts in.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::profile::ConnectionEnvironment;
use crate::ExecutionClassification;

mod audit;

#[cfg(test)]
mod tests;

pub use audit::{EnvironmentAudit, EnvironmentTaggedSink};

/// Safety rule attached to an environment or a profile override.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvironmentRule {
    /// No extra gate: current behavior.
    #[default]
    None,
    /// Mutations run after a warning.
    WarnOnly,
    /// Mutations run only after the user types a confirmation.
    TypedConfirmation,
    /// Mutations are deferred through the approval flow.
    RequireApproval,
    /// Destructive and risky admin operations are refused; plain writes run.
    BlockDestructive,
    /// Every mutation is refused.
    ReadOnly,
}

impl EnvironmentRule {
    pub const ALL: [EnvironmentRule; 6] = [
        EnvironmentRule::None,
        EnvironmentRule::WarnOnly,
        EnvironmentRule::TypedConfirmation,
        EnvironmentRule::RequireApproval,
        EnvironmentRule::BlockDestructive,
        EnvironmentRule::ReadOnly,
    ];

    /// Stable identifier used for persistence.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::WarnOnly => "warn_only",
            Self::TypedConfirmation => "typed_confirmation",
            Self::RequireApproval => "require_approval",
            Self::BlockDestructive => "block_destructive",
            Self::ReadOnly => "read_only",
        }
    }

    /// Parses the identifier written by [`EnvironmentRule::as_str`].
    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|rule| rule.as_str() == id)
    }

    /// Parses a stored rule. An id this build does not know (for example one
    /// written by a newer version) fails closed as [`EnvironmentRule::ReadOnly`],
    /// so a downgrade can never silently loosen a rule the user set.
    pub fn from_stored(id: &str) -> Self {
        Self::from_id(id).unwrap_or_else(|| {
            log::warn!("Unknown environment rule {id:?}; treating it as read-only");
            Self::ReadOnly
        })
    }

    /// Decides what happens to an operation of `classification` under this rule.
    pub fn decide(self, classification: ExecutionClassification) -> EnvironmentDecision {
        if !is_mutation(classification) {
            return EnvironmentDecision::Allow;
        }

        match self {
            Self::None => EnvironmentDecision::Allow,
            Self::WarnOnly => EnvironmentDecision::Warn,
            Self::TypedConfirmation => EnvironmentDecision::ConfirmTyped,
            Self::RequireApproval => EnvironmentDecision::RequireApproval,
            Self::BlockDestructive if is_destructive(classification) => {
                EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked)
            }
            Self::BlockDestructive => EnvironmentDecision::Allow,
            Self::ReadOnly => EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly),
        }
    }
}

fn is_mutation(classification: ExecutionClassification) -> bool {
    !matches!(
        classification,
        ExecutionClassification::Metadata | ExecutionClassification::Read
    )
}

fn is_destructive(classification: ExecutionClassification) -> bool {
    matches!(
        classification,
        ExecutionClassification::Destructive
            | ExecutionClassification::Admin
            | ExecutionClassification::AdminDestructive
    )
}

/// Why an environment rule refused an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnvironmentRefusal {
    /// The rule is [`EnvironmentRule::ReadOnly`].
    ReadOnly,
    /// The rule is [`EnvironmentRule::BlockDestructive`] and the operation is
    /// destructive or a risky admin operation.
    DestructiveBlocked,
}

/// Outcome of evaluating environment rules for one operation, from least to
/// most restrictive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnvironmentDecision {
    Allow,
    Warn,
    ConfirmTyped,
    RequireApproval,
    Refuse(EnvironmentRefusal),
}

impl EnvironmentDecision {
    fn rank(self) -> u8 {
        match self {
            Self::Allow => 0,
            Self::Warn => 1,
            Self::ConfirmTyped => 2,
            Self::RequireApproval => 3,
            Self::Refuse(_) => 4,
        }
    }

    /// Returns the more restrictive of two decisions. On a tie the first wins.
    pub fn stricter(self, other: Self) -> Self {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }
}

/// Decides an operation against the environment's rule and the profile's
/// optional override. The override can only tighten the outcome.
pub fn decide_environment_rule(
    environment_rule: EnvironmentRule,
    profile_override: Option<EnvironmentRule>,
    classification: ExecutionClassification,
) -> EnvironmentDecision {
    let environment_decision = environment_rule.decide(classification);

    match profile_override {
        Some(rule) => environment_decision.stricter(rule.decide(classification)),
        None => environment_decision,
    }
}

/// Reference from a profile to an environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnvironmentRef {
    BuiltIn(ConnectionEnvironment),
    Custom(Uuid),
}

const CUSTOM_PREFIX: &str = "custom:";

impl EnvironmentRef {
    /// Stable identifier used for persistence: the built-in id, or
    /// `custom:<uuid>` for a custom environment.
    pub fn storage_id(self) -> String {
        match self {
            Self::BuiltIn(environment) => environment.as_str().to_string(),
            Self::Custom(id) => format!("{CUSTOM_PREFIX}{id}"),
        }
    }

    /// Parses the identifier written by [`EnvironmentRef::storage_id`].
    pub fn from_storage_id(id: &str) -> Option<Self> {
        if let Some(uuid) = id.strip_prefix(CUSTOM_PREFIX) {
            return Uuid::parse_str(uuid).ok().map(Self::Custom);
        }

        ConnectionEnvironment::from_id(id).map(Self::BuiltIn)
    }
}

/// Badge tone of an environment. Mirrors the design-system badge tones so
/// custom environments cannot introduce colors outside the theme.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvironmentTone {
    Neutral,
    Info,
    Success,
    Warning,
    Danger,
}

impl EnvironmentTone {
    pub const ALL: [EnvironmentTone; 5] = [
        EnvironmentTone::Neutral,
        EnvironmentTone::Info,
        EnvironmentTone::Success,
        EnvironmentTone::Warning,
        EnvironmentTone::Danger,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Neutral => "neutral",
            Self::Info => "info",
            Self::Success => "success",
            Self::Warning => "warning",
            Self::Danger => "danger",
        }
    }

    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tone| tone.as_str() == id)
    }

    /// Tone a built-in environment shows by default.
    pub fn for_built_in(environment: ConnectionEnvironment) -> Self {
        match environment {
            ConnectionEnvironment::Production => Self::Danger,
            ConnectionEnvironment::Staging => Self::Warning,
            ConnectionEnvironment::Development => Self::Info,
        }
    }
}

/// One environment the user can assign to a profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentDefinition {
    pub reference: EnvironmentRef,
    /// Display name of a custom environment. Built-in environments use their
    /// translated label and keep this `None`.
    pub name: Option<String>,
    pub tone: EnvironmentTone,
    pub rule: EnvironmentRule,
}

/// Every environment known to the app: the three built-in ones first, then
/// custom environments in insertion order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentCatalog {
    definitions: Vec<EnvironmentDefinition>,
}

impl Default for EnvironmentCatalog {
    fn default() -> Self {
        let definitions = ConnectionEnvironment::ALL
            .into_iter()
            .map(|environment| EnvironmentDefinition {
                reference: EnvironmentRef::BuiltIn(environment),
                name: None,
                tone: EnvironmentTone::for_built_in(environment),
                rule: EnvironmentRule::None,
            })
            .collect();

        Self { definitions }
    }
}

/// English name of an environment for audit events, which are not
/// translated: the built-in label, or the user's name for a custom one.
fn connection_environment_name(definition: &EnvironmentDefinition) -> String {
    match definition.reference {
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Development) => "Development".to_string(),
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging) => "Staging".to_string(),
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production) => "Production".to_string(),
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    }
}

impl EnvironmentCatalog {
    pub fn definitions(&self) -> &[EnvironmentDefinition] {
        &self.definitions
    }

    pub fn definition(&self, reference: EnvironmentRef) -> Option<&EnvironmentDefinition> {
        self.definitions
            .iter()
            .find(|definition| definition.reference == reference)
    }

    /// Rule of an environment. A reference the catalog does not know (for
    /// example a deleted custom environment) has no rule.
    pub fn rule_for(&self, reference: EnvironmentRef) -> EnvironmentRule {
        self.definition(reference)
            .map(|definition| definition.rule)
            .unwrap_or_default()
    }

    /// Sets the rule of a known environment. Returns `false` when the
    /// reference is unknown.
    pub fn set_rule(&mut self, reference: EnvironmentRef, rule: EnvironmentRule) -> bool {
        match self
            .definitions
            .iter_mut()
            .find(|definition| definition.reference == reference)
        {
            Some(definition) => {
                definition.rule = rule;
                true
            }
            None => false,
        }
    }

    /// Inserts or replaces a custom environment.
    pub fn upsert_custom(
        &mut self,
        id: Uuid,
        name: String,
        tone: EnvironmentTone,
        rule: EnvironmentRule,
    ) {
        let reference = EnvironmentRef::Custom(id);
        let definition = EnvironmentDefinition {
            reference,
            name: Some(name),
            tone,
            rule,
        };

        match self
            .definitions
            .iter_mut()
            .find(|existing| existing.reference == reference)
        {
            Some(existing) => *existing = definition,
            None => self.definitions.push(definition),
        }
    }

    /// Removes a custom environment. Built-in environments cannot be removed.
    pub fn remove_custom(&mut self, id: Uuid) -> bool {
        let before = self.definitions.len();
        self.definitions
            .retain(|definition| definition.reference != EnvironmentRef::Custom(id));
        self.definitions.len() != before
    }

    /// Applies one stored environment row. Unknown rule ids fail closed (see
    /// [`EnvironmentRule::from_stored`]), unknown tones show as neutral, and a
    /// row that is neither a known built-in id nor a UUID is skipped with a
    /// warning. Shared by every process that loads the catalog from storage.
    pub fn apply_stored(
        &mut self,
        id: &str,
        name: Option<String>,
        tone: &str,
        rule: &str,
        built_in: bool,
    ) {
        let rule = EnvironmentRule::from_stored(rule);
        let tone = EnvironmentTone::from_id(tone).unwrap_or(EnvironmentTone::Neutral);

        if built_in {
            match ConnectionEnvironment::from_id(id) {
                Some(environment) => {
                    self.set_rule(EnvironmentRef::BuiltIn(environment), rule);
                }
                None => log::warn!("Ignoring unknown built-in environment {id:?}"),
            }
            return;
        }

        match Uuid::parse_str(id) {
            Ok(uuid) => self.upsert_custom(uuid, name.unwrap_or_default(), tone, rule),
            Err(error) => log::warn!("Ignoring custom environment {id:?}: {error}"),
        }
    }

    /// Decides an operation on a profile assigned to `environment` with an
    /// optional profile override. A profile without an environment is only
    /// governed by its override.
    pub fn decide(
        &self,
        environment: Option<EnvironmentRef>,
        profile_override: Option<EnvironmentRule>,
        classification: ExecutionClassification,
    ) -> EnvironmentDecision {
        let environment_rule = environment
            .map(|reference| self.rule_for(reference))
            .unwrap_or_default();

        decide_environment_rule(environment_rule, profile_override, classification)
    }
}
