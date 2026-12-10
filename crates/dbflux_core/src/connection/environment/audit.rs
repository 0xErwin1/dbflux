//! The environment a profile belongs to, as audit events record it.
//!
//! Every audit event about a profile's connection or query carries the same
//! keys in `details_json`, built here so no site invents its own:
//! `environment` (the storage id), `environment_name`, and, when a rule
//! changed what happened, `environment_rule` and `environment_decision`.
//! A profile with no environment and no applied rule adds nothing.

use serde_json::{Map, Value};

use super::{
    EnvironmentCatalog, EnvironmentDecision, EnvironmentRef, EnvironmentRule,
    connection_environment_name,
};
use crate::ExecutionClassification;
use crate::observability::{EventRecord, EventSink, EventSinkError};

const ENVIRONMENT_KEY: &str = "environment";
const ENVIRONMENT_NAME_KEY: &str = "environment_name";
const ENVIRONMENT_RULE_KEY: &str = "environment_rule";
const ENVIRONMENT_DECISION_KEY: &str = "environment_decision";

impl EnvironmentDecision {
    /// Label of a decision in audit events, `None` for [`Self::Allow`]: an
    /// allowed operation is not a rule that applied.
    pub fn audit_label(self) -> Option<&'static str> {
        match self {
            Self::Allow => None,
            Self::Warn => Some("warn"),
            Self::ConfirmTyped => Some("confirm_typed"),
            Self::RequireApproval => Some("require_approval"),
            Self::Refuse(_) => Some("refuse"),
        }
    }
}

/// A rule that changed the outcome of one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AppliedEnvironmentRule {
    rule: EnvironmentRule,
    decision: EnvironmentDecision,
}

/// What an audit event records about the environment of its connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentAudit {
    environment: Option<(EnvironmentRef, String)>,
    applied: Option<AppliedEnvironmentRule>,
}

impl EnvironmentAudit {
    /// Storage id of the environment, e.g. `production` or `custom:<uuid>`.
    pub fn environment_id(&self) -> Option<String> {
        self.environment
            .as_ref()
            .map(|(reference, _)| reference.storage_id())
    }

    /// Display name of the environment, absent for a deleted custom one.
    pub fn environment_name(&self) -> Option<&str> {
        self.environment
            .as_ref()
            .map(|(_, name)| name.as_str())
            .filter(|name| !name.is_empty())
    }

    pub fn rule_id(&self) -> Option<&'static str> {
        self.applied.map(|applied| applied.rule.as_str())
    }

    pub fn decision_label(&self) -> Option<&'static str> {
        self.applied
            .and_then(|applied| applied.decision.audit_label())
    }

    /// Adds the keys to `details`, leaving every other key as it was.
    pub fn insert_into(&self, details: &mut Map<String, Value>) {
        if let Some(id) = self.environment_id() {
            details.insert(ENVIRONMENT_KEY.to_string(), id.into());
        }
        if let Some(name) = self.environment_name() {
            details.insert(ENVIRONMENT_NAME_KEY.to_string(), name.into());
        }
        if let Some(rule) = self.rule_id() {
            details.insert(ENVIRONMENT_RULE_KEY.to_string(), rule.into());
        }
        if let Some(decision) = self.decision_label() {
            details.insert(ENVIRONMENT_DECISION_KEY.to_string(), decision.into());
        }
    }

    /// `details` (a JSON object, or nothing) with the keys added. Details
    /// that are not a JSON object come back unchanged rather than lose data.
    pub fn merge_into_details(&self, details: Option<&str>) -> Option<String> {
        let mut object = match details {
            None => Map::new(),
            Some(raw) => match serde_json::from_str::<Value>(raw) {
                Ok(Value::Object(object)) => object,
                _ => return Some(raw.to_string()),
            },
        };

        self.insert_into(&mut object);
        Some(Value::Object(object).to_string())
    }
}

impl EnvironmentCatalog {
    /// What an audit event of a profile records about its environment.
    ///
    /// `classification` is the operation the event is about; when the
    /// environment rule or the profile override changed its outcome, the rule
    /// that decided it and the decision are recorded too. `None` when the
    /// profile has no environment and no rule applied, so such an event stays
    /// as it was.
    pub fn audit(
        &self,
        environment: Option<EnvironmentRef>,
        profile_override: Option<EnvironmentRule>,
        classification: Option<ExecutionClassification>,
    ) -> Option<EnvironmentAudit> {
        let applied = classification.and_then(|classification| {
            let environment_rule = environment
                .map(|reference| self.rule_for(reference))
                .unwrap_or_default();
            let environment_decision = environment_rule.decide(classification);
            let (rule, decision) = match profile_override {
                Some(rule) => {
                    let override_decision = rule.decide(classification);
                    let decision = environment_decision.stricter(override_decision);
                    if decision == environment_decision {
                        (environment_rule, decision)
                    } else {
                        (rule, decision)
                    }
                }
                None => (environment_rule, environment_decision),
            };

            decision
                .audit_label()
                .map(|_| AppliedEnvironmentRule { rule, decision })
        });

        let environment = environment.map(|reference| {
            let name = self
                .definition(reference)
                .map(connection_environment_name)
                .unwrap_or_default();
            (reference, name)
        });

        if environment.is_none() && applied.is_none() {
            return None;
        }

        Some(EnvironmentAudit {
            environment,
            applied,
        })
    }
}

impl EventRecord {
    /// Adds the environment keys to `details_json`. `None` changes nothing.
    pub fn with_environment(mut self, audit: Option<&EnvironmentAudit>) -> Self {
        if let Some(audit) = audit {
            self.details_json = audit.merge_into_details(self.details_json.as_deref());
        }
        self
    }
}

/// An [`EventSink`] that adds the environment of one connection to every
/// event it forwards, for code that records many events through a sink it was
/// handed (a bulk mutation) instead of building each one itself.
pub struct EnvironmentTaggedSink {
    inner: std::sync::Arc<dyn EventSink>,
    audit: Option<EnvironmentAudit>,
}

impl EnvironmentTaggedSink {
    pub fn new(inner: std::sync::Arc<dyn EventSink>, audit: Option<EnvironmentAudit>) -> Self {
        Self { inner, audit }
    }
}

impl EventSink for EnvironmentTaggedSink {
    fn record(&self, event: EventRecord) -> Result<EventRecord, EventSinkError> {
        self.inner
            .record(event.with_environment(self.audit.as_ref()))
    }
}
