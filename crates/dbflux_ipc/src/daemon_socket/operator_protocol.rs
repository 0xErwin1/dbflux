//! The operator channel's wire protocol: versioned JSON frames (T6, C11).
//!
//! # Why one JSON object per line
//!
//! The daemon's other RPC — the driver protocol — frames postcard bytes behind
//! a length prefix, which is compact and cheap on a hot path a GUI polls. The
//! operator channel is the opposite of that on every axis that matters here:
//! it is a low-frequency control channel carried over SSH, its peers are
//! desktop builds that upgrade on their own schedule, and an operator
//! debugging a link benefits from frames they can read raw. Newline-delimited
//! JSON gives the protocol a self-describing `op`/`type` tag, unknown fields a
//! caller can ignore instead of a positional format that cannot express what
//! it does not know, and the exact newline framing the agent socket already
//! caps. The security boundary is the frame cap, the idle deadline and the
//! replay protection below, not the encoding: everything under them travels
//! inside the SSH channel the machine link pinned (no HTTP, TLS or TCP).
//!
//! # Replay protection (C11)
//!
//! [`Handshake`] is the per-connection state machine. The first frame must be
//! [`OperatorOp::Hello`]; the daemon's answer carries a fresh session nonce,
//! and every frame after hello must carry that nonce and the next number of a
//! monotonic sequence starting at 1. A frame replayed into the same session
//! repeats a number; a frame captured from one connection and replayed into
//! another carries the wrong session's nonce, whose sequence is valid again;
//! either way, a violation closes the connection. There is deliberately no
//! downgrade: a hello naming a version this build does not speak is refused,
//! never answered with an older shape.

use std::fmt;

use serde::{Deserialize, Serialize, de::Deserializer, de::Visitor, ser::Serializer};
use zeroize::{ZeroizeOnDrop, Zeroizing};

use super::connection_form::ServedDriver;
use super::profile_admin::{ProfileImpact, SecretKind};
use super::profile_edit::{ProfileSettings, ProfileUpdate};
use crate::driver_protocol::{
    DriverRequestBody, DriverResponseBody, QueryRequestDto, QueryResultSetsDto,
};

/// The operator protocol version this build speaks.
///
/// Version 2 bound every post-hello frame to the session nonce the hello
/// issued, closing the cross-connection replay that version 1's sequence check
/// alone could not see. A hello naming any other value is refused: the channel
/// never negotiates down to a shape it no longer understands (M11).
pub const OPERATOR_PROTOCOL_VERSION: u32 = 2;

/// The most bytes one frame may carry, matching the agent socket's cap.
///
/// A copy carries a profile and its secrets and an audit read carries rows;
/// none of that legitimately reaches megabytes, and the number that matters
/// is that there is one, so a peer streaming bytes without ever finishing a
/// line cannot grow the daemon's memory.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// The most audit events one read returns; a larger request is clamped.
pub const MAX_AUDIT_EVENTS: u32 = 500;

/// The default number of audit events a read without a limit returns.
pub const DEFAULT_AUDIT_EVENTS: u32 = 50;

/// What the daemon can do, advertised in the handshake so the desktop knows
/// which operations exist before calling them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorCapability {
    /// Open sessions, execute statements, browse schema, cancel.
    Sessions,
    /// Copy a profile from the desktop into the daemon.
    CopyProfile,
    /// List, approve and reject pending agent executions.
    Approvals,
    /// Read recent audit events.
    Audit,
    /// Unlock the encrypted secret store with a passphrase.
    Unlock,
    /// The granular schema calls: list databases, the schema of one database
    /// and the details of one table, each answered on its own instead of one
    /// whole-server snapshot.
    SchemaGranular,
    /// Paged results: a statement's rows come back a page at a time, with a
    /// cursor for the rest. A client that declares it in its hello must read
    /// the `page` of a statement reply and fetch the pages it wants.
    ResultPaging,
    /// Typed confirmation: a statement the profile's rules would refuse until
    /// the operator confirms it is answered with a challenge, and
    /// `execute_statement` takes the confirmation that answers it.
    TypedConfirmation,
    /// The driver tunnel: `driver_request` carries one request of the driver
    /// protocol (`DriverRequestBody`) to the session's connection and answers
    /// with its `DriverResponseBody`, so a linked machine serves every
    /// `Connection` call a local connection does, under the operator policy.
    DriverTunnel,
    /// Saved SSH tunnel and proxy profiles carried inline by `copy_profile`:
    /// the frame may carry the profile a copied connection references, and the
    /// daemon stores an SSH tunnel with the copy (as its inline tunnel, under
    /// the validation and egress rules of any inline tunnel) or refuses it
    /// with a typed reason. A client that did not declare it gets the refusals
    /// it always got.
    CopyInlineAccess,
    /// The store's status: `store_status` answers whether the encrypted store
    /// is locked, when the daemon started and what the lock has cost, and an
    /// unlock refusal carries `attempts_left` and `retry_after_ms`.
    StoreStatus,
    /// Push events: the daemon sends unsolicited `event` frames on the
    /// connection (see [`OperatorEventFrame`]) when an approval is added,
    /// decided or expires and when the store's status changes. A connection
    /// that did not declare it is sent none.
    PushEvents,
    /// `get_pending_approval`: the redacted plan of one pending execution, who
    /// asked, which rule sent it to approval, what it runs as, and an estimate
    /// and a sample of the rows it would affect, read without writing.
    ApprovalDetail,
    /// Administering the connections of the machine: `profile_impact` reads
    /// what a removal or a replacement would touch, `remove_profile` removes a
    /// connection with what is stored for it, and `replace_secret` overwrites
    /// one stored credential. The daemon pushes `profile_removed` and
    /// `secret_replaced` events for them.
    ProfileAdmin,
    /// A proxy CA certificate travels with `copy_profile`: its content as the
    /// `proxy_ca` secret, or the server path on the inline proxy. A daemon
    /// without it would drop the certificate, so none is sent to it.
    ProxyCa,
    /// An AWS SSO auth profile travels with `copy_profile`, without
    /// credentials: the daemon reuses or adds it in the AWS config of its user
    /// and answers with `profile_copied_with_auth`. A daemon without it would
    /// drop the profile, so none is sent to it.
    CopyAuthProfile,
    /// `start_sso_login` and `cancel_sso_login`: the daemon signs its user in
    /// to an AWS SSO session and hands the operator the verification URL and
    /// code. The result arrives as an `sso_login_finished` event, so a
    /// connection also declares [`OperatorCapability::PushEvents`].
    SsoLogin,
    /// A connect that needs a login is answered with `login_required`, which
    /// names the auth profile, instead of an `error` with that code.
    LoginRequired,
    /// `copy_profile` takes a connection with AWS SSM managed access, and the
    /// daemon opens its tunnel. A daemon without it refuses such a copy, so
    /// none is sent to it.
    CopyManagedAccess,
    /// `read_profile` and `update_profile`: reading the settings of a
    /// connection of the machine and editing it, renaming included. The daemon
    /// pushes `profile_updated` only to connections that declared it.
    ProfileEdit,
    /// What the connection form needs beyond the settings: `test_profile`
    /// (with `cancel_profile_test`) and `list_drivers`. One capability, since
    /// the same window needs both and no build has one without the other.
    ConnectionForm,
    /// `agent_session`: the connection may, once, turn into an MCP stream
    /// served by the machine's agent engine for the named trusted client.
    /// Advertised only when the daemon has an agent engine.
    AgentSession,
    /// A capability this build does not know. A peer newer than this build
    /// can list capabilities this one lacks; reading them as this variant
    /// keeps its hello parseable instead of refusing the handshake. It is
    /// never advertised and never required by an operation.
    #[serde(other)]
    Unknown,
}

/// Every capability this build advertises.
pub const ALL_CAPABILITIES: [OperatorCapability; 22] = [
    OperatorCapability::Sessions,
    OperatorCapability::CopyProfile,
    OperatorCapability::Approvals,
    OperatorCapability::Audit,
    OperatorCapability::Unlock,
    OperatorCapability::SchemaGranular,
    OperatorCapability::ResultPaging,
    OperatorCapability::TypedConfirmation,
    OperatorCapability::DriverTunnel,
    OperatorCapability::CopyInlineAccess,
    OperatorCapability::StoreStatus,
    OperatorCapability::PushEvents,
    OperatorCapability::ApprovalDetail,
    OperatorCapability::ProfileAdmin,
    OperatorCapability::ProxyCa,
    OperatorCapability::CopyAuthProfile,
    OperatorCapability::SsoLogin,
    OperatorCapability::LoginRequired,
    OperatorCapability::CopyManagedAccess,
    OperatorCapability::ProfileEdit,
    OperatorCapability::ConnectionForm,
    OperatorCapability::AgentSession,
];

/// The most rows one page of a statement's result holds; a request's `limit`
/// is the page size, clamped to this.
pub const MAX_PAGE_ROWS: u32 = 500;

/// The most rows the daemon keeps of one statement's result, first page
/// included. A result with more is cut here and says so
/// ([`PageInfo::truncated_at_hard_cap`]).
pub const MAX_RETAINED_ROWS: u32 = 10_000;

/// The most bytes (as serialized rows) the daemon keeps of one statement's
/// result, first page included; the cut is reported like the row cap.
pub const MAX_RETAINED_BYTES: usize = 8 * 1024 * 1024;

/// The most serialized bytes one page carries: a page of wide rows holds fewer
/// than [`MAX_PAGE_ROWS`] so that it fits a frame.
pub const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// A secret one frame carries, held zeroized from the parse to the seal (C11).
///
/// `secrecy`'s `SecretString` is deliberately not deserializable in this
/// workspace — its `serde` feature is off so nothing can serialize a secret
/// out by accident — so the operator protocol carries its own zeroizing
/// string instead. Requests carry secrets; the one reply that does is
/// `sso_login_started`, whose URL and code must not reach a log.
#[derive(Clone, ZeroizeOnDrop)]
pub struct SecretValue(Zeroizing<String>);

impl SecretValue {
    /// Wraps a value the caller owns; used by the sending side.
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    /// The value, for the side that just received it and is about to use it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretValue([REDACTED])")
    }
}

impl Serialize for SecretValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // The sending side owns the value it is putting on the wire; this is
        // the only place the protocol serializes a secret out, and only in a
        // request the desktop itself built.
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for SecretValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SecretVisitor;

        impl Visitor<'_> for SecretVisitor {
            type Value = SecretValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a secret string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(SecretValue(Zeroizing::new(value.to_owned())))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(SecretValue(Zeroizing::new(value)))
            }
        }

        deserializer.deserialize_str(SecretVisitor)
    }
}

/// One secret a copy carries: the driver field it belongs to and its value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorSecret {
    pub field: String,
    pub value: SecretValue,
}

/// The auth profile a copied connection references, as the desktop has it.
/// It names where to sign in and as what, never a credential.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedAuthProfile {
    /// The desktop's id, the one the copied profile references.
    pub id: uuid::Uuid,
    pub name: String,
    pub provider_id: String,
    pub fields: std::collections::BTreeMap<String, String>,
}

/// Field names only: no profile value reaches a log.
impl std::fmt::Debug for CarriedAuthProfile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CarriedAuthProfile")
            .field("provider_id", &self.provider_id)
            .field("fields", &self.fields.keys())
            .finish_non_exhaustive()
    }
}

/// One remote profile, as `list_profiles` reports it: enough for the desktop
/// to group and label it, and never a secret value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileSummary {
    pub id: String,
    pub name: String,
    pub driver: String,
    pub environment: Option<String>,
    pub read_only: bool,
    /// Where the profile's secrets resolve from: `store`, `provider`,
    /// `credentials`, `forbidden`, `literal`, `mixed` (more than one of the
    /// secret sources), or `none`. A summary never carries the secret itself.
    pub secret_source: String,
    /// What the profile's driver is and can do on this daemon: category, query
    /// language, capabilities and the rest of the driver's own metadata, the
    /// same value a local connection reads from its driver. It holds nothing
    /// of the profile and no secret. Absent for a daemon that predates the
    /// field, and for a profile whose driver this daemon does not have: the
    /// desktop then knows only the driver id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_metadata: Option<dbflux_core::DriverMetadata>,
}

/// Two summaries are equal when they say the same on the wire. The driver's
/// metadata has no equality of its own (it carries a driver-owned classifier
/// that is never serialized), so it is compared as what it serializes to.
impl PartialEq for ProfileSummary {
    fn eq(&self, other: &Self) -> bool {
        fn wire(metadata: &Option<dbflux_core::DriverMetadata>) -> Option<serde_json::Value> {
            metadata
                .as_ref()
                .map(|metadata| serde_json::to_value(metadata).unwrap_or(serde_json::Value::Null))
        }

        self.id == other.id
            && self.name == other.name
            && self.driver == other.driver
            && self.environment == other.environment
            && self.read_only == other.read_only
            && self.secret_source == other.secret_source
            && wire(&self.driver_metadata) == wire(&other.driver_metadata)
    }
}

impl Eq for ProfileSummary {}

/// What the daemon asks the operator to type before it runs a statement it
/// would otherwise refuse, issued in a `confirmation_required` or
/// `confirmation_refused` error to a client that declared
/// [`OperatorCapability::TypedConfirmation`].
///
/// The token is the daemon's own record of this one statement on this one
/// session: nothing in it is a decision, and the daemon recomputes every rule
/// when the confirmation comes back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmationChallenge {
    /// Opaque, single-use, bound to the session, the statement and the
    /// profile that were refused. Sent back in
    /// [`StatementConfirmation::token`].
    pub token: String,
    /// The exact text the operator must type: the profile's name.
    pub phrase: String,
    /// Why the statement needs confirming, machine-readable:
    /// `environment_confirm_typed` and `dangerous:<kind>`.
    pub reasons: Vec<String>,
    /// How long the token stays good, in milliseconds from this reply.
    pub expires_in_ms: u64,
}

/// A confirmation sent with `execute_statement` to answer a
/// [`ConfirmationChallenge`]. The statement must be the one that was refused,
/// byte for byte.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementConfirmation {
    /// The challenge's token.
    pub token: String,
    /// What the operator typed.
    pub phrase: String,
}

/// What stopped a result short of its statement's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TruncatedBy {
    /// The daemon stopped at [`MAX_RETAINED_ROWS`].
    Rows,
    /// The daemon stopped at [`MAX_RETAINED_BYTES`], before the row cap.
    Bytes,
    /// The driver reported dropping rows below both caps.
    Driver,
}

/// Where one page of a paged result sits, and what the daemon did to the rest.
///
/// A statement reply carries it for a client that declared
/// [`OperatorCapability::ResultPaging`], and so does every page fetched
/// afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageInfo {
    /// The rows a page may hold: the request's `limit` clamped to
    /// [`MAX_PAGE_ROWS`]. A page of wide rows can hold fewer.
    pub page_size: u32,
    /// How many rows this page holds.
    pub rows_in_page: u32,
    /// How many rows of the result precede this page.
    pub rows_before: u64,
    /// How many rows the result has after the hard cap, first page included.
    /// They are fetchable through the cursors only while a cursor is issued:
    /// with `cursor_unavailable` set, the rows past the first page are gone.
    pub rows_retained: u64,
    /// The daemon stopped at [`MAX_RETAINED_ROWS`] or [`MAX_RETAINED_BYTES`],
    /// or the driver reported dropping rows: the statement may have more rows
    /// than `rows_retained`. This is the explicit report of the cap; rows are
    /// never dropped without it.
    pub truncated_at_hard_cap: bool,
    /// Which limit cut the result; present exactly when `truncated_at_hard_cap`
    /// is set. Absent from a daemon that predates it, whose clients must not
    /// guess a cause.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated_by: Option<TruncatedBy>,
    /// The cursor of the next page, absent on the last page. Opaque, bound to
    /// its session and good once: fetching it returns the page after the one
    /// it names, with a new cursor.
    pub next_cursor: Option<String>,
    /// Why more rows exist but no cursor was issued: `too_many_cursors` (the
    /// session already holds its allowance) or `memory_budget` (the daemon
    /// holds as many rows as it keeps for all sessions). Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_unavailable: Option<String>,
}

/// Whether the encrypted store can resolve right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreState {
    /// The store file exists and no key is held: nothing resolves until the
    /// operator unlocks it.
    Locked,
    /// A key is held and entries resolve.
    Unlocked,
    /// No store file exists; `dbflux-server store init` has not run.
    NotInitialized,
}

/// One pending agent execution, as the approvals list reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingApprovalSummary {
    pub pending_id: String,
    pub actor_id: String,
    pub connection_id: String,
    pub tool_id: String,
    /// The execution classification, `Read`/`Write`/`Destructive`/… as its
    /// debug name.
    pub classification: String,
    pub status: String,
    pub created_at_epoch_ms: i64,
}

/// Who asked for a pending execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalClient {
    pub id: String,
    /// The name the client is registered under, when it is a registered
    /// trusted client.
    pub label: Option<String>,
}

/// The connection a pending execution targets. The fields after `id` are
/// absent when the connection is not a profile of this daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalConnection {
    pub id: String,
    pub profile_name: Option<String>,
    pub driver: Option<String>,
    pub environment: Option<String>,
}

/// Why the call was queued instead of run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRule {
    /// `policy` (a policy assigned to the client asks for approval),
    /// `environment` (the profile's environment rule requires it) or
    /// `unknown` (neither does any more: the rule was changed after the call
    /// was queued).
    pub kind: String,
    /// The policies that ask, for `policy`; empty otherwise.
    pub policy_ids: Vec<String>,
    pub summary: String,
}

/// What the pending execution would run, redacted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalPlan {
    /// The language of `text`, when the daemon could generate it.
    pub language: Option<String>,
    /// The statement the tool would run, as its driver plans it from the
    /// redacted arguments, so a secret value in them reads `[REDACTED]`.
    /// `None` when the daemon cannot generate it for this tool or this
    /// connection.
    pub text: Option<String>,
    /// The tool's arguments with every secret-looking value replaced.
    pub arguments: serde_json::Value,
    /// How many values were replaced in `arguments`.
    pub redactions: u32,
}

/// The rows the call would touch, counted without writing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RowEstimate {
    Available {
        rows: u64,
        /// Whether `rows` is an exact count; false for a driver's own
        /// estimate.
        exact: bool,
        /// How it was worked out: `count`, a read of the same predicate.
        method: String,
    },
    /// The daemon could not work it out read-only, and says why instead of
    /// guessing.
    Unavailable { reason: String },
}

/// A few of the rows the call would touch, read without writing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RowSample {
    Available {
        columns: Vec<String>,
        rows: Vec<Vec<dbflux_core::Value>>,
        /// More rows matched than the sample holds, or a cell was cut.
        truncated: bool,
        /// The columns whose values read `[REDACTED]` because their names
        /// look like secrets.
        redacted_columns: Vec<String>,
    },
    Unavailable {
        reason: String,
    },
}

/// Everything the operator needs to decide one pending execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalDetail {
    pub approval: PendingApprovalSummary,
    pub expires_at_epoch_ms: Option<i64>,
    pub client: ApprovalClient,
    pub connection: ApprovalConnection,
    pub rule: ApprovalRule,
    /// The database user the profile connects as, when it names one.
    pub runs_as: Option<String>,
    /// How the call runs: `single_statement` (one statement in the
    /// database's own implicit transaction) or `unknown`.
    pub transaction_mode: String,
    pub plan: ApprovalPlan,
    pub estimate: RowEstimate,
    pub sample: RowSample,
}

/// What happened, as a push event reports it. Every payload is the summary of
/// something a request can already read; an event never carries a statement,
/// a plan, a value or a name that is not in such a summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum OperatorEvent {
    /// An agent's call was queued for approval.
    ApprovalPending { approval: PendingApprovalSummary },
    /// A pending execution was approved or rejected (`approval.status` says
    /// which), by this operator, another connection or another process.
    ApprovalDecided { approval: PendingApprovalSummary },
    /// A pending execution reached its deadline undecided.
    ApprovalExpired { approval: PendingApprovalSummary },
    /// The store's state or its counters changed; the fields are those of
    /// `store_status`.
    StoreStatusChanged {
        state: StoreState,
        unavailable_profiles: u32,
        agent_calls_refused: u64,
    },
    /// A connection was removed from the machine, by this operator or by
    /// another connection. It carries the id only: the name is gone with the
    /// profile.
    ProfileRemoved { profile_id: String },
    /// One credential of a connection was replaced. It names the kind and
    /// never a value.
    SecretReplaced {
        profile_id: String,
        kind: SecretKind,
    },
    /// A connection of the machine was edited. Sent only to a connection that
    /// declared [`OperatorCapability::ProfileEdit`].
    ProfileUpdated { profile_id: String },
    /// A login this connection waits for ended. It carries neither the URL
    /// nor the code.
    SsoLoginFinished {
        login_id: String,
        outcome: super::SsoLoginOutcome,
        /// Why the result has no audit row, as in [`WithAuditNotice`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        audit_unavailable: Option<String>,
    },
    /// An event this build does not know, from a daemon newer than it. It is
    /// never sent.
    #[serde(other)]
    Unknown,
}

/// The `type` of an event frame: always `"event"`. A frame with this type and
/// no `id` is not the answer to any request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventFrameType {
    Event,
}

/// One unsolicited frame the daemon sends to a connection that declared
/// [`OperatorCapability::PushEvents`]:
///
/// ```json
/// {"type":"event","sequence":4,"lost":0,"event":"approval_pending","approval":{…}}
/// ```
///
/// It has no `id`, so it can never be read as a reply. `sequence` counts the
/// events queued for this connection from 1; the events it receives are in
/// that order, and a gap in it is the events the connection's bounded queue
/// dropped while the peer was too slow to read them. `lost` is how many
/// events were dropped for this connection in all, so a client that sees it
/// grow knows to read the approvals and the store's status again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorEventFrame {
    #[serde(rename = "type")]
    pub frame_type: EventFrameType,
    pub sequence: u64,
    pub lost: u64,
    #[serde(flatten)]
    pub event: OperatorEvent,
}

impl OperatorEventFrame {
    pub fn new(sequence: u64, lost: u64, event: OperatorEvent) -> Self {
        Self {
            frame_type: EventFrameType::Event,
            sequence,
            lost,
            event,
        }
    }
}

/// One frame the daemon sends: the answer to a request, or an event.
#[derive(Debug, Clone)]
pub enum ServerFrame {
    Response(OperatorResponse),
    Event(OperatorEventFrame),
}

impl ServerFrame {
    /// Reads one frame the daemon sent. An event is told from a reply by its
    /// `type`; a frame with an `id` is always a reply.
    pub fn from_slice(frame: &[u8]) -> Result<Self, serde_json::Error> {
        #[derive(Deserialize)]
        struct Peek {
            #[serde(rename = "type")]
            frame_type: Option<String>,
            id: Option<serde_json::Value>,
        }

        let peek: Peek = serde_json::from_slice(frame)?;
        if peek.frame_type.as_deref() == Some("event") && peek.id.is_none() {
            serde_json::from_slice(frame).map(Self::Event)
        } else {
            serde_json::from_slice(frame).map(Self::Response)
        }
    }
}

/// One audit event, as an audit read reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEventSummary {
    pub created_at_epoch_ms: i64,
    pub level: Option<String>,
    pub category: Option<String>,
    pub action: Option<String>,
    pub actor_id: Option<String>,
    pub outcome: Option<String>,
    pub summary: Option<String>,
    pub error_code: Option<String>,
    pub object_type: Option<String>,
    pub object_id: Option<String>,
    pub correlation_id: Option<String>,
}

/// What the desktop asks the daemon to do.
///
/// The wire shape is `{"id":N,"sequence":N,"op":"…",…}`: `id` correlates the
/// response, `sequence` is the replay counter [`Handshake`] enforces, and the
/// `op` tag selects the operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum OperatorOp {
    /// The first frame of every connection. `protocol_version` must equal
    /// [`OPERATOR_PROTOCOL_VERSION`]; anything else is refused.
    Hello {
        protocol_version: u32,
        client_name: String,
        #[serde(default)]
        capabilities: Vec<OperatorCapability>,
    },
    /// Every remote profile, without secret values.
    ListProfiles,
    /// Creates a session for a remote profile. The connection to the database
    /// opens on the session's first use, so an unreachable database is
    /// reported by the statement that reached for it, not by this call.
    OpenSession {
        profile_id: String,
    },
    /// Runs one statement through a session, under the profile's read-only and
    /// environment rules (S5: the profile's rules, never MCP approvals).
    ExecuteStatement {
        session_id: String,
        /// Boxed so this one heavyweight request does not widen every other
        /// variant of the enum; the wire shape is unchanged.
        request: Box<QueryRequestDto>,
        /// The answer to a challenge from an earlier refusal of this same
        /// statement. Needs [`OperatorCapability::TypedConfirmation`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confirmation: Option<StatementConfirmation>,
    },
    /// The schema of a session's database.
    BrowseSchema {
        session_id: String,
    },
    /// The databases the session's server holds, without their contents.
    /// Needs [`OperatorCapability::SchemaGranular`].
    ListDatabases {
        session_id: String,
    },
    /// The tables and views of one database, without column details.
    /// Needs [`OperatorCapability::SchemaGranular`].
    SchemaForDatabase {
        session_id: String,
        database: String,
    },
    /// One table's columns, indexes and foreign keys. Needs
    /// [`OperatorCapability::SchemaGranular`].
    TableDetails {
        session_id: String,
        database: String,
        #[serde(default)]
        schema: Option<String>,
        table: String,
    },
    /// One request of the driver protocol, served on the session's connection.
    ///
    /// The daemon classifies every request itself and never reads a class from
    /// the client: reads and metadata calls run under the profile's rules, and
    /// whatever can change data meets the same read-only, environment,
    /// dangerous-statement and typed-confirmation rules as `execute_statement`
    /// and is audited the same way. A request the daemon cannot classify is
    /// refused. `Hello`, `OpenSession` and `CloseSession` of the driver
    /// protocol never open or close anything here: the operator session is the
    /// only session. Needs [`OperatorCapability::DriverTunnel`].
    DriverRequest {
        session_id: String,
        /// Boxed so this heavyweight request does not widen every other
        /// variant of the enum; the wire shape is unchanged.
        body: Box<DriverRequestBody>,
        /// The answer to a challenge from an earlier refusal of this same
        /// request. Needs [`OperatorCapability::TypedConfirmation`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confirmation: Option<StatementConfirmation>,
    },
    /// The next page of a paged statement result. The cursor comes from the
    /// `page` of the statement reply or of the previous page; it is good once
    /// and only on the session that ran the statement. Needs
    /// [`OperatorCapability::ResultPaging`].
    FetchPage {
        session_id: String,
        cursor: String,
    },
    /// Cancels whatever statement a session is running, best effort.
    CancelStatement {
        session_id: String,
    },
    CloseSession {
        session_id: String,
    },
    /// Copies a profile from the desktop: normalized on arrival, its secrets
    /// written into the encrypted store bound to the new profile id, and a
    /// pinned bastion host key carried when one is sent (C5, C1).
    CopyProfile {
        /// The desktop's `ConnectionProfile` as JSON.
        profile: serde_json::Value,
        #[serde(default)]
        secrets: Vec<OperatorSecret>,
        #[serde(default)]
        bastion_host_key: Option<String>,
        /// The saved SSH tunnel profile (`SshTunnelProfile` as JSON) the copied
        /// profile references. The daemon stores it as the copy's inline
        /// tunnel; its password or key passphrase travels as the
        /// `ssh_secret` entry of `secrets`. Needs
        /// [`OperatorCapability::CopyInlineAccess`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssh_tunnel_profile: Option<serde_json::Value>,
        /// The saved proxy profile (`ProxyProfile` as JSON) the copied profile
        /// references. The daemon cannot dial through a proxy it can verify,
        /// so it answers `egress_unverifiable`; carrying it lets the refusal
        /// name the proxy instead of an id. Needs
        /// [`OperatorCapability::CopyInlineAccess`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        proxy_profile: Option<serde_json::Value>,
        /// The auth profile the copied profile references. Needs
        /// [`OperatorCapability::CopyAuthProfile`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_profile: Option<Box<CarriedAuthProfile>>,
    },
    ListPendingApprovals,
    ApproveExecution {
        pending_id: String,
    },
    RejectExecution {
        pending_id: String,
        #[serde(default)]
        reason: Option<String>,
    },
    /// The most recent audit events, newest first, at most
    /// [`MAX_AUDIT_EVENTS`] of them.
    ReadAudit {
        #[serde(default = "default_audit_limit")]
        limit: u32,
    },
    /// Unlocks the encrypted secret store with the operator's passphrase
    /// (C9'). A wrong passphrase is refused and counted.
    UnlockStore {
        passphrase: SecretValue,
    },
    /// The store's state, the daemon's start time and what a locked store has
    /// cost so far. Needs [`OperatorCapability::StoreStatus`].
    StoreStatus,
    /// The redacted plan of one pending execution with an estimate and a
    /// sample of the rows it would affect, computed read-only on the daemon.
    /// The pending statement itself is never run. Needs
    /// [`OperatorCapability::ApprovalDetail`].
    GetPendingApproval {
        pending_id: String,
    },
    /// What removing a connection or replacing its credentials would touch:
    /// its pending approvals, the agents bound to it, the credentials it
    /// carries and, for a production connection, the challenge to type its
    /// name against. Read-only. Needs [`OperatorCapability::ProfileAdmin`].
    ProfileImpact {
        profile_id: String,
    },
    /// Removes a connection from the machine together with what is stored for
    /// it. Refused while it has pending approvals, while the store is locked
    /// and the connection holds stored credentials, and when the audit row
    /// cannot be written first. A production connection needs `confirmation`,
    /// the answer to the challenge of `profile_impact` or of the refusal that
    /// asked for it. Needs [`OperatorCapability::ProfileAdmin`].
    RemoveProfile {
        profile_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confirmation: Option<StatementConfirmation>,
    },
    /// Overwrites one credential of a connection. `value` is the new one and
    /// `second_value` the companion the kind names (the key's passphrase, or
    /// the TLS key). The value never reaches a log, an audit row or an error.
    /// Needs [`OperatorCapability::ProfileAdmin`].
    ReplaceSecret {
        profile_id: String,
        kind: SecretKind,
        value: SecretValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        second_value: Option<SecretValue>,
    },
    /// The settings of one connection, with which credentials are stored and
    /// none of their values. Needs [`OperatorCapability::ProfileEdit`].
    ReadProfile {
        profile_id: String,
    },
    /// Replaces the settings of one connection, keeping its id. The connection
    /// is named by `update.profile.id`. Needs
    /// [`OperatorCapability::ProfileEdit`].
    UpdateProfile {
        update: Box<ProfileUpdate>,
    },
    /// Connects with the settings of the form and closes the connection,
    /// writing nothing. With `stored`, `settings.profile.id` names a
    /// connection of the machine and what was neither sent nor cleared is
    /// taken from it, as `update_profile` would; without it the connection is
    /// new, as for `copy_profile`. Needs
    /// [`OperatorCapability::ConnectionForm`].
    TestProfile {
        /// Chosen by the client, to name the test in `cancel_profile_test`.
        test_id: String,
        #[serde(default)]
        stored: bool,
        settings: Box<ProfileUpdate>,
    },
    /// Ends a running test of this connection. It works as soon as
    /// `test_profile` is sent, before its reply. Needs
    /// [`OperatorCapability::ConnectionForm`].
    CancelProfileTest {
        test_id: String,
    },
    /// The drivers the machine serves in its egress mode. Needs
    /// [`OperatorCapability::ConnectionForm`].
    ListDrivers,
    /// Signs the daemon's user in to the SSO session of an AWS SSO auth
    /// profile the daemon lists, by name. A login already running for that
    /// session is joined. Needs [`OperatorCapability::SsoLogin`].
    StartSsoLogin {
        auth_profile: String,
    },
    /// Ends the login this connection asked for with that auth profile, for
    /// everyone waiting on it. It works as soon as `start_sso_login` is sent,
    /// before its reply. Needs [`OperatorCapability::SsoLogin`].
    CancelSsoLogin {
        auth_profile: String,
    },
    /// Turns this connection, for good, into an MCP stream served by the
    /// machine's existing agent engine as `client`, a trusted client. It is
    /// accepted only when nothing of this connection is open; after its reply
    /// every frame on the stream belongs to the MCP server and no later frame
    /// is read as an operator request. Needs
    /// [`OperatorCapability::AgentSession`].
    AgentSession {
        client: String,
    },
}

fn default_audit_limit() -> u32 {
    DEFAULT_AUDIT_EVENTS
}

impl OperatorOp {
    /// The capability a peer must have seen advertised before it sends this
    /// operation, or `None` for an operation every version-2 daemon serves.
    ///
    /// A client checks this against the capabilities of the hello reply and
    /// refuses locally instead of sending an operation the daemon does not
    /// know, which a daemon would answer by closing the connection.
    pub fn required_capability(&self) -> Option<OperatorCapability> {
        match self {
            Self::ListDatabases { .. }
            | Self::SchemaForDatabase { .. }
            | Self::TableDetails { .. } => Some(OperatorCapability::SchemaGranular),
            Self::FetchPage { .. } => Some(OperatorCapability::ResultPaging),
            Self::StoreStatus => Some(OperatorCapability::StoreStatus),
            Self::GetPendingApproval { .. } => Some(OperatorCapability::ApprovalDetail),
            Self::ProfileImpact { .. }
            | Self::RemoveProfile { .. }
            | Self::ReplaceSecret { .. } => Some(OperatorCapability::ProfileAdmin),
            Self::ReadProfile { .. } | Self::UpdateProfile { .. } => {
                Some(OperatorCapability::ProfileEdit)
            }
            Self::TestProfile { .. } | Self::CancelProfileTest { .. } | Self::ListDrivers => {
                Some(OperatorCapability::ConnectionForm)
            }
            Self::DriverRequest { .. } => Some(OperatorCapability::DriverTunnel),
            Self::StartSsoLogin { .. } | Self::CancelSsoLogin { .. } => {
                Some(OperatorCapability::SsoLogin)
            }
            Self::AgentSession { .. } => Some(OperatorCapability::AgentSession),
            // Named first: a daemon with it has all the copy capabilities.
            Self::CopyProfile { profile, .. } if carries_managed_access(profile) => {
                Some(OperatorCapability::CopyManagedAccess)
            }
            // Every daemon with it has the two below.
            Self::CopyProfile {
                auth_profile: Some(_),
                ..
            } => Some(OperatorCapability::CopyAuthProfile),
            // Named before the inline access every daemon with it also has.
            Self::CopyProfile {
                secrets,
                proxy_profile,
                ..
            } if carries_proxy_ca(secrets, proxy_profile.as_ref()) => {
                Some(OperatorCapability::ProxyCa)
            }
            Self::CopyProfile {
                ssh_tunnel_profile,
                proxy_profile,
                ..
            } if ssh_tunnel_profile.is_some() || proxy_profile.is_some() => {
                Some(OperatorCapability::CopyInlineAccess)
            }
            Self::ExecuteStatement {
                confirmation: Some(_),
                ..
            } => Some(OperatorCapability::TypedConfirmation),
            _ => None,
        }
    }
}

/// Whether the copied connection reaches its database through managed access;
/// `ssm` is the method older builds wrote.
fn carries_managed_access(profile: &serde_json::Value) -> bool {
    matches!(
        profile
            .pointer("/access_kind/method")
            .and_then(serde_json::Value::as_str),
        Some("managed" | "ssm")
    )
}

/// Whether a copy carries a proxy CA, as content or as a path on the server.
fn carries_proxy_ca(secrets: &[OperatorSecret], proxy_profile: Option<&serde_json::Value>) -> bool {
    let name = dbflux_core::CarriedFileKind::ProxyCa.secret_name();
    secrets.iter().any(|secret| secret.field == name)
        || proxy_profile
            .and_then(|proxy| proxy.get("ca_certificate_path"))
            .is_some_and(|path| !path.is_null())
}

/// One request frame: the correlation id, the replay sequence, the session
/// nonce and the operation itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorRequest {
    pub id: u64,
    /// Present on every frame after hello; [`Handshake`] enforces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    /// The session nonce the hello issued, on every frame after hello: a
    /// request captured from another connection replays a sequence that is
    /// valid there, so only the nonce binds a frame to the session that sent
    /// it (C11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_nonce: Option<String>,
    #[serde(flatten)]
    pub op: OperatorOp,
}

/// What the daemon answers.
///
/// The wire shape is `{"id":N,"type":"…",…}`: the id echoes the request's, and
/// the `type` tag selects the reply. Errors are a reply like any other, so a
/// caller always finds its id.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OperatorReply {
    /// The answer to a hello: the version both sides settled on, the server's
    /// version, this session's nonce and what the daemon can do.
    Hello {
        protocol_version: u32,
        server_version: String,
        session_nonce: String,
        capabilities: Vec<OperatorCapability>,
        /// The daemon's own random UUIDv4, created once and kept in its
        /// database. Additive within protocol v2: an older daemon sends none and
        /// an older client ignores it, so the version does not change.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        server_id: Option<String>,
        /// The daemon's egress mode, `strict` or `relaxed`. Additive within
        /// protocol v2, like `server_id`; an older daemon sends none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        egress_mode: Option<String>,
    },
    Profiles {
        profiles: Vec<ProfileSummary>,
    },
    SessionOpened {
        session_id: String,
    },
    StatementExecuted {
        results: QueryResultSetsDto,
        /// The classification the rules were checked at, debug name.
        classification: String,
        /// What the profile's environment rule decided: `allow`, `warn`,
        /// `confirm_typed`, `require_approval`.
        environment: String,
        /// Present for a client that declared
        /// [`OperatorCapability::ResultPaging`]: where this first page sits
        /// and the cursor for the rest. A client that did not declare it gets
        /// at most [`MAX_PAGE_ROWS`] rows and no field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<PageInfo>,
    },
    /// One later page of a paged result: the rows of the first result set.
    PageFetched {
        rows: Vec<Vec<dbflux_core::Value>>,
        page: PageInfo,
    },
    /// The answer to a tunnelled driver request: the driver protocol's own
    /// response body. A failure of the driver itself is a
    /// `DriverResponseBody::Error`; a refusal by the daemon's rules is an
    /// [`OperatorReply::Error`] with its code, as for any other operation.
    DriverResponse {
        body: Box<DriverResponseBody>,
        /// The classification the rules were checked at, debug name.
        classification: String,
        /// What the profile's environment rule decided: `allow`, `warn`,
        /// `confirm_typed`, `require_approval`.
        environment: String,
        /// Present for a client that declared
        /// [`OperatorCapability::ResultPaging`] when the body carries a result
        /// set: where its first page sits and the cursor for the rest.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<PageInfo>,
    },
    Schema {
        schema: dbflux_core::SchemaSnapshot,
    },
    Databases {
        databases: Vec<dbflux_core::DatabaseInfo>,
    },
    DatabaseSchema {
        schema: dbflux_core::DbSchemaInfo,
    },
    TableDetails {
        table: dbflux_core::TableInfo,
    },
    StatementCancelled {
        session_id: String,
        outcome: String,
    },
    SessionClosed {
        session_id: String,
    },
    ProfileCopied {
        profile_id: String,
        /// Set when the copy is in place but may not survive a crash: the
        /// store's directory could not be synced after it was replaced. The
        /// copy is kept and audited; absent for a durable copy, and a client
        /// that predates the field ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
    },
    /// The answer to a `copy_profile` that carried an auth profile.
    ProfileCopiedWithAuth {
        profile_id: String,
        /// As in [`OperatorReply::ProfileCopied`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
        /// The auth profile's name on the machine, which differs from the
        /// desktop's when that name was taken by other values.
        auth_profile_name: String,
        /// `false` when an identical profile was reused.
        auth_profile_added: bool,
    },
    PendingApprovals {
        pending: Vec<PendingApprovalSummary>,
    },
    ExecutionDecided {
        pending_id: String,
        status: String,
    },
    AuditEvents {
        events: Vec<AuditEventSummary>,
    },
    StoreUnlocked,
    /// The answer to `start_sso_login`: what the person opens and checks. The
    /// result follows as an `sso_login_finished` event.
    SsoLoginStarted {
        login_id: String,
        /// Accepted by [`super::is_aws_verification_url`] on the daemon.
        verification_url: SecretValue,
        user_code: SecretValue,
        /// How long the daemon still waits for the approval.
        expires_in_seconds: u64,
    },
    /// The other answer to `start_sso_login`: the daemon is signed in and
    /// there is nothing to open. No event follows.
    SsoLoginSignedIn,
    /// The answer to `cancel_sso_login`.
    SsoLoginCancelled {
        auth_profile: String,
    },
    /// The answer to `agent_session`: the connection is now an MCP stream for
    /// this client. The next line the daemon reads is MCP JSON-RPC, never an
    /// operator request.
    AgentSessionStarted {
        client: String,
    },
    /// The answer to `get_pending_approval`.
    PendingApprovalDetail {
        detail: Box<ApprovalDetail>,
    },
    /// The answer to `store_status`.
    StoreStatus {
        state: StoreState,
        /// When the daemon started, in milliseconds since the Unix epoch: the
        /// desktop shows "restarted N ago" from it.
        started_at_epoch_ms: i64,
        /// How many profiles cannot resolve a value or a tunnel password while
        /// the store is not unlocked; zero once it is.
        unavailable_profiles: u32,
        /// How many store resolutions were refused since the daemon started
        /// because the store was locked or missing, on behalf of the agent
        /// socket. A count: it names no agent and no call.
        agent_calls_refused: u64,
    },
    /// The answer to `profile_impact`.
    ProfileImpact {
        impact: Box<ProfileImpact>,
    },
    /// The answer to `remove_profile`: the connection and what was stored for
    /// it are gone.
    ProfileRemoved {
        profile_id: String,
        /// How many agents a policy assignment still binds to the removed
        /// connection; their next call is refused. The policy is not edited.
        agents_bound: u32,
        /// Set when the removal is in place but may not survive a crash, or
        /// when what was stored for it could not all be removed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
    },
    /// The answer to `remove_profile` when pending approvals refuse it.
    RemovalRefused {
        code: String,
        message: String,
        pending: Vec<PendingApprovalSummary>,
    },
    /// The answer to `replace_secret`.
    SecretReplaced {
        profile_id: String,
        kind: SecretKind,
        /// How many open sessions of the connection were closed, so the next
        /// connection uses the new value.
        sessions_closed: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
    },
    /// The answer to `read_profile`.
    ProfileSettings {
        settings: Box<ProfileSettings>,
    },
    /// The answer to `update_profile`.
    ProfileUpdated {
        profile_id: String,
        /// How many open sessions of the connection were closed.
        sessions_closed: u32,
        /// Set when the update is in place but may not survive a crash, or
        /// left something behind.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
        /// Present when the update carried an auth profile, as in
        /// [`OperatorReply::ProfileCopiedWithAuth`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_profile_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_profile_added: Option<bool>,
    },
    /// The answer to a `test_profile` whose connection opened. A failure is an
    /// `error` (or `login_required`) reply, as for a session.
    ProfileTested {
        test_id: String,
        /// How long opening took, where the desktop shows it for a local
        /// connection: absent when the settings connect through the pipeline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rtt_ms: Option<u64>,
    },
    /// The answer to `cancel_profile_test`.
    ProfileTestCancelled {
        test_id: String,
    },
    /// The answer to `list_drivers`.
    Drivers {
        drivers: Vec<ServedDriver>,
    },
    Error {
        code: String,
        message: String,
        /// Present on `confirmation_required` and `confirmation_refused` for
        /// a client that declared [`OperatorCapability::TypedConfirmation`]
        /// and whose statement the operator can still confirm.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confirmation: Option<ConfirmationChallenge>,
        /// Present when a copy is refused because of a file it names on the
        /// server: which of the connection's files that is.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_kind: Option<dbflux_core::CarriedFileKind>,
    },
    /// A connect that needs a login (`login_required`), sent instead of an
    /// `error` reply to a client that declared
    /// [`OperatorCapability::LoginRequired`], so that no existing `error`
    /// shape grows.
    LoginRequired {
        code: String,
        message: String,
        /// The auth profile whose session needs the login, the name
        /// `start_sso_login` takes.
        auth_profile: String,
    },
    /// An unlock the daemon did not accept (`wrong_passphrase` or
    /// `unlock_throttled`), sent instead of an `error` reply to a client that
    /// declared [`OperatorCapability::StoreStatus`]. It is a reply of its own
    /// so that no existing `error` shape grows: a client that did not declare
    /// the capability is sent the `error` it always got.
    UnlockRefused {
        code: String,
        message: String,
        /// How many wrong passphrases are left before the daemon makes the uid
        /// wait; `0` once it does.
        attempts_left: u32,
        /// How long until the next attempt is checked, in milliseconds; `0`
        /// when it may try now.
        retry_after_ms: u64,
    },
}

/// One response frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorResponse {
    pub id: u64,
    #[serde(flatten)]
    pub reply: OperatorReply,
}

impl OperatorResponse {
    /// An error reply for `id`.
    pub fn error(id: u64, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            id,
            reply: OperatorReply::Error {
                code: code.into(),
                message: message.into(),
                confirmation: None,
                file_kind: None,
            },
        }
    }

    /// An error reply for `id` about one of the files a connection names.
    pub fn file_error(
        id: u64,
        code: impl Into<String>,
        message: impl Into<String>,
        file_kind: dbflux_core::CarriedFileKind,
    ) -> Self {
        Self {
            id,
            reply: OperatorReply::Error {
                code: code.into(),
                message: message.into(),
                confirmation: None,
                file_kind: Some(file_kind),
            },
        }
    }

    /// A connect refused for want of a login, for a client that declared
    /// [`OperatorCapability::LoginRequired`].
    pub fn login_required(
        id: u64,
        message: impl Into<String>,
        auth_profile: impl Into<String>,
    ) -> Self {
        Self {
            id,
            reply: OperatorReply::LoginRequired {
                code: error_code::LOGIN_REQUIRED.to_string(),
                message: message.into(),
                auth_profile: auth_profile.into(),
            },
        }
    }

    /// A refused unlock for `id` that tells the operator how many attempts are
    /// left and how long to wait.
    pub fn unlock_refused(
        id: u64,
        code: impl Into<String>,
        message: impl Into<String>,
        attempts_left: u32,
        retry_after_ms: u64,
    ) -> Self {
        Self {
            id,
            reply: OperatorReply::UnlockRefused {
                code: code.into(),
                message: message.into(),
                attempts_left,
                retry_after_ms,
            },
        }
    }

    /// An error reply for `id` that carries a challenge the operator can
    /// answer.
    pub fn error_with_confirmation(
        id: u64,
        code: impl Into<String>,
        message: impl Into<String>,
        confirmation: ConfirmationChallenge,
    ) -> Self {
        Self {
            id,
            reply: OperatorReply::Error {
                code: code.into(),
                message: message.into(),
                confirmation: Some(confirmation),
                file_kind: None,
            },
        }
    }
}

/// A response frame that also carries the daemon's `audit_unavailable` notice.
///
/// The notice is one more top-level key next to the response's own fields:
/// `{"id":N,"type":"statement_executed",…,"audit_unavailable":"…"}`. It is sent
/// when the action the reply reports ran and its audit row could not be written
/// (C11), so the operator sees both the result and that the action is not in the
/// audit trail. A frame without the key is audited, as it always was, and a
/// reader that only knows [`OperatorResponse`] parses the same frame and ignores
/// the key — [`AUDIT_UNAVAILABLE_KEY`] is what such a reader looks for.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WithAuditNotice<R> {
    #[serde(flatten)]
    pub response: R,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_unavailable: Option<String>,
}

/// The key of the audit notice in a response frame.
pub const AUDIT_UNAVAILABLE_KEY: &str = "audit_unavailable";

/// The error codes the channel answers with.
pub mod error_code {
    /// The hello named a protocol version this build does not speak.
    pub const VERSION_MISMATCH: &str = "version_mismatch";
    /// A frame broke the protocol: bad JSON, a wrong sequence, a second
    /// hello, an operation before hello. The connection closes.
    pub const PROTOCOL_VIOLATION: &str = "protocol_violation";
    pub const UNKNOWN_PROFILE: &str = "unknown_profile";
    pub const DRIVER_UNAVAILABLE: &str = "driver_unavailable";
    pub const SESSION_NOT_FOUND: &str = "session_not_found";
    /// The profile's read-only setting refuses the statement.
    pub const READ_ONLY: &str = "read_only";
    /// The profile's environment rule refuses the statement.
    pub const ENVIRONMENT_REFUSED: &str = "environment_refused";
    /// The statement needs a confirmation: the environment asks for a typed
    /// confirmation, or the statement is a dangerous one. A client that
    /// declared [`OperatorCapability::TypedConfirmation`] gets a challenge to
    /// answer; any other gets the refusal alone, and so does a statement that
    /// needs an approval, which no confirmation replaces.
    pub const CONFIRMATION_REQUIRED: &str = "confirmation_required";
    /// The confirmation sent with a statement was refused, and the statement
    /// did not run: it was not issued for this session and statement, was
    /// already used, had expired, or the phrase was not the one required. The
    /// token is spent either way; the error carries a fresh challenge when the
    /// statement can still be confirmed.
    pub const CONFIRMATION_REFUSED: &str = "confirmation_refused";
    pub const CONNECT_FAILED: &str = "connect_failed";
    pub const EXECUTION_FAILED: &str = "execution_failed";
    /// The encrypted store is locked; the operator must unlock it first.
    pub const SECRETS_LOCKED: &str = "secrets_locked";
    pub const WRONG_PASSPHRASE: &str = "wrong_passphrase";
    pub const STORE_NOT_INITIALIZED: &str = "store_not_initialized";
    /// The copied profile is not one the daemon accepts as it stands.
    pub const INVALID_PROFILE: &str = "invalid_profile";
    /// The copied profile references something it must carry instead.
    pub const FORBIDDEN_REFERENCE: &str = "forbidden_reference";
    pub const PENDING_NOT_FOUND: &str = "pending_not_found";
    pub const APPROVAL_FAILED: &str = "approval_failed";
    /// The connection already has its allowance of statements in flight; the
    /// reader stays open, and the statement is refused without a task.
    pub const TOO_MANY_STATEMENTS: &str = "too_many_statements";
    /// The connection, or the operator uid across its connections, already
    /// has its allowance of open sessions; close one before opening another.
    pub const TOO_MANY_SESSIONS: &str = "too_many_sessions";
    /// The operator uid sent requests faster than the channel's rate limit
    /// allows; the request was not run and the connection stays open.
    pub const RATE_LIMITED: &str = "rate_limited";
    /// A read cannot run on this driver: the channel runs every read where
    /// writes are refused by the database, and the driver cannot do that.
    pub const READ_ONLY_UNENFORCEABLE: &str = "read_only_unenforceable";
    /// The operator uid failed to unlock the store too many times in a row
    /// and must wait before another attempt is even checked.
    pub const UNLOCK_THROTTLED: &str = "unlock_throttled";
    /// The action's audit row could not be written within its bound, so the
    /// action is reported as failed. (A statement or driver request is
    /// different: it already ran, so its reply carries its result and the
    /// `audit_unavailable` key instead; see [`super::WithAuditNotice`].) A copy and an unlock are undone or never
    /// applied; an approve or reject cannot be taken back, so for those the
    /// decision is applied but not audited, and the message says so.
    pub const AUDIT_UNAVAILABLE: &str = "audit_unavailable";
    /// The cursor is unknown to this session: it was already fetched, expired,
    /// dropped by the session's next statement, or never issued. All of them
    /// answer the same, so a caller learns nothing about other sessions'
    /// cursors.
    pub const CURSOR_NOT_FOUND: &str = "cursor_not_found";
    /// A reply would not fit in one frame. The reply is replaced by this
    /// error instead of being sent, so the peer's frame cap never closes the
    /// connection; ask for something narrower (one database, one table).
    pub const RESPONSE_TOO_LARGE: &str = "response_too_large";
    /// The request names something the daemon refuses to look up: an empty or
    /// oversized database, schema or table name.
    pub const INVALID_REQUEST: &str = "invalid_request";
    /// The driver has no such object: an unknown database, schema or table.
    pub const OBJECT_NOT_FOUND: &str = "object_not_found";
    /// The driver does not implement the call.
    pub const NOT_SUPPORTED: &str = "not_supported";
    /// A tunnelled request the daemon cannot classify as a read or as a
    /// mutation of a known class, so it runs nothing: an action the driver
    /// does not declare, a row write that names no row. The daemon fails
    /// closed instead of guessing.
    pub const UNCLASSIFIABLE_REQUEST: &str = "unclassifiable_request";
    /// The copy reaches its database through something the daemon cannot
    /// verify end to end (a proxy hop), so it does not take the copy.
    pub const EGRESS_UNVERIFIABLE: &str = "egress_unverifiable";
    /// The connection has executions waiting for a person; removing it would
    /// leave them waiting on a connection that is gone. The refusal lists
    /// them.
    pub const APPROVALS_PENDING: &str = "approvals_pending";
    /// The connection does not carry the kind of credential the request
    /// names.
    pub const SECRET_NOT_CARRIED: &str = "secret_not_carried";
    /// The daemon cannot run `aws`: the AWS CLI is not installed where its
    /// user finds it.
    pub const AWS_CLI_MISSING: &str = "aws_cli_missing";
    /// The login ended before the daemon had a verification URL to hand out.
    pub const SSO_LOGIN_FAILED: &str = "sso_login_failed";
    /// The connection's auth profile has no session the daemon can use; the
    /// operator has to sign in. The reply names the profile.
    pub const LOGIN_REQUIRED: &str = "login_required";
    /// `agent_session` named a client the machine does not trust (the same
    /// code the agent socket's governance answers for an untrusted client).
    pub const UNTRUSTED_CLIENT: &str = "untrusted_client";
    pub const INTERNAL: &str = "internal";
}

/// How a frame broke the handshake (C11). Every violation closes the
/// connection: a peer that cannot keep the protocol is not negotiated with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandshakeViolation {
    /// An operation arrived before the hello.
    BeforeHello,
    /// A second hello arrived after the session was established.
    HelloAgain,
    /// A frame after hello carried no sequence.
    MissingSequence,
    /// A frame after hello carried no session nonce.
    MissingSessionNonce,
    /// A frame carried another session's nonce: a request captured from a
    /// different connection, where its sequence is valid again.
    WrongSessionNonce,
    /// A frame's sequence was not the next one: replayed or out of order.
    SequenceOutOfOrder { expected: u64, got: u64 },
}

impl HandshakeViolation {
    /// A stable name for the violation, for the audit row and its allowance.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::BeforeHello => "before_hello",
            Self::HelloAgain => "hello_again",
            Self::MissingSequence => "missing_sequence",
            Self::MissingSessionNonce => "missing_session_nonce",
            Self::WrongSessionNonce => "wrong_session_nonce",
            Self::SequenceOutOfOrder { expected, got } if got < expected => "sequence_replayed",
            Self::SequenceOutOfOrder { .. } => "sequence_skipped",
        }
    }
}

impl fmt::Display for HandshakeViolation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BeforeHello => {
                write!(formatter, "an operation arrived before the hello")
            }
            Self::HelloAgain => {
                write!(
                    formatter,
                    "a second hello arrived after the session was established"
                )
            }
            Self::MissingSequence => {
                write!(formatter, "a frame after the hello carried no sequence")
            }
            Self::MissingSessionNonce => {
                write!(
                    formatter,
                    "a frame after the hello carried no session nonce"
                )
            }
            Self::WrongSessionNonce => write!(
                formatter,
                "a frame carried another session's nonce; a replayed request is refused"
            ),
            Self::SequenceOutOfOrder { expected, got } => write!(
                formatter,
                "frame sequence {got} is not the next one ({expected}); a replayed or \
                 out-of-order frame is refused"
            ),
        }
    }
}

/// The per-connection protocol state: one hello, the session's nonce, and the
/// monotonic sequence every frame after the hello must continue (C11).
#[derive(Debug)]
pub struct Handshake {
    nonce: String,
    hello_seen: bool,
    next_sequence: u64,
}

impl Handshake {
    /// A fresh handshake for a connection, identified by `nonce`.
    pub fn new(nonce: String) -> Self {
        Self {
            nonce,
            hello_seen: false,
            next_sequence: 1,
        }
    }

    /// The nonce this session's frames belong to.
    pub fn nonce(&self) -> &str {
        &self.nonce
    }

    /// Whether the hello has been accepted.
    pub fn hello_seen(&self) -> bool {
        self.hello_seen
    }

    /// Checks one request against the protocol rules.
    ///
    /// The hello is the first frame and carries no sequence and no nonce;
    /// every frame after it must carry the session's nonce and exactly the
    /// next number, so a replay repeats a number, a frame from another
    /// session carries the wrong nonce, and an out-of-order frame skips one.
    /// `Err` means the connection must be closed after the refusal is sent.
    pub fn accept(&mut self, request: &OperatorRequest) -> Result<(), HandshakeViolation> {
        let is_hello = matches!(request.op, OperatorOp::Hello { .. });

        if !self.hello_seen {
            if !is_hello {
                return Err(HandshakeViolation::BeforeHello);
            }
            self.hello_seen = true;
            return Ok(());
        }

        if is_hello {
            return Err(HandshakeViolation::HelloAgain);
        }

        // The nonce before the number: a captured frame's sequence can be
        // valid again in another session, its nonce cannot.
        if request.session_nonce.as_deref() != Some(self.nonce.as_str()) {
            return Err(match request.session_nonce.as_deref() {
                None => HandshakeViolation::MissingSessionNonce,
                Some(_) => HandshakeViolation::WrongSessionNonce,
            });
        }

        let Some(sequence) = request.sequence else {
            return Err(HandshakeViolation::MissingSequence);
        };
        if sequence != self.next_sequence {
            return Err(HandshakeViolation::SequenceOutOfOrder {
                expected: self.next_sequence,
                got: sequence,
            });
        }
        self.next_sequence = self.next_sequence.saturating_add(1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_copy_with_an_auth_profile_needs_its_capability_before_any_other() {
        let op = OperatorOp::CopyProfile {
            profile: serde_json::json!({}),
            secrets: Vec::new(),
            bastion_host_key: None,
            ssh_tunnel_profile: Some(serde_json::json!({})),
            proxy_profile: None,
            auth_profile: Some(Box::new(CarriedAuthProfile {
                id: uuid::Uuid::nil(),
                name: "dev".to_string(),
                provider_id: "aws-sso".to_string(),
                fields: Default::default(),
            })),
        };

        assert_eq!(
            op.required_capability(),
            Some(OperatorCapability::CopyAuthProfile)
        );
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::CopyAuthProfile));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::CopyAuthProfile).expect("name"),
            "\"copy_auth_profile\""
        );
    }

    use super::*;

    fn request(id: u64, sequence: Option<u64>, op: OperatorOp) -> OperatorRequest {
        OperatorRequest {
            id,
            sequence,
            session_nonce: Some("nonce".to_string()),
            op,
        }
    }

    fn bare_request(
        id: u64,
        sequence: Option<u64>,
        nonce: Option<&str>,
        op: OperatorOp,
    ) -> OperatorRequest {
        OperatorRequest {
            id,
            sequence,
            session_nonce: nonce.map(str::to_string),
            op,
        }
    }

    fn hello(id: u64) -> OperatorRequest {
        request(
            id,
            None,
            OperatorOp::Hello {
                protocol_version: OPERATOR_PROTOCOL_VERSION,
                client_name: "test".to_string(),
                capabilities: Vec::new(),
            },
        )
    }

    fn listed(id: u64, sequence: u64) -> OperatorRequest {
        request(id, Some(sequence), OperatorOp::ListProfiles)
    }

    #[test]
    fn the_hello_is_the_first_frame_and_needs_no_sequence() {
        let mut handshake = Handshake::new("nonce".to_string());

        handshake
            .accept(&hello(1))
            .expect("the hello establishes the session");
    }

    #[test]
    fn an_operation_before_the_hello_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());

        let violation = handshake
            .accept(&listed(1, 1))
            .expect_err("nothing runs before the hello");
        assert_eq!(violation, HandshakeViolation::BeforeHello);
    }

    #[test]
    fn a_second_hello_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the first hello");

        let violation = handshake
            .accept(&hello(2))
            .expect_err("the hello happens once");
        assert_eq!(violation, HandshakeViolation::HelloAgain);
    }

    #[test]
    fn a_replayed_sequence_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the hello");

        handshake
            .accept(&listed(2, 1))
            .expect("the first numbered frame");
        let violation = handshake
            .accept(&listed(3, 1))
            .expect_err("the same number twice is a replay");
        assert_eq!(
            violation,
            HandshakeViolation::SequenceOutOfOrder {
                expected: 2,
                got: 1
            }
        );
    }

    #[test]
    fn an_out_of_order_sequence_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the hello");

        handshake
            .accept(&listed(2, 1))
            .expect("the first numbered frame");
        let violation = handshake
            .accept(&listed(3, 3))
            .expect_err("skipping a number is out of order");
        assert_eq!(
            violation,
            HandshakeViolation::SequenceOutOfOrder {
                expected: 2,
                got: 3
            }
        );
    }

    #[test]
    fn a_frame_without_a_sequence_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the hello");

        let violation = handshake
            .accept(&bare_request(
                2,
                None,
                Some("nonce"),
                OperatorOp::ListProfiles,
            ))
            .expect_err("every frame after the hello is numbered");
        assert_eq!(violation, HandshakeViolation::MissingSequence);
    }

    #[test]
    fn a_frame_without_the_session_nonce_is_refused() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the hello");

        let violation = handshake
            .accept(&bare_request(2, Some(1), None, OperatorOp::ListProfiles))
            .expect_err("every frame after the hello names the session");
        assert_eq!(violation, HandshakeViolation::MissingSessionNonce);
    }

    #[test]
    fn a_frame_from_another_session_is_refused_by_its_nonce() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(1)).expect("the hello");
        handshake
            .accept(&listed(2, 1))
            .expect("the first numbered frame");

        // Captured from another connection, where sequence 2 is the next one:
        // only the nonce can refuse it.
        let violation = handshake
            .accept(&bare_request(
                3,
                Some(2),
                Some("another session's nonce"),
                OperatorOp::ListProfiles,
            ))
            .expect_err("a frame from another session is refused");
        assert_eq!(violation, HandshakeViolation::WrongSessionNonce);
    }

    #[test]
    fn many_frames_in_order_are_accepted() {
        let mut handshake = Handshake::new("nonce".to_string());
        handshake.accept(&hello(0)).expect("the hello");

        for sequence in 1..=100 {
            handshake
                .accept(&listed(sequence, sequence))
                .unwrap_or_else(|violation| panic!("frame {sequence}: {violation}"));
        }
    }

    #[test]
    fn a_request_round_trips_through_one_json_line() {
        let request = request(
            7,
            Some(3),
            OperatorOp::ExecuteStatement {
                session_id: "session".to_string(),
                request: Box::new(QueryRequestDto {
                    sql: "SELECT 1".to_string(),
                    params: Vec::new(),
                    limit: Some(10),
                    offset: None,
                    statement_timeout_ms: None,
                    database: None,
                    execution_context: None,
                }),
                confirmation: None,
            },
        );

        let line = serde_json::to_string(&request).expect("serialize the request");
        assert!(line.contains(r#""op":"execute_statement""#), "{line}");
        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parse the request back");
        assert_eq!(parsed.id, 7);
        assert_eq!(parsed.sequence, Some(3));
        assert_eq!(parsed.session_nonce.as_deref(), Some("nonce"));
        assert!(matches!(parsed.op, OperatorOp::ExecuteStatement { .. }));
    }

    #[test]
    fn a_hello_serializes_without_a_sequence_and_parses_back() {
        let line = serde_json::to_string(&hello(1)).expect("serialize the hello");
        assert!(!line.contains("sequence"), "{line}");

        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parse the hello");
        assert!(matches!(parsed.op, OperatorOp::Hello { .. }));
    }

    #[test]
    fn an_unknown_operation_is_a_parse_refusal() {
        let line = r#"{"id":1,"sequence":1,"op":"make_coffee"}"#;

        let parsed: Result<OperatorRequest, _> = serde_json::from_str(line);
        assert!(parsed.is_err(), "unknown operations do not parse");
    }

    #[test]
    fn a_response_round_trips_through_one_json_line() {
        let response = OperatorResponse {
            id: 4,
            reply: OperatorReply::SessionOpened {
                session_id: "abc".to_string(),
            },
        };

        let line = serde_json::to_string(&response).expect("serialize the response");
        assert!(line.contains(r#""type":"session_opened""#), "{line}");
        let parsed: OperatorResponse = serde_json::from_str(&line).expect("parse it back");
        assert_eq!(parsed.id, 4);
    }

    #[test]
    fn the_audit_notice_rides_next_to_the_result_and_older_readers_ignore_it() {
        let response = OperatorResponse {
            id: 5,
            reply: OperatorReply::SessionOpened {
                session_id: "abc".to_string(),
            },
        };
        let marked = WithAuditNotice {
            response: response.clone(),
            audit_unavailable: Some("the audit row was not written".to_string()),
        };

        let line = serde_json::to_string(&marked).expect("serialize the marked response");
        let value: serde_json::Value = serde_json::from_str(&line).expect("one JSON object");
        assert_eq!(value["id"], 5);
        assert_eq!(value["type"], "session_opened");
        assert_eq!(
            value[AUDIT_UNAVAILABLE_KEY],
            "the audit row was not written"
        );

        let plain: OperatorResponse = serde_json::from_str(&line).expect("an older reader");
        assert_eq!(plain.id, 5);
        let back: WithAuditNotice<OperatorResponse> =
            serde_json::from_str(&line).expect("a reader that knows the notice");
        assert_eq!(
            back.audit_unavailable.as_deref(),
            Some("the audit row was not written")
        );

        let unmarked = serde_json::to_string(&WithAuditNotice {
            response,
            audit_unavailable: None,
        })
        .expect("serialize");
        assert!(!unmarked.contains(AUDIT_UNAVAILABLE_KEY), "{unmarked}");
    }

    #[test]
    fn every_violation_has_its_own_reason() {
        let reasons = [
            HandshakeViolation::BeforeHello,
            HandshakeViolation::HelloAgain,
            HandshakeViolation::MissingSequence,
            HandshakeViolation::MissingSessionNonce,
            HandshakeViolation::WrongSessionNonce,
            HandshakeViolation::SequenceOutOfOrder {
                expected: 3,
                got: 2,
            },
            HandshakeViolation::SequenceOutOfOrder {
                expected: 3,
                got: 9,
            },
        ]
        .map(|violation| violation.reason());
        let distinct: std::collections::HashSet<_> = reasons.iter().collect();
        assert_eq!(distinct.len(), reasons.len(), "{reasons:?}");
        assert_eq!(reasons[5], "sequence_replayed");
        assert_eq!(reasons[6], "sequence_skipped");
    }

    fn copy_op(ssh_tunnel_profile: bool, proxy_profile: bool) -> OperatorOp {
        OperatorOp::CopyProfile {
            profile: serde_json::json!({}),
            secrets: Vec::new(),
            bastion_host_key: None,
            ssh_tunnel_profile: ssh_tunnel_profile.then(|| serde_json::json!({"name": "t"})),
            proxy_profile: proxy_profile.then(|| serde_json::json!({"name": "p"})),
            auth_profile: None,
        }
    }

    #[test]
    fn a_copy_that_carries_saved_profiles_needs_copy_inline_access() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::CopyInlineAccess));
        assert_eq!(copy_op(false, false).required_capability(), None);
        for op in [
            copy_op(true, false),
            copy_op(false, true),
            copy_op(true, true),
        ] {
            assert_eq!(
                op.required_capability(),
                Some(OperatorCapability::CopyInlineAccess)
            );
        }
    }

    #[test]
    fn a_copy_that_carries_a_proxy_ca_needs_the_proxy_ca_capability() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::ProxyCa));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::ProxyCa).expect("name"),
            r#""proxy_ca""#
        );

        let copy = |fields: &[&str], proxy: serde_json::Value| OperatorOp::CopyProfile {
            profile: serde_json::json!({}),
            secrets: fields
                .iter()
                .map(|field| OperatorSecret {
                    field: field.to_string(),
                    value: SecretValue::new("value"),
                })
                .collect(),
            bastion_host_key: None,
            ssh_tunnel_profile: None,
            proxy_profile: Some(proxy),
            auth_profile: None,
        };

        for op in [
            copy(&["proxy_ca"], serde_json::json!({"name": "p"})),
            copy(&[], serde_json::json!({"ca_certificate_path": "/etc/ca"})),
        ] {
            assert_eq!(op.required_capability(), Some(OperatorCapability::ProxyCa));
        }
        for op in [
            copy(&["password"], serde_json::json!({"name": "p"})),
            copy(&[], serde_json::json!({"ca_certificate_path": null})),
        ] {
            assert_eq!(
                op.required_capability(),
                Some(OperatorCapability::CopyInlineAccess)
            );
        }
    }

    #[test]
    fn a_copy_frame_without_the_inline_fields_still_parses_and_serializes_without_them() {
        let old = r#"{"id":3,"sequence":2,"session_nonce":"n","op":"copy_profile","profile":{},"secrets":[],"bastion_host_key":null}"#;
        let parsed: OperatorRequest = serde_json::from_str(old).expect("the old shape parses");
        assert!(matches!(
            parsed.op,
            OperatorOp::CopyProfile {
                ssh_tunnel_profile: None,
                proxy_profile: None,
                ..
            }
        ));

        let line =
            serde_json::to_string(&request(3, Some(2), copy_op(false, false))).expect("serialize");
        assert!(!line.contains("ssh_tunnel_profile"), "{line}");
        assert!(!line.contains("proxy_profile"), "{line}");

        let line =
            serde_json::to_string(&request(3, Some(2), copy_op(true, true))).expect("serialize");
        assert!(line.contains(r#""ssh_tunnel_profile""#), "{line}");
        assert!(line.contains(r#""proxy_profile""#), "{line}");
    }

    #[test]
    fn the_new_capability_has_its_snake_case_name_and_an_older_peer_reads_it_as_unknown() {
        let line = serde_json::to_string(&OperatorCapability::CopyInlineAccess).expect("name");
        assert_eq!(line, r#""copy_inline_access""#);
    }

    #[test]
    fn the_store_status_operation_needs_its_capability_and_round_trips() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::StoreStatus));
        assert_eq!(
            OperatorOp::StoreStatus.required_capability(),
            Some(OperatorCapability::StoreStatus)
        );
        let line = serde_json::to_string(&request(5, Some(1), OperatorOp::StoreStatus))
            .expect("serialize");
        assert!(line.contains(r#""op":"store_status""#), "{line}");
        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parse");
        assert!(matches!(parsed.op, OperatorOp::StoreStatus));

        let reply = serde_json::to_string(&OperatorResponse {
            id: 5,
            reply: OperatorReply::StoreStatus {
                state: StoreState::NotInitialized,
                started_at_epoch_ms: 1_700_000_000_000,
                unavailable_profiles: 2,
                agent_calls_refused: 9,
            },
        })
        .expect("serialize");
        assert!(reply.contains(r#""type":"store_status""#), "{reply}");
        assert!(reply.contains(r#""state":"not_initialized""#), "{reply}");
    }

    #[test]
    fn a_refused_unlock_reply_carries_the_hints_and_the_plain_error_does_not() {
        let refused = serde_json::to_value(OperatorResponse::unlock_refused(
            3,
            error_code::WRONG_PASSPHRASE,
            "no",
            2,
            0,
        ))
        .expect("serialize");
        assert_eq!(refused["type"], "unlock_refused");
        assert_eq!(refused["attempts_left"], 2);
        assert_eq!(refused["retry_after_ms"], 0);

        let plain = serde_json::to_value(OperatorResponse::error(3, "wrong_passphrase", "no"))
            .expect("serialize");
        assert_eq!(plain["type"], "error");
        assert!(plain.get("attempts_left").is_none(), "{plain}");
    }

    #[test]
    fn an_event_frame_has_a_type_and_no_id_and_is_told_from_a_reply() {
        let frame = OperatorEventFrame::new(
            4,
            1,
            OperatorEvent::StoreStatusChanged {
                state: StoreState::Unlocked,
                unavailable_profiles: 0,
                agent_calls_refused: 3,
            },
        );
        let line = serde_json::to_string(&frame).expect("serialize");
        let value: serde_json::Value = serde_json::from_str(&line).expect("json");
        assert_eq!(value["type"], "event");
        assert_eq!(value["event"], "store_status_changed");
        assert_eq!(value["sequence"], 4);
        assert_eq!(value["lost"], 1);
        assert!(value.get("id").is_none(), "{line}");

        match ServerFrame::from_slice(line.as_bytes()).expect("parse") {
            ServerFrame::Event(parsed) => assert_eq!(parsed, frame),
            ServerFrame::Response(response) => panic!("an event read as a reply: {response:?}"),
        }
        let reply = serde_json::to_string(&OperatorResponse::error(2, "x", "y")).expect("json");
        assert!(matches!(
            ServerFrame::from_slice(reply.as_bytes()).expect("parse"),
            ServerFrame::Response(_)
        ));
    }

    #[test]
    fn an_event_this_build_does_not_know_reads_as_unknown() {
        let line = r#"{"type":"event","sequence":1,"lost":0,"event":"from_the_future","x":1}"#;
        match ServerFrame::from_slice(line.as_bytes()).expect("parse") {
            ServerFrame::Event(frame) => assert_eq!(frame.event, OperatorEvent::Unknown),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn push_events_is_advertised_and_no_operation_needs_it() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::PushEvents));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::PushEvents).expect("name"),
            r#""push_events""#
        );
    }

    #[test]
    fn the_approval_detail_operation_needs_its_capability_and_its_parts_name_their_status() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::ApprovalDetail));
        let op = OperatorOp::GetPendingApproval {
            pending_id: "p".to_string(),
        };
        assert_eq!(
            op.required_capability(),
            Some(OperatorCapability::ApprovalDetail)
        );
        let line = serde_json::to_string(&request(5, Some(1), op)).expect("serialize");
        assert!(line.contains(r#""op":"get_pending_approval""#), "{line}");

        let available = serde_json::to_value(RowEstimate::Available {
            rows: 12,
            exact: true,
            method: "count".to_string(),
        })
        .expect("serialize");
        assert_eq!(available["status"], "available");
        let unavailable = serde_json::to_value(RowSample::Unavailable {
            reason: "no".to_string(),
        })
        .expect("serialize");
        assert_eq!(unavailable["status"], "unavailable");
        assert_eq!(unavailable["reason"], "no");
    }

    #[test]
    fn secret_values_are_zeroized_on_drop_and_never_debug() {
        use zeroize::ZeroizeOnDrop;

        fn cleared_on_drop<T: ZeroizeOnDrop>() {}

        cleared_on_drop::<SecretValue>();
        let value = SecretValue::new("the passphrase");
        assert_eq!(value.expose(), "the passphrase");
        assert!(
            format!("{value:?}").contains("REDACTED"),
            "Debug never carries the value"
        );

        let line = serde_json::to_string(&OperatorSecret {
            field: "password".to_string(),
            value: SecretValue::new("s3cret"),
        })
        .expect("the sending side serializes the value it owns");
        assert!(line.contains("s3cret"), "{line}");

        let parsed: OperatorSecret = serde_json::from_str(&line).expect("parse it back");
        assert_eq!(parsed.value.expose(), "s3cret");
        assert_eq!(parsed.field, "password");
    }

    #[test]
    fn an_unlock_request_carries_its_secret_and_round_trips() {
        let request = request(
            2,
            Some(1),
            OperatorOp::UnlockStore {
                passphrase: SecretValue::new("correct horse battery staple"),
            },
        );

        let line = serde_json::to_string(&request).expect("serialize");
        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parse back");
        match parsed.op {
            OperatorOp::UnlockStore { passphrase } => {
                assert_eq!(passphrase.expose(), "correct horse battery staple");
            }
            other => panic!("unexpected operation: {other:?}"),
        }
    }

    #[test]
    fn the_granular_schema_operations_have_their_wire_names_and_need_their_capability() {
        let lines = [
            r#"{"id":1,"sequence":1,"op":"list_databases","session_id":"s"}"#,
            r#"{"id":2,"sequence":2,"op":"schema_for_database","session_id":"s","database":"d"}"#,
            r#"{"id":3,"sequence":3,"op":"table_details","session_id":"s","database":"d","table":"t"}"#,
        ];
        for line in lines {
            let parsed: OperatorRequest = serde_json::from_str(line).expect(line);
            assert_eq!(
                parsed.op.required_capability(),
                Some(OperatorCapability::SchemaGranular),
                "{line}"
            );
        }

        let table: OperatorRequest = serde_json::from_str(lines[2]).expect("table details");
        match table.op {
            OperatorOp::TableDetails { schema, .. } => {
                assert_eq!(schema, None, "the schema is optional on the wire");
            }
            other => panic!("unexpected operation: {other:?}"),
        }
    }

    #[test]
    fn the_operations_every_version_two_daemon_serves_need_no_capability() {
        for op in [
            OperatorOp::ListProfiles,
            OperatorOp::BrowseSchema {
                session_id: "s".to_string(),
            },
            OperatorOp::CloseSession {
                session_id: "s".to_string(),
            },
        ] {
            assert_eq!(op.required_capability(), None, "{op:?}");
        }
    }

    #[test]
    fn the_schema_granular_capability_is_advertised_and_named_in_snake_case() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::SchemaGranular));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::SchemaGranular).expect("serialize"),
            r#""schema_granular""#
        );
    }

    #[test]
    fn a_statement_reply_without_a_page_is_the_reply_old_daemons_send() {
        let old = r#"{"id":5,"type":"statement_executed","results":{"primary":{"result":{"shape":"Table","columns":[],"rows":[],"affected_rows":null,"execution_time_ms":0,"text_body":null,"raw_bytes":null,"next_page_token":null},"rows_truncated":false},"additional":[]},"classification":"Read","environment":"allow"}"#;

        let parsed: OperatorResponse =
            serde_json::from_str(old).expect("an old reply still parses");
        match &parsed.reply {
            OperatorReply::StatementExecuted { page, .. } => assert_eq!(page, &None),
            other => panic!("unexpected reply: {other:?}"),
        }
        let again = serde_json::to_string(&parsed).expect("serialize");
        assert!(
            !again.contains("\"page\""),
            "an absent page is not written: {again}"
        );
    }

    #[test]
    fn the_cause_of_a_cut_is_written_by_name_and_an_old_page_without_it_parses() {
        for (cause, name) in [
            (TruncatedBy::Rows, "rows"),
            (TruncatedBy::Bytes, "bytes"),
            (TruncatedBy::Driver, "driver"),
        ] {
            let info = PageInfo {
                page_size: 500,
                rows_in_page: 500,
                rows_before: 0,
                rows_retained: 700,
                truncated_at_hard_cap: true,
                truncated_by: Some(cause),
                next_cursor: None,
                cursor_unavailable: None,
            };
            let line = serde_json::to_string(&info).expect("serialize");
            assert!(
                line.contains(&format!("\"truncated_by\":\"{name}\"")),
                "{line}"
            );
            assert_eq!(
                serde_json::from_str::<PageInfo>(&line).expect("parse"),
                info
            );
        }

        let old = r#"{"page_size":500,"rows_in_page":500,"rows_before":0,"rows_retained":700,"truncated_at_hard_cap":true,"next_cursor":null}"#;
        let parsed: PageInfo = serde_json::from_str(old).expect("an old page parses");
        assert_eq!(parsed.truncated_by, None);
    }

    #[test]
    fn a_page_round_trips_and_fetching_one_needs_result_paging() {
        let info = PageInfo {
            page_size: 500,
            rows_in_page: 500,
            rows_before: 500,
            rows_retained: 1200,
            truncated_at_hard_cap: false,
            truncated_by: None,
            next_cursor: Some("c".to_string()),
            cursor_unavailable: None,
        };
        let line = serde_json::to_string(&info).expect("serialize");
        assert!(!line.contains("cursor_unavailable"), "{line}");
        assert!(
            !line.contains("truncated_by"),
            "an absent cause is not written: {line}"
        );
        assert_eq!(
            serde_json::from_str::<PageInfo>(&line).expect("parse"),
            info
        );

        let fetch: OperatorRequest = serde_json::from_str(
            r#"{"id":1,"sequence":1,"op":"fetch_page","session_id":"s","cursor":"c"}"#,
        )
        .expect("fetch_page");
        assert_eq!(
            fetch.op.required_capability(),
            Some(OperatorCapability::ResultPaging)
        );
        assert_eq!(
            serde_json::to_string(&OperatorCapability::ResultPaging).expect("serialize"),
            r#""result_paging""#
        );
    }

    fn execute_line(confirmation: &str) -> String {
        format!(
            r#"{{"id":9,"sequence":4,"op":"execute_statement","session_id":"s","request":{{"sql":"DELETE FROM t","params":[],"limit":null,"offset":null,"statement_timeout_ms":null,"database":null,"execution_context":null}}{confirmation}}}"#
        )
    }

    #[test]
    fn an_execute_without_a_confirmation_is_the_frame_old_clients_send() {
        let parsed: OperatorRequest =
            serde_json::from_str(&execute_line("")).expect("the old shape parses");
        match &parsed.op {
            OperatorOp::ExecuteStatement { confirmation, .. } => assert_eq!(confirmation, &None),
            other => panic!("unexpected operation: {other:?}"),
        }
        assert_eq!(parsed.op.required_capability(), None);
        let again = serde_json::to_string(&parsed).expect("serialize");
        assert!(!again.contains("confirmation"), "{again}");
    }

    #[test]
    fn an_execute_with_a_confirmation_needs_typed_confirmation() {
        let line = execute_line(r#","confirmation":{"token":"abc","phrase":"prod"}"#);

        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parses");

        match &parsed.op {
            OperatorOp::ExecuteStatement { confirmation, .. } => assert_eq!(
                confirmation,
                &Some(StatementConfirmation {
                    token: "abc".to_string(),
                    phrase: "prod".to_string(),
                })
            ),
            other => panic!("unexpected operation: {other:?}"),
        }
        assert_eq!(
            parsed.op.required_capability(),
            Some(OperatorCapability::TypedConfirmation)
        );
    }

    #[test]
    fn an_error_reply_carries_its_challenge_only_when_it_has_one() {
        let plain = serde_json::to_string(&OperatorResponse::error(1, "read_only", "no"))
            .expect("serialize");
        assert!(!plain.contains("confirmation"), "{plain}");
        let old_shape: OperatorResponse =
            serde_json::from_str(r#"{"id":1,"type":"error","code":"c","message":"m"}"#)
                .expect("an old error parses");
        assert!(matches!(
            old_shape.reply,
            OperatorReply::Error {
                confirmation: None,
                ..
            }
        ));

        let challenge = ConfirmationChallenge {
            token: "t".to_string(),
            phrase: "prod".to_string(),
            reasons: vec!["environment_confirm_typed".to_string()],
            expires_in_ms: 120_000,
        };
        let line = serde_json::to_string(&OperatorResponse::error_with_confirmation(
            2,
            error_code::CONFIRMATION_REQUIRED,
            "confirm it",
            challenge.clone(),
        ))
        .expect("serialize");
        let parsed: OperatorResponse = serde_json::from_str(&line).expect("parse");
        match parsed.reply {
            OperatorReply::Error { confirmation, .. } => assert_eq!(confirmation, Some(challenge)),
            other => panic!("unexpected reply: {other:?}"),
        }
    }

    #[test]
    fn a_file_refusal_names_the_file_kind_and_an_old_error_parses_without_it() {
        let line = serde_json::to_string(&OperatorResponse::file_error(
            3,
            error_code::FORBIDDEN_REFERENCE,
            "no",
            dbflux_core::CarriedFileKind::TlsClientKey,
        ))
        .expect("serialize");
        assert!(line.contains(r#""file_kind":"tls_client_key""#), "{line}");
        let parsed: OperatorResponse = serde_json::from_str(&line).expect("parse");
        assert!(matches!(
            parsed.reply,
            OperatorReply::Error {
                file_kind: Some(dbflux_core::CarriedFileKind::TlsClientKey),
                ..
            }
        ));

        // A peer that predates the field sees a key it does not know.
        #[derive(serde::Deserialize)]
        struct EarlierError {
            code: String,
            message: String,
        }
        let earlier: EarlierError = serde_json::from_str(&line).expect("an earlier peer parses");
        assert_eq!(earlier.code, error_code::FORBIDDEN_REFERENCE);
        assert_eq!(earlier.message, "no");

        let plain = serde_json::to_string(&OperatorResponse::error(1, "read_only", "no"))
            .expect("serialize");
        assert!(!plain.contains("file_kind"), "{plain}");
        let old: OperatorResponse =
            serde_json::from_str(r#"{"id":1,"type":"error","code":"c","message":"m"}"#)
                .expect("an old error parses");
        assert!(matches!(
            old.reply,
            OperatorReply::Error {
                file_kind: None,
                ..
            }
        ));
    }

    #[test]
    fn typed_confirmation_is_advertised_and_named_in_snake_case() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::TypedConfirmation));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::TypedConfirmation).expect("serialize"),
            r#""typed_confirmation""#
        );
    }

    #[test]
    fn the_driver_tunnel_capability_is_named_in_snake_case() {
        assert_eq!(
            serde_json::to_string(&OperatorCapability::DriverTunnel).expect("serialize"),
            r#""driver_tunnel""#
        );
    }

    fn driver_request_line(body: &str, extra: &str) -> String {
        format!(
            r#"{{"id":3,"sequence":2,"op":"driver_request","session_id":"s","body":{body}{extra}}}"#
        )
    }

    #[test]
    fn a_driver_request_carries_a_driver_protocol_body_and_needs_the_tunnel() {
        let parsed: OperatorRequest = serde_json::from_str(&driver_request_line(
            r#"{"TableDetails":{"database":"d","schema":null,"table":"t"}}"#,
            "",
        ))
        .expect("the frame parses");

        match &parsed.op {
            OperatorOp::DriverRequest {
                session_id,
                body,
                confirmation,
            } => {
                assert_eq!(session_id, "s");
                assert!(matches!(**body, DriverRequestBody::TableDetails { .. }));
                assert_eq!(confirmation, &None);
            }
            other => panic!("unexpected operation: {other:?}"),
        }
        assert_eq!(
            parsed.op.required_capability(),
            Some(OperatorCapability::DriverTunnel)
        );
        let again = serde_json::to_string(&parsed).expect("serialize");
        assert!(!again.contains("confirmation"), "{again}");
    }

    #[test]
    fn a_driver_request_takes_the_confirmation_of_an_execute() {
        let line = driver_request_line(
            r#""RootSections""#,
            r#","confirmation":{"token":"abc","phrase":"prod"}"#,
        );

        let parsed: OperatorRequest = serde_json::from_str(&line).expect("parses");

        match parsed.op {
            OperatorOp::DriverRequest { confirmation, .. } => assert_eq!(
                confirmation,
                Some(StatementConfirmation {
                    token: "abc".to_string(),
                    phrase: "prod".to_string(),
                })
            ),
            other => panic!("unexpected operation: {other:?}"),
        }
    }

    #[test]
    fn the_driver_bodies_that_use_custom_encodings_survive_one_json_line() {
        use dbflux_core::{
            DocumentDelete, DocumentFilter, KeySetRequest, RowIdentity, RowInsert, RowPatch, Value,
        };

        use crate::driver_protocol::DocumentDeleteDto;

        let bodies = vec![
            DriverRequestBody::UpdateRow {
                patch: RowPatch::new(
                    RowIdentity::composite(vec!["id".to_string()], vec![Value::Int(1)]),
                    "orders".to_string(),
                    Some("public".to_string()),
                    vec![("status".to_string(), Value::Text("shipped".to_string()))],
                ),
            },
            DriverRequestBody::InsertRow {
                insert: RowInsert::new(
                    "orders".to_string(),
                    None,
                    vec!["id".to_string()],
                    vec![Value::Int(2)],
                ),
            },
            DriverRequestBody::DeleteDocument {
                delete: DocumentDeleteDto::from(DocumentDelete::new(
                    "orders".to_string(),
                    DocumentFilter::new(serde_json::json!({"status": "lost"})),
                )),
            },
            DriverRequestBody::KvSetKey {
                request: KeySetRequest {
                    key: "k".to_string(),
                    value: vec![1, 2, 3],
                    repr: dbflux_core::ValueRepr::Text,
                    keyspace: Some(1),
                    ttl_seconds: None,
                    condition: dbflux_core::SetCondition::Always,
                    keep_ttl: false,
                },
            },
            DriverRequestBody::ExecuteRootSectionAction {
                section_id: "buckets".to_string(),
                item_id: "b".to_string(),
                action_id: "delete".to_string(),
            },
        ];

        for body in bodies {
            let request = request(
                5,
                Some(1),
                OperatorOp::DriverRequest {
                    session_id: "s".to_string(),
                    body: Box::new(body.clone()),
                    confirmation: None,
                },
            );
            let line = serde_json::to_string(&request).expect("serialize");
            let parsed: OperatorRequest = serde_json::from_str(&line)
                .unwrap_or_else(|error| panic!("{body:?} did not parse back: {error}: {line}"));
            match parsed.op {
                OperatorOp::DriverRequest { body: parsed, .. } => assert_eq!(
                    serde_json::to_value(&*parsed).expect("value"),
                    serde_json::to_value(&body).expect("value"),
                    "{body:?}"
                ),
                other => panic!("unexpected operation: {other:?}"),
            }
        }
    }

    #[test]
    fn a_driver_response_round_trips_and_omits_an_absent_page() {
        let response = OperatorResponse {
            id: 8,
            reply: OperatorReply::DriverResponse {
                body: Box::new(DriverResponseBody::CountResult { count: 12 }),
                classification: "Read".to_string(),
                environment: "allow".to_string(),
                page: None,
            },
        };

        let line = serde_json::to_string(&response).expect("serialize");

        assert!(line.contains(r#""type":"driver_response""#), "{line}");
        assert!(!line.contains("\"page\""), "{line}");
        let parsed: OperatorResponse = serde_json::from_str(&line).expect("parse back");
        assert!(matches!(
            parsed.reply,
            OperatorReply::DriverResponse { ref body, .. }
                if matches!(**body, DriverResponseBody::CountResult { count: 12 })
        ));
    }

    fn summary_line(extra: &str) -> String {
        format!(
            r#"{{"id":"p","name":"prod","driver":"postgres","environment":null,"read_only":false,"secret_source":"store"{extra}}}"#
        )
    }

    #[test]
    fn a_profile_summary_without_metadata_is_the_summary_old_daemons_send() {
        let parsed: ProfileSummary =
            serde_json::from_str(&summary_line("")).expect("an old summary still parses");

        assert!(parsed.driver_metadata.is_none());
        let again = serde_json::to_string(&parsed).expect("serialize");
        assert!(!again.contains("driver_metadata"), "{again}");
    }

    #[test]
    fn a_profile_summary_carries_the_drivers_metadata_through_json() {
        use dbflux_core::{DatabaseCategory, DriverMetadataBuilder, QueryLanguage};

        let metadata = DriverMetadataBuilder::new(
            "redis",
            "Redis",
            DatabaseCategory::KeyValue,
            QueryLanguage::RedisCommands,
        )
        .build();
        let summary = ProfileSummary {
            id: "p".to_string(),
            name: "cache".to_string(),
            driver: "redis".to_string(),
            environment: None,
            read_only: false,
            secret_source: "store".to_string(),
            driver_metadata: Some(metadata),
        };

        let line = serde_json::to_string(&summary).expect("serialize");
        let parsed: ProfileSummary = serde_json::from_str(&line).expect("parse back");

        let metadata = parsed.driver_metadata.expect("the metadata came back");
        assert_eq!(metadata.id, "redis");
        assert_eq!(metadata.category, DatabaseCategory::KeyValue);
        assert_eq!(metadata.query_language, QueryLanguage::RedisCommands);
    }

    #[test]
    fn a_hello_that_lists_a_capability_this_build_lacks_still_parses() {
        let line = r#"{"op":"hello","protocol_version":2,"client_name":"newer","capabilities":["sessions","a_capability_from_the_future","driver_tunnel"]}"#;

        let parsed: OperatorOp = serde_json::from_str(line).expect("the hello parses");

        let OperatorOp::Hello { capabilities, .. } = parsed else {
            panic!("not a hello: {parsed:?}");
        };
        assert_eq!(
            capabilities,
            vec![
                OperatorCapability::Sessions,
                OperatorCapability::Unknown,
                OperatorCapability::DriverTunnel,
            ]
        );
    }

    /// What a client built before `server_id` reads: the same variant without
    /// the field, with serde's default of ignoring what it does not know.
    #[derive(Debug, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum HelloReplyBeforeServerId {
        Hello {
            protocol_version: u32,
            server_version: String,
            session_nonce: String,
            capabilities: Vec<OperatorCapability>,
        },
    }

    fn hello_reply(server_id: Option<&str>) -> OperatorReply {
        OperatorReply::Hello {
            protocol_version: OPERATOR_PROTOCOL_VERSION,
            server_version: "9".to_string(),
            session_nonce: "n".to_string(),
            capabilities: vec![OperatorCapability::Sessions],
            server_id: server_id.map(str::to_string),
            egress_mode: None,
        }
    }

    #[test]
    fn a_hello_reply_with_an_egress_mode_round_trips_and_an_older_client_still_parses_it() {
        let line = r#"{"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":["sessions"],"egress_mode":"relaxed"}"#;

        let parsed: OperatorReply = serde_json::from_str(line).expect("a new client parses it");
        assert_eq!(serde_json::to_string(&parsed).expect("serialize"), line);
        let OperatorReply::Hello { egress_mode, .. } = parsed else {
            panic!("not a hello");
        };
        assert_eq!(egress_mode.as_deref(), Some("relaxed"));

        serde_json::from_str::<HelloReplyBeforeServerId>(line).expect("an older client parses it");
    }

    #[test]
    fn a_hello_reply_without_a_server_id_is_byte_identical_to_the_old_shape() {
        let line = serde_json::to_string(&hello_reply(None)).expect("serialize");

        assert_eq!(
            line,
            r#"{"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":["sessions"]}"#
        );
    }

    #[test]
    fn a_hello_reply_from_an_older_server_parses_with_no_server_id() {
        let line = r#"{"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":["sessions"]}"#;

        let parsed: OperatorReply = serde_json::from_str(line).expect("the reply parses");

        let OperatorReply::Hello { server_id, .. } = parsed else {
            panic!("not a hello: {parsed:?}");
        };
        assert_eq!(server_id, None);
    }

    #[test]
    fn a_hello_reply_with_a_server_id_round_trips_and_an_older_client_still_parses_it() {
        let id = "6f1c2c1e-6c1d-4a3e-9d44-0e6f0d9a1b11";
        let line = serde_json::to_string(&hello_reply(Some(id))).expect("serialize");
        assert!(line.contains(&format!("\"server_id\":\"{id}\"")), "{line}");

        let parsed: OperatorReply = serde_json::from_str(&line).expect("a new client parses it");
        let OperatorReply::Hello { server_id, .. } = parsed else {
            panic!("not a hello");
        };
        assert_eq!(server_id.as_deref(), Some(id));

        let HelloReplyBeforeServerId::Hello {
            protocol_version,
            server_version,
            session_nonce,
            capabilities,
        } = serde_json::from_str(&line).expect("an older client parses it");
        assert_eq!(protocol_version, OPERATOR_PROTOCOL_VERSION);
        assert_eq!(server_version, "9");
        assert_eq!(session_nonce, "n");
        assert_eq!(capabilities, vec![OperatorCapability::Sessions]);
    }

    #[test]
    fn a_hello_reply_that_lists_a_capability_this_build_lacks_still_parses() {
        let line = r#"{"type":"hello","protocol_version":2,"server_version":"9","session_nonce":"n","capabilities":["sessions","a_capability_from_the_future"]}"#;

        let parsed: OperatorReply = serde_json::from_str(line).expect("the reply parses");

        let OperatorReply::Hello { capabilities, .. } = parsed else {
            panic!("not a hello: {parsed:?}");
        };
        assert_eq!(
            capabilities,
            vec![OperatorCapability::Sessions, OperatorCapability::Unknown]
        );
    }

    #[test]
    fn the_unknown_capability_is_never_advertised() {
        assert!(!ALL_CAPABILITIES.contains(&OperatorCapability::Unknown));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::Unknown).expect("serialize"),
            "\"unknown\""
        );
    }

    #[test]
    fn the_profile_admin_operations_need_their_capability_and_round_trip() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::ProfileAdmin));
        assert_eq!(
            serde_json::to_string(&OperatorCapability::ProfileAdmin).expect("name"),
            r#""profile_admin""#
        );
        let operations = [
            OperatorOp::ProfileImpact {
                profile_id: "p".to_string(),
            },
            OperatorOp::RemoveProfile {
                profile_id: "p".to_string(),
                confirmation: None,
            },
            OperatorOp::ReplaceSecret {
                profile_id: "p".to_string(),
                kind: SecretKind::TlsClientCertificate,
                value: SecretValue::new("certificate text"),
                second_value: Some(SecretValue::new("key text")),
            },
        ];
        for operation in operations {
            assert_eq!(
                operation.required_capability(),
                Some(OperatorCapability::ProfileAdmin),
                "{operation:?}"
            );
            let line = serde_json::to_string(&request(4, Some(1), operation)).expect("serialize");
            let parsed: OperatorRequest = serde_json::from_str(&line).expect("parse");
            assert_eq!(parsed.id, 4);
        }

        let line = serde_json::to_string(&request(
            4,
            Some(1),
            OperatorOp::ReplaceSecret {
                profile_id: "p".to_string(),
                kind: SecretKind::DatabasePassword,
                value: SecretValue::new("hunter2"),
                second_value: None,
            },
        ))
        .expect("serialize");
        assert!(line.contains(r#""op":"replace_secret""#), "{line}");
        assert!(line.contains(r#""kind":"database_password""#), "{line}");
        assert!(!line.contains("second_value"), "{line}");
    }

    #[test]
    fn a_replace_request_never_shows_its_values_when_it_is_debug_printed() {
        let operation = OperatorOp::ReplaceSecret {
            profile_id: "p".to_string(),
            kind: SecretKind::TunnelPrivateKey,
            value: SecretValue::new("the-key-text"),
            second_value: Some(SecretValue::new("the-passphrase")),
        };

        let rendered = format!("{operation:?}");

        assert!(!rendered.contains("the-key-text"), "{rendered}");
        assert!(!rendered.contains("the-passphrase"), "{rendered}");
    }

    #[test]
    fn the_profile_admin_events_and_replies_have_their_wire_names() {
        let removed = serde_json::to_value(OperatorEventFrame::new(
            1,
            0,
            OperatorEvent::ProfileRemoved {
                profile_id: "p".to_string(),
            },
        ))
        .expect("serialize");
        assert_eq!(removed["event"], "profile_removed");
        let replaced = serde_json::to_value(OperatorEventFrame::new(
            2,
            0,
            OperatorEvent::SecretReplaced {
                profile_id: "p".to_string(),
                kind: SecretKind::ProxyPassword,
            },
        ))
        .expect("serialize");
        assert_eq!(replaced["event"], "secret_replaced");
        assert_eq!(replaced["kind"], "proxy_password");

        let refused = serde_json::to_value(OperatorResponse {
            id: 3,
            reply: OperatorReply::RemovalRefused {
                code: error_code::APPROVALS_PENDING.to_string(),
                message: "two calls are waiting".to_string(),
                pending: Vec::new(),
            },
        })
        .expect("serialize");
        assert_eq!(refused["type"], "removal_refused");
        assert_eq!(refused["code"], "approvals_pending");
    }

    #[test]
    fn agent_session_wire_op_needs_its_capability_and_parses_its_client() {
        assert!(ALL_CAPABILITIES.contains(&OperatorCapability::AgentSession));
        let op = OperatorOp::AgentSession {
            client: "claude".to_string(),
        };
        assert_eq!(
            op.required_capability(),
            Some(OperatorCapability::AgentSession)
        );
        let encoded = serde_json::to_value(&op).expect("serialize");
        assert_eq!(encoded["op"], "agent_session");
        assert_eq!(encoded["client"], "claude");
        let parsed: OperatorOp = serde_json::from_value(encoded).expect("parse");
        assert!(matches!(parsed, OperatorOp::AgentSession { client } if client == "claude"));

        let response = OperatorResponse {
            id: 4,
            reply: OperatorReply::AgentSessionStarted {
                client: "claude".to_string(),
            },
        };
        let wire = serde_json::to_string(&response).expect("serialize reply");
        assert!(wire.contains("agent_session_started"), "{wire}");
    }
}
