//! The hub's side of the `snodra-catalog` add-on: the add-on keeps the catalogue's history,
//! compatibility policies, lifecycle (deprecation and retirement) and audit, and the hub calls it
//! through the reserved types `snodra.catalog.*` with hub-internal requests
//! ([`Router::query_internal`], [`Router::command_internal`]), like any client.
//!
//! The hub keeps caches only:
//!
//! * **Presence.** Whether a `snodra-catalog` session handles `snodra.catalog.Check` now, and
//!   whether one has since this process started: [`AddonState::Absent`] (never),
//!   [`AddonState::Live`] or [`AddonState::Lost`].
//! * **The lifecycle cache**, read with `snodra.catalog.Lifecycle` when the add-on connects and
//!   every `SNODRA_SERVER_CATALOG_REFRESH`. When the add-on goes away the last cache is kept; a hub
//!   that never saw the add-on has an empty one. Retirement is enforced from it for every new
//!   registration, live on this hub or not.
//! * **The last check** of each contract on this hub (the `last_check` of the gRPC catalogue).
//! * **Two bounded queues**: the `snodra.catalog.Record`s still to send (retried while the add-on
//!   is unreachable), and the registrations accepted unchecked while the add-on was lost or slow,
//!   checked and recorded once it answers again if their session is still live (oldest dropped
//!   first, counted). A late `incompatible` never disconnects anyone: the pod gets a `Notice`; the
//!   add-on keeps the verdict, so a new registration of the same documents is judged by it until
//!   an admin accepts the contract (`snodra.catalog.Accept`). A record the add-on fails to take
//!   waits as its keys only; a check it refuses is final (the contracts' last check says so).
//!
//! A `Register` is checked ([`CatalogAddon::check_registration`]) after its contracts are
//! validated and before they are recorded in the registry: every declared contract against the
//! lifecycle cache (a retired one refuses the whole `Register`), and the contracts not already
//! live on this hub with the same documents with one batched `snodra.catalog.Check`, within
//! `SNODRA_SERVER_CATALOG_CHECK_TIMEOUT`. An add-on that is absent, unreachable or slow never holds
//! a registration: it is accepted unchecked. The add-on's own registrations are never checked.
//!
//! Everything the add-on answers is untrusted input: bounded, parsed into the hub's own types
//! (unknown fields are dropped), clipped before it reaches a log line or a `Notice`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tracing::{debug, warn};

use crate::auth::{CATALOG_SERVICE, is_catalog_type};
use crate::catalog::{ContractKey, EventKey};
use crate::config::{AddonMode, Config};
use crate::context::ContextId;
use crate::proto::{
    CompatibilityCheck, CompatibilityVerdict, ContractLifecycle, ErrorCode, Notice, NoticeKind,
    ServerMessage, server_message,
};
use crate::registry::{Kind, RegisteredContract, RegisteredEvent, RegisteredTypes, Registry};
use crate::router::{RouteError, Router};
use crate::session::Sessions;
use crate::telemetry::Metrics;

pub const CHECK: &str = "snodra.catalog.Check";
pub const RECORD: &str = "snodra.catalog.Record";
pub const HISTORY: &str = "snodra.catalog.History";
pub const LIFECYCLE: &str = "snodra.catalog.Lifecycle";
pub const AUDIT: &str = "snodra.catalog.Audit";
pub const SET_POLICY: &str = "snodra.catalog.SetPolicy";
pub const DEPRECATE: &str = "snodra.catalog.Deprecate";
pub const UNDEPRECATE: &str = "snodra.catalog.Undeprecate";
pub const RETIRE: &str = "snodra.catalog.Retire";
pub const ACCEPT: &str = "snodra.catalog.Accept";

/// The event browser add-on registers in required mode before the catalogue add-on is live.
const EVENT_BROWSER_SERVICE: &str = "snodra-event-browser";

/// The most contracts one `Check` or `Record` carries (the add-on's bound).
pub const MAX_CONTRACTS: usize = 256;
/// How long the hub waits for a `Record` or a `Lifecycle` answer.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// A `Notice` of one kind for one contract goes to one session at most this often.
pub const NOTICE_INTERVAL: Duration = Duration::from_secs(3600);
/// A `Notice` message is cut to this many bytes (the protocol's bound).
pub const MAX_NOTICE_MESSAGE: usize = 1024;
/// A reason, a policy or a lifecycle message from the add-on is cut to this many bytes.
const MAX_TEXT: usize = 512;
/// The reasons of one result the hub keeps.
const MAX_REASONS: usize = 32;
/// Throttle entries kept before the stale ones are swept.
const THROTTLE_SWEEP_AT: usize = 10_000;
/// Per-type policies the hub keeps from one lifecycle reading.
const MAX_POLICIES: usize = 10_000;
/// The largest page of `History` or `Audit` the add-on serves.
pub const MAX_PAGE: u32 = 500;
/// How long the dashboard waits for the add-on's answer to an admin action or a read.
pub const ADMIN_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------------------------
// Wire messages (the add-on's `messages.rs`, mirrored: JSON payloads in camelCase, times in
// RFC 3339 UTC; an event's `responseVersion` is 0 and its `responseSchema` null).

/// What a contract is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RefKind {
    Command,
    Query,
    Event,
}

/// A contract: `(type, payload version, response version)` of a command or query, or
/// `(type, payload version)` of an event (`responseVersion` 0).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContractRef {
    #[serde(rename = "type")]
    pub type_name: String,
    pub kind: RefKind,
    pub payload_version: u32,
    pub response_version: u32,
}

/// A contract with its documents, as a pod registered it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContractDoc {
    #[serde(flatten)]
    pub contract: ContractRef,
    pub payload_schema: Value,
    #[serde(default)]
    pub response_schema: Option<Value>,
    pub service: String,
    pub instance: String,
    #[serde(default)]
    pub schema_override: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Verdict {
    Compatible,
    Incompatible,
    Retired,
    ContentChanged,
    New,
    /// Also any verdict this hub does not know (a newer add-on's): never read as compatible.
    #[serde(other)]
    CannotProve,
}

impl Verdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Verdict::Compatible => "compatible",
            Verdict::Incompatible => "incompatible",
            Verdict::CannotProve => "cannot-prove",
            Verdict::Retired => "retired",
            Verdict::ContentChanged => "content-changed",
            Verdict::New => "new",
        }
    }

    /// `incompatible` or `content-changed`: what the add-on's enforcement decides about.
    pub fn breaks(self) -> bool {
        matches!(self, Verdict::Incompatible | Verdict::ContentChanged)
    }

    fn proto(self) -> CompatibilityVerdict {
        match self {
            Verdict::Compatible => CompatibilityVerdict::Compatible,
            Verdict::Incompatible => CompatibilityVerdict::Incompatible,
            Verdict::CannotProve => CompatibilityVerdict::CannotProve,
            Verdict::ContentChanged => CompatibilityVerdict::ContentChanged,
            Verdict::New => CompatibilityVerdict::New,
            // A retired contract is refused, never live; read as unchecked if it ever shows.
            Verdict::Retired => CompatibilityVerdict::Unchecked,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LifecycleState {
    Active,
    Deprecated,
    Retired,
}

impl LifecycleState {
    pub fn as_str(self) -> &'static str {
        match self {
            LifecycleState::Active => "active",
            LifecycleState::Deprecated => "deprecated",
            LifecycleState::Retired => "retired",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Enforcement {
    Refuse,
    /// Also any enforcement this hub does not know (a newer add-on's).
    #[serde(other)]
    Warn,
}

/// `snodra.catalog.Check` (query).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Check {
    pub contracts: Vec<ContractDoc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckAnswer {
    pub results: Vec<CheckResult>,
    pub enforcement: Enforcement,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckResult {
    pub contract: ContractRef,
    pub verdict: Verdict,
    #[serde(default)]
    pub policy: String,
    #[serde(default)]
    pub reasons: Vec<String>,
    pub lifecycle: LifecycleState,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub retire_at: Option<String>,
}

/// `snodra.catalog.Record` (command, the hub only).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    pub hub_id: String,
    pub at: String,
    pub contracts: Vec<ContractDoc>,
    #[serde(default)]
    pub verdicts: Vec<Verdict>,
    /// The reasons of each verdict (one list per contract), or empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<Vec<String>>,
    #[serde(default)]
    pub unchecked: bool,
}

/// The answer of a `Record`: the documents whose version the add-on already held with another
/// content (an add-on before 0.2.0 answers `{}`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RecordAnswer {
    #[serde(default)]
    pub conflicts: Vec<RecordConflict>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordConflict {
    #[serde(rename = "type")]
    pub type_name: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub recorded_hash: String,
    #[serde(default)]
    pub hash: String,
}

/// `snodra.catalog.History` (query).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct History {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryAnswer {
    pub versions: Vec<VersionEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionEntry {
    #[serde(flatten)]
    pub contract: ContractRef,
    pub payload_schema: Value,
    #[serde(default)]
    pub response_schema: Option<Value>,
    pub payload_hash: String,
    #[serde(default)]
    pub response_hash: Option<String>,
    pub first_seen: String,
    pub last_seen: String,
    #[serde(default)]
    pub services: Vec<String>,
}

/// `snodra.catalog.Lifecycle` (query).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Lifecycle {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LifecycleAnswer {
    pub entries: Vec<LifecycleEntry>,
    #[serde(default)]
    pub policies: Vec<TypePolicy>,
    pub at: String,
    /// The add-on cut the answer at its bound: the cache keeps the entries it already held for
    /// the contracts past the last one listed.
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleEntry {
    #[serde(flatten)]
    pub contract: ContractRef,
    pub lifecycle: LifecycleState,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub retire_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypePolicy {
    #[serde(rename = "type")]
    pub type_name: String,
    pub policy: String,
}

/// `snodra.catalog.Audit` (query).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Audit {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditAnswer {
    pub entries: Vec<AuditEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditEntry {
    pub id: i64,
    pub at: String,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
    pub action: String,
    pub subject: Value,
    #[serde(default)]
    pub detail: Value,
}

/// `snodra.catalog.SetPolicy` (command, admins).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetPolicy {
    #[serde(rename = "type")]
    pub type_name: String,
    pub policy: String,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
}

/// `snodra.catalog.Deprecate` (command, admins).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deprecate {
    pub contract: ContractRef,
    pub message: String,
    #[serde(default)]
    pub retire_at: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
}

/// `snodra.catalog.Undeprecate` (command, admins).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Undeprecate {
    pub contract: ContractRef,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
}

/// `snodra.catalog.Retire` (command, admins).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Retire {
    pub contract: ContractRef,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
}

/// `snodra.catalog.Accept` (command, admins): the contract's recorded breaking verdict (or
/// conflicting content) is accepted and answers compatible from now on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Accept {
    pub contract: ContractRef,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub hub_id: Option<String>,
}

// ---------------------------------------------------------------------------------------------
// The actor of an admin command

/// The admin commands that carry an `actor` and a `hubId`, which the hub writes.
pub fn carries_actor(type_name: &str) -> bool {
    matches!(
        type_name,
        SET_POLICY | DEPRECATE | UNDEPRECATE | RETIRE | ACCEPT
    )
}

/// Who an admin command is from: the ACL service of the caller's token, the `azp` of its JWT
/// or the service of its certificate (all resolve to the principal's service); with access
/// control off, the service the sender registered as.
pub fn actor_of(principal: Option<&crate::auth::Principal>, service: &str) -> String {
    principal.map_or_else(|| service.to_string(), |p| p.service.clone())
}

/// `payload` (a JSON object) with `actor` and `hubId` replaced; `Err` with the message of an
/// `INVALID_REQUEST` for anything that is not a JSON object.
pub fn stamp_actor(payload: &[u8], actor: &str, hub_id: &str) -> Result<Vec<u8>, String> {
    let mut value: Value = serde_json::from_slice(payload)
        .map_err(|_| "invalid request: a catalogue admin command is a JSON object".to_string())?;
    let Some(object) = value.as_object_mut() else {
        return Err("invalid request: a catalogue admin command is a JSON object".to_string());
    };
    object.insert("actor".into(), Value::String(actor.to_string()));
    object.insert("hubId".into(), Value::String(hub_id.to_string()));
    serde_json::to_vec(&value).map_err(|e| format!("invalid request: {e}"))
}

// ---------------------------------------------------------------------------------------------
// Times

/// `at` as RFC 3339 in UTC with milliseconds.
pub fn rfc3339(at: SystemTime) -> String {
    crate::catalog_api::rfc3339(at)
}

/// Parses an RFC 3339 time (`2026-12-26T10:15:30Z`, with any fraction of a second and a `Z` or a
/// `±HH:MM` offset). `None` for anything else, or a time before the epoch.
pub fn parse_rfc3339(s: &str) -> Option<SystemTime> {
    let b = s.as_bytes();
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let num = |from: usize, to: usize| -> Option<i64> {
        let part = s.get(from..to)?;
        if !part.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        part.parse().ok()
    };
    let (year, month, day) = (num(0, 4)?, num(5, 7)?, num(8, 10)?);
    let (hour, minute, second) = (num(11, 13)?, num(14, 16)?, num(17, 19)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 {
        return None;
    }
    if second > 60 {
        return None;
    }
    let mut rest = &s[19..];
    let mut nanos: u64 = 0;
    if let Some(frac) = rest.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let mut scale = 100_000_000u64;
        for c in frac[..digits].bytes().take(9) {
            nanos += u64::from(c - b'0') * scale;
            scale /= 10;
        }
        rest = &frac[digits..];
    }
    let offset_secs: i64 = match rest {
        "Z" | "z" => 0,
        _ => {
            let ob = rest.as_bytes();
            if ob.len() != 6 || !matches!(ob[0], b'+' | b'-') || ob[3] != b':' {
                return None;
            }
            let h: i64 = rest.get(1..3)?.parse().ok()?;
            let m: i64 = rest.get(4..6)?.parse().ok()?;
            let sign = if ob[0] == b'-' { -1 } else { 1 };
            sign * (h * 3600 + m * 60)
        }
    };
    // Days from the civil date (Howard Hinnant's days_from_civil).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - offset_secs;
    let secs = u64::try_from(secs).ok()?;
    Some(UNIX_EPOCH + Duration::from_secs(secs) + Duration::from_nanos(nanos))
}

fn unix_ms(at: SystemTime) -> i64 {
    crate::catalog::unix_ms(Some(at))
}

// ---------------------------------------------------------------------------------------------
// Hub-side state

/// Whether the add-on is attached to this hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddonState {
    /// No `snodra-catalog` session since this hub started.
    Absent,
    /// A `snodra-catalog` session handles `snodra.catalog.Check` now.
    Live,
    /// One did, and none does now.
    Lost,
}

impl AddonState {
    pub fn as_str(self) -> &'static str {
        match self {
            AddonState::Absent => "absent",
            AddonState::Live => "live",
            AddonState::Lost => "lost",
        }
    }
}

/// What the lifecycle, the notices and the last check are about: a command or query contract,
/// or an event contract.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SubjectKey {
    Contract(ContractKey),
    Event(EventKey),
}

impl std::fmt::Display for SubjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SubjectKey::Contract(k) => write!(f, "contract {k}"),
            SubjectKey::Event(k) => write!(f, "{k}"),
        }
    }
}

impl SubjectKey {
    fn of_ref(c: &ContractRef) -> Self {
        match c.kind {
            RefKind::Event => SubjectKey::Event(EventKey {
                type_name: c.type_name.clone(),
                payload_version: c.payload_version,
            }),
            _ => SubjectKey::Contract(ContractKey {
                type_name: c.type_name.clone(),
                payload_version: c.payload_version,
                response_version: c.response_version,
            }),
        }
    }

    fn notice(&self, kind: NoticeKind, message: &str, retire_at: Option<SystemTime>) -> Notice {
        let (type_name, payload_version, response_version, event) = match self {
            SubjectKey::Contract(k) => (
                k.type_name.clone(),
                k.payload_version,
                k.response_version,
                false,
            ),
            SubjectKey::Event(k) => (k.type_name.clone(), k.payload_version, 0, true),
        };
        Notice {
            kind: kind as i32,
            r#type: type_name,
            payload_version,
            response_version,
            event,
            message: clip_bytes(message, MAX_NOTICE_MESSAGE),
            retire_at_ms: retire_at.map_or(0, unix_ms),
        }
    }
}

/// The lifecycle of one contract, as the cache holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleInfo {
    pub state: LifecycleState,
    pub message: Option<String>,
    pub retire_at: Option<SystemTime>,
}

impl LifecycleInfo {
    /// The state at `now`: a deprecation whose retirement date has passed is a retirement.
    pub fn state_at(&self, now: SystemTime) -> LifecycleState {
        match (self.state, self.retire_at) {
            (LifecycleState::Deprecated, Some(at)) if at <= now => LifecycleState::Retired,
            (state, _) => state,
        }
    }

    pub fn proto_state(&self, now: SystemTime) -> ContractLifecycle {
        match self.state_at(now) {
            LifecycleState::Active => ContractLifecycle::Active,
            LifecycleState::Deprecated => ContractLifecycle::Deprecated,
            LifecycleState::Retired => ContractLifecycle::Retired,
        }
    }
}

/// The last compatibility check of one contract on this hub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastCheck {
    /// `None`: accepted unchecked.
    pub verdict: Option<Verdict>,
    pub reasons: Vec<String>,
    pub checked_at: Option<SystemTime>,
}

impl LastCheck {
    pub fn proto(&self) -> CompatibilityCheck {
        CompatibilityCheck {
            verdict: self
                .verdict
                .map_or(CompatibilityVerdict::Unchecked, Verdict::proto)
                as i32,
            reasons: self.reasons.clone(),
            checked_at_ms: self.checked_at.map_or(0, unix_ms),
        }
    }

    /// `unchecked`, or the verdict's name.
    pub fn verdict_str(&self) -> &'static str {
        self.verdict.map_or("unchecked", Verdict::as_str)
    }
}

/// Why a compatibility check has no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckFailure {
    /// The add-on refused the request (`INVALID_REQUEST`): its message. Final.
    Refused(String),
    /// The add-on did not answer in time, failed, or answered something unreadable.
    Unavailable,
}

/// The reason recorded as the last check of a contract whose check the add-on refused.
fn refusal_reason(message: &str) -> String {
    clip_bytes(&format!("refused by snodra-catalog: {message}"), MAX_TEXT)
}

/// Why an action or a read the dashboard forwards to the add-on has no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminError {
    /// No add-on session (absent or lost).
    NotConnected,
    /// The add-on refused it (`INVALID_REQUEST`): its message.
    Refused(String),
    /// The add-on did not answer in time or reported itself unavailable.
    Unavailable,
}

/// How a call to the add-on ended, for the `outcome` label.
fn outcome(e: &RouteError) -> &'static str {
    match e.code {
        ErrorCode::Timeout => "timeout",
        _ if refused(e) => "refused",
        _ => "unavailable",
    }
}

/// The add-on refused the request itself (`HANDLER_ERROR` with details
/// `{"code":"INVALID_REQUEST"}`); a refusal is final, anything else may pass on a retry.
pub fn refused(e: &RouteError) -> bool {
    e.code == ErrorCode::InvalidRequest
        || (e.code == ErrorCode::HandlerError
            && serde_json::from_slice::<Value>(&e.details)
                .ok()
                .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_owned))
                .is_some_and(|c| c == "INVALID_REQUEST"))
}

/// `s` cut to at most `max` bytes on a character boundary.
fn clip_bytes(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

/// A session with a registration accepted unchecked while the add-on was lost or slow, to check
/// and record once the add-on answers: only its key. Its documents are read from the registry at
/// check time, so the queue's memory does not depend on schema sizes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unchecked {
    ctx: ContextId,
    instance: String,
    token: u64,
    at: SystemTime,
}

/// A `Record` waiting to be sent: ready, or (while the add-on is lost, or once sending it failed)
/// only the contracts' keys, whose documents are read from the registry when it is sent, so the
/// queue's memory does not depend on schema sizes. A keyed record of a session that ended
/// meanwhile is dropped, and so is a key whose documents the session changed since.
#[derive(Debug, Clone)]
enum Pending {
    /// A record, and the session it is about (`None`: none, it is kept whole on a failure).
    Ready(Record, Option<Origin>),
    Keys {
        ctx: ContextId,
        instance: String,
        token: u64,
        at: SystemTime,
        items: Vec<Keyed>,
    },
}

/// The session a ready record is about.
#[derive(Debug, Clone)]
struct Origin {
    ctx: ContextId,
    instance: String,
    token: u64,
    at: SystemTime,
}

/// One contract of a keyed record: its key, a fingerprint of the documents it was judged on
/// (`None`: whatever the session registers now), and its verdict with the reasons.
#[derive(Debug, Clone)]
struct Keyed {
    key: SubjectKey,
    fingerprint: Option<u64>,
    verdict: Option<(Verdict, Vec<String>)>,
}

/// The `contract` of an admin command's payload.
fn payload_contract(payload: &[u8]) -> Option<ContractRef> {
    #[derive(Deserialize)]
    struct WithContract {
        contract: ContractRef,
    }
    serde_json::from_slice::<WithContract>(payload)
        .ok()
        .map(|w| w.contract)
}

/// The documents of `checked` the add-on judged, with their verdicts.
fn judged_docs(checked: &[(ContractDoc, Option<Checked>)]) -> Vec<(ContractDoc, Option<Checked>)> {
    checked
        .iter()
        .filter(|(_, v)| v.is_some())
        .cloned()
        .collect()
}

/// `record` (about the session `origin`) as its keys only.
fn keyed(origin: Origin, record: &Record) -> Pending {
    let judged = record.verdicts.len() == record.contracts.len();
    Pending::Keys {
        ctx: origin.ctx,
        instance: origin.instance,
        token: origin.token,
        at: origin.at,
        items: record
            .contracts
            .iter()
            .enumerate()
            .map(|(i, d)| Keyed {
                key: SubjectKey::of_ref(&d.contract),
                fingerprint: Some(fingerprint(d)),
                verdict: judged.then(|| {
                    (
                        record.verdicts[i],
                        record.reasons.get(i).cloned().unwrap_or_default(),
                    )
                }),
            })
            .collect(),
    }
}

/// A fingerprint of a contract's documents (not a digest: only to tell whether they changed).
fn fingerprint(d: &ContractDoc) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    d.payload_schema.to_string().hash(&mut h);
    d.response_schema
        .as_ref()
        .map(Value::to_string)
        .hash(&mut h);
    h.finish()
}

#[derive(Default)]
struct Queues {
    records: VecDeque<Pending>,
    unchecked: VecDeque<Unchecked>,
    /// The sessions the first connection's catch-up has still to check, `None` before it.
    catch_up: Option<VecDeque<Unchecked>>,
}

/// Sessions the catch-up checks in one worker pass: a slow add-on delays a pass by at most this
/// many check timeouts.
const CATCH_UP_PER_PASS: usize = 8;

/// One session's notice slots: when each (kind, contract) was last told.
type Slots = HashMap<(i32, SubjectKey), Instant>;

/// The verdict on one contract and its reasons.
type Checked = (Verdict, Vec<String>);

/// What [`CatalogAddon::check_registration`] decided about one `Register`.
#[derive(Debug, Default)]
pub struct RegistrationCheck {
    /// The `Register` is refused: the reason it counts under and the status.
    pub refusal: Option<(&'static str, Status)>,
    /// The documents of the contracts that were asked (empty when none was), with their verdicts
    /// (`None`: accepted unchecked).
    checked: Vec<(ContractDoc, Option<Checked>)>,
    /// Contracts live here already with the same documents: recorded without a verdict.
    already_live: Vec<ContractDoc>,
    /// Notices for the pod once its `RegisterAck` is queued.
    notices: Vec<(NoticeKind, SubjectKey, Notice)>,
    /// The add-on did not answer for some contract (absent, lost, slow, or left out).
    unchecked: bool,
    /// The add-on state when the registration was judged.
    state: Option<AddonState>,
    /// The contract a refusal is about, with the documents that were refused.
    refused: Option<ContractDoc>,
}

/// Which `Register` of a stream is judged: the first (nothing served yet), or a later one with
/// what the session registered before it (its contracts unchanged since are not judged again).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Phase {
    First,
    Again {
        contracts: Vec<RegisteredContract>,
        events: Vec<RegisteredEvent>,
    },
}

impl Phase {
    /// A later `Register` after `previous` (the session's registration before it, if any).
    pub fn again(
        previous: Option<(String, Vec<RegisteredContract>, Vec<RegisteredEvent>)>,
    ) -> Self {
        let (contracts, events) = previous.map(|(_, c, e)| (c, e)).unwrap_or_default();
        Phase::Again { contracts, events }
    }
}

pub struct CatalogAddon {
    registry: Arc<Registry>,
    sessions: Arc<Sessions>,
    config: Arc<Config>,
    metrics: Arc<Metrics>,
    /// A `snodra-catalog` session was live at some point since this hub started.
    seen: AtomicBool,
    /// The add-on connected and the worker has not yet read the lifecycle and taken in what was
    /// registered before it was ever seen.
    connected: AtomicBool,
    /// The worker has taken in, once, every contract live on this hub when the add-on was first
    /// seen (registrations accepted while it was absent are not queued).
    caught_up: AtomicBool,
    lifecycle: RwLock<HashMap<SubjectKey, LifecycleInfo>>,
    /// Some contract in the cache is not active: the request path looks it up only then.
    any_lifecycle: AtomicBool,
    last_checks: Mutex<HashMap<SubjectKey, LastCheck>>,
    /// The policies set per type, from the last lifecycle reading.
    policies: RwLock<HashMap<String, String>>,
    /// The lifecycle the watchers were last told, as it read then: a refresh compares with it.
    published: Mutex<HashMap<SubjectKey, (LifecycleState, LifecycleInfo)>>,
    /// The number of the next `Lifecycle` reading, taken when its query is sent.
    lifecycle_reads: AtomicU64,
    /// The number of the reading the cache holds: an answer to an older query that lands after a
    /// newer one (a worker refresh overtaken by an admin action's) is ignored.
    lifecycle_applied: Mutex<u64>,
    queues: Mutex<Queues>,
    /// Per session (instance, token): the number of its latest `Register`, so a check of an older
    /// one that finishes late is ignored.
    generations: Mutex<HashMap<(String, u64), u64>>,
    /// Notice throttle: per session (instance, token), the last notice of each (kind, contract).
    throttle: Mutex<HashMap<(String, u64), Slots>>,
    wake: Notify,
}

impl CatalogAddon {
    pub fn new(
        registry: Arc<Registry>,
        sessions: Arc<Sessions>,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            sessions,
            config,
            metrics,
            seen: AtomicBool::new(false),
            connected: AtomicBool::new(false),
            caught_up: AtomicBool::new(false),
            lifecycle: RwLock::new(HashMap::new()),
            any_lifecycle: AtomicBool::new(false),
            last_checks: Mutex::new(HashMap::new()),
            policies: RwLock::new(HashMap::new()),
            published: Mutex::new(HashMap::new()),
            lifecycle_reads: AtomicU64::new(1),
            lifecycle_applied: Mutex::new(0),
            queues: Mutex::new(Queues::default()),
            generations: Mutex::new(HashMap::new()),
            throttle: Mutex::new(HashMap::new()),
            wake: Notify::new(),
        })
    }

    fn live(&self) -> bool {
        self.registry.has_live_handler(&ContextId::default(), CHECK)
    }

    pub fn state(&self) -> AddonState {
        if self.live() {
            self.seen.store(true, Ordering::Relaxed);
            AddonState::Live
        } else if self.seen.load(Ordering::Relaxed) {
            AddonState::Lost
        } else {
            AddonState::Absent
        }
    }

    /// Sessions with a registration accepted unchecked while the add-on was lost or slow, not
    /// checked yet.
    pub fn unchecked_registrations(&self) -> u64 {
        self.queues.lock().unwrap().unchecked.len() as u64
    }

    /// The queued unchecked sessions (for tests and diagnostics).
    pub fn unchecked_queue_len(&self) -> usize {
        self.unchecked_registrations() as usize
    }

    /// A `snodra-catalog` session registered: the add-on is seen, and the worker reads the
    /// lifecycle and sends what waits at once.
    pub fn addon_connected(&self) {
        self.seen.store(true, Ordering::Relaxed);
        self.connected.store(true, Ordering::Relaxed);
        self.wake.notify_one();
    }

    /// A session ended or was replaced by a newer stream of its instance: its notice throttle and
    /// its `Register` numbers go with it.
    pub fn session_ended(&self, instance: &str, token: u64) {
        let slot = (instance.to_string(), token);
        self.throttle.lock().unwrap().remove(&slot);
        self.generations.lock().unwrap().remove(&slot);
    }

    /// A later `Register` of the session is about to be recorded: its number, newer than every
    /// earlier one. Taken before the registry records it, so a check of an older `Register` never
    /// finds the newer one recorded while it still counts as the latest.
    /// A session that is no longer current (it ended or was replaced) gets 0 and leaves nothing
    /// behind: its checks are dropped anyway.
    pub fn next_generation(&self, ctx: &ContextId, instance: &str, token: u64) -> u64 {
        let mut g = self.generations.lock().unwrap();
        if self.sessions.token_of(ctx, instance) != Some(token) {
            return 0;
        }
        let n = g.entry((instance.to_string(), token)).or_insert(0);
        *n += 1;
        *n
    }

    /// Whether `generation` is still the session's latest `Register`.
    pub fn is_latest(&self, instance: &str, token: u64, generation: u64) -> bool {
        self.generations
            .lock()
            .unwrap()
            .get(&(instance.to_string(), token))
            .is_some_and(|n| *n == generation)
    }

    /// Whether any contract in the lifecycle cache is deprecated or retired: the request path
    /// looks a contract up only then.
    pub fn has_lifecycle(&self) -> bool {
        self.any_lifecycle.load(Ordering::Relaxed)
    }

    /// The cached lifecycle of `key` (`None`: active, or no add-on yet).
    pub fn lifecycle(&self, key: &SubjectKey) -> Option<LifecycleInfo> {
        if !self.any_lifecycle.load(Ordering::Relaxed) {
            return None;
        }
        self.lifecycle.read().unwrap().get(key).cloned()
    }

    /// The last check of `key` on this hub.
    pub fn last_check(&self, key: &SubjectKey) -> Option<LastCheck> {
        self.last_checks.lock().unwrap().get(key).cloned()
    }

    /// Tells the catalogue's watchers that `keys` changed (lifecycle or last check): a `CHANGED`
    /// for each one live on this hub, sent under the registry lock.
    fn publish(&self, keys: impl IntoIterator<Item = SubjectKey>) {
        let (mut contracts, mut events) = (Vec::new(), Vec::new());
        for key in keys {
            match key {
                SubjectKey::Contract(k) => contracts.push(k),
                SubjectKey::Event(k) => events.push(k),
            }
        }
        if !contracts.is_empty() || !events.is_empty() {
            self.registry.publish_changed(&contracts, &events);
        }
    }

    /// Records `check` as the last check of `key`; true when it differs from the one kept.
    fn set_last_check(&self, key: SubjectKey, check: LastCheck) -> Option<SubjectKey> {
        let mut last = self.last_checks.lock().unwrap();
        if last.get(&key) == Some(&check) {
            return None;
        }
        last.insert(key.clone(), check);
        Some(key)
    }

    /// The lifecycle of every cached contract as watchers see it at `now` (a deprecation past its
    /// date reads as retired), to tell what changed between two readings.
    fn effective(&self, now: SystemTime) -> HashMap<SubjectKey, (LifecycleState, LifecycleInfo)> {
        self.lifecycle
            .read()
            .unwrap()
            .iter()
            .map(|(k, i)| (k.clone(), (i.state_at(now), i.clone())))
            .collect()
    }

    /// Replaces the lifecycle cache with `answer` (entries that are active are dropped) and tells
    /// the watchers about every live contract whose lifecycle changed, a retirement date that
    /// passed since the last reading included.
    pub fn set_lifecycle(&self, answer: &LifecycleAnswer) {
        let read = self.next_lifecycle_read();
        self.apply_lifecycle(read, answer);
    }

    /// The number of a `Lifecycle` reading about to be sent: newer than every earlier one.
    pub fn next_lifecycle_read(&self) -> u64 {
        self.lifecycle_reads.fetch_add(1, Ordering::Relaxed)
    }

    /// [`CatalogAddon::set_lifecycle`] with the answer of reading `read`; false (nothing changed)
    /// when the cache already holds a newer reading.
    pub fn apply_lifecycle(&self, read: u64, answer: &LifecycleAnswer) -> bool {
        // Held throughout, so two readings (the worker's and an admin action's) never interleave
        // and each change is told once. Lock order: this one, then the registry's.
        let mut published = self.published.lock().unwrap();
        {
            let mut applied = self.lifecycle_applied.lock().unwrap();
            if read <= *applied {
                return false;
            }
            *applied = read;
        }
        let now = SystemTime::now();
        self.replace_lifecycle(answer);
        *self.policies.write().unwrap() = answer
            .policies
            .iter()
            .take(MAX_POLICIES)
            .map(|p| {
                (
                    clip_bytes(&p.type_name, MAX_TEXT),
                    clip_bytes(&p.policy, MAX_TEXT),
                )
            })
            .collect();
        self.publish_lifecycle(&mut published, now);
        true
    }

    /// Tells the watchers about every contract whose lifecycle as read at `now` differs from what
    /// they were last told (`published`, updated).
    fn publish_lifecycle(
        &self,
        published: &mut HashMap<SubjectKey, (LifecycleState, LifecycleInfo)>,
        now: SystemTime,
    ) {
        let after = self.effective(now);
        let changed: Vec<SubjectKey> = published
            .keys()
            .chain(after.keys())
            .filter(|k| published.get(*k) != after.get(*k))
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        *published = after;
        self.publish(changed);
    }

    /// A retirement date that passed since the watchers were last told is told now, even while
    /// the add-on is away (no reading then brings it). Runs on every worker tick.
    pub fn publish_due(&self) {
        if !self.any_lifecycle.load(Ordering::Relaxed) {
            return;
        }
        let mut published = self.published.lock().unwrap();
        self.publish_lifecycle(&mut published, SystemTime::now());
    }

    /// The compatibility policies set per type, from the last lifecycle reading (a type without
    /// one follows the add-on's `SNODRA_CATALOG_DEFAULT_POLICY`), sorted by type.
    pub fn policies(&self) -> Vec<(String, String)> {
        let mut list: Vec<(String, String)> = self
            .policies
            .read()
            .unwrap()
            .iter()
            .map(|(t, p)| (t.clone(), p.clone()))
            .collect();
        list.sort();
        list
    }

    fn replace_lifecycle(&self, answer: &LifecycleAnswer) {
        let mut entries: HashMap<SubjectKey, LifecycleInfo> = answer
            .entries
            .iter()
            .filter(|e| e.lifecycle != LifecycleState::Active)
            .map(|e| {
                (
                    SubjectKey::of_ref(&e.contract),
                    LifecycleInfo {
                        state: e.lifecycle,
                        message: e.message.as_deref().map(|m| clip_bytes(m, MAX_TEXT)),
                        retire_at: e.retire_at.as_deref().and_then(parse_rfc3339),
                    },
                )
            })
            .collect();
        if answer.truncated {
            // The add-on listed the first contracts in key order only: what the cache held past
            // the last one listed is kept (the next readings may bring it).
            warn!(
                entries = answer.entries.len(),
                "snodra-catalog's lifecycle answer is truncated; the cache keeps its older entries past it"
            );
            // By type: the add-on orders by type first, so every type after the last listed one
            // (and that type's own contracts it did not reach) is past the cut.
            let last = answer.entries.last().map(|e| e.contract.type_name.clone());
            let held = self.lifecycle.read().unwrap().clone();
            for (key, info) in held {
                let type_name = match &key {
                    SubjectKey::Contract(k) => &k.type_name,
                    SubjectKey::Event(k) => &k.type_name,
                };
                if last.as_ref().is_none_or(|l| type_name >= l) {
                    entries.entry(key).or_insert(info);
                }
            }
        }
        let any = !entries.is_empty();
        *self.lifecycle.write().unwrap() = entries;
        self.any_lifecycle.store(any, Ordering::Relaxed);
    }

    // ---- notices ---------------------------------------------------------------------------

    /// Takes the notice slot of `(kind, key)` for the session `instance`/`token` when it is free
    /// (one per [`NOTICE_INTERVAL`]).
    fn take_slot(
        &self,
        ctx: &ContextId,
        instance: &str,
        token: u64,
        kind: NoticeKind,
        key: &SubjectKey,
    ) -> bool {
        // A session that ended has no slots (and must not get them back).
        if self.sessions.token_of(ctx, instance) != Some(token) {
            return false;
        }
        let mut throttle = self.throttle.lock().unwrap();
        let slots = throttle.entry((instance.to_string(), token)).or_default();
        allow(slots, (kind as i32, key.clone()), Instant::now())
    }

    fn deliver(&self, ctx: &ContextId, instance: &str, token: u64, kind: NoticeKind, n: Notice) {
        let msg = ServerMessage {
            message: Some(server_message::Message::Notice(n)),
        };
        if self
            .sessions
            .send_if_current(ctx, instance, token, msg)
            .is_ok()
        {
            self.metrics.catalog_notice(match kind {
                NoticeKind::Deprecated => "deprecated",
                _ => "incompatible",
            });
        }
    }

    /// Sends `notice` unless the session had a notice of the same kind for the same contract
    /// within [`NOTICE_INTERVAL`].
    fn send_notice(
        &self,
        ctx: &ContextId,
        instance: &str,
        token: u64,
        kind: NoticeKind,
        key: &SubjectKey,
        notice: Notice,
    ) {
        if self.take_slot(ctx, instance, token, kind, key) {
            self.deliver(ctx, instance, token, kind, notice);
        }
    }

    /// A session sent a request to the command or query contract `key`: a `deprecated` notice
    /// when the contract is deprecated or retired (still routed), throttled per session; the
    /// notice is built only when the slot is free.
    pub fn note_send(&self, ctx: &ContextId, sender: &str, token: u64, key: ContractKey) {
        if !self.any_lifecycle.load(Ordering::Relaxed) {
            return;
        }
        let key = SubjectKey::Contract(key);
        let Some(info) = self.lifecycle(&key) else {
            return;
        };
        if !self.take_slot(ctx, sender, token, NoticeKind::Deprecated, &key) {
            return;
        }
        let now = SystemTime::now();
        let notice = key.notice(
            NoticeKind::Deprecated,
            &lifecycle_text(&key, &info, now),
            info.retire_at,
        );
        self.deliver(ctx, sender, token, NoticeKind::Deprecated, notice);
    }

    // ---- registration ----------------------------------------------------------------------

    /// Checks a `Register` of `service`/`instance` whose contracts and events are `types`, before
    /// it is recorded (the first of a stream) or right after (a later one, off the read loop).
    /// Never waits longer than `SNODRA_SERVER_CATALOG_CHECK_TIMEOUT` for the add-on.
    ///
    /// Required mode refuses only a stream's first `Register` while the add-on does not answer: a
    /// later one (more types, or none at all for a graceful stop) is never refused for an outage,
    /// its new contracts are accepted unchecked.
    pub async fn check_registration(
        &self,
        router: &Arc<Router>,
        service: &str,
        instance: &str,
        types: &RegisteredTypes,
        phase: Phase,
    ) -> RegistrationCheck {
        let mut out = RegistrationCheck::default();
        // The add-on's own reserved types are never checked nor recorded; its other contracts are.
        let own = service == CATALOG_SERVICE;
        let first = matches!(phase, Phase::First);
        // A later `Register` judges only what changed since the session's previous one.
        let (before_contracts, before_events) = match phase {
            Phase::First => (Vec::new(), Vec::new()),
            Phase::Again { contracts, events } => (contracts, events),
        };
        let same_contract = |c: &RegisteredContract| {
            before_contracts.iter().any(|p| {
                p.key == resolved(&c.key)
                    && p.payload_schema == c.payload_schema
                    && p.response_schema == c.response_schema
            })
        };
        let same_event = |e: &RegisteredEvent| {
            before_events
                .iter()
                .any(|p| p.key == resolved_event(&e.key) && p.payload_schema == e.payload_schema)
        };
        let contracts: Vec<&RegisteredContract> = types
            .contracts
            .iter()
            .filter(|c| !(own && is_catalog_type(&c.key.type_name)))
            .filter(|c| !same_contract(c))
            .collect();
        let events: Vec<&RegisteredEvent> =
            types.events.iter().filter(|e| !same_event(e)).collect();
        let empty = contracts.is_empty() && events.is_empty();
        let required = self.config.catalog_addon == AddonMode::Required
            && first
            && !own
            && service != EVENT_BROWSER_SERVICE
            && !empty;
        // Required mode: nothing new registers until the add-on is live, except the hub's
        // add-ons (so they can connect first).
        if required && !self.live() {
            out.refusal = Some((
                "catalog_addon_unavailable",
                Status::unavailable(
                    "snodra-catalog is not connected and SNODRA_SERVER_CATALOG_ADDON is required",
                ),
            ));
            return out;
        }
        if empty {
            return out;
        }
        let now = SystemTime::now();
        // Retirement, from the cache, for every contract: whether it is live here or not.
        for doc in contracts
            .iter()
            .map(|c| contract_doc(c, service, instance))
            .chain(events.iter().map(|e| event_doc(e, service, instance)))
        {
            let key = SubjectKey::of_ref(&doc.contract);
            if let Some(info) = self.lifecycle(&key) {
                match info.state_at(now) {
                    LifecycleState::Retired => {
                        out.refusal = Some(("retired_contract", retired_status(&key, &info)));
                        out.refused = Some(doc);
                        return out;
                    }
                    LifecycleState::Deprecated => {
                        let notice = key.notice(
                            NoticeKind::Deprecated,
                            &lifecycle_text(&key, &info, now),
                            info.retire_at,
                        );
                        out.notices.push((NoticeKind::Deprecated, key, notice));
                    }
                    LifecycleState::Active => {}
                }
            }
        }
        let (live_contracts, live_events) = self
            .registry
            .live_with_same_documents(contracts.iter().copied(), events.iter().copied());
        // A later `Register` is judged after it was recorded: its own instance is now among the
        // live ones, so "live with the same documents" must not count it.
        let others_only = !first;
        let mut ask = Vec::new();
        for (c, live) in contracts.iter().zip(live_contracts) {
            let doc = contract_doc(c, service, instance);
            let live = live
                && (!others_only || self.registry.served_by_others(&resolved(&c.key), instance));
            if live {
                out.already_live.push(doc);
            } else {
                ask.push(doc);
            }
        }
        for (e, live) in events.iter().zip(live_events) {
            let doc = event_doc(e, service, instance);
            let live = live
                && (!others_only
                    || self
                        .registry
                        .consumed_by_others(&resolved_event(&e.key), instance));
            if live {
                out.already_live.push(doc);
            } else {
                ask.push(doc);
            }
        }
        if ask.is_empty() {
            return out;
        }
        let state = self.state();
        out.state = Some(state);
        let answer = match state {
            AddonState::Live => self.check(router, &ask).await,
            _ => Err(CheckFailure::Unavailable),
        };
        // A refusal is an answer: the contracts are accepted as not proved, never checked again.
        if let Err(CheckFailure::Refused(message)) = &answer {
            let reason = refusal_reason(message);
            out.checked = ask
                .into_iter()
                .map(|d| (d, Some((Verdict::CannotProve, vec![reason.clone()]))))
                .collect();
            return out;
        }
        let Ok(answer) = answer else {
            if required {
                out.refusal = Some((
                    "catalog_addon_unavailable",
                    Status::unavailable(
                        "snodra-catalog did not answer the compatibility check and SNODRA_SERVER_CATALOG_ADDON is required",
                    ),
                ));
                return out;
            }
            out.unchecked = true;
            if state != AddonState::Absent {
                warn!(
                    service = %crate::auth::clip(service),
                    instance = %crate::auth::clip(instance),
                    contracts = ask.len(),
                    addon = state.as_str(),
                    "registration accepted unchecked: snodra-catalog did not answer"
                );
            }
            out.checked = ask.into_iter().map(|d| (d, None)).collect();
            return out;
        };
        let enforcement = answer.enforcement;
        let mut results: HashMap<SubjectKey, CheckResult> = answer
            .results
            .into_iter()
            .map(|r| (SubjectKey::of_ref(&r.contract), r))
            .collect();
        for doc in ask {
            let key = SubjectKey::of_ref(&doc.contract);
            let Some(r) = results.remove(&key) else {
                // The add-on left this one out: unchecked, checked again later.
                out.unchecked = true;
                out.checked.push((doc, None));
                continue;
            };
            let reasons: Vec<String> = r
                .reasons
                .iter()
                .take(MAX_REASONS)
                .map(|s| clip_bytes(s, MAX_TEXT))
                .collect();
            let policy = clip_bytes(&r.policy, MAX_TEXT);
            match r.verdict {
                Verdict::Retired => {
                    let info = LifecycleInfo {
                        state: LifecycleState::Retired,
                        message: r.message.as_deref().map(|m| clip_bytes(m, MAX_TEXT)),
                        retire_at: None,
                    };
                    out.refusal = Some(("retired_contract", retired_status(&key, &info)));
                    out.refused = Some(doc);
                    return out;
                }
                v if v.breaks() && enforcement == Enforcement::Refuse => {
                    out.refusal = Some((
                        "incompatible_contract",
                        Status::failed_precondition(clip_bytes(
                            &format!(
                                "{key} is {} (policy {policy}): {}",
                                v.as_str(),
                                reason_text(&reasons)
                            ),
                            4096,
                        )),
                    ));
                    out.refused = Some(doc);
                    return out;
                }
                v if v.breaks() => {
                    warn!(
                        service = %crate::auth::clip(service),
                        instance = %crate::auth::clip(instance),
                        contract = %key,
                        verdict = v.as_str(),
                        policy = %policy,
                        reasons = %reason_text(&reasons),
                        "registration accepted with an incompatible contract (snodra-catalog enforcement is warn)"
                    );
                    let notice = key.notice(
                        NoticeKind::Incompatible,
                        &format!(
                            "{key} is {} (policy {policy}): {}",
                            v.as_str(),
                            reason_text(&reasons)
                        ),
                        None,
                    );
                    out.notices
                        .push((NoticeKind::Incompatible, key.clone(), notice));
                }
                Verdict::CannotProve => {
                    warn!(
                        service = %crate::auth::clip(service),
                        contract = %key,
                        reasons = %reason_text(&reasons),
                        "registration accepted: snodra-catalog cannot prove the contract compatible"
                    );
                }
                _ => {}
            }
            if r.lifecycle == LifecycleState::Deprecated
                && !out
                    .notices
                    .iter()
                    .any(|(k, s, _)| *k == NoticeKind::Deprecated && *s == key)
            {
                let info = LifecycleInfo {
                    state: LifecycleState::Deprecated,
                    message: r.message.clone(),
                    retire_at: r.retire_at.as_deref().and_then(parse_rfc3339),
                };
                let notice = key.notice(
                    NoticeKind::Deprecated,
                    &lifecycle_text(&key, &info, now),
                    info.retire_at,
                );
                out.notices
                    .push((NoticeKind::Deprecated, key.clone(), notice));
            }
            out.checked.push((doc, Some((r.verdict, reasons))));
        }
        out
    }

    /// The refusal of a `Register` declaring a contract the lifecycle cache says is retired:
    /// read from the cache only, never waiting for the add-on.
    pub fn retired_in_cache(&self, service: &str, types: &RegisteredTypes) -> Option<Status> {
        if !self.any_lifecycle.load(Ordering::Relaxed) {
            return None;
        }
        let own = service == CATALOG_SERVICE;
        let now = SystemTime::now();
        types
            .contracts
            .iter()
            .filter(|c| !(own && is_catalog_type(&c.key.type_name)))
            .map(|c| SubjectKey::Contract(resolved(&c.key)))
            .chain(
                types
                    .events
                    .iter()
                    .map(|e| SubjectKey::Event(resolved_event(&e.key))),
            )
            .find_map(|key| {
                let info = self.lifecycle(&key)?;
                (info.state_at(now) == LifecycleState::Retired).then(|| retired_status(&key, &info))
            })
    }

    /// Takes in a registration that [`CatalogAddon::check_registration`] let through and the
    /// registry recorded: the last checks, the records to send, and, when the add-on was lost or
    /// slow, the session's key to check later. While the add-on was never seen nothing is kept
    /// (its first connection takes in every live contract once). The notices go out with
    /// [`CatalogAddon::send_notices`] once the ack is queued.
    pub fn accepted(&self, ctx: &ContextId, instance: &str, token: u64, check: &RegistrationCheck) {
        let now = SystemTime::now();
        {
            let mut changed = Vec::new();
            for (doc, verdict) in &check.checked {
                let key = SubjectKey::of_ref(&doc.contract);
                let entry = match verdict {
                    Some((v, reasons)) => LastCheck {
                        verdict: Some(*v),
                        reasons: reasons.clone(),
                        checked_at: Some(now),
                    },
                    None => LastCheck {
                        verdict: None,
                        reasons: Vec::new(),
                        checked_at: None,
                    },
                };
                changed.extend(self.set_last_check(key, entry));
            }
            self.publish(changed);
        }
        // Read again now: the add-on may have connected since the registration was judged, after
        // its first connection's catch-up had listed the sessions (this one not yet among them).
        if self.state() == AddonState::Absent {
            return;
        }
        let origin = Origin {
            ctx: ctx.clone(),
            instance: instance.to_string(),
            token,
            at: now,
        };
        let at = rfc3339(now);
        let mut records = Vec::new();
        if check.unchecked {
            let queued = self.push_unchecked(Unchecked {
                ctx: ctx.clone(),
                instance: instance.to_string(),
                token,
                at: now,
            });
            if queued {
                self.metrics.catalog_unchecked();
            }
            // What the add-on did answer is recorded now; the rest when it is checked late.
            let judged = judged_docs(&check.checked);
            if !judged.is_empty() {
                records.extend(self.records(&at, judged, false));
            }
        } else if !check.checked.is_empty() {
            records.extend(self.records(&at, judged_docs(&check.checked), false));
        }
        let mut pending: Vec<Pending> = Vec::new();
        if !check.already_live.is_empty() {
            if self.state() == AddonState::Lost {
                // Only the keys while the add-on is away: the documents are the registry's.
                pending.push(Pending::Keys {
                    ctx: ctx.clone(),
                    instance: instance.to_string(),
                    token,
                    at: now,
                    items: check
                        .already_live
                        .iter()
                        .map(|d| Keyed {
                            key: SubjectKey::of_ref(&d.contract),
                            fingerprint: Some(fingerprint(d)),
                            verdict: None,
                        })
                        .collect(),
                });
            } else {
                let live = check
                    .already_live
                    .iter()
                    .map(|d| (d.clone(), None))
                    .collect();
                records.extend(self.records(&at, live, false));
            }
        }
        pending.extend(
            records
                .into_iter()
                .map(|r| Pending::Ready(r, Some(origin.clone()))),
        );
        self.queue_pending(pending);
    }

    fn queue_records(&self, records: Vec<Record>, origin: Option<Origin>) {
        self.queue_pending(
            records
                .into_iter()
                .map(|r| Pending::Ready(r, origin.clone()))
                .collect(),
        );
    }

    fn queue_pending(&self, records: Vec<Pending>) {
        if records.is_empty() {
            return;
        }
        let mut q = self.queues.lock().unwrap();
        for r in records {
            if q.records.len() >= self.config.catalog_unchecked_queue {
                q.records.pop_front();
                self.metrics.catalog_addon_call("record", "dropped");
            }
            q.records.push_back(r);
        }
        drop(q);
        self.wake.notify_one();
    }

    /// Keeps of `check` only what the session `instance` still registers now, with the same
    /// documents: a later `Register` may have dropped or changed a contract while the check ran
    /// off the stream. A refusal about a contract it no longer declares is dropped.
    pub fn keep_current(&self, ctx: &ContextId, instance: &str, check: &mut RegistrationCheck) {
        let current: HashMap<SubjectKey, ContractDoc> = self
            .registry
            .registration_of(ctx, instance)
            .map(|(service, contracts, events)| {
                contracts
                    .iter()
                    .map(|c| contract_doc(c, &service, instance))
                    .chain(events.iter().map(|e| event_doc(e, &service, instance)))
                    .map(|d| (SubjectKey::of_ref(&d.contract), d))
                    .collect()
            })
            .unwrap_or_default();
        let same = |d: &ContractDoc| {
            current
                .get(&SubjectKey::of_ref(&d.contract))
                .is_some_and(|c| {
                    c.payload_schema == d.payload_schema && c.response_schema == d.response_schema
                })
        };
        check.checked.retain(|(d, _)| same(d));
        check.already_live.retain(|d| same(d));
        check.notices.retain(|(_, k, _)| current.contains_key(k));
        // A refusal stands only while the session still declares the refused documents: a newer
        // `Register` that dropped or changed the contract has its own check.
        if let Some(d) = &check.refused
            && !same(d)
        {
            check.refusal = None;
            check.refused = None;
        }
    }

    /// The pod's notices, sent once its `RegisterAck` is queued.
    pub fn send_notices(
        &self,
        ctx: &ContextId,
        instance: &str,
        token: u64,
        check: RegistrationCheck,
    ) {
        for (kind, key, notice) in check.notices {
            self.send_notice(ctx, instance, token, kind, &key, notice);
        }
    }

    /// `docs` as `Record`s of at most [`MAX_CONTRACTS`] contracts: the judged ones with their
    /// verdicts and reasons, the others (`None`) apart, without verdicts (`unchecked` set on them
    /// when `unchecked`).
    fn records(
        &self,
        at: &str,
        docs: Vec<(ContractDoc, Option<Checked>)>,
        unchecked: bool,
    ) -> Vec<Record> {
        let (judged, rest): (Vec<_>, Vec<_>) = docs.into_iter().partition(|(_, v)| v.is_some());
        let mut out = Vec::new();
        for chunk in judged.chunks(MAX_CONTRACTS) {
            let (verdicts, reasons) = chunk.iter().filter_map(|(_, v)| v.clone()).unzip();
            out.push(Record {
                hub_id: self.config.hub_id.clone(),
                at: at.to_string(),
                contracts: chunk.iter().map(|(d, _)| d.clone()).collect(),
                verdicts,
                reasons,
                unchecked: false,
            });
        }
        for chunk in rest.chunks(MAX_CONTRACTS) {
            out.push(Record {
                hub_id: self.config.hub_id.clone(),
                at: at.to_string(),
                contracts: chunk.iter().map(|(d, _)| d.clone()).collect(),
                verdicts: Vec::new(),
                reasons: Vec::new(),
                unchecked,
            });
        }
        out
    }

    fn session_live(&self, item: &Unchecked) -> bool {
        self.sessions.token_of(&item.ctx, &item.instance) == Some(item.token)
    }

    /// Queues a session's key: once per stay in the queue (a session already waiting is not
    /// queued again), the dead ones pruned first, the oldest dropped past
    /// `SNODRA_SERVER_CATALOG_UNCHECKED_QUEUE`. Returns whether the session was queued (false: it
    /// already was), which is what the unchecked metric counts.
    fn push_unchecked(&self, item: Unchecked) -> bool {
        let mut q = self.queues.lock().unwrap();
        if q.unchecked
            .iter()
            .any(|u| u.instance == item.instance && u.token == item.token)
        {
            return false;
        }
        if q.unchecked.len() >= self.config.catalog_unchecked_queue {
            q.unchecked.retain(|u| self.session_live(u));
        }
        if q.unchecked.len() >= self.config.catalog_unchecked_queue
            && q.unchecked.pop_front().is_some()
        {
            self.metrics.catalog_addon_call("check", "dropped");
        }
        q.unchecked.push_back(item);
        true
    }

    /// Drops the queued sessions that ended, and the last checks of contracts no longer live on
    /// this hub. Runs on every worker tick, add-on or not.
    pub fn sweep(&self) {
        self.queues
            .lock()
            .unwrap()
            .unchecked
            .retain(|u| self.session_live(u));
        let keys: Vec<SubjectKey> = self.last_checks.lock().unwrap().keys().cloned().collect();
        if keys.is_empty() {
            return;
        }
        let (contracts, events): (Vec<_>, Vec<_>) = keys
            .iter()
            .partition(|k| matches!(k, SubjectKey::Contract(_)));
        let contract_keys: Vec<ContractKey> = contracts
            .iter()
            .filter_map(|k| match k {
                SubjectKey::Contract(c) => Some(c.clone()),
                SubjectKey::Event(_) => None,
            })
            .collect();
        let event_keys: Vec<EventKey> = events
            .iter()
            .filter_map(|k| match k {
                SubjectKey::Event(e) => Some(e.clone()),
                SubjectKey::Contract(_) => None,
            })
            .collect();
        let (live_contracts, live_events) = self.registry.live_keys(&contract_keys, &event_keys);
        let gone: Vec<SubjectKey> = contract_keys
            .into_iter()
            .zip(live_contracts)
            .filter(|(_, live)| !live)
            .map(|(k, _)| SubjectKey::Contract(k))
            .chain(
                event_keys
                    .into_iter()
                    .zip(live_events)
                    .filter(|(_, live)| !live)
                    .map(|(k, _)| SubjectKey::Event(k)),
            )
            .collect();
        if !gone.is_empty() {
            let mut last = self.last_checks.lock().unwrap();
            for k in &gone {
                last.remove(k);
            }
        }
    }

    // ---- calls -----------------------------------------------------------------------------

    /// One `snodra.catalog.Check` per [`MAX_CONTRACTS`] documents, within the check timeout
    /// overall. [`CheckFailure::Refused`] when the add-on refused the request (it will refuse it
    /// again: final), [`CheckFailure::Unavailable`] when it did not answer them all in time or
    /// answered something the hub cannot read (it may pass on a retry).
    pub async fn check(
        &self,
        router: &Arc<Router>,
        docs: &[ContractDoc],
    ) -> Result<CheckAnswer, CheckFailure> {
        let budget = self.config.catalog_check_timeout;
        let calls = async {
            let mut all = CheckAnswer {
                results: Vec::new(),
                enforcement: Enforcement::Warn,
            };
            for chunk in docs.chunks(MAX_CONTRACTS) {
                let payload = serde_json::to_vec(&Check {
                    contracts: chunk.to_vec(),
                })
                .map_err(|_| CheckFailure::Unavailable)?;
                let answer = router
                    .query_internal(CHECK, payload, budget, HashMap::new())
                    .await;
                let answer = match answer {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        self.metrics.catalog_addon_call("check", outcome(&e));
                        if refused(&e) {
                            warn!(error = %crate::auth::clip(&e.message), "snodra-catalog refused a compatibility check");
                            return Err(CheckFailure::Refused(clip_bytes(&e.message, MAX_TEXT)));
                        }
                        debug!(error = %e, "snodra.catalog.Check failed");
                        return Err(CheckFailure::Unavailable);
                    }
                };
                match serde_json::from_slice::<CheckAnswer>(&answer) {
                    Ok(a) => {
                        if a.enforcement == Enforcement::Refuse {
                            all.enforcement = Enforcement::Refuse;
                        }
                        all.results.extend(a.results);
                    }
                    Err(e) => {
                        self.metrics.catalog_addon_call("check", "unavailable");
                        warn!(error = %e, "snodra.catalog.Check answer unreadable");
                        return Err(CheckFailure::Unavailable);
                    }
                }
            }
            self.metrics.catalog_addon_call("check", "ok");
            Ok(all)
        };
        match tokio::time::timeout(budget, calls).await {
            Ok(answer) => answer,
            Err(_) => {
                self.metrics.catalog_addon_call("check", "timeout");
                Err(CheckFailure::Unavailable)
            }
        }
    }

    /// Reads the lifecycle into the cache; false when the add-on did not answer.
    pub async fn refresh_lifecycle(&self, router: &Arc<Router>) -> bool {
        let read = self.next_lifecycle_read();
        let answer = router
            .query_internal(LIFECYCLE, b"{}".to_vec(), CALL_TIMEOUT, HashMap::new())
            .await;
        match answer.map(|b| serde_json::from_slice::<LifecycleAnswer>(&b)) {
            Ok(Ok(a)) => {
                self.metrics.catalog_addon_call("lifecycle", "ok");
                if !self.apply_lifecycle(read, &a) {
                    debug!("an older snodra.catalog.Lifecycle answer than the cache's ignored");
                }
                true
            }
            Ok(Err(e)) => {
                self.metrics.catalog_addon_call("lifecycle", "unavailable");
                warn!(error = %e, "snodra.catalog.Lifecycle answer unreadable");
                false
            }
            Err(e) => {
                self.metrics.catalog_addon_call("lifecycle", outcome(&e));
                debug!(error = %e, "snodra.catalog.Lifecycle failed");
                false
            }
        }
    }

    /// A read the dashboard forwards (`History`, `Audit`): the add-on's answer, or why there is
    /// none.
    pub async fn admin_query(
        &self,
        router: &Arc<Router>,
        type_name: &'static str,
        call: &'static str,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, AdminError> {
        if self.state() != AddonState::Live {
            return Err(AdminError::NotConnected);
        }
        match router
            .query_internal(type_name, payload, ADMIN_TIMEOUT, HashMap::new())
            .await
        {
            Ok(answer) => {
                self.metrics.catalog_addon_call(call, "ok");
                Ok(answer)
            }
            Err(e) => Err(self.admin_error(call, &e)),
        }
    }

    /// An admin command the dashboard forwards (`SetPolicy`, `Deprecate`, `Undeprecate`,
    /// `Retire`, `Accept`), with `actor` and this hub's id written into it. Once the add-on accepted it the
    /// lifecycle is read again at once, in the background (the action answers without waiting for
    /// it), so this hub enforces it and its watchers hear of it without waiting for the next
    /// refresh.
    pub async fn admin_command(
        self: &Arc<Self>,
        router: &Arc<Router>,
        type_name: &'static str,
        payload: &[u8],
        actor: &str,
    ) -> Result<(), AdminError> {
        if self.state() != AddonState::Live {
            return Err(AdminError::NotConnected);
        }
        let contract = (type_name == ACCEPT)
            .then(|| payload_contract(payload))
            .flatten();
        let payload =
            stamp_actor(payload, actor, &self.config.hub_id).map_err(AdminError::Refused)?;
        match router
            .command_internal(type_name, payload, ADMIN_TIMEOUT, HashMap::new())
            .await
        {
            Ok(()) => {
                self.metrics.catalog_addon_call("admin", "ok");
                self.accepted_by_admin(contract, actor);
                let (addon, router) = (Arc::clone(self), Arc::clone(router));
                tokio::spawn(async move { addon.refresh_lifecycle(&router).await });
                Ok(())
            }
            Err(e) => Err(self.admin_error("admin", &e)),
        }
    }

    /// An admin accepted `contract` (`snodra.catalog.Accept`): its last check on this hub reads
    /// compatible from now on, naming who accepted it.
    fn accepted_by_admin(&self, contract: Option<ContractRef>, actor: &str) {
        let Some(contract) = contract else {
            return;
        };
        let key = SubjectKey::of_ref(&contract);
        if self.last_check(&key).is_none() {
            return;
        }
        let changed = self.set_last_check(
            key,
            LastCheck {
                verdict: Some(Verdict::Compatible),
                reasons: vec![clip_bytes(&format!("accepted by {actor}"), MAX_TEXT)],
                checked_at: Some(SystemTime::now()),
            },
        );
        self.publish(changed);
    }

    fn admin_error(&self, call: &'static str, e: &RouteError) -> AdminError {
        let outcome = outcome(e);
        self.metrics.catalog_addon_call(call, outcome);
        match (outcome, e.code) {
            ("refused", _) => AdminError::Refused(clip_bytes(&e.message, MAX_TEXT)),
            // The add-on left between the state check and the call.
            (_, ErrorCode::NoHandler) => AdminError::NotConnected,
            _ => AdminError::Unavailable,
        }
    }

    /// Whether the session `instance` registers a contract the add-on judges (not only the
    /// add-on's own reserved types).
    fn has_checkable(&self, ctx: &ContextId, instance: &str) -> bool {
        self.registry
            .registration_of(ctx, instance)
            .is_some_and(|(service, contracts, events)| {
                !events.is_empty()
                    || contracts
                        .iter()
                        .any(|c| !(service == CATALOG_SERVICE && is_catalog_type(&c.key.type_name)))
            })
    }

    /// The records of a keyed [`Pending`]: the documents the session `instance`/`token` registers
    /// now for its keys, a key whose documents changed since it was judged left out; none when the
    /// session ended.
    fn keyed_records(
        &self,
        ctx: &ContextId,
        instance: &str,
        token: u64,
        at: SystemTime,
        items: &[Keyed],
    ) -> Vec<Record> {
        if self.sessions.token_of(ctx, instance) != Some(token) {
            return Vec::new();
        }
        let Some((service, contracts, events)) = self.registry.registration_of(ctx, instance)
        else {
            return Vec::new();
        };
        let docs: Vec<(ContractDoc, Option<Checked>)> = contracts
            .iter()
            .map(|c| contract_doc(c, &service, instance))
            .chain(events.iter().map(|e| event_doc(e, &service, instance)))
            .filter_map(|d| {
                let key = SubjectKey::of_ref(&d.contract);
                let item = items.iter().find(|i| i.key == key)?;
                if item.fingerprint.is_some_and(|f| f != fingerprint(&d)) {
                    return None;
                }
                Some((d, item.verdict.clone()))
            })
            .collect();
        self.records(&rfc3339(at), docs, false)
    }

    /// Puts `records` (a keyed record's expansion) back at the head of the queue, within
    /// `SNODRA_SERVER_CATALOG_UNCHECKED_QUEUE`: past it the oldest are dropped first, as on any
    /// push.
    fn requeue_front(&self, records: Vec<Record>) {
        let cap = self.config.catalog_unchecked_queue;
        let mut q = self.queues.lock().unwrap();
        for r in records.into_iter().rev() {
            q.records.push_front(Pending::Ready(r, None));
        }
        while q.records.len() > cap {
            q.records.pop_front();
            self.metrics.catalog_addon_call("record", "dropped");
        }
    }

    /// Sends the waiting records, oldest first, until one fails for a reason that may pass. A
    /// record that failed so goes back to the head of the queue as its keys only (its documents
    /// are read from the registry again when it is sent), so the queue holds no documents while
    /// the add-on keeps failing.
    async fn send_records(&self, router: &Arc<Router>) {
        loop {
            let Some(pending) = self.queues.lock().unwrap().records.pop_front() else {
                return;
            };
            let (record, origin) = match pending {
                Pending::Ready(record, origin) => (record, origin),
                Pending::Keys {
                    ctx,
                    instance,
                    token,
                    at,
                    items,
                } => {
                    let records = self.keyed_records(&ctx, &instance, token, at, &items);
                    self.requeue_front(records);
                    continue;
                }
            };
            let Ok(payload) = serde_json::to_vec(&record) else {
                continue;
            };
            match router
                .command_internal_answer(RECORD, payload, CALL_TIMEOUT, HashMap::new())
                .await
            {
                Ok(answer) => {
                    self.metrics.catalog_addon_call("record", "ok");
                    let conflicts = serde_json::from_slice::<RecordAnswer>(&answer)
                        .map(|a| a.conflicts)
                        .unwrap_or_default();
                    for c in conflicts.iter().take(MAX_REASONS) {
                        warn!(
                            r#type = %clip_bytes(&c.type_name, MAX_TEXT),
                            role = %clip_bytes(&c.role, 16),
                            version = c.version,
                            recorded = %clip_bytes(&c.recorded_hash, 64),
                            now = %clip_bytes(&c.hash, 64),
                            "snodra-catalog holds another content for this version (audited content-changed; accept it in the catalogue)"
                        );
                    }
                }
                Err(e) if refused(&e) => {
                    self.metrics.catalog_addon_call("record", "refused");
                    warn!(error = %crate::auth::clip(&e.message), "snodra-catalog refused a record; dropped");
                }
                Err(e) => {
                    self.metrics.catalog_addon_call("record", outcome(&e));
                    let back = match origin {
                        Some(o) => keyed(o, &record),
                        None => Pending::Ready(record, None),
                    };
                    self.queues.lock().unwrap().records.push_front(back);
                    return;
                }
            }
        }
    }

    /// Checks and records the contracts of the session `item` now (read from the registry),
    /// sending its pod an `INCOMPATIBLE` notice for a breaking one; false when the add-on did not
    /// answer.
    async fn check_session(
        &self,
        router: &Arc<Router>,
        item: &Unchecked,
        only_unjudged: bool,
    ) -> bool {
        let Some((service, contracts, events)) =
            self.registry.registration_of(&item.ctx, &item.instance)
        else {
            return true;
        };
        let own = service == CATALOG_SERVICE;
        let docs: Vec<ContractDoc> = contracts
            .iter()
            .filter(|c| !(own && is_catalog_type(&c.key.type_name)))
            .map(|c| contract_doc(c, &service, &item.instance))
            .chain(
                events
                    .iter()
                    .map(|e| event_doc(e, &service, &item.instance)),
            )
            .filter(|d| {
                !only_unjudged
                    || self
                        .last_check(&SubjectKey::of_ref(&d.contract))
                        .is_none_or(|c| c.verdict.is_none())
            })
            .collect();
        if docs.is_empty() {
            return true;
        }
        let answer = match self.check(router, &docs).await {
            Ok(answer) => answer,
            Err(CheckFailure::Unavailable) => return false,
            Err(CheckFailure::Refused(message)) => {
                // Final: the contracts' last check says so and the session leaves the queue.
                let reason = refusal_reason(&message);
                let now = SystemTime::now();
                let changed: Vec<SubjectKey> = docs
                    .iter()
                    .filter_map(|d| {
                        self.set_last_check(
                            SubjectKey::of_ref(&d.contract),
                            LastCheck {
                                verdict: Some(Verdict::CannotProve),
                                reasons: vec![reason.clone()],
                                checked_at: Some(now),
                            },
                        )
                    })
                    .collect();
                self.publish(changed);
                return true;
            }
        };
        let mut results: HashMap<SubjectKey, CheckResult> = answer
            .results
            .into_iter()
            .map(|r| (SubjectKey::of_ref(&r.contract), r))
            .collect();
        let now = SystemTime::now();
        let mut verdicts: Vec<(ContractDoc, Option<Checked>)> = Vec::with_capacity(docs.len());
        for doc in docs {
            let key = SubjectKey::of_ref(&doc.contract);
            let Some(r) = results.remove(&key) else {
                verdicts.push((doc, None));
                continue;
            };
            let reasons: Vec<String> = r
                .reasons
                .iter()
                .take(MAX_REASONS)
                .map(|s| clip_bytes(s, MAX_TEXT))
                .collect();
            let changed = self.set_last_check(
                key.clone(),
                LastCheck {
                    verdict: Some(r.verdict),
                    reasons: reasons.clone(),
                    checked_at: Some(now),
                },
            );
            self.publish(changed);
            if r.verdict.breaks() {
                warn!(
                    instance = %crate::auth::clip(&item.instance),
                    contract = %key,
                    verdict = r.verdict.as_str(),
                    reasons = %reason_text(&reasons),
                    "a registration accepted unchecked turned out incompatible; it keeps serving"
                );
                let notice = key.notice(
                    NoticeKind::Incompatible,
                    &format!(
                        "{key} is {} (policy {}): {}",
                        r.verdict.as_str(),
                        clip_bytes(&r.policy, MAX_TEXT),
                        reason_text(&reasons)
                    ),
                    None,
                );
                self.send_notice(
                    &item.ctx,
                    &item.instance,
                    item.token,
                    NoticeKind::Incompatible,
                    &key,
                    notice,
                );
            }
            verdicts.push((doc, Some((r.verdict, reasons))));
        }
        let records = self.records(&rfc3339(item.at), verdicts, true);
        self.queue_records(
            records,
            Some(Origin {
                ctx: item.ctx.clone(),
                instance: item.instance.clone(),
                token: item.token,
                at: item.at,
            }),
        );
        true
    }

    /// Checks and records the queued sessions that are still live.
    async fn check_late(&self, router: &Arc<Router>) {
        // The entry stays queued (and counted) until its check is answered.
        loop {
            let Some(item) = self.queues.lock().unwrap().unchecked.front().cloned() else {
                return;
            };
            let answered =
                !self.session_live(&item) || self.check_session(router, &item, false).await;
            if !answered {
                return;
            }
            self.queues.lock().unwrap().unchecked.retain(|u| *u != item);
            self.send_records(router).await;
        }
    }

    /// The first time the add-on is seen, every contract live on this hub (registered while the
    /// add-on was absent, so never queued) is checked and recorded once, session by session, at
    /// most [`CATCH_UP_PER_PASS`] sessions per worker pass. A session the add-on does not answer
    /// and the ones after it go to the unchecked queue (keys only, not counted as unchecked
    /// registrations' metric) so a slow add-on holds a pass up by at most one check timeout.
    /// Returns false when the add-on left a check unanswered (the pass stops there).
    async fn catch_up(&self, router: &Arc<Router>) -> bool {
        if !self.caught_up.swap(true, Ordering::Relaxed) {
            let sessions = self
                .sessions
                .all_with_tokens()
                .into_iter()
                .filter(|(_, instance, _)| {
                    !instance.starts_with(crate::router::HUB_INSTANCE_PREFIX)
                })
                .filter(|(ctx, instance, _)| self.has_checkable(ctx, instance))
                .map(|(ctx, instance, token)| Unchecked {
                    ctx,
                    instance,
                    token,
                    at: SystemTime::now(),
                })
                .collect();
            self.queues.lock().unwrap().catch_up = Some(sessions);
        }
        for _ in 0..CATCH_UP_PER_PASS {
            let next = {
                let mut q = self.queues.lock().unwrap();
                q.catch_up.as_mut().and_then(VecDeque::pop_front)
            };
            let Some(item) = next else {
                break;
            };
            if !self.session_live(&item) {
                continue;
            }
            if !self.check_session(router, &item, true).await {
                // Unanswered: this one and the rest go through the ordinary queue.
                let rest: Vec<Unchecked> = {
                    let mut q = self.queues.lock().unwrap();
                    q.catch_up
                        .as_mut()
                        .map(|c| c.drain(..).collect())
                        .unwrap_or_default()
                };
                for u in std::iter::once(item).chain(rest) {
                    self.push_unchecked(u);
                }
                return false;
            }
        }
        let more = self
            .queues
            .lock()
            .unwrap()
            .catch_up
            .as_ref()
            .is_some_and(|c| !c.is_empty());
        self.send_records(router).await;
        if more {
            self.wake.notify_one();
        }
        true
    }

    /// One pass of the worker: the sweep (always), then, with the add-on live, the lifecycle
    /// when due, the catch-up, the records and the late checks.
    async fn work(&self, router: &Arc<Router>, refresh: bool) {
        self.sweep();
        self.publish_due();
        if !self.live() {
            return;
        }
        self.seen.store(true, Ordering::Relaxed);
        let connected = self.connected.swap(false, Ordering::Relaxed);
        if refresh || connected {
            self.refresh_lifecycle(router).await;
        }
        if !self.catch_up(router).await {
            return;
        }
        self.send_records(router).await;
        self.check_late(router).await;
    }
}

/// Runs the add-on's background work until `stopping`: the lifecycle refresh every
/// `SNODRA_SERVER_CATALOG_REFRESH` (and at once when the add-on connects), the records, the late
/// checks and the queue sweep.
pub async fn run(router: Arc<Router>, stopping: CancellationToken) {
    let addon = Arc::clone(router.catalog_addon());
    let every = addon.config.catalog_refresh;
    let mut next_refresh = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _ = stopping.cancelled() => return,
            _ = addon.wake.notified() => {}
            _ = tokio::time::sleep_until(next_refresh) => {}
        }
        let now = tokio::time::Instant::now();
        let refresh = now >= next_refresh;
        if refresh {
            next_refresh = now + every;
        }
        let pass = addon.work(&router, refresh);
        tokio::select! {
            _ = stopping.cancelled() => return,
            _ = pass => {}
        }
    }
}

/// Whether `slot` may have a notice at `now` (and records it when it may): one per
/// [`NOTICE_INTERVAL`]. Sweeps the stale entries once the map grows past
/// [`THROTTLE_SWEEP_AT`].
fn allow<K: std::hash::Hash + Eq>(map: &mut HashMap<K, Instant>, slot: K, now: Instant) -> bool {
    if let Some(last) = map.get(&slot)
        && now.saturating_duration_since(*last) < NOTICE_INTERVAL
    {
        return false;
    }
    if map.len() >= THROTTLE_SWEEP_AT {
        map.retain(|_, at| now.saturating_duration_since(*at) < NOTICE_INTERVAL);
    }
    map.insert(slot, now);
    true
}

fn reason_text(reasons: &[String]) -> String {
    if reasons.is_empty() {
        "no reason given".to_string()
    } else {
        reasons.join("; ")
    }
}

/// What a notice says about a contract's lifecycle: deprecated (with the retirement date to
/// come), or retired once retired or past its date.
fn lifecycle_text(key: &SubjectKey, info: &LifecycleInfo, now: SystemTime) -> String {
    let retired = info.state_at(now) == LifecycleState::Retired;
    let mut text = format!(
        "{key} is {}",
        if retired { "retired" } else { "deprecated" }
    );
    if let Some(m) = info.message.as_deref().filter(|m| !m.is_empty()) {
        text.push_str(": ");
        text.push_str(m);
    }
    if retired {
        text.push_str(" (still routed; new registrations are refused)");
    } else if let Some(at) = info.retire_at
        && at > now
    {
        text.push_str(&format!(" (retires at {})", rfc3339(at)));
    }
    text
}

fn retired_status(key: &SubjectKey, info: &LifecycleInfo) -> Status {
    let mut text = format!("{key} is retired: new registrations are refused");
    if let Some(m) = info.message.as_deref().filter(|m| !m.is_empty()) {
        text.push_str(" (");
        text.push_str(m);
        text.push(')');
    }
    Status::failed_precondition(text)
}

fn resolved(key: &ContractKey) -> ContractKey {
    ContractKey {
        type_name: key.type_name.clone(),
        payload_version: key.payload_version.max(1),
        response_version: key.response_version.max(1),
    }
}

fn resolved_event(key: &EventKey) -> EventKey {
    EventKey {
        type_name: key.type_name.clone(),
        payload_version: key.payload_version.max(1),
    }
}

fn schema_value(canonical: &str) -> Value {
    serde_json::from_str(canonical).unwrap_or_else(|_| Value::Object(Default::default()))
}

fn contract_doc(c: &RegisteredContract, service: &str, instance: &str) -> ContractDoc {
    let key = resolved(&c.key);
    ContractDoc {
        contract: ContractRef {
            type_name: key.type_name,
            kind: match c.kind {
                Kind::Command => RefKind::Command,
                Kind::Query => RefKind::Query,
            },
            payload_version: key.payload_version,
            response_version: key.response_version,
        },
        payload_schema: schema_value(&c.payload_schema),
        response_schema: Some(schema_value(&c.response_schema)),
        service: service.to_string(),
        instance: instance.to_string(),
        schema_override: c.schema_override,
    }
}

fn event_doc(e: &RegisteredEvent, service: &str, instance: &str) -> ContractDoc {
    let key = resolved_event(&e.key);
    ContractDoc {
        contract: ContractRef {
            type_name: key.type_name,
            kind: RefKind::Event,
            payload_version: key.payload_version,
            response_version: 0,
        },
        payload_schema: schema_value(&e.payload_schema),
        response_schema: None,
        service: service.to_string(),
        instance: instance.to_string(),
        schema_override: e.schema_override,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn wire_messages_are_written_as_the_add_on_reads_them() {
        let doc = ContractDoc {
            contract: ContractRef {
                type_name: "orders.PlaceOrder".into(),
                kind: RefKind::Command,
                payload_version: 2,
                response_version: 1,
            },
            payload_schema: json!({"type": "object"}),
            response_schema: Some(json!({"type": "object"})),
            service: "orders-service".into(),
            instance: "orders-1".into(),
            schema_override: true,
        };
        assert_eq!(
            serde_json::to_value(&doc).unwrap(),
            json!({"type": "orders.PlaceOrder", "kind": "command", "payloadVersion": 2,
                "responseVersion": 1, "payloadSchema": {"type": "object"},
                "responseSchema": {"type": "object"}, "service": "orders-service",
                "instance": "orders-1", "schemaOverride": true})
        );
        let event = ContractDoc {
            contract: ContractRef {
                type_name: "orders.OrderPlaced".into(),
                kind: RefKind::Event,
                payload_version: 1,
                response_version: 0,
            },
            response_schema: None,
            ..doc.clone()
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap()["responseSchema"],
            Value::Null
        );
        let record = Record {
            hub_id: "hub-1".into(),
            at: "2026-12-26T10:15:30.123Z".into(),
            contracts: vec![doc],
            verdicts: vec![Verdict::CannotProve],
            reasons: vec![vec!["payload v1: /: `allOf` is not supported".into()]],
            unchecked: false,
        };
        let v = serde_json::to_value(&record).unwrap();
        assert_eq!(v["hubId"], "hub-1");
        assert_eq!(v["verdicts"], json!(["cannot-prove"]));
        assert_eq!(
            v["reasons"][0][0],
            "payload v1: /: `allOf` is not supported"
        );
        assert_eq!(v["unchecked"], false);
        // A verdict or an enforcement this hub does not know is read as cannot-prove, warn.
        let unknown: CheckAnswer = serde_json::from_value(json!({
            "results": [{"contract": {"type": "t", "kind": "event", "payloadVersion": 1,
                "responseVersion": 0}, "verdict": "something-new", "lifecycle": "active"}],
            "enforcement": "block"
        }))
        .unwrap();
        assert_eq!(unknown.results[0].verdict, Verdict::CannotProve);
        assert_eq!(unknown.enforcement, Enforcement::Warn);
        let conflicts: RecordAnswer = serde_json::from_value(json!({"conflicts": [{"type": "t",
            "role": "payload", "version": 2, "recordedHash": "aa", "hash": "bb"}]}))
        .unwrap();
        assert_eq!(conflicts.conflicts[0].recorded_hash, "aa");
        assert_eq!(
            serde_json::from_slice::<RecordAnswer>(b"{}").unwrap(),
            RecordAnswer::default()
        );
        // An answer as the add-on writes it (chrono times, extra fields ignored).
        let answer: CheckAnswer = serde_json::from_value(json!({
            "results": [{"contract": {"type": "t.A", "kind": "query", "payloadVersion": 1,
                "responseVersion": 1}, "verdict": "content-changed", "policy": "BACKWARD",
                "reasons": ["payload: /x changed"], "lifecycle": "deprecated",
                "message": "use v2", "retireAt": "2027-01-01T00:00:00.123456789Z",
                "future": true}],
            "enforcement": "refuse"
        }))
        .unwrap();
        assert_eq!(answer.results[0].verdict, Verdict::ContentChanged);
        assert_eq!(answer.enforcement, Enforcement::Refuse);
        let audit: AuditAnswer = serde_json::from_value(json!({
            "entries": [{"id": 7, "at": "2026-12-26T10:15:30Z", "actor": null, "hubId": "h",
                "action": "registered", "subject": {"type": "t.A"}, "detail": {}}],
            "next": 6
        }))
        .unwrap();
        assert_eq!((audit.entries[0].id, audit.next), (7, Some(6)));
        let admin = serde_json::to_value(Deprecate {
            contract: ContractRef {
                type_name: "t.A".into(),
                kind: RefKind::Query,
                payload_version: 1,
                response_version: 1,
            },
            message: "m".into(),
            retire_at: None,
            actor: Some("dashboard".into()),
            hub_id: Some("h".into()),
        })
        .unwrap();
        assert_eq!(admin["hubId"], "h");
        assert_eq!(admin["contract"]["kind"], "query");
        assert_eq!(
            serde_json::to_value(History::default()).unwrap(),
            json!({}),
            "optional filters are left out"
        );
    }

    #[test]
    fn rfc3339_parses_what_the_add_on_writes() {
        let at = |ms: u64| UNIX_EPOCH + Duration::from_millis(ms);
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z"), Some(at(0)));
        assert_eq!(
            parse_rfc3339("2026-12-26T10:15:30.123Z"),
            Some(at(1_798_280_130_123))
        );
        assert_eq!(
            parse_rfc3339("2026-12-26T10:15:30.123456789Z"),
            Some(at(1_798_280_130_123) + Duration::from_nanos(456_789))
        );
        assert_eq!(
            parse_rfc3339("2026-12-26T11:15:30.123+01:00"),
            Some(at(1_798_280_130_123))
        );
        assert_eq!(
            parse_rfc3339("2000-02-29T00:00:00Z"),
            Some(at(951_782_400_000))
        );
        for bad in [
            "",
            "2026-12-26",
            "2026-12-26T10:15:30",
            "2026-13-26T10:15:30Z",
            "2026-12-26T10:15:30.Z",
            "2026-12-26T10:15:30+0100",
            "1969-12-31T23:59:59Z",
            "2026-12-26T1a:15:30Z",
        ] {
            assert_eq!(parse_rfc3339(bad), None, "{bad:?}");
        }
        let now = SystemTime::now();
        let back = parse_rfc3339(&rfc3339(now)).unwrap();
        assert!(now.duration_since(back).unwrap() < Duration::from_millis(1));
    }

    #[test]
    fn a_notice_slot_opens_once_an_hour() {
        let mut map = HashMap::new();
        let t0 = Instant::now();
        assert!(allow(&mut map, "a", t0));
        assert!(!allow(&mut map, "a", t0 + Duration::from_secs(1)));
        assert!(
            allow(&mut map, "b", t0 + Duration::from_secs(1)),
            "another slot"
        );
        assert!(!allow(
            &mut map,
            "a",
            t0 + NOTICE_INTERVAL - Duration::from_millis(1)
        ));
        assert!(allow(&mut map, "a", t0 + NOTICE_INTERVAL));
        // The map is swept of stale slots once it is large.
        let mut big: HashMap<usize, Instant> = (0..THROTTLE_SWEEP_AT).map(|i| (i, t0)).collect();
        assert!(allow(&mut big, usize::MAX, t0 + NOTICE_INTERVAL));
        assert_eq!(big.len(), 1);
    }

    #[test]
    fn a_deprecation_past_its_date_is_a_retirement() {
        let now = SystemTime::now();
        let info = |retire_at| LifecycleInfo {
            state: LifecycleState::Deprecated,
            message: None,
            retire_at,
        };
        assert_eq!(info(None).state_at(now), LifecycleState::Deprecated);
        assert_eq!(
            info(Some(now + Duration::from_secs(60))).state_at(now),
            LifecycleState::Deprecated
        );
        assert_eq!(info(Some(now)).state_at(now), LifecycleState::Retired);
        assert_eq!(
            info(Some(now - Duration::from_secs(1))).proto_state(now),
            ContractLifecycle::Retired
        );
    }

    #[test]
    fn the_add_on_s_refusals_are_told_from_its_outages() {
        let err = |code, details: &[u8]| RouteError {
            code,
            message: "m".into(),
            details: details.to_vec(),
        };
        assert!(refused(&err(
            ErrorCode::HandlerError,
            br#"{"code":"INVALID_REQUEST"}"#
        )));
        assert!(refused(&err(ErrorCode::InvalidRequest, b"")));
        assert!(!refused(&err(
            ErrorCode::HandlerError,
            br#"{"code":"UNAVAILABLE"}"#
        )));
        assert!(!refused(&err(ErrorCode::HandlerError, b"garbage")));
        assert!(!refused(&err(ErrorCode::NoHandler, b"")));
        assert_eq!(outcome(&err(ErrorCode::Timeout, b"")), "timeout");
        assert_eq!(outcome(&err(ErrorCode::InvalidRequest, b"")), "refused");
        assert_eq!(outcome(&err(ErrorCode::NoHandler, b"")), "unavailable");
        assert_eq!(
            outcome(&err(
                ErrorCode::HandlerError,
                br#"{"code":"INVALID_REQUEST"}"#
            )),
            "refused"
        );
    }

    #[test]
    fn the_hub_writes_the_actor_and_hub_of_an_admin_command() {
        let stamped = stamp_actor(
            br#"{"type":"t.A","policy":"FULL","actor":"someone-else","hubId":"forged"}"#,
            "admin-service",
            "hub-1",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&stamped).unwrap();
        assert_eq!(
            v,
            json!({"type": "t.A", "policy": "FULL", "actor": "admin-service", "hubId": "hub-1"})
        );
        for bad in [&b"[1]"[..], b"\"x\"", b"not json", b""] {
            assert!(stamp_actor(bad, "a", "h").is_err(), "{bad:?}");
        }
        assert!(carries_actor(RETIRE) && carries_actor(SET_POLICY));
        assert!(!carries_actor(AUDIT) && !carries_actor(CHECK) && !carries_actor(RECORD));
        let p = crate::auth::Principal::jwt("ops", SystemTime::now());
        assert_eq!(actor_of(Some(&p), "registered-as"), "ops");
        assert_eq!(actor_of(None, "registered-as"), "registered-as");
    }

    #[test]
    fn a_session_s_notice_slots_go_with_it() {
        let addon = CatalogAddon::new(
            Arc::new(Registry::new(Duration::from_secs(60))),
            Arc::new(Sessions::new()),
            Arc::new(Config::default()),
            crate::telemetry::Metrics::noop(),
        );
        let key = SubjectKey::Event(EventKey {
            type_name: "t.E".into(),
            payload_version: 1,
        });
        let ctx = ContextId::default();
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let t1 = addon.sessions.insert(
            &ctx,
            "i1",
            "s",
            crate::session::SessionMeta::default(),
            tx,
            CancellationToken::new(),
        );
        // A session that is not current gets no slot, and leaves none behind.
        assert!(!addon.take_slot(&ctx, "i1", t1 + 99, NoticeKind::Deprecated, &key));
        assert!(addon.throttle.lock().unwrap().is_empty());
        assert!(addon.take_slot(&ctx, "i1", t1, NoticeKind::Deprecated, &key));
        assert!(!addon.take_slot(&ctx, "i1", t1, NoticeKind::Deprecated, &key));
        assert!(addon.take_slot(&ctx, "i1", t1, NoticeKind::Incompatible, &key));
        addon.session_ended("i1", t1);
        assert!(addon.throttle.lock().unwrap().is_empty());
        // A new session of the same instance starts with free slots.
        let (tx, _rx2) = tokio::sync::mpsc::channel(4);
        let t2 = addon.sessions.insert(
            &ctx,
            "i1",
            "s",
            crate::session::SessionMeta::default(),
            tx,
            CancellationToken::new(),
        );
        assert!(addon.take_slot(&ctx, "i1", t2, NoticeKind::Deprecated, &key));
        assert!(!addon.take_slot(&ctx, "i1", t1, NoticeKind::Deprecated, &key));
    }

    fn addon_with(config: Config) -> Arc<CatalogAddon> {
        CatalogAddon::new(
            Arc::new(Registry::new(Duration::from_secs(60))),
            Arc::new(Sessions::new()),
            Arc::new(config),
            crate::telemetry::Metrics::noop(),
        )
    }

    fn open(
        addon: &CatalogAddon,
        instance: &str,
    ) -> (
        u64,
        tokio::sync::mpsc::Receiver<Result<ServerMessage, Status>>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let token = addon.sessions.insert(
            &ContextId::default(),
            instance,
            "orders",
            crate::session::SessionMeta::default(),
            tx,
            CancellationToken::new(),
        );
        (token, rx)
    }

    fn command(type_name: &str, payload: &str) -> RegisteredContract {
        RegisteredContract {
            key: ContractKey {
                type_name: type_name.into(),
                payload_version: 1,
                response_version: 1,
            },
            kind: Kind::Command,
            shared: false,
            subscription: false,
            payload_schema: Arc::from(payload),
            response_schema: Arc::from(r#"{"type":"object"}"#),
            schema_override: false,
        }
    }

    fn register(addon: &CatalogAddon, instance: &str, contracts: Vec<RegisteredContract>) {
        let types = RegisteredTypes {
            command_types: contracts.iter().map(|c| c.key.type_name.clone()).collect(),
            contracts,
            ..RegisteredTypes::default()
        };
        addon
            .registry
            .register_contracts(
                &ContextId::default(),
                instance,
                "orders",
                &types,
                crate::registry::Placement::default(),
                true,
            )
            .unwrap();
    }

    #[test]
    fn a_stale_refusal_stands_only_for_the_documents_it_refused() {
        let addon = addon_with(Config::default());
        let ctx = ContextId::default();
        let (_token, _rx) = open(&addon, "i1");
        let refused = |payload: &str| RegistrationCheck {
            refusal: Some(("incompatible_contract", Status::failed_precondition("no"))),
            refused: Some(contract_doc(
                &command("orders.Cancel", payload),
                "orders",
                "i1",
            )),
            ..RegistrationCheck::default()
        };
        // The session still declares the refused documents: the refusal stands.
        register(&addon, "i1", vec![command("orders.Cancel", r#"{"a":1}"#)]);
        let mut same = refused(r#"{"a":1}"#);
        addon.keep_current(&ctx, "i1", &mut same);
        assert!(same.refusal.is_some());
        // Newer Registers dropped the contract, then declared it again with other documents
        // under the same key: the refusal is about documents no longer declared, dropped.
        register(&addon, "i1", vec![command("orders.Place", r#"{"p":1}"#)]);
        register(&addon, "i1", vec![command("orders.Cancel", r#"{"a":2}"#)]);
        let mut changed = refused(r#"{"a":1}"#);
        addon.keep_current(&ctx, "i1", &mut changed);
        assert!(changed.refusal.is_none() && changed.refused.is_none());
    }

    #[test]
    fn a_replaced_or_ended_session_leaves_no_register_numbers() {
        let addon = addon_with(Config::default());
        let ctx = ContextId::default();
        let (t1, _rx1) = open(&addon, "i1");
        assert_eq!(addon.next_generation(&ctx, "i1", t1), 1);
        assert!(addon.is_latest("i1", t1, 1));
        // A newer stream of the instance replaces the session.
        let (t2, _rx2) = open(&addon, "i1");
        addon.session_ended("i1", t1);
        assert!(addon.generations.lock().unwrap().is_empty());
        // The replaced session numbers nothing again.
        assert_eq!(addon.next_generation(&ctx, "i1", t1), 0);
        assert!(addon.generations.lock().unwrap().is_empty());
        assert_eq!(addon.next_generation(&ctx, "i1", t2), 1);
    }

    #[test]
    fn a_keyed_record_s_expansion_keeps_the_queue_cap() {
        let addon = addon_with(Config {
            catalog_unchecked_queue: 3,
            ..Config::default()
        });
        // Two waiting, then a keyed record (popped already) that expands to two.
        addon.queue_records(
            (0..2)
                .map(|n| Record {
                    hub_id: format!("q{n}"),
                    at: String::new(),
                    contracts: Vec::new(),
                    verdicts: Vec::new(),
                    reasons: Vec::new(),
                    unchecked: false,
                })
                .collect(),
            None,
        );
        let expansion: Vec<Record> = (0..2)
            .map(|n| Record {
                hub_id: format!("x{n}"),
                at: String::new(),
                contracts: Vec::new(),
                verdicts: Vec::new(),
                reasons: Vec::new(),
                unchecked: false,
            })
            .collect();
        addon.requeue_front(expansion);
        let q = addon.queues.lock().unwrap();
        assert_eq!(q.records.len(), 3);
        let first = match &q.records[0] {
            Pending::Ready(r, _) => r.hub_id.clone(),
            Pending::Keys { .. } => panic!("ready records only"),
        };
        assert_eq!(first, "x1", "the oldest (the head) went first");
    }

    #[test]
    fn an_older_lifecycle_answer_never_overwrites_a_newer_one() {
        let addon = addon_with(Config::default());
        let key = SubjectKey::Contract(ContractKey {
            type_name: "orders.PlaceOrder".into(),
            payload_version: 1,
            response_version: 1,
        });
        let answer = |entries: Vec<LifecycleEntry>| LifecycleAnswer {
            entries,
            policies: Vec::new(),
            at: "2026-12-27T00:00:00Z".into(),
            truncated: false,
        };
        let retired = LifecycleEntry {
            contract: ContractRef {
                type_name: "orders.PlaceOrder".into(),
                kind: RefKind::Command,
                payload_version: 1,
                response_version: 1,
            },
            lifecycle: LifecycleState::Retired,
            message: None,
            retire_at: None,
        };
        // The worker's reading is sent first, an admin action's second; the second lands first.
        let worker = addon.next_lifecycle_read();
        let action = addon.next_lifecycle_read();
        assert!(addon.apply_lifecycle(action, &answer(vec![retired])));
        assert!(
            !addon.apply_lifecycle(worker, &answer(vec![])),
            "stale answer ignored"
        );
        assert_eq!(
            addon.lifecycle(&key).map(|i| i.state),
            Some(LifecycleState::Retired)
        );
        // A newer reading still applies.
        let next = addon.next_lifecycle_read();
        assert!(addon.apply_lifecycle(next, &answer(vec![])));
        assert_eq!(addon.lifecycle(&key), None);
    }

    #[test]
    fn a_notice_message_is_cut_on_a_character_boundary() {
        let long = "é".repeat(MAX_NOTICE_MESSAGE);
        let cut = clip_bytes(&long, MAX_NOTICE_MESSAGE);
        assert!(cut.len() <= MAX_NOTICE_MESSAGE);
        assert!(cut.chars().all(|c| c == 'é'));
    }

    #[test]
    fn the_last_check_of_a_contract_that_left_goes_at_the_next_sweep() {
        let addon = addon_with(Config::default());
        let ctx = ContextId::default();
        register(&addon, "i1", vec![command("orders.Cancel", r#"{"a":1}"#)]);
        let key = SubjectKey::Contract(ContractKey {
            type_name: "orders.Cancel".into(),
            payload_version: 1,
            response_version: 1,
        });
        let check = LastCheck {
            verdict: Some(Verdict::New),
            reasons: Vec::new(),
            checked_at: None,
        };
        addon.set_last_check(key.clone(), check);
        addon.sweep();
        assert!(addon.last_check(&key).is_some(), "live: kept");
        addon.registry.unregister(&ctx, "i1", Instant::now());
        addon.sweep();
        assert_eq!(addon.last_check(&key), None, "left: dropped");
    }

    #[test]
    fn a_truncated_lifecycle_answer_keeps_the_cache_past_its_last_entry() {
        let addon = addon_with(Config::default());
        let entry = |t: &str| LifecycleEntry {
            contract: ContractRef {
                type_name: t.into(),
                kind: RefKind::Event,
                payload_version: 1,
                response_version: 0,
            },
            lifecycle: LifecycleState::Retired,
            message: None,
            retire_at: None,
        };
        let key = |t: &str| {
            SubjectKey::Event(EventKey {
                type_name: t.into(),
                payload_version: 1,
            })
        };
        addon.set_lifecycle(&LifecycleAnswer {
            entries: vec![entry("a"), entry("b"), entry("z")],
            policies: Vec::new(),
            at: "2026-12-27T00:00:00Z".into(),
            truncated: false,
        });
        // Cut after "b": "a" left the answer (undeprecated), "z" lies past the cut and stays.
        addon.set_lifecycle(&LifecycleAnswer {
            entries: vec![entry("b")],
            policies: Vec::new(),
            at: "2026-12-27T00:00:01Z".into(),
            truncated: true,
        });
        assert_eq!(addon.lifecycle(&key("a")), None);
        assert!(addon.lifecycle(&key("b")).is_some());
        assert!(addon.lifecycle(&key("z")).is_some());
    }
}
