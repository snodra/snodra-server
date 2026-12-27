//! In-memory registry of connected service instances and the message types they handle.
//!
//! Model and routing rules (docs/05-services/hub.md):
//! - a message type is owned by exactly one service; another service registering it is rejected;
//!   except a shared query type (`Register.shared_query_types`), which many services may
//!   own; registrants must agree on exclusive vs shared;
//! - a query type may be declared a subscription type (`Register.subscription_query_types`);
//!   registrants must agree on that too, and the router serves one in mode SUBSCRIPTION only
//!   (and mode SUBSCRIPTION for those types only);
//! - when the last instance of a service listing a type goes away the service keeps ownership for
//!   `owner_grace` so a restarting service does not lose its types; `sweep` then drops it;
//! - a request is routed by contract: `(type, payload version, response version)`. Each live
//!   contract keeps the instances serving it (a catalogue-off registration serves every type as
//!   the implicit `(1, 1)`);
//! - commands with a routing key go to one instance serving the contract, chosen by consistent
//!   hashing over a ring weighted by each instance's load factor (same key, same instance while
//!   membership is stable; identical on every hub). Only an exclusive command contract has a ring;
//! - commands without a key and all queries return every live instance serving the contract
//!   (of every owner, for a shared type) ([`Target::Candidates`]); the router picks one by tag
//!   match and load. [`Registry::pick_for`] keeps the plain round-robin choice for callers
//!   without load information;
//! - a scatter-gather query goes to every live instance serving the contract
//!   ([`Registry::scatter_targets_for`]);
//! - every pick hands the router the contract's [`Usage`] counters, which it bumps once the
//!   request is routed, without this registry's lock.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use xxhash_rust::xxh64::xxh64;

use crate::auth::clip;
use tokio::sync::broadcast;

use crate::catalog::{
    CatalogChangeEvent, Contract, ContractKey, EventEntry, EventKey, Subject, Usage, WATCH_BUFFER,
    schema_hash,
};
use crate::context::ContextId;
use crate::proto::ContractKind;

pub type InstanceId = String;

/// Virtual nodes of an instance with load factor 100.
const VNODES_PER_INSTANCE: usize = 128;
const MIN_VNODES: usize = 8;
const MAX_VNODES: usize = 1024;
/// `Register.load_factor` 0 reads as this.
pub const DEFAULT_LOAD_FACTOR: u32 = 100;

/// The load factor as applied: 0 reads as [`DEFAULT_LOAD_FACTOR`].
pub fn effective_load_factor(load_factor: u32) -> u32 {
    if load_factor == 0 {
        DEFAULT_LOAD_FACTOR
    } else {
        load_factor
    }
}

/// A protobuf contract version of 0 reads as 1: absent and zero share the wire default, so a
/// declared 0 never creates a distinct contract.
fn resolve_version(version: u32) -> u32 {
    if version == 0 { 1 } else { version }
}

/// `128 * load_factor / 100` virtual nodes, clamped to 8..=1024.
pub fn vnodes_for(load_factor: u32) -> usize {
    (VNODES_PER_INSTANCE as u64 * effective_load_factor(load_factor) as u64 / 100)
        .clamp(MIN_VNODES as u64, MAX_VNODES as u64) as usize
}

/// Where an instance sits for routing: its relative capacity and its labels. Fixed by the first
/// `Register` of the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    /// As applied (never 0).
    pub load_factor: u32,
    pub tags: BTreeMap<String, String>,
}

impl Default for Placement {
    fn default() -> Self {
        Self {
            load_factor: DEFAULT_LOAD_FACTOR,
            tags: BTreeMap::new(),
        }
    }
}

/// One live instance a request may go to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub id: InstanceId,
    pub load_factor: u32,
    pub tags: BTreeMap<String, String>,
}

/// One instance a scatter-gather query goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScatterTarget {
    pub id: InstanceId,
    pub service: String,
}

/// The instances a scatter-gather query goes to, with the type's kind and whether it is a
/// subscription type (both read under the same lock as the targets).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScatterPool {
    pub kind: Kind,
    pub subscription: bool,
    pub targets: Vec<ScatterTarget>,
    /// The contract's usage counters, bumped once when the gather is routed.
    pub usage: Usage,
}

/// The instances a streaming query may go to: those serving the contract, sorted by id, with the
/// rotation counter of the contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPool {
    pub kind: Kind,
    /// Declared a subscription type by its registrants.
    pub subscription: bool,
    pub candidates: Vec<Candidate>,
    pub rotation: usize,
    /// The contract's usage counters, bumped once when the stream or subscription is routed.
    pub usage: Usage,
}

/// What [`Registry::pick_contract`] decided: the contract's kind, the target, and the contract's
/// usage counters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Picked {
    pub kind: Kind,
    pub target: Target,
    pub usage: Usage,
}

/// The types one `Register` lists. `shared_query_types` are queries many services may own;
/// `subscription_query_types` names, among the query types, the subscription types.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredTypes {
    pub command_types: Vec<String>,
    pub query_types: Vec<String>,
    pub shared_query_types: Vec<String>,
    pub subscription_query_types: Vec<String>,
    /// One contract per declared command or query type (see [`RegisteredContract`]). Empty when
    /// the catalogue is off or the client sends none; a declared type without a contract is
    /// either refused ([`RegisterError::MissingContract`]) or served as the implicit `(1, 1)`, per
    /// [`Registry::register_contracts`].
    pub contracts: Vec<RegisteredContract>,
    /// One contract per consumed event type (see [`RegisteredEvent`]). Events are catalogued but
    /// never routed; empty when the client consumes no events.
    pub events: Vec<RegisteredEvent>,
}

/// The contract one `Register` declares for a command or query type: its versions and the
/// canonical JSON Schemas of the payload and response. The `kind`, `shared` and `subscription`
/// flags must agree with the lists the type appears in. A version of 0 reads as 1 at this
/// boundary, so a declared 0 never creates a distinct contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredContract {
    pub key: ContractKey,
    pub kind: Kind,
    pub shared: bool,
    pub subscription: bool,
    /// Canonical JSON Schema document of the payload ([`crate::catalog::canonical_json`] output).
    pub payload_schema: Arc<str>,
    /// Canonical JSON Schema document of the response.
    pub response_schema: Arc<str>,
    /// The schemas are checked-in overrides. Informational: stored for display, never compared.
    pub schema_override: bool,
}

/// The contract one `Register` declares for an event type it consumes: the event type's payload
/// version and the canonical JSON Schema of the event payload. Events have no response and are
/// never routed through the hub; they are catalogued for display only. A version of 0 reads as 1
/// at this boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredEvent {
    pub key: EventKey,
    /// Canonical JSON Schema document of the payload ([`crate::catalog::canonical_json`] output).
    pub payload_schema: Arc<str>,
    /// The schema is a checked-in override. Informational: stored for display, never compared.
    pub schema_override: bool,
}

/// What the registry decided for a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A keyed command: the ring's instance (affinity, never rerouted).
    Keyed(InstanceId),
    /// Every live instance serving the contract, sorted by id, and a per-contract rotation counter
    /// for round-robin tie-breaks (it advances on every pick).
    Candidates {
        candidates: Vec<Candidate>,
        rotation: usize,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Kind {
    Command,
    Query,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RegisterError {
    TypeOwnedByOtherService {
        type_name: String,
        owner: String,
    },
    /// The type is already owned (by any service) under a different kind.
    KindConflict {
        type_name: String,
        owner: String,
        owner_kind: Kind,
    },
    /// The request lists the same type as both command and query.
    DuplicateTypeAcrossKinds {
        type_name: String,
    },
    /// The request lists a shared query type also as a command or an exclusive query.
    SharedAndExclusive {
        type_name: String,
    },
    /// The type is already registered as shared (`owner_shared`) and this registrant lists it as
    /// exclusive, or the other way round. `owner` is its first owning service.
    SharingConflict {
        type_name: String,
        owner: String,
        owner_shared: bool,
    },
    /// The request declares a subscription type that is in neither of its query lists.
    SubscriptionNotAQuery {
        type_name: String,
    },
    /// The type is already registered as a subscription type (`owner_subscription`) and this
    /// registrant does not declare it one, or the other way round. `owner` is its first owning
    /// service.
    SubscriptionConflict {
        type_name: String,
        owner: String,
        owner_subscription: bool,
    },
    /// A contract names a type this `Register` does not declare as a command or query. `key`
    /// carries the contract's resolved versions.
    UnknownContract {
        key: ContractKey,
    },
    /// `require_contracts` is set and a declared type has no contract.
    MissingContract {
        type_name: String,
    },
    /// A contract or event contract was refused: `contract` names it with its resolved versions
    /// and [`ContractConflictReason`] says why.
    ContractConflict {
        contract: ConflictingContract,
        reason: ContractConflictReason,
    },
}

/// The contract a [`RegisterError::ContractConflict`] is about, with its resolved versions (a
/// protobuf version of 0 already reads as 1). It displays as `T (payload N, response M)`, or
/// `event T (payload N)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictingContract {
    /// A command or query contract.
    Message(ContractKey),
    /// An event contract.
    Event(EventKey),
}

impl ConflictingContract {
    pub fn type_name(&self) -> &str {
        match self {
            Self::Message(k) => &k.type_name,
            Self::Event(k) => &k.type_name,
        }
    }

    pub fn is_event(&self) -> bool {
        matches!(self, Self::Event(_))
    }
}

impl fmt::Display for ConflictingContract {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(k) => k.fmt(f),
            Self::Event(k) => k.fmt(f),
        }
    }
}

/// Schema conflicts the registry remembers for the dashboard.
pub const MAX_CONFLICTS: usize = 20;

/// A `Register` refused because a live contract (or event) with the same key has a different
/// schema. It names who was refused and who serves the live one, and never a schema or a hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaConflict {
    /// When it was refused.
    pub at: Instant,
    pub contract: ConflictingContract,
    /// The contract's type name, the refused service and instance, and the live services are cut
    /// to a bounded length: a client chose them.
    pub service: String,
    pub instance: String,
    /// The services serving the live contract, sorted.
    pub live_services: Vec<String>,
}

/// Why a contract was refused ([`RegisterError::ContractConflict`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContractConflictReason {
    /// Two contracts in one `Register` name the same type (a type has exactly one contract).
    Duplicate,
    /// The contract's `kind`, `shared` or `subscription` flag disagrees with the lists the type
    /// appears in.
    Disagrees,
    /// A live contract for the same key already has different content.
    DifferentSchema,
}

impl RegisterError {
    /// The label this refusal counts under in `snodra_server_register_refused_total`: one of a
    /// fixed set, never text a client chose.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::MissingContract { .. } => "missing_contract",
            Self::UnknownContract { .. } => "unknown_contract",
            Self::ContractConflict { reason, contract } => match (reason, contract) {
                (ContractConflictReason::Duplicate, _) => "duplicate_contract",
                (ContractConflictReason::Disagrees, _) => "disagreeing_contract",
                (ContractConflictReason::DifferentSchema, _) => "schema_conflict",
            },
            Self::DuplicateTypeAcrossKinds { .. }
            | Self::SharedAndExclusive { .. }
            | Self::SubscriptionNotAQuery { .. } => "invalid_types",
            Self::TypeOwnedByOtherService { .. }
            | Self::KindConflict { .. }
            | Self::SharingConflict { .. }
            | Self::SubscriptionConflict { .. } => "type_conflict",
        }
    }
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Kind::Command => "COMMAND",
            Kind::Query => "QUERY",
        }
    }
}

impl fmt::Display for RegisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeOwnedByOtherService { type_name, owner } => {
                write!(f, "type {type_name} is owned by service {owner}")
            }
            Self::KindConflict {
                type_name,
                owner,
                owner_kind,
            } => write!(
                f,
                "type {type_name} is owned as {} by service {owner}",
                owner_kind.label()
            ),
            Self::DuplicateTypeAcrossKinds { type_name } => {
                write!(f, "type {type_name} listed as both command and query")
            }
            Self::SharedAndExclusive { type_name } => write!(
                f,
                "type {type_name} listed as a shared query type and as a command or exclusive query"
            ),
            Self::SharingConflict {
                type_name,
                owner,
                owner_shared,
            } => write!(
                f,
                "type {type_name} is registered as {} query type by service {owner}",
                if *owner_shared {
                    "a shared"
                } else {
                    "an exclusive"
                }
            ),
            Self::SubscriptionNotAQuery { type_name } => write!(
                f,
                "type {type_name} listed as a subscription type but not as a query type"
            ),
            Self::SubscriptionConflict {
                type_name,
                owner,
                owner_subscription,
            } => write!(
                f,
                "type {type_name} is registered by service {owner} as {}",
                if *owner_subscription {
                    "a subscription type"
                } else {
                    "a query type, not a subscription type"
                }
            ),
            Self::UnknownContract { key } => write!(
                f,
                "{key} names a type that is not declared as a command or query"
            ),
            Self::MissingContract { type_name } => write!(
                f,
                "type {type_name} is declared without a contract; this hub's catalogue requires one contract per handled type (upgrade the library or set SNODRA_SERVER_CATALOG=off)"
            ),
            Self::ContractConflict { contract, reason } => match reason {
                ContractConflictReason::Duplicate if contract.is_event() => write!(
                    f,
                    "{contract} is declared more than once: an event type has one contract"
                ),
                ContractConflictReason::Duplicate => write!(
                    f,
                    "{contract} is declared more than once: a type has one contract"
                ),
                ContractConflictReason::Disagrees => write!(
                    f,
                    "{contract} disagrees with its declared kind, shared or subscription flag"
                ),
                ContractConflictReason::DifferentSchema => write!(
                    f,
                    "{contract} already has a live definition with a different schema; a changed schema needs a new version"
                ),
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PickError {
    UnknownType,
    NoLiveInstance { service: String },
}

impl fmt::Display for PickError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownType => write!(f, "no service handles this type"),
            Self::NoLiveInstance { service } => {
                write!(f, "service {service} has no live instance for this type")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceSnapshot {
    pub service: String,
    pub instances: usize,
    pub command_types: usize,
    pub query_types: usize,
}

/// Types one instance lists, sorted by name, and its placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceTypes {
    pub service: String,
    pub command_types: Vec<String>,
    /// Every query type, shared ones included.
    pub query_types: Vec<String>,
    /// The query types registered as shared (a subset of `query_types`).
    pub shared_query_types: Vec<String>,
    pub load_factor: u32,
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeInfo {
    pub type_name: String,
    pub kind: Kind,
    /// Every owning service, sorted (one for an exclusive type).
    pub owner_services: Vec<String>,
    /// Registered as a shared query type.
    pub shared: bool,
    /// Over all owners.
    pub live_instances: u32,
    /// `Some(age)` while no live instance lists the type (until `sweep` drops it).
    pub orphaned_for: Option<Duration>,
    /// The live contracts of the type, sorted by versions; empty with the catalogue off.
    pub contracts: Vec<ContractVersions>,
}

/// One live contract of a type, versions only: what the topology names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContractVersions {
    pub payload_version: u32,
    pub response_version: u32,
    /// Instances serving the contract.
    pub live_instances: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryTopology {
    pub instances: HashMap<InstanceId, InstanceTypes>,
    /// Sorted by type name.
    pub types: Vec<TypeInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrySnapshot {
    pub services: Vec<ServiceSnapshot>,
}

/// Consistent-hash ring with virtual nodes.
#[derive(Default)]
struct Ring {
    points: BTreeMap<u64, InstanceId>,
}

impl Ring {
    /// Adds `vnodes` points. On the (64-bit, so rare) collision of two instances' points the
    /// smaller instance id keeps it, so the ring does not depend on the registration order.
    fn add(&mut self, instance_id: &str, vnodes: usize) {
        for i in 0..vnodes {
            let point = xxh64(format!("{instance_id}#{i}").as_bytes(), 0);
            self.points
                .entry(point)
                .and_modify(|held| {
                    if instance_id < held.as_str() {
                        *held = instance_id.to_string();
                    }
                })
                .or_insert_with(|| instance_id.to_string());
        }
    }

    fn remove(&mut self, instance_id: &str) {
        self.points.retain(|_, id| id != instance_id);
    }

    fn lookup(&self, hash: u64) -> Option<&InstanceId> {
        self.points
            .range(hash..)
            .next()
            .or_else(|| self.points.iter().next())
            .map(|(_, id)| id)
    }
}

/// One service's hold on a type.
#[derive(Default)]
struct Holding {
    /// Number of live instances of the service currently listing the type.
    holders: usize,
    /// Set when `holders` dropped to zero; this service's ownership is released after the grace
    /// period.
    orphaned_at: Option<Instant>,
}

struct Owner {
    kind: Kind,
    /// Registered through `shared_query_types`: many services may own it. Exclusive types have
    /// exactly one entry in `services`.
    shared: bool,
    /// Declared in `subscription_query_types`: served by subscription handlers, so never
    /// gathered. Every registrant agrees; kept as long as the type has an owner.
    subscription: bool,
    /// Owning services, sorted. Never empty (an emptied owner is removed with its type).
    services: BTreeMap<String, Holding>,
}

impl Owner {
    fn first_service(&self) -> String {
        self.services.keys().next().cloned().unwrap_or_default()
    }

    fn holders(&self) -> usize {
        self.services.values().map(|h| h.holders).sum()
    }

    /// Owners with a live instance listing the type, sorted.
    fn live_services(&self) -> impl Iterator<Item = &String> {
        self.services
            .iter()
            .filter(|(_, h)| h.holders > 0)
            .map(|(s, _)| s)
    }

    /// While no owner has a live instance: since the last one left.
    fn orphaned_since(&self) -> Option<Instant> {
        if self.holders() > 0 {
            return None;
        }
        self.services.values().filter_map(|h| h.orphaned_at).max()
    }

    fn no_live_instance(&self) -> PickError {
        PickError::NoLiveInstance {
            service: self.services.keys().cloned().collect::<Vec<_>>().join(", "),
        }
    }
}

#[derive(Default)]
struct ServiceEntry {
    instances: BTreeSet<InstanceId>,
}

struct InstanceEntry {
    service: String,
    types: Vec<(String, Kind)>,
    /// The query types of `types` registered as shared.
    shared: Vec<String>,
    /// The contracts this instance serves, one per handled type (empty when the catalogue is off
    /// and no contract was declared).
    contracts: Vec<ContractKey>,
    /// The event contracts this instance consumes (empty when it consumes none).
    events: Vec<EventKey>,
    placement: Placement,
}

/// A contract of a `Register` that passed the checks, waiting to be recorded.
struct PendingContract {
    key: ContractKey,
    kind: Kind,
    shared: bool,
    subscription: bool,
    payload_schema: Arc<str>,
    response_schema: Arc<str>,
    schema_override: bool,
}

/// One live contract `(type, payload version, response version)` and the instances serving it.
struct ContractEntry {
    kind: Kind,
    shared: bool,
    subscription: bool,
    payload_schema: Arc<str>,
    response_schema: Arc<str>,
    /// As the first instance of the live contract declared it.
    schema_override: bool,
    /// Instance id -> service name. Never empty while the entry is in the map (the last instance
    /// to leave strips it).
    instances: BTreeMap<String, String>,
    /// Consistent-hash ring over the instances serving the contract. Built only for an exclusive
    /// command, the one kind a routing key places; empty otherwise.
    ring: Ring,
    /// Round-robin counter shared by the unkeyed [`Registry::pick_target_for`] and
    /// [`Registry::stream_candidates_for`] pools.
    rr: usize,
    /// Requests routed to this live contract; created with the entry and dropped with it.
    usage: Usage,
}

impl ContractEntry {
    /// Whether a routing key places requests on this contract: an exclusive command.
    fn keyed(&self) -> bool {
        !self.shared && self.kind == Kind::Command
    }

    fn first_service(&self) -> String {
        self.instances.values().next().cloned().unwrap_or_default()
    }
}

/// One live event contract `(type, payload version)` and the instances consuming it. Events are
/// catalogued but never routed.
struct EventRecord {
    payload_schema: Arc<str>,
    schema_override: bool,
    /// Instance id -> service name. Never empty while the record is in the map (the last consumer
    /// to leave strips it).
    instances: BTreeMap<String, String>,
}

#[derive(Default)]
struct Inner {
    types: HashMap<String, Owner>,
    services: HashMap<String, ServiceEntry>,
    instances: HashMap<InstanceId, InstanceEntry>,
    /// Sorted by [`ContractKey`], so [`Registry::catalog`] lists contracts in order.
    contracts: BTreeMap<ContractKey, ContractEntry>,
    /// Sorted by [`EventKey`], so [`Registry::events`] lists event contracts in order.
    events: BTreeMap<EventKey, EventRecord>,
    /// The last [`MAX_CONFLICTS`] schema conflicts, oldest first.
    conflicts: VecDeque<SchemaConflict>,
}

/// The contracts and event contracts a mutation may touch, as they were before it: `None` for one
/// that was not live. Compared with the state after the mutation to tell watchers what changed.
struct Before {
    contracts: Vec<(ContractKey, Option<Contract>)>,
    events: Vec<(EventKey, Option<EventEntry>)>,
}

impl Inner {
    /// The current state of `contracts` and `events`, in key order.
    fn before(&self, contracts: BTreeSet<ContractKey>, events: BTreeSet<EventKey>) -> Before {
        Before {
            contracts: contracts
                .into_iter()
                .map(|key| {
                    let live = self.contracts.get(&key).map(|c| snapshot_of(&key, c));
                    (key, live)
                })
                .collect(),
            events: events
                .into_iter()
                .map(|key| {
                    let live = self.events.get(&key).map(|e| event_snapshot(&key, e));
                    (key, live)
                })
                .collect(),
        }
    }

    /// What changed since `before`: contracts first, then event contracts, each in key order. A
    /// stripped one is reported as it was, without services and instances.
    fn changes_since(&self, before: Before) -> Vec<CatalogChangeEvent> {
        fn diff(
            was: Option<Subject>,
            now: Option<Subject>,
            removed: impl FnOnce(Subject) -> Subject,
        ) -> Option<CatalogChangeEvent> {
            match (was, now) {
                (None, Some(now)) => Some(CatalogChangeEvent::Added(now)),
                (Some(was), None) => Some(CatalogChangeEvent::Removed(removed(was))),
                (Some(was), Some(now)) if !same_subject(&was, &now) => {
                    Some(CatalogChangeEvent::Changed(now))
                }
                _ => None,
            }
        }
        let contracts = before.contracts.into_iter().filter_map(|(key, was)| {
            let now = self.contracts.get(&key).map(|c| snapshot_of(&key, c));
            diff(
                was.map(Subject::Contract),
                now.map(Subject::Contract),
                |was| match was {
                    Subject::Contract(mut c) => {
                        c.services.clear();
                        c.instances.clear();
                        Subject::Contract(c)
                    }
                    other => other,
                },
            )
        });
        let events = before.events.into_iter().filter_map(|(key, was)| {
            let now = self.events.get(&key).map(|e| event_snapshot(&key, e));
            diff(
                was.map(Subject::Event),
                now.map(Subject::Event),
                |was| match was {
                    Subject::Event(mut e) => {
                        e.services.clear();
                        e.instances.clear();
                        Subject::Event(e)
                    }
                    other => other,
                },
            )
        });
        contracts.chain(events).collect()
    }

    /// The contracts and event contracts `instance_id` serves or consumes now.
    fn keys_of(&self, instance_id: &str) -> (BTreeSet<ContractKey>, BTreeSet<EventKey>) {
        self.instances
            .get(instance_id)
            .map_or_else(Default::default, |e| {
                (
                    e.contracts.iter().cloned().collect(),
                    e.events.iter().cloned().collect(),
                )
            })
    }

    fn record_conflict(&mut self, mut conflict: SchemaConflict) {
        match &mut conflict.contract {
            ConflictingContract::Message(k) => k.type_name = clip(&k.type_name),
            ConflictingContract::Event(k) => k.type_name = clip(&k.type_name),
        }
        for service in &mut conflict.live_services {
            *service = clip(service);
        }
        if self.conflicts.len() == MAX_CONFLICTS {
            self.conflicts.pop_front();
        }
        self.conflicts.push_back(conflict);
    }

    /// Removes an instance, releasing its type holds. Returns the service it belonged to.
    fn remove_instance(&mut self, instance_id: &str, now: Instant) -> Option<String> {
        let entry = self.instances.remove(instance_id)?;
        for (t, _) in &entry.types {
            if let Some(hold) = self
                .types
                .get_mut(t)
                .and_then(|o| o.services.get_mut(&entry.service))
            {
                hold.holders = hold.holders.saturating_sub(1);
                if hold.holders == 0 {
                    hold.orphaned_at = Some(now);
                }
            }
        }
        // Strip a contract the instance was its last server of (immediate; a later registration
        // may reuse the numbers with different content).
        for key in &entry.contracts {
            let empty = self.contracts.get_mut(key).is_some_and(|c| {
                c.instances.remove(instance_id);
                if c.keyed() {
                    c.ring.remove(instance_id);
                }
                c.instances.is_empty()
            });
            if empty {
                self.contracts.remove(key);
            }
        }
        // Strip an event contract the instance was its last consumer of.
        for key in &entry.events {
            let empty = self.events.get_mut(key).is_some_and(|e| {
                e.instances.remove(instance_id);
                e.instances.is_empty()
            });
            if empty {
                self.events.remove(key);
            }
        }
        if let Some(svc) = self.services.get_mut(&entry.service) {
            svc.instances.remove(instance_id);
            if svc.instances.is_empty() {
                self.services.remove(&entry.service);
            }
        }
        Some(entry.service)
    }
}

/// One registry partition. Every method that routes or (un)registers takes the [`ContextId`] of
/// the session; contexts are deferred, so the only context is `default` and the registry has a
/// single partition.
pub struct Registry {
    owner_grace: Duration,
    inner: Mutex<Inner>,
    /// Catalogue changes, sent under the `inner` lock by the mutation that made them, so a
    /// watcher subscribed under the same lock ([`Registry::watch_catalog`]) misses none and sees
    /// none twice. A send never waits: a watcher [`WATCH_BUFFER`] changes behind lags.
    changes: broadcast::Sender<CatalogChangeEvent>,
}

fn check_context(ctx: &ContextId) {
    debug_assert!(
        ctx.is_default(),
        "context {ctx} used before contexts are supported"
    );
}

impl Registry {
    pub fn new(owner_grace: Duration) -> Self {
        Self {
            owner_grace,
            inner: Mutex::new(Inner::default()),
            changes: broadcast::channel(WATCH_BUFFER).0,
        }
    }

    /// Sends `changes` to the watchers; the caller holds the `inner` lock.
    fn publish(&self, changes: Vec<CatalogChangeEvent>) {
        for change in changes {
            // An error means no watcher, which is fine.
            let _ = self.changes.send(change);
        }
    }

    /// Tells the watchers that what the snodra-catalog add-on says about these contracts and
    /// event contracts changed (their lifecycle or last check, kept outside the registry): a
    /// `Changed` for each one live now, sent under the `inner` lock like every other change so a
    /// watcher subscribing meanwhile misses none. Those not live are skipped. Returns how many
    /// were sent.
    pub fn publish_changed(&self, contracts: &[ContractKey], events: &[EventKey]) -> usize {
        if self.changes.receiver_count() == 0 {
            return 0;
        }
        let inner = self.inner.lock().unwrap();
        let changes: Vec<CatalogChangeEvent> =
            contracts
                .iter()
                .filter_map(|key| {
                    inner.contracts.get(key).map(|c| {
                        CatalogChangeEvent::Changed(Subject::Contract(snapshot_of(key, c)))
                    })
                })
                .chain(events.iter().filter_map(|key| {
                    inner.events.get(key).map(|e| {
                        CatalogChangeEvent::Changed(Subject::Event(event_snapshot(key, e)))
                    })
                }))
                .collect();
        let sent = changes.len();
        self.publish(changes);
        sent
    }

    /// The live catalogue (every contract, then every event contract, in key order, hashes
    /// empty) and a receiver of every change after it, both taken under one lock.
    pub fn watch_catalog(&self) -> (Vec<Subject>, broadcast::Receiver<CatalogChangeEvent>) {
        let inner = self.inner.lock().unwrap();
        let contracts = inner
            .contracts
            .iter()
            .map(|(key, c)| Subject::Contract(snapshot_of(key, c)));
        let events = inner
            .events
            .iter()
            .map(|(key, e)| Subject::Event(event_snapshot(key, e)));
        let snapshot = contracts.chain(events).collect();
        (snapshot, self.changes.subscribe())
    }

    /// [`Registry::register_with`] with the default placement (load factor 100, no tags). A test
    /// helper: the hub registers through [`Registry::register_contracts`].
    #[cfg(test)]
    pub fn register(
        &self,
        ctx: &ContextId,
        instance_id: &str,
        service: &str,
        command_types: &[String],
        query_types: &[String],
    ) -> Result<(), RegisterError> {
        self.register_with(
            ctx,
            instance_id,
            service,
            command_types,
            query_types,
            Placement::default(),
        )
    }

    /// [`Registry::register_types`] without shared query types.
    #[cfg(test)]
    pub fn register_with(
        &self,
        ctx: &ContextId,
        instance_id: &str,
        service: &str,
        command_types: &[String],
        query_types: &[String],
        placement: Placement,
    ) -> Result<(), RegisterError> {
        let types = RegisteredTypes {
            command_types: command_types.to_vec(),
            query_types: query_types.to_vec(),
            shared_query_types: Vec::new(),
            subscription_query_types: Vec::new(),
            contracts: Vec::new(),
            events: Vec::new(),
        };
        self.register_types(ctx, instance_id, service, &types, placement)
    }

    /// Atomic: on error nothing changes. Replaces a previous registration of the same instance.
    /// A load factor of 0 in `placement` reads as 100. Contracts are not required (the catalogue
    /// off path): a declared type without a contract is served as the implicit `(1, 1)`, so this is
    /// [`Registry::register_contracts`] with `require_contracts = false`.
    #[cfg(test)]
    pub fn register_types(
        &self,
        ctx: &ContextId,
        instance_id: &str,
        service: &str,
        types: &RegisteredTypes,
        placement: Placement,
    ) -> Result<(), RegisterError> {
        self.register_contracts(ctx, instance_id, service, types, placement, false)
    }

    /// [`Registry::register_types`] with the contract rule. When `require_contracts` is true every
    /// declared command/query type must have exactly one contract; a missing, extra or duplicate
    /// contract is a [`RegisterError`]. When false (catalogue off), a type without a contract is
    /// served as the implicit `(1, 1)` with empty schemas; a declared contract is still validated
    /// and stored. A contract version of 0 reads as 1 (never a distinct contract),
    /// and a live contract with the same key but different content is refused as a whole.
    pub fn register_contracts(
        &self,
        ctx: &ContextId,
        instance_id: &str,
        service: &str,
        types: &RegisteredTypes,
        mut placement: Placement,
        require_contracts: bool,
    ) -> Result<(), RegisterError> {
        check_context(ctx);
        placement.load_factor = effective_load_factor(placement.load_factor);
        let mut inner = self.inner.lock().unwrap();

        // (type, kind, shared)
        let mut wanted: Vec<(&String, Kind, bool)> = Vec::new();
        let mut seen: HashMap<&String, (Kind, bool)> = HashMap::new();
        let commands = types
            .command_types
            .iter()
            .map(|t| (t, Kind::Command, false));
        let queries = types.query_types.iter().map(|t| (t, Kind::Query, false));
        let shared = types
            .shared_query_types
            .iter()
            .map(|t| (t, Kind::Query, true));
        for (t, kind, is_shared) in commands.chain(queries).chain(shared) {
            match seen.insert(t, (kind, is_shared)) {
                None => wanted.push((t, kind, is_shared)),
                Some((_, prev_shared)) if prev_shared != is_shared => {
                    return Err(RegisterError::SharedAndExclusive {
                        type_name: t.clone(),
                    });
                }
                Some((prev, _)) if prev != kind => {
                    return Err(RegisterError::DuplicateTypeAcrossKinds {
                        type_name: t.clone(),
                    });
                }
                Some(_) => {}
            }
        }
        // A subscription type must be one of this Register's query types.
        let subscriptions: BTreeSet<&String> = types.subscription_query_types.iter().collect();
        for t in &subscriptions {
            if !matches!(seen.get(*t), Some((Kind::Query, _))) {
                return Err(RegisterError::SubscriptionNotAQuery {
                    type_name: (*t).clone(),
                });
            }
        }
        // (type, kind, shared, subscription)
        let wanted: Vec<(&String, Kind, bool, bool)> = wanted
            .into_iter()
            .map(|(t, kind, is_shared)| (t, kind, is_shared, subscriptions.contains(t)))
            .collect();

        for (t, kind, is_shared, is_subscription) in &wanted {
            if let Some(owner) = inner.types.get(*t) {
                if owner.kind != *kind {
                    return Err(RegisterError::KindConflict {
                        type_name: (*t).clone(),
                        owner: owner.first_service(),
                        owner_kind: owner.kind,
                    });
                }
                if owner.shared != *is_shared {
                    return Err(RegisterError::SharingConflict {
                        type_name: (*t).clone(),
                        owner: owner.first_service(),
                        owner_shared: owner.shared,
                    });
                }
                if !owner.shared && !owner.services.contains_key(service) {
                    return Err(RegisterError::TypeOwnedByOtherService {
                        type_name: (*t).clone(),
                        owner: owner.first_service(),
                    });
                }
                if owner.subscription != *is_subscription {
                    return Err(RegisterError::SubscriptionConflict {
                        type_name: (*t).clone(),
                        owner: owner.first_service(),
                        owner_subscription: owner.subscription,
                    });
                }
            }
        }

        // One contract per declared type, agreeing with its kind/shared/subscription lists.
        let mut declared: HashMap<&str, (Kind, bool, bool)> = HashMap::new();
        for (t, kind, is_shared, is_subscription) in &wanted {
            declared.insert(t.as_str(), (*kind, *is_shared, *is_subscription));
        }
        let mut contracts: Vec<PendingContract> = Vec::new();
        let mut contracted: HashSet<&str> = HashSet::new();
        for c in &types.contracts {
            let key = ContractKey {
                type_name: c.key.type_name.clone(),
                payload_version: resolve_version(c.key.payload_version),
                response_version: resolve_version(c.key.response_version),
            };
            let (kind, is_shared, is_subscription) = match declared.get(c.key.type_name.as_str()) {
                Some(&flags) => flags,
                None => return Err(RegisterError::UnknownContract { key }),
            };
            if c.kind != kind || c.shared != is_shared || c.subscription != is_subscription {
                return Err(RegisterError::ContractConflict {
                    contract: ConflictingContract::Message(key),
                    reason: ContractConflictReason::Disagrees,
                });
            }
            if !contracted.insert(c.key.type_name.as_str()) {
                return Err(RegisterError::ContractConflict {
                    contract: ConflictingContract::Message(key),
                    reason: ContractConflictReason::Duplicate,
                });
            }
            contracts.push(PendingContract {
                key,
                kind: c.kind,
                shared: c.shared,
                subscription: c.subscription,
                payload_schema: Arc::clone(&c.payload_schema),
                response_schema: Arc::clone(&c.response_schema),
                schema_override: c.schema_override,
            });
        }
        if require_contracts {
            for (t, _, _, _) in &wanted {
                if !contracted.contains(t.as_str()) {
                    return Err(RegisterError::MissingContract {
                        type_name: (*t).clone(),
                    });
                }
            }
        } else {
            // Catalogue off: a declared type without a contract is stored as an implicit (1,1)
            // with empty schemas.
            let empty: Arc<str> = Arc::from("");
            for (t, kind, is_shared, is_subscription) in &wanted {
                if !contracted.contains(t.as_str()) {
                    contracts.push(PendingContract {
                        key: ContractKey {
                            type_name: (*t).clone(),
                            payload_version: 1,
                            response_version: 1,
                        },
                        kind: *kind,
                        shared: *is_shared,
                        subscription: *is_subscription,
                        payload_schema: Arc::clone(&empty),
                        response_schema: Arc::clone(&empty),
                        schema_override: false,
                    });
                }
            }
        }
        // A live contract with the same key but different content is refused.
        let clash = contracts.iter().find_map(|c| {
            let live = inner.contracts.get(&c.key)?;
            (live.payload_schema != c.payload_schema || live.response_schema != c.response_schema)
                .then(|| {
                    (
                        &c.key,
                        live.instances.values().cloned().collect::<BTreeSet<_>>(),
                    )
                })
        });
        if let Some((key, live_services)) = clash {
            let contract = ConflictingContract::Message(key.clone());
            inner.record_conflict(SchemaConflict {
                at: Instant::now(),
                contract: contract.clone(),
                service: clip(service),
                instance: clip(instance_id),
                live_services: live_services.into_iter().collect(),
            });
            return Err(RegisterError::ContractConflict {
                contract,
                reason: ContractConflictReason::DifferentSchema,
            });
        }
        // Event contracts: consumed events are catalogued but never routed. A version of 0 reads
        // as 1, one contract per event type, and a live event with the same key but different
        // content is refused as a whole.
        let mut events: Vec<(EventKey, Arc<str>, bool)> = Vec::new();
        let mut seen_events: HashSet<&str> = HashSet::new();
        for e in &types.events {
            let key = EventKey {
                type_name: e.key.type_name.clone(),
                payload_version: resolve_version(e.key.payload_version),
            };
            if !seen_events.insert(e.key.type_name.as_str()) {
                return Err(RegisterError::ContractConflict {
                    contract: ConflictingContract::Event(key),
                    reason: ContractConflictReason::Duplicate,
                });
            }
            if let Some(live) = inner.events.get(&key)
                && live.payload_schema != e.payload_schema
            {
                let live_services: BTreeSet<String> = live.instances.values().cloned().collect();
                let contract = ConflictingContract::Event(key);
                inner.record_conflict(SchemaConflict {
                    at: Instant::now(),
                    contract: contract.clone(),
                    service: clip(service),
                    instance: clip(instance_id),
                    live_services: live_services.into_iter().collect(),
                });
                return Err(RegisterError::ContractConflict {
                    contract,
                    reason: ContractConflictReason::DifferentSchema,
                });
            }
            events.push((key, Arc::clone(&e.payload_schema), e.schema_override));
        }

        // What watchers are told is the difference over every contract and event contract this
        // registration touches: the ones the instance served before and the ones it serves now.
        let watched = self.changes.receiver_count() > 0;
        let before = watched.then(|| {
            let (mut contract_keys, mut event_keys) = inner.keys_of(instance_id);
            contract_keys.extend(contracts.iter().map(|c| c.key.clone()));
            event_keys.extend(events.iter().map(|(key, _, _)| key.clone()));
            inner.before(contract_keys, event_keys)
        });

        let now = Instant::now();
        inner.remove_instance(instance_id, now);

        for (t, kind, is_shared, is_subscription) in &wanted {
            let owner = inner.types.entry((*t).clone()).or_insert_with(|| Owner {
                kind: *kind,
                shared: *is_shared,
                subscription: *is_subscription,
                services: BTreeMap::new(),
            });
            let hold = owner.services.entry(service.to_string()).or_default();
            hold.holders += 1;
            hold.orphaned_at = None;
        }

        let svc = inner.services.entry(service.to_string()).or_default();
        svc.instances.insert(instance_id.to_string());

        let mut instance_contracts: Vec<ContractKey> = Vec::new();
        for PendingContract {
            key,
            kind,
            shared,
            subscription,
            payload_schema,
            response_schema,
            schema_override,
        } in contracts
        {
            let entry = inner
                .contracts
                .entry(key.clone())
                .or_insert_with_key(|key| ContractEntry {
                    kind,
                    shared,
                    subscription,
                    payload_schema,
                    response_schema,
                    schema_override,
                    instances: BTreeMap::new(),
                    ring: Ring::default(),
                    rr: 0,
                    usage: Usage::new(key.clone()),
                });
            entry
                .instances
                .entry(instance_id.to_string())
                .or_insert_with(|| service.to_string());
            if entry.keyed() {
                entry
                    .ring
                    .add(instance_id, vnodes_for(placement.load_factor));
            }
            instance_contracts.push(key);
        }
        let mut instance_events: Vec<EventKey> = Vec::new();
        for (key, payload_schema, schema_override) in events {
            let entry = inner
                .events
                .entry(key.clone())
                .or_insert_with(|| EventRecord {
                    payload_schema,
                    schema_override,
                    instances: BTreeMap::new(),
                });
            entry
                .instances
                .entry(instance_id.to_string())
                .or_insert_with(|| service.to_string());
            instance_events.push(key);
        }

        inner.instances.insert(
            instance_id.to_string(),
            InstanceEntry {
                service: service.to_string(),
                shared: wanted
                    .iter()
                    .filter(|(_, _, sh, _)| *sh)
                    .map(|(t, _, _, _)| (*t).clone())
                    .collect(),
                types: wanted
                    .into_iter()
                    .map(|(t, k, _, _)| (t.clone(), k))
                    .collect(),
                contracts: instance_contracts,
                events: instance_events,
                placement,
            },
        );
        if let Some(before) = before {
            let changes = inner.changes_since(before);
            self.publish(changes);
        }
        Ok(())
    }

    /// Returns the service name the instance belonged to, if it was registered.
    pub fn unregister(&self, ctx: &ContextId, instance_id: &str, now: Instant) -> Option<String> {
        check_context(ctx);
        let mut inner = self.inner.lock().unwrap();
        let before = (self.changes.receiver_count() > 0).then(|| {
            let (contracts, events) = inner.keys_of(instance_id);
            inner.before(contracts, events)
        });
        let service = inner.remove_instance(instance_id, now);
        if let Some(before) = before {
            let changes = inner.changes_since(before);
            self.publish(changes);
        }
        service
    }

    /// The plain contract-aware choice: the ring for keyed commands, else round-robin over the
    /// candidates serving the `(type, payload_version, response_version)` contract. A version of 0
    /// reads as 1. For callers without load information; the router uses
    /// [`Registry::pick_target_for`] and its own tag-aware choice.
    pub fn pick_for(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
        routing_key: &str,
    ) -> Result<(Kind, InstanceId), PickError> {
        let (kind, target) = self.pick_target_for(
            ctx,
            type_name,
            payload_version,
            response_version,
            routing_key,
        )?;
        Ok((kind, choose_plain(target)))
    }

    /// Whether the `(type, payload_version, response_version)` contract is a subscription type.
    /// A version of 0 reads as 1. False for an unknown type or a contract no instance serves.
    /// The router reads the contract's flag, so a type served in mode SUBSCRIPTION at one version
    /// and not at another answers per contract.
    pub fn is_subscription_type_for(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
    ) -> bool {
        check_context(ctx);
        let key = ContractKey {
            type_name: type_name.to_string(),
            payload_version: resolve_version(payload_version),
            response_version: resolve_version(response_version),
        };
        let inner = self.inner.lock().unwrap();
        inner.contracts.get(&key).is_some_and(|c| c.subscription)
    }

    /// The contract-aware ring target of a keyed command, or every live instance serving the
    /// `(type, payload_version, response_version)` contract (of every service, for a shared
    /// type). A version of 0 reads as 1. The router reads the reserved headers and calls this
    /// (with the catalogue off, for the implicit `(1, 1)`). Returns [`PickError::UnknownType`]
    /// when no instance serves the contract.
    pub fn pick_target_for(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
        routing_key: &str,
    ) -> Result<(Kind, Target), PickError> {
        let picked = self.pick_contract(
            ctx,
            type_name,
            payload_version,
            response_version,
            routing_key,
        )?;
        Ok((picked.kind, picked.target))
    }

    /// [`Registry::pick_target_for`] with the contract's usage counters, which the router bumps
    /// once the request is routed.
    pub fn pick_contract(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
        routing_key: &str,
    ) -> Result<Picked, PickError> {
        check_context(ctx);
        let key = ContractKey {
            type_name: type_name.to_string(),
            payload_version: resolve_version(payload_version),
            response_version: resolve_version(response_version),
        };
        let mut inner = self.inner.lock().unwrap();
        let Inner {
            contracts,
            instances,
            ..
        } = &mut *inner;
        let contract = contracts.get_mut(&key).ok_or(PickError::UnknownType)?;
        let kind = contract.kind;
        let usage = contract.usage.clone();
        if !contract.shared && kind == Kind::Command && !routing_key.is_empty() {
            let service = contract.first_service();
            let id = ring_instance(&service, routing_key, &contract.ring)
                .ok_or(PickError::UnknownType)?;
            return Ok(Picked {
                kind,
                target: Target::Keyed(id),
                usage,
            });
        }
        let candidates = contract_candidates(contract, instances);
        if candidates.is_empty() {
            return Err(PickError::UnknownType);
        }
        let (candidates, rotation) = candidates_pool(candidates, &mut contract.rr);
        Ok(Picked {
            kind,
            target: Target::Candidates {
                candidates,
                rotation,
            },
            usage,
        })
    }

    /// Counts one request routed to the live contract `key` at `now`; nothing when it is not
    /// live. Takes the lock: the router counts through the [`Usage`] of its pick instead.
    pub fn record_routed(&self, key: &ContractKey, now: SystemTime) {
        let usage = self
            .inner
            .lock()
            .unwrap()
            .contracts
            .get(key)
            .map(|c| c.usage.clone());
        if let Some(usage) = usage {
            usage.record(now);
        }
    }

    /// Every live instance serving the `(type, payload_version, response_version)` contract,
    /// sorted by service then instance id, the contract's kind and its subscription flag. A
    /// version of 0 reads as 1.
    pub fn scatter_targets_for(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
    ) -> Result<ScatterPool, PickError> {
        check_context(ctx);
        let key = ContractKey {
            type_name: type_name.to_string(),
            payload_version: resolve_version(payload_version),
            response_version: resolve_version(response_version),
        };
        let inner = self.inner.lock().unwrap();
        let contract = inner.contracts.get(&key).ok_or(PickError::UnknownType)?;
        let mut targets: Vec<ScatterTarget> = contract
            .instances
            .iter()
            .map(|(id, service)| ScatterTarget {
                id: id.clone(),
                service: service.clone(),
            })
            .collect();
        targets.sort_by(|a, b| a.service.cmp(&b.service).then(a.id.cmp(&b.id)));
        if targets.is_empty() {
            return Err(PickError::UnknownType);
        }
        Ok(ScatterPool {
            kind: contract.kind,
            subscription: contract.subscription,
            targets,
            usage: contract.usage.clone(),
        })
    }

    /// The candidates of a streaming query on a contract: every live instance serving the
    /// `(type, payload_version, response_version)` contract, sorted by id, with the contract's
    /// rotation counter, kind and subscription flag. A version of 0 reads as 1.
    pub fn stream_candidates_for(
        &self,
        ctx: &ContextId,
        type_name: &str,
        payload_version: u32,
        response_version: u32,
    ) -> Result<StreamPool, PickError> {
        check_context(ctx);
        let key = ContractKey {
            type_name: type_name.to_string(),
            payload_version: resolve_version(payload_version),
            response_version: resolve_version(response_version),
        };
        let mut inner = self.inner.lock().unwrap();
        let Inner {
            contracts,
            instances,
            ..
        } = &mut *inner;
        let contract = contracts.get_mut(&key).ok_or(PickError::UnknownType)?;
        let candidates = contract_candidates(contract, instances);
        if candidates.is_empty() {
            return Err(PickError::UnknownType);
        }
        let (candidates, rotation) = candidates_pool(candidates, &mut contract.rr);
        Ok(StreamPool {
            kind: contract.kind,
            subscription: contract.subscription,
            candidates,
            rotation,
            usage: contract.usage.clone(),
        })
    }

    /// The placement an instance registered with (the sender's tags, for tag matching).
    pub fn placement_of(&self, ctx: &ContextId, instance_id: &str) -> Option<Placement> {
        check_context(ctx);
        let inner = self.inner.lock().unwrap();
        inner
            .instances
            .get(instance_id)
            .map(|e| e.placement.clone())
    }

    /// Drops each service's ownership of a type it has had no live instance for longer than
    /// `owner_grace`, and the types left without an owner. Returns the number of types dropped.
    pub fn sweep(&self, now: Instant) -> usize {
        let grace = self.owner_grace;
        let mut inner = self.inner.lock().unwrap();
        let before = inner.types.len();
        inner.types.retain(|_, o| {
            o.services.retain(|_, h| match h.orphaned_at {
                Some(at) if h.holders == 0 => now.saturating_duration_since(at) <= grace,
                _ => true,
            });
            !o.services.is_empty()
        });
        before - inner.types.len()
    }

    /// Whether `type_name` has an owner: a service registered it and has a live instance, or
    /// lost its last one less than `owner_grace` ago (the types a metric label may name).
    pub fn has_owner(&self, ctx: &ContextId, type_name: &str) -> bool {
        check_context(ctx);
        self.inner.lock().unwrap().types.contains_key(type_name)
    }

    /// True when a live instance of an owner of `type_name` lists the type. Unlike
    /// [`Registry::has_owner`], a type kept through its owner's grace (no instance left) has no
    /// live handler.
    pub fn has_live_handler(&self, ctx: &ContextId, type_name: &str) -> bool {
        check_context(ctx);
        let inner = self.inner.lock().unwrap();
        let Some(owner) = inner.types.get(type_name) else {
            return false;
        };
        owner
            .live_services()
            .filter_map(|s| inner.services.get(s))
            .flat_map(|svc| svc.instances.iter())
            .any(|id| {
                inner
                    .instances
                    .get(id)
                    .is_some_and(|e| e.types.iter().any(|(t, _)| t == type_name))
            })
    }

    pub fn service_of(&self, ctx: &ContextId, instance_id: &str) -> Option<String> {
        check_context(ctx);
        let inner = self.inner.lock().unwrap();
        inner.instances.get(instance_id).map(|e| e.service.clone())
    }

    /// Read-only view of instances, their types by kind and type ownership state.
    pub fn topology(&self, now: Instant) -> RegistryTopology {
        // Collect under the lock (the routing path shares it); sort after releasing it.
        let inner = self.inner.lock().unwrap();
        let mut instances: HashMap<String, InstanceTypes> = inner
            .instances
            .iter()
            .map(|(id, e)| {
                let of_kind = |k: Kind| -> Vec<String> {
                    e.types
                        .iter()
                        .filter(|(_, tk)| *tk == k)
                        .map(|(t, _)| t.clone())
                        .collect()
                };
                (
                    id.clone(),
                    InstanceTypes {
                        service: e.service.clone(),
                        command_types: of_kind(Kind::Command),
                        query_types: of_kind(Kind::Query),
                        shared_query_types: e.shared.clone(),
                        load_factor: e.placement.load_factor,
                        tags: e.placement.tags.clone(),
                    },
                )
            })
            .collect();
        // The contract map is sorted by type, then versions: one pass groups it by type.
        let mut contracts: HashMap<&str, Vec<ContractVersions>> = HashMap::new();
        for (key, c) in &inner.contracts {
            contracts
                .entry(key.type_name.as_str())
                .or_default()
                .push(ContractVersions {
                    payload_version: key.payload_version,
                    response_version: key.response_version,
                    live_instances: c.instances.len() as u32,
                });
        }
        let mut types: Vec<TypeInfo> = inner
            .types
            .iter()
            .map(|(name, o)| TypeInfo {
                type_name: name.clone(),
                kind: o.kind,
                owner_services: o.services.keys().cloned().collect(),
                shared: o.shared,
                live_instances: o.holders() as u32,
                orphaned_for: o
                    .orphaned_since()
                    .map(|at| now.saturating_duration_since(at)),
                contracts: contracts.remove(name.as_str()).unwrap_or_default(),
            })
            .collect();
        drop(inner);
        for it in instances.values_mut() {
            it.command_types.sort();
            it.query_types.sort();
            it.shared_query_types.sort();
        }
        types.sort_by(|a, b| a.type_name.cmp(&b.type_name));
        RegistryTopology { instances, types }
    }

    /// Per-service counts for metrics, sorted by service name.
    pub fn snapshot(&self) -> RegistrySnapshot {
        let inner = self.inner.lock().unwrap();
        let mut by_service: BTreeMap<&str, ServiceSnapshot> = BTreeMap::new();
        for (name, svc) in &inner.services {
            by_service.insert(
                name,
                ServiceSnapshot {
                    service: name.clone(),
                    instances: svc.instances.len(),
                    command_types: 0,
                    query_types: 0,
                },
            );
        }
        for owner in inner.types.values() {
            for service in owner.services.keys() {
                if let Some(s) = by_service.get_mut(service.as_str()) {
                    match owner.kind {
                        Kind::Command => s.command_types += 1,
                        Kind::Query => s.query_types += 1,
                    }
                }
            }
        }
        RegistrySnapshot {
            services: by_service.into_values().collect(),
        }
    }

    /// Every live command and query contract, sorted by type, then payload version, then response
    /// version. The catalogue API reads this snapshot; a contract with no instance is stripped.
    /// The hashes are computed after the registry lock is released.
    pub fn catalog(&self) -> Vec<Contract> {
        self.catalog_unhashed()
            .into_iter()
            .map(with_hashes)
            .collect()
    }

    /// [`Registry::catalog`] without the schema hashes (empty strings), for readers that hash
    /// outside the lock themselves, such as the gRPC `Catalog` service.
    pub fn catalog_unhashed(&self) -> Vec<Contract> {
        let inner = self.inner.lock().unwrap();
        inner
            .contracts
            .iter()
            .map(|(key, c)| snapshot_of(key, c))
            .collect()
    }

    /// The number of live contracts per type, without copying any schema: which types the
    /// catalogue can show.
    pub fn contract_counts(&self) -> HashMap<String, u32> {
        let inner = self.inner.lock().unwrap();
        let mut counts: HashMap<String, u32> = HashMap::new();
        for key in inner.contracts.keys() {
            *counts.entry(key.type_name.clone()).or_default() += 1;
        }
        counts
    }

    /// The recent schema conflicts, newest first (at most [`MAX_CONFLICTS`]).
    pub fn conflicts(&self) -> Vec<SchemaConflict> {
        let inner = self.inner.lock().unwrap();
        inner.conflicts.iter().rev().cloned().collect()
    }

    /// Every live contract of `type_name`, sorted by versions, hashes empty: a range over the
    /// sorted map, so no other type's schema is copied.
    pub fn contracts_of(&self, type_name: &str) -> Vec<Contract> {
        let lowest = ContractKey {
            type_name: type_name.to_string(),
            payload_version: 0,
            response_version: 0,
        };
        let inner = self.inner.lock().unwrap();
        inner
            .contracts
            .range(lowest..)
            .take_while(|(key, _)| key.type_name == type_name)
            .map(|(key, c)| snapshot_of(key, c))
            .collect()
    }

    /// [`Registry::contracts_of`] with the schema hashes, computed after the lock is released.
    pub fn catalog_of(&self, type_name: &str) -> Vec<Contract> {
        self.contracts_of(type_name)
            .into_iter()
            .map(with_hashes)
            .collect()
    }

    /// For each of `contracts` and of `events`, whether it is live on this hub with the same
    /// documents (a version of 0 reads as 1), read under one lock: those need no compatibility
    /// check.
    pub fn live_with_same_documents<'a>(
        &self,
        contracts: impl Iterator<Item = &'a RegisteredContract>,
        events: impl Iterator<Item = &'a RegisteredEvent>,
    ) -> (Vec<bool>, Vec<bool>) {
        let inner = self.inner.lock().unwrap();
        let contracts = contracts
            .map(|c| {
                let key = ContractKey {
                    type_name: c.key.type_name.clone(),
                    payload_version: resolve_version(c.key.payload_version),
                    response_version: resolve_version(c.key.response_version),
                };
                inner.contracts.get(&key).is_some_and(|live| {
                    live.payload_schema == c.payload_schema
                        && live.response_schema == c.response_schema
                })
            })
            .collect();
        let events = events
            .map(|e| {
                let key = EventKey {
                    type_name: e.key.type_name.clone(),
                    payload_version: resolve_version(e.key.payload_version),
                };
                inner
                    .events
                    .get(&key)
                    .is_some_and(|live| live.payload_schema == e.payload_schema)
            })
            .collect();
        (contracts, events)
    }

    /// Which of `contracts` and `events` are live now, under one lock.
    pub fn live_keys(
        &self,
        contracts: &[ContractKey],
        events: &[EventKey],
    ) -> (Vec<bool>, Vec<bool>) {
        let inner = self.inner.lock().unwrap();
        (
            contracts
                .iter()
                .map(|k| inner.contracts.contains_key(k))
                .collect(),
            events
                .iter()
                .map(|k| inner.events.contains_key(k))
                .collect(),
        )
    }

    /// Whether an instance other than `instance` serves the live contract `key`.
    pub fn served_by_others(&self, key: &ContractKey, instance: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .contracts
            .get(key)
            .is_some_and(|c| c.instances.keys().any(|i| i != instance))
    }

    /// Whether an instance other than `instance` consumes the live event contract `key`.
    pub fn consumed_by_others(&self, key: &EventKey, instance: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .events
            .get(key)
            .is_some_and(|e| e.instances.keys().any(|i| i != instance))
    }

    /// The service of `instance_id` and the contracts and event contracts it registered now, with
    /// their documents (shared, not copied); `None` when it is not registered.
    pub fn registration_of(
        &self,
        ctx: &ContextId,
        instance_id: &str,
    ) -> Option<(String, Vec<RegisteredContract>, Vec<RegisteredEvent>)> {
        check_context(ctx);
        let inner = self.inner.lock().unwrap();
        let entry = inner.instances.get(instance_id)?;
        let contracts = entry
            .contracts
            .iter()
            .filter_map(|key| {
                let c = inner.contracts.get(key)?;
                Some(RegisteredContract {
                    key: key.clone(),
                    kind: c.kind,
                    shared: c.shared,
                    subscription: c.subscription,
                    payload_schema: Arc::clone(&c.payload_schema),
                    response_schema: Arc::clone(&c.response_schema),
                    schema_override: c.schema_override,
                })
            })
            .collect();
        let events = entry
            .events
            .iter()
            .filter_map(|key| {
                let e = inner.events.get(key)?;
                Some(RegisteredEvent {
                    key: key.clone(),
                    payload_schema: Arc::clone(&e.payload_schema),
                    schema_override: e.schema_override,
                })
            })
            .collect();
        Some((entry.service.clone(), contracts, events))
    }

    /// The live contract with exactly this key, without the schema hashes (empty strings): one
    /// map lookup under the lock, nothing else is copied.
    pub fn contract(&self, key: &ContractKey) -> Option<Contract> {
        let inner = self.inner.lock().unwrap();
        inner.contracts.get(key).map(|c| snapshot_of(key, c))
    }

    /// Why a contract-aware pick found no instance, read under one lock: the
    /// `(payload_version, response_version)` of every live contract of `type_name`, sorted, and
    /// the name-only error of the type. Contracts are stripped when their last instance leaves,
    /// while the type's owner stays through `owner_grace`, so the error is
    /// [`PickError::NoLiveInstance`] naming the owner then, and [`PickError::UnknownType`] for a
    /// type nobody owns. No schema is cloned.
    pub fn unserved(&self, ctx: &ContextId, type_name: &str) -> (Vec<(u32, u32)>, PickError) {
        check_context(ctx);
        let inner = self.inner.lock().unwrap();
        let lowest = ContractKey {
            type_name: type_name.to_string(),
            payload_version: 0,
            response_version: 0,
        };
        let live = inner
            .contracts
            .range(lowest..)
            .take_while(|(key, _)| key.type_name == type_name)
            .map(|(key, _)| (key.payload_version, key.response_version))
            .collect();
        let error = inner
            .types
            .get(type_name)
            .map_or(PickError::UnknownType, Owner::no_live_instance);
        (live, error)
    }

    /// Every live event contract, sorted by type, then payload version. The catalogue API reads
    /// this snapshot; an event with no consumer is stripped.
    pub fn events(&self) -> Vec<EventEntry> {
        let events = {
            let inner = self.inner.lock().unwrap();
            inner
                .events
                .iter()
                .map(|(key, e)| event_snapshot(key, e))
                .collect()
        };
        with_event_hashes(events)
    }

    /// Every live event contract, sorted by type, then payload version, without the schema hashes
    /// (empty strings): for readers that hash outside, such as the gRPC `Catalog` service.
    pub fn events_unhashed(&self) -> Vec<EventEntry> {
        let inner = self.inner.lock().unwrap();
        inner
            .events
            .iter()
            .map(|(key, e)| event_snapshot(key, e))
            .collect()
    }

    /// The live event contract with exactly this key, without the schema hash (an empty string).
    pub fn event(&self, key: &EventKey) -> Option<EventEntry> {
        let inner = self.inner.lock().unwrap();
        inner.events.get(key).map(|e| event_snapshot(key, e))
    }

    /// The live event contracts of `type_name`, sorted by version: a range over the sorted map.
    pub fn events_of(&self, type_name: &str) -> Vec<EventEntry> {
        let lowest = EventKey {
            type_name: type_name.to_string(),
            payload_version: 0,
        };
        let events = {
            let inner = self.inner.lock().unwrap();
            inner
                .events
                .range(lowest..)
                .take_while(|(key, _)| key.type_name == type_name)
                .map(|(key, e)| event_snapshot(key, e))
                .collect()
        };
        with_event_hashes(events)
    }
}

/// Whether two snapshots of one subject are the same catalogue entry (a contract's usage is not
/// a change).
fn same_subject(was: &Subject, now: &Subject) -> bool {
    match (was, now) {
        (Subject::Contract(was), Subject::Contract(now)) => was.same_entry(now),
        (was, now) => was == now,
    }
}

/// A copy of the contract `c` under `key`, its hashes left empty.
fn snapshot_of(key: &ContractKey, c: &ContractEntry) -> Contract {
    let (requests_routed, last_routed_at) = c.usage.read();
    Contract {
        key: key.clone(),
        kind: match c.kind {
            Kind::Command => ContractKind::Command,
            Kind::Query => ContractKind::Query,
        },
        payload_schema: Arc::clone(&c.payload_schema),
        response_schema: Arc::clone(&c.response_schema),
        payload_hash: String::new(),
        response_hash: String::new(),
        shared: c.shared,
        subscription: c.subscription,
        schema_override: c.schema_override,
        services: c.instances.values().cloned().collect(),
        instances: c.instances.keys().cloned().collect(),
        requests_routed,
        last_routed_at,
    }
}

fn event_snapshot(key: &EventKey, e: &EventRecord) -> EventEntry {
    EventEntry {
        key: key.clone(),
        payload_schema: Arc::clone(&e.payload_schema),
        payload_hash: String::new(),
        schema_override: e.schema_override,
        services: e.instances.values().cloned().collect(),
        instances: e.instances.keys().cloned().collect(),
    }
}

fn with_event_hashes(mut events: Vec<EventEntry>) -> Vec<EventEntry> {
    for event in &mut events {
        event.payload_hash = schema_hash(&event.payload_schema);
    }
    events
}

fn with_hashes(mut contract: Contract) -> Contract {
    contract.payload_hash = schema_hash(&contract.payload_schema);
    contract.response_hash = schema_hash(&contract.response_schema);
    contract
}

/// The instances serving `contract` (a contract's instance set is exact: an instance registered
/// the contract or it did not), each with its placement.
fn contract_candidates(
    contract: &ContractEntry,
    instances: &HashMap<InstanceId, InstanceEntry>,
) -> Vec<Candidate> {
    contract
        .instances
        .keys()
        .filter_map(|id| {
            let entry = instances.get(id)?;
            Some(Candidate {
                id: id.clone(),
                load_factor: entry.placement.load_factor,
                tags: entry.placement.tags.clone(),
            })
        })
        .collect()
}

/// The ring instance of a keyed command: `{service}:{routing_key}` hashed over `ring`. `None`
/// when the ring holds no live instance.
fn ring_instance(service: &str, routing_key: &str, ring: &Ring) -> Option<InstanceId> {
    let hash = xxh64(format!("{service}:{routing_key}").as_bytes(), 0);
    ring.lookup(hash).cloned()
}

/// Reads and advances a round-robin counter, returning the value before the advance.
fn take_rotation(rr: &mut usize) -> usize {
    let rotation = *rr;
    *rr = rr.wrapping_add(1);
    rotation
}

/// Sorts the candidates by id and pairs them with a fresh rotation: the unkeyed pool of one type.
fn candidates_pool(mut candidates: Vec<Candidate>, rr: &mut usize) -> (Vec<Candidate>, usize) {
    candidates.sort_by(|a, b| a.id.cmp(&b.id));
    let rotation = take_rotation(rr);
    (candidates, rotation)
}

/// The plain round-robin choice from a target (the ring instance, or one candidate): the choice
/// [`Registry::pick_for`] makes for callers without load information.
fn choose_plain(target: Target) -> InstanceId {
    match target {
        Target::Keyed(id) => id,
        Target::Candidates {
            mut candidates,
            rotation,
        } => {
            let i = rotation % candidates.len();
            candidates.swap_remove(i).id
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static D: std::sync::LazyLock<ContextId> = std::sync::LazyLock::new(ContextId::default);

    fn reg() -> Registry {
        Registry::new(Duration::from_secs(60))
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    fn two_instances(r: &Registry, types: &[&str]) {
        r.register(&D, "a", "svc", &s(types), &[]).unwrap();
        r.register(&D, "b", "svc", &s(types), &[]).unwrap();
    }

    fn placed(load_factor: u32, tags: &[(&str, &str)]) -> Placement {
        Placement {
            load_factor,
            tags: tags
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn vnodes_scale_with_the_load_factor_and_are_clamped() {
        assert_eq!(vnodes_for(0), 128); // 0 reads as 100
        assert_eq!(vnodes_for(100), 128);
        assert_eq!(vnodes_for(50), 64);
        assert_eq!(vnodes_for(300), 384);
        assert_eq!(vnodes_for(1), 8);
        assert_eq!(vnodes_for(5_000), 1024);
    }

    #[test]
    fn weighted_ring_distributes_keys_by_load_factor_within_five_percent() {
        let r = reg();
        r.register_with(&D, "a", "svc", &s(&["t.X"]), &[], placed(100, &[]))
            .unwrap();
        r.register_with(&D, "b", "svc", &s(&["t.X"]), &[], placed(300, &[]))
            .unwrap();
        let n = 20_000;
        let b = (0..n)
            .filter(|i| {
                r.pick_for(&D, "t.X", 1, 1, &format!("order-{i}"))
                    .unwrap()
                    .1
                    == "b"
            })
            .count();
        let share = b as f64 / n as f64;
        assert!(
            (share - 0.75).abs() <= 0.05,
            "b got {share:.3} of the keys, want 0.75"
        );
    }

    #[test]
    fn ring_is_deterministic_whatever_the_registration_order() {
        let one = reg();
        let two = reg();
        for (id, lf) in [("a", 100), ("b", 250), ("c", 40)] {
            one.register_with(&D, id, "svc", &s(&["t.X"]), &[], placed(lf, &[]))
                .unwrap();
        }
        for (id, lf) in [("c", 40), ("a", 100), ("b", 250)] {
            two.register_with(&D, id, "svc", &s(&["t.X"]), &[], placed(lf, &[]))
                .unwrap();
        }
        for i in 0..2_000 {
            let key = format!("k{i}");
            assert_eq!(
                one.pick_for(&D, "t.X", 1, 1, &key).unwrap(),
                two.pick_for(&D, "t.X", 1, 1, &key).unwrap(),
                "{key}"
            );
        }
    }

    #[test]
    fn unkeyed_pick_returns_sorted_candidates_with_placement_and_a_rotation() {
        let r = reg();
        r.register_with(
            &D,
            "b",
            "svc",
            &s(&["t.X"]),
            &[],
            placed(200, &[("zone", "z1")]),
        )
        .unwrap();
        r.register_with(&D, "a", "svc", &s(&["t.X"]), &[], placed(0, &[]))
            .unwrap();
        let (
            kind,
            Target::Candidates {
                candidates,
                rotation,
            },
        ) = r.pick_target_for(&D, "t.X", 1, 1, "").unwrap()
        else {
            panic!("expected candidates");
        };
        assert_eq!(kind, Kind::Command);
        let ids: Vec<_> = candidates.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(candidates[0].load_factor, 100);
        assert_eq!(candidates[1].tags["zone"], "z1");
        let (_, Target::Candidates { rotation: next, .. }) =
            r.pick_target_for(&D, "t.X", 1, 1, "").unwrap()
        else {
            panic!("expected candidates");
        };
        assert_eq!(next, rotation.wrapping_add(1));
        // Keyed commands get one ring target; queries ignore the key.
        assert!(matches!(
            r.pick_target_for(&D, "t.X", 1, 1, "k").unwrap().1,
            Target::Keyed(_)
        ));
        r.register_with(&D, "q", "svc2", &[], &s(&["q.Y"]), placed(100, &[]))
            .unwrap();
        assert!(matches!(
            r.pick_target_for(&D, "q.Y", 1, 1, "k").unwrap().1,
            Target::Candidates { .. }
        ));
        assert_eq!(
            r.placement_of(&D, "b").unwrap(),
            placed(200, &[("zone", "z1")])
        );
    }

    #[test]
    fn topology_reports_load_factor_and_tags() {
        let r = reg();
        r.register_with(&D, "a", "svc", &[], &[], placed(0, &[("zone", "z1")]))
            .unwrap();
        let topo = r.topology(Instant::now());
        assert_eq!(topo.instances["a"].load_factor, 100);
        assert_eq!(topo.instances["a"].tags["zone"], "z1");
    }

    /// A graceful stop re-registers without types: the instance stops drawing new work.
    #[test]
    fn an_instance_registered_without_types_is_no_routing_target() {
        let r = reg();
        two_instances(&r, &["t.Cmd"]);
        r.register(&D, "b", "svc", &[], &[]).unwrap();
        for key in 0..200 {
            let (_, id) = r
                .pick_for(&D, "t.Cmd", 1, 1, &format!("key-{key}"))
                .unwrap();
            assert_eq!(
                id, "a",
                "keyed command {key} went to the stopping instance b"
            );
        }
        let (_, target) = r.pick_target_for(&D, "t.Cmd", 1, 1, "").unwrap();
        let Target::Candidates { candidates, .. } = target else {
            panic!("expected candidates");
        };
        let ids: Vec<&str> = candidates.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["a"]);
        r.register(&D, "a", "svc", &[], &[]).unwrap();
        assert!(
            r.pick_for(&D, "t.Cmd", 1, 1, "").is_err(),
            "no instance left to route to"
        );
    }

    #[test]
    fn pick_unknown_type_is_unknown_type() {
        assert_eq!(
            reg().pick_for(&D, "nope", 1, 1, ""),
            Err(PickError::UnknownType)
        );
    }

    #[test]
    fn command_with_key_is_sticky_across_many_picks() {
        let r = reg();
        two_instances(&r, &["t.X"]);
        let first = r.pick_for(&D, "t.X", 1, 1, "k1").unwrap();
        assert_eq!(first.0, Kind::Command);
        for _ in 0..50 {
            assert_eq!(r.pick_for(&D, "t.X", 1, 1, "k1").unwrap(), first);
        }
    }

    #[test]
    fn command_with_key_distributes_over_keys() {
        let r = reg();
        two_instances(&r, &["t.X"]);
        let mut a = 0;
        let mut b = 0;
        for i in 0..1000 {
            match r
                .pick_for(&D, "t.X", 1, 1, &format!("key-{i}"))
                .unwrap()
                .1
                .as_str()
            {
                "a" => a += 1,
                _ => b += 1,
            }
        }
        assert!(a >= 300 && b >= 300, "a={a} b={b}");
    }

    #[test]
    fn command_without_key_round_robins() {
        let r = reg();
        two_instances(&r, &["t.X"]);
        let ids: Vec<_> = (0..4)
            .map(|_| r.pick_for(&D, "t.X", 1, 1, "").unwrap().1)
            .collect();
        assert_eq!(ids, ["a", "b", "a", "b"]);
    }

    #[test]
    fn query_ignores_routing_key_and_round_robins() {
        let r = reg();
        r.register(&D, "a", "svc", &[], &s(&["q.X"])).unwrap();
        r.register(&D, "b", "svc", &[], &s(&["q.X"])).unwrap();
        let first = r.pick_for(&D, "q.X", 1, 1, "same").unwrap();
        let second = r.pick_for(&D, "q.X", 1, 1, "same").unwrap();
        assert_eq!(first, (Kind::Query, "a".to_string()));
        assert_eq!(second, (Kind::Query, "b".to_string()));
    }

    #[test]
    fn second_service_registering_owned_type_is_rejected_atomically() {
        let r = reg();
        r.register(&D, "a1", "A", &s(&["t.X"]), &[]).unwrap();
        let err = r
            .register(&D, "b1", "B", &s(&["t.X", "t.Y"]), &[])
            .unwrap_err();
        assert_eq!(
            err,
            RegisterError::TypeOwnedByOtherService {
                type_name: "t.X".into(),
                owner: "A".into()
            }
        );
        assert_eq!(r.pick_for(&D, "t.Y", 1, 1, ""), Err(PickError::UnknownType));
        assert_eq!(r.service_of(&D, "b1"), None);
    }

    #[test]
    fn same_service_second_instance_is_allowed() {
        let r = reg();
        r.register(&D, "a1", "A", &s(&["t.X"]), &[]).unwrap();
        r.register(&D, "a2", "A", &s(&["t.X"]), &[]).unwrap();
        assert_eq!(r.snapshot().services[0].instances, 2);
    }

    #[test]
    fn reregister_with_smaller_list_removes_type() {
        let r = reg();
        let now = Instant::now();
        r.register(&D, "a", "A", &s(&["t.X", "t.Y"]), &[]).unwrap();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        assert!(r.pick_for(&D, "t.X", 1, 1, "").is_ok());
        assert_eq!(r.pick_for(&D, "t.Y", 1, 1, ""), Err(PickError::UnknownType));
        assert_eq!(
            r.unserved(&D, "t.Y").1,
            PickError::NoLiveInstance {
                service: "A".into()
            }
        );
        r.sweep(now + Duration::from_secs(61));
        assert_eq!(r.unserved(&D, "t.Y").1, PickError::UnknownType);
        assert!(r.pick_for(&D, "t.X", 1, 1, "").is_ok());
    }

    #[test]
    fn last_instance_leaving_keeps_ownership_during_grace() {
        let r = reg();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        let t0 = Instant::now();
        assert_eq!(r.unregister(&D, "a", t0), Some("A".to_string()));
        let no_live = PickError::NoLiveInstance {
            service: "A".into(),
        };
        assert_eq!(r.pick_for(&D, "t.X", 1, 1, ""), Err(PickError::UnknownType));
        assert_eq!(r.unserved(&D, "t.X").1, no_live);
        assert_eq!(r.sweep(t0 + Duration::from_secs(59)), 0);
        assert_eq!(r.unserved(&D, "t.X").1, no_live);
        assert_eq!(r.sweep(t0 + Duration::from_secs(61)), 1);
        assert_eq!(r.unserved(&D, "t.X").1, PickError::UnknownType);
    }

    /// A type kept through its owner's grace has an owner but no live handler.
    #[test]
    fn a_live_handler_is_a_live_instance_listing_the_type() {
        let r = reg();
        assert!(!r.has_live_handler(&D, "t.X"));
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        assert!(r.has_live_handler(&D, "t.X"));
        assert!(!r.has_live_handler(&D, "t.Y"));
        r.unregister(&D, "a", Instant::now());
        assert!(r.has_owner(&D, "t.X"), "kept through the grace");
        assert!(!r.has_live_handler(&D, "t.X"));
        // An instance of the owner that does not list the type is no handler of it.
        r.register(&D, "b", "A", &s(&["t.Z"]), &[]).unwrap();
        assert!(!r.has_live_handler(&D, "t.X"));
        r.register(&D, "c", "A", &s(&["t.X", "t.Z"]), &[]).unwrap();
        assert!(r.has_live_handler(&D, "t.X"));
    }

    #[test]
    fn instance_rejoining_within_grace_restores_routing() {
        let r = reg();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        let t0 = Instant::now();
        r.unregister(&D, "a", t0);
        r.register(&D, "a2", "A", &s(&["t.X"]), &[]).unwrap();
        assert_eq!(r.sweep(t0 + Duration::from_secs(61)), 0);
        assert_eq!(r.pick_for(&D, "t.X", 1, 1, "").unwrap().1, "a2");
    }

    #[test]
    fn removing_one_instance_moves_only_its_keys() {
        let r = reg();
        for id in ["a", "b", "c"] {
            r.register(&D, id, "svc", &s(&["t.X"]), &[]).unwrap();
        }
        let keys: Vec<String> = (0..1000).map(|i| format!("k{i}")).collect();
        let before: Vec<_> = keys
            .iter()
            .map(|k| r.pick_for(&D, "t.X", 1, 1, k).unwrap().1)
            .collect();
        r.unregister(&D, "c", Instant::now());
        for (k, was) in keys.iter().zip(before) {
            let now = r.pick_for(&D, "t.X", 1, 1, k).unwrap().1;
            if was != "c" {
                assert_eq!(now, was, "key {k} moved");
            } else {
                assert_ne!(now, "c");
            }
        }
    }

    #[test]
    fn topology_lists_instance_types_by_kind_sorted() {
        let r = reg();
        r.register(&D, "a", "svc", &s(&["b.X", "a.Y"]), &s(&["q.Z"]))
            .unwrap();
        let topo = r.topology(Instant::now());
        let it = &topo.instances["a"];
        assert_eq!(it.service, "svc");
        assert_eq!(it.command_types, ["a.Y", "b.X"]);
        assert_eq!(it.query_types, ["q.Z"]);
        let names: Vec<_> = topo.types.iter().map(|t| t.type_name.as_str()).collect();
        assert_eq!(names, ["a.Y", "b.X", "q.Z"]);
    }

    #[test]
    fn topology_reports_live_instances_and_orphaned_age() {
        let r = reg();
        two_instances(&r, &["t.X"]);
        let t0 = Instant::now();
        r.unregister(&D, "a", t0);
        let info = r.topology(t0).types.remove(0);
        assert_eq!((info.live_instances, info.orphaned_for), (1, None));
        r.unregister(&D, "b", t0);
        let now = t0 + Duration::from_secs(5);
        let info = r.topology(now).types.remove(0);
        assert_eq!(info.live_instances, 0);
        assert_eq!(info.orphaned_for, Some(now - t0));
        assert_eq!(info.kind, Kind::Command);
        assert_eq!(info.owner_services, ["svc"]);
    }

    #[test]
    fn topology_keeps_orphaned_type_past_grace_until_sweep() {
        let r = reg();
        r.register(&D, "a", "svc", &s(&["t.X"]), &[]).unwrap();
        let t0 = Instant::now();
        r.unregister(&D, "a", t0);
        let late = t0 + Duration::from_secs(120);
        let types = r.topology(late).types;
        assert_eq!(types.len(), 1);
        assert_eq!(types[0].orphaned_for, Some(Duration::from_secs(120)));
        r.sweep(late);
        assert!(r.topology(late).types.is_empty());
    }

    #[test]
    fn register_same_type_under_both_kinds_is_rejected() {
        let r = reg();
        let err = r
            .register(&D, "a", "A", &s(&["t.X"]), &s(&["t.X"]))
            .unwrap_err();
        assert_eq!(
            err,
            RegisterError::DuplicateTypeAcrossKinds {
                type_name: "t.X".into()
            }
        );
        assert_eq!(r.service_of(&D, "a"), None);
        assert!(r.topology(Instant::now()).types.is_empty());
    }

    #[test]
    fn register_kind_conflict_with_owner_is_rejected() {
        let r = reg();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        let err = r.register(&D, "b", "B", &[], &s(&["t.X"])).unwrap_err();
        assert_eq!(
            err,
            RegisterError::KindConflict {
                type_name: "t.X".into(),
                owner: "A".into(),
                owner_kind: Kind::Command
            }
        );
        assert_eq!(err.to_string(), "type t.X is owned as COMMAND by service A");
        assert_eq!(r.service_of(&D, "b"), None);
    }

    #[test]
    fn same_service_reregister_with_other_kind_is_rejected() {
        let r = reg();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        let err = r.register(&D, "a2", "A", &[], &s(&["t.X"])).unwrap_err();
        assert!(matches!(err, RegisterError::KindConflict { .. }));
        assert_eq!(r.service_of(&D, "a2"), None);
    }

    // ------------------------------------------------------------------------------------
    // Shared query types

    /// Registers `id` of `service` with `shared` as shared query types (default placement).
    fn shared(r: &Registry, id: &str, service: &str, shared: &[&str]) -> Result<(), RegisterError> {
        r.register_types(
            &D,
            id,
            service,
            &RegisteredTypes {
                shared_query_types: s(shared),
                ..RegisteredTypes::default()
            },
            Placement::default(),
        )
    }

    fn candidate_ids(r: &Registry, t: &str) -> (Vec<String>, usize) {
        match r.pick_target_for(&D, t, 1, 1, "").unwrap().1 {
            Target::Candidates {
                candidates,
                rotation,
            } => (candidates.into_iter().map(|c| c.id).collect(), rotation),
            Target::Keyed(id) => panic!("keyed target {id}"),
        }
    }

    #[test]
    fn a_shared_query_type_may_be_owned_by_many_services() {
        let r = reg();
        shared(&r, "a1", "A", &["q.Find"]).unwrap();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        shared(&r, "b2", "B", &["q.Find"]).unwrap();
        let info = r.topology(Instant::now()).types.remove(0);
        assert!(info.shared);
        assert_eq!(info.owner_services, ["A", "B"]);
        assert_eq!((info.kind, info.live_instances), (Kind::Query, 3));
        let snap = r.snapshot();
        assert_eq!(
            snap.services
                .iter()
                .map(|s| (s.service.as_str(), s.query_types))
                .collect::<Vec<_>>(),
            [("A", 1), ("B", 1)]
        );
    }

    #[test]
    fn a_point_query_on_a_shared_type_round_robins_over_every_owner() {
        let r = reg();
        shared(&r, "a1", "A", &["q.Find"]).unwrap();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        shared(&r, "b2", "B", &["q.Find"]).unwrap();
        let (ids, first) = candidate_ids(&r, "q.Find");
        assert_eq!(ids, ["a1", "b1", "b2"]);
        let (_, second) = candidate_ids(&r, "q.Find");
        assert_eq!(second, first + 1, "one rotation per shared type");
        let mut hits: BTreeMap<String, usize> = BTreeMap::new();
        for _ in 0..300 {
            *hits
                .entry(r.pick_for(&D, "q.Find", 1, 1, "k").unwrap().1)
                .or_default() += 1;
        }
        assert_eq!(hits.values().collect::<Vec<_>>(), [&100, &100, &100]);
    }

    #[test]
    fn exclusive_and_shared_registrants_of_one_type_conflict_either_way() {
        let r = reg();
        r.register(&D, "a1", "A", &[], &s(&["q.X"])).unwrap();
        let err = shared(&r, "b1", "B", &["q.X", "q.Y"]).unwrap_err();
        assert_eq!(
            err,
            RegisterError::SharingConflict {
                type_name: "q.X".into(),
                owner: "A".into(),
                owner_shared: false,
            }
        );
        assert_eq!(
            err.to_string(),
            "type q.X is registered as an exclusive query type by service A"
        );
        assert_eq!(
            r.pick_for(&D, "q.Y", 1, 1, ""),
            Err(PickError::UnknownType),
            "atomic"
        );
        // The owner's own next instance cannot switch the type to shared either.
        assert!(matches!(
            shared(&r, "a2", "A", &["q.X"]),
            Err(RegisterError::SharingConflict { .. })
        ));

        shared(&r, "c1", "C", &["q.S"]).unwrap();
        let err = r.register(&D, "d1", "D", &[], &s(&["q.S"])).unwrap_err();
        assert_eq!(
            err.to_string(),
            "type q.S is registered as a shared query type by service C"
        );
        assert_eq!(r.service_of(&D, "d1"), None);
    }

    #[test]
    fn a_shared_type_listed_again_in_the_same_register_is_rejected() {
        let r = reg();
        for (commands, queries) in [(s(&["q.X"]), vec![]), (vec![], s(&["q.X"]))] {
            let err = r
                .register_types(
                    &D,
                    "a",
                    "A",
                    &RegisteredTypes {
                        command_types: commands,
                        query_types: queries,
                        shared_query_types: s(&["q.X"]),
                        ..RegisteredTypes::default()
                    },
                    Placement::default(),
                )
                .unwrap_err();
            assert_eq!(
                err,
                RegisterError::SharedAndExclusive {
                    type_name: "q.X".into()
                }
            );
        }
        assert_eq!(r.service_of(&D, "a"), None);
    }

    #[test]
    fn a_shared_query_type_owned_as_a_command_is_a_kind_conflict() {
        let r = reg();
        r.register(&D, "a", "A", &s(&["t.X"]), &[]).unwrap();
        assert!(matches!(
            shared(&r, "b", "B", &["t.X"]),
            Err(RegisterError::KindConflict { .. })
        ));
    }

    #[test]
    fn scatter_targets_are_every_live_instance_of_every_owner() {
        let r = reg();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        shared(&r, "a1", "A", &["q.Find"]).unwrap();
        shared(&r, "b2", "B", &["q.Find"]).unwrap();
        r.register(&D, "x1", "X", &s(&["c.Do"]), &s(&["q.Own"]))
            .unwrap();
        r.register(&D, "x2", "X", &s(&["c.Do"]), &s(&["q.Own"]))
            .unwrap();
        let ScatterPool { kind, targets, .. } = r.scatter_targets_for(&D, "q.Find", 1, 1).unwrap();
        assert_eq!(kind, Kind::Query);
        let got: Vec<(&str, &str)> = targets
            .iter()
            .map(|t| (t.service.as_str(), t.id.as_str()))
            .collect();
        assert_eq!(got, [("A", "a1"), ("B", "b1"), ("B", "b2")]);
        // An exclusive type: every instance of its owner.
        let targets = r.scatter_targets_for(&D, "q.Own", 1, 1).unwrap().targets;
        assert_eq!(targets.len(), 2);
        // A command reports its kind; the router rejects the mode.
        assert_eq!(
            r.scatter_targets_for(&D, "c.Do", 1, 1).unwrap().kind,
            Kind::Command
        );
        assert_eq!(
            r.scatter_targets_for(&D, "q.Nope", 1, 1).unwrap_err(),
            PickError::UnknownType
        );
        // An instance without types (stopping) is no target.
        r.register(&D, "b2", "B", &[], &[]).unwrap();
        assert_eq!(
            r.scatter_targets_for(&D, "q.Find", 1, 1)
                .unwrap()
                .targets
                .len(),
            2
        );
    }

    /// A rolling deploy of B adds the shared "q.New": b1 (old) does not list it, b2 does. A
    /// gather, a stream and a point query all go to b2 only (b1 would answer NO_HANDLER).
    #[test]
    fn scatter_targets_are_only_the_instances_that_list_the_type() {
        let r = reg();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        shared(&r, "b2", "B", &["q.Find", "q.New"]).unwrap();
        let targets = r.scatter_targets_for(&D, "q.New", 1, 1).unwrap().targets;
        let ids: Vec<&str> = targets.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, ["b2"]);
        assert_eq!(
            r.scatter_targets_for(&D, "q.Find", 1, 1)
                .unwrap()
                .targets
                .len(),
            2
        );
        assert_eq!(candidate_ids(&r, "q.New").0, ["b2"]);
        // An exclusive type: the same rule.
        r.register(&D, "x1", "X", &[], &s(&["q.Own"])).unwrap();
        r.register(&D, "x2", "X", &[], &s(&["q.Own", "q.Other"]))
            .unwrap();
        assert_eq!(
            r.scatter_targets_for(&D, "q.Own", 1, 1)
                .unwrap()
                .targets
                .len(),
            2
        );
        assert_eq!(
            r.scatter_targets_for(&D, "q.Other", 1, 1)
                .unwrap()
                .targets
                .len(),
            1
        );
    }

    /// A streaming query goes to one instance chosen like a point query, but only among the
    /// instances that list the type.
    #[test]
    fn stream_candidates_are_the_instances_that_list_the_type_with_one_rotation_per_type() {
        let r = reg();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        shared(&r, "a1", "A", &["q.Find"]).unwrap();
        shared(&r, "b2", "B", &["q.Find", "q.New"]).unwrap();
        r.register_with(
            &D,
            "x1",
            "X",
            &s(&["c.Do"]),
            &s(&["q.Own"]),
            placed(300, &[]),
        )
        .unwrap();
        r.register(&D, "x2", "X", &[], &s(&["q.Own", "q.Other"]))
            .unwrap();
        let pool = r.stream_candidates_for(&D, "q.Find", 1, 1).unwrap();
        assert_eq!(pool.kind, Kind::Query);
        let ids: Vec<&str> = pool.candidates.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["a1", "b1", "b2"], "every owner, sorted by id");
        let (first, second) = (
            pool.rotation,
            r.stream_candidates_for(&D, "q.Find", 1, 1)
                .unwrap()
                .rotation,
        );
        assert_eq!(second, first + 1, "one rotation per shared type");
        // A rolling deploy: only b2 lists q.New.
        let ids: Vec<String> = r
            .stream_candidates_for(&D, "q.New", 1, 1)
            .unwrap()
            .candidates
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(ids, ["b2"]);
        // An exclusive type: the owner's instances that list it, with the placement.
        let pool = r.stream_candidates_for(&D, "q.Own", 1, 1).unwrap();
        assert_eq!(pool.candidates.len(), 2);
        assert_eq!(pool.candidates[0].load_factor, 300);
        assert_eq!(
            r.stream_candidates_for(&D, "q.Other", 1, 1)
                .unwrap()
                .candidates
                .len(),
            1
        );
        let (first, second) = (
            r.stream_candidates_for(&D, "q.Own", 1, 1).unwrap().rotation,
            r.stream_candidates_for(&D, "q.Own", 1, 1).unwrap().rotation,
        );
        assert_eq!(
            second,
            first + 1,
            "an exclusive type uses its service's rotation"
        );
        // A command reports its kind; the router rejects the mode.
        assert_eq!(
            r.stream_candidates_for(&D, "c.Do", 1, 1).unwrap().kind,
            Kind::Command
        );
        assert_eq!(
            r.stream_candidates_for(&D, "q.Nope", 1, 1).unwrap_err(),
            PickError::UnknownType
        );
        // An instance without types (stopping) is no candidate; an owner without one is
        // "no live instance".
        r.register(&D, "x1", "X", &[], &[]).unwrap();
        r.register(&D, "x2", "X", &[], &[]).unwrap();
        assert_eq!(
            r.stream_candidates_for(&D, "q.Own", 1, 1).unwrap_err(),
            PickError::UnknownType
        );
        assert_eq!(
            r.unserved(&D, "q.Own").1,
            PickError::NoLiveInstance {
                service: "X".into()
            }
        );
    }

    #[test]
    fn a_shared_type_stays_owned_while_any_owner_is_live_and_each_owner_has_its_own_grace() {
        let r = reg();
        shared(&r, "a1", "A", &["q.Find"]).unwrap();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        let t0 = Instant::now();
        r.unregister(&D, "a1", t0);
        let info = r.topology(t0).types.remove(0);
        assert_eq!(info.orphaned_for, None, "B still serves it");
        assert_eq!(info.owner_services, ["A", "B"], "A within its grace");
        assert_eq!(r.sweep(t0 + Duration::from_secs(61)), 0, "the type stays");
        let info = r.topology(t0).types.remove(0);
        assert_eq!(info.owner_services, ["B"], "A's ownership expired");
        assert_eq!(candidate_ids(&r, "q.Find").0, ["b1"]);
        // Now an exclusive registrant still conflicts: B holds the type as shared.
        assert!(r.register(&D, "c1", "C", &[], &s(&["q.Find"])).is_err());
        r.unregister(&D, "b1", t0);
        assert_eq!(
            r.pick_for(&D, "q.Find", 1, 1, ""),
            Err(PickError::UnknownType)
        );
        assert_eq!(
            r.unserved(&D, "q.Find").1,
            PickError::NoLiveInstance {
                service: "B".into()
            }
        );
        assert_eq!(r.sweep(t0 + Duration::from_secs(61)), 1);
        assert_eq!(r.unserved(&D, "q.Find").1, PickError::UnknownType);
    }

    #[test]
    fn topology_lists_shared_query_types_among_the_instance_queries() {
        let r = reg();
        r.register_types(
            &D,
            "a",
            "A",
            &RegisteredTypes {
                command_types: vec![],
                query_types: s(&["q.Own"]),
                shared_query_types: s(&["q.Z", "q.Find"]),
                ..RegisteredTypes::default()
            },
            Placement::default(),
        )
        .unwrap();
        let topo = r.topology(Instant::now());
        let it = &topo.instances["a"];
        assert_eq!(it.query_types, ["q.Find", "q.Own", "q.Z"]);
        assert_eq!(it.shared_query_types, ["q.Find", "q.Z"]);
        let flags: Vec<(&str, bool)> = topo
            .types
            .iter()
            .map(|t| (t.type_name.as_str(), t.shared))
            .collect();
        assert_eq!(flags, [("q.Find", true), ("q.Own", false), ("q.Z", true)]);
    }

    // ------------------------------------------------------------------------------------
    // Subscription types

    /// Registers `id` of `service` with `exclusive` and `shared` query types, `subscriptions`
    /// declared among them.
    fn subs(
        r: &Registry,
        id: &str,
        service: &str,
        exclusive: &[&str],
        shared: &[&str],
        subscriptions: &[&str],
    ) -> Result<(), RegisterError> {
        r.register_types(
            &D,
            id,
            service,
            &RegisteredTypes {
                query_types: s(exclusive),
                shared_query_types: s(shared),
                subscription_query_types: s(subscriptions),
                ..RegisteredTypes::default()
            },
            Placement::default(),
        )
    }

    #[test]
    fn a_subscription_type_must_be_a_query_type_of_the_same_register() {
        let r = reg();
        for (commands, queries) in [(vec![], vec![]), (s(&["q.W"]), vec![])] {
            let err = r
                .register_types(
                    &D,
                    "a",
                    "A",
                    &RegisteredTypes {
                        command_types: commands,
                        query_types: queries,
                        subscription_query_types: s(&["q.W"]),
                        ..RegisteredTypes::default()
                    },
                    Placement::default(),
                )
                .unwrap_err();
            assert_eq!(
                err,
                RegisterError::SubscriptionNotAQuery {
                    type_name: "q.W".into()
                }
            );
            assert_eq!(r.service_of(&D, "a"), None, "nothing changed");
        }
        subs(&r, "a", "A", &["q.W"], &["q.S"], &["q.W", "q.S", "q.W"]).unwrap();
        assert!(r.is_subscription_type_for(&D, "q.W", 1, 1));
        assert!(r.is_subscription_type_for(&D, "q.S", 1, 1));
        assert!(!r.is_subscription_type_for(&D, "q.Nope", 1, 1));
    }

    #[test]
    fn registrants_agree_on_a_subscription_type_as_on_sharing() {
        let r = reg();
        subs(&r, "a1", "A", &[], &["q.W"], &["q.W"]).unwrap();
        shared(&r, "b1", "B", &["q.Find"]).unwrap();
        // Another owner, or another instance of the same one, that disagrees.
        for (id, service) in [("c1", "C"), ("a2", "A")] {
            assert_eq!(
                shared(&r, id, service, &["q.W"]).unwrap_err(),
                RegisterError::SubscriptionConflict {
                    type_name: "q.W".into(),
                    owner: "A".into(),
                    owner_subscription: true,
                }
            );
        }
        assert_eq!(
            subs(&r, "c1", "C", &[], &["q.Find"], &["q.Find"]).unwrap_err(),
            RegisterError::SubscriptionConflict {
                type_name: "q.Find".into(),
                owner: "B".into(),
                owner_subscription: false,
            }
        );
        assert!(!r.is_subscription_type_for(&D, "q.Find", 1, 1));
        // Agreeing registrants are accepted, and a re-register keeps the type.
        subs(&r, "c1", "C", &[], &["q.W"], &["q.W"]).unwrap();
        subs(&r, "a1", "A", &[], &["q.W"], &["q.W"]).unwrap();
        assert!(r.is_subscription_type_for(&D, "q.W", 1, 1));
        assert_eq!(
            r.scatter_targets_for(&D, "q.W", 1, 1)
                .unwrap()
                .targets
                .len(),
            2
        );
    }

    #[test]
    fn a_subscription_type_is_kept_while_owned_and_forgotten_with_its_last_owner() {
        let r = reg();
        subs(&r, "a1", "A", &["q.W"], &[], &["q.W"]).unwrap();
        assert!(r.is_subscription_type_for(&D, "q.W", 1, 1));
        let t0 = Instant::now();
        // An empty Register (a graceful stop) and the last instance leaving keep the owner
        // within its grace, with its declaration: a disagreeing registrant still conflicts. No
        // contract is live meanwhile.
        r.register(&D, "a1", "A", &[], &[]).unwrap();
        assert!(!r.is_subscription_type_for(&D, "q.W", 1, 1));
        r.unregister(&D, "a1", t0);
        assert!(matches!(
            r.register(&D, "a2", "A", &[], &s(&["q.W"])),
            Err(RegisterError::SubscriptionConflict { .. })
        ));
        // Swept: the type is unknown again, and a new registrant chooses.
        assert_eq!(r.sweep(t0 + Duration::from_secs(61)), 1);
        r.register(&D, "a2", "A", &[], &s(&["q.W"])).unwrap();
        assert!(!r.is_subscription_type_for(&D, "q.W", 1, 1));
    }

    #[test]
    fn on_an_exclusive_type_of_another_service_the_ownership_is_reported_first() {
        let r = reg();
        subs(&r, "a1", "A", &["q.W"], &[], &["q.W"]).unwrap();
        for subscriptions in [&[][..], &["q.W"][..]] {
            assert_eq!(
                subs(&r, "b1", "B", &["q.W"], &[], subscriptions).unwrap_err(),
                RegisterError::TypeOwnedByOtherService {
                    type_name: "q.W".into(),
                    owner: "A".into(),
                }
            );
        }
    }

    #[test]
    fn the_pools_carry_the_subscription_flag() {
        let r = reg();
        subs(&r, "a1", "A", &[], &["q.W", "q.Find"], &["q.W"]).unwrap();
        assert!(r.scatter_targets_for(&D, "q.W", 1, 1).unwrap().subscription);
        assert!(
            !r.scatter_targets_for(&D, "q.Find", 1, 1)
                .unwrap()
                .subscription
        );
        assert!(
            r.stream_candidates_for(&D, "q.W", 1, 1)
                .unwrap()
                .subscription
        );
        assert!(
            !r.stream_candidates_for(&D, "q.Find", 1, 1)
                .unwrap()
                .subscription
        );
    }

    // ------------------------------------------------------------------------------------
    // Contracts

    fn contract(t: &str, pv: u32, rv: u32, payload: &str, response: &str) -> RegisteredContract {
        RegisteredContract {
            key: ContractKey {
                type_name: t.to_string(),
                payload_version: pv,
                response_version: rv,
            },
            kind: Kind::Command,
            shared: false,
            subscription: false,
            payload_schema: payload.into(),
            response_schema: response.into(),
            schema_override: false,
        }
    }

    fn reg_contracts(
        r: &Registry,
        id: &str,
        service: &str,
        commands: &[&str],
        contracts: Vec<RegisteredContract>,
        require: bool,
    ) -> Result<(), RegisterError> {
        let mut types = RegisteredTypes {
            command_types: s(commands),
            ..RegisteredTypes::default()
        };
        types.contracts = contracts;
        r.register_contracts(&D, id, service, &types, Placement::default(), require)
    }

    #[test]
    fn unserved_lists_the_live_contracts_of_one_type_only() {
        let r = Registry::new(Duration::from_secs(60));
        reg_contracts(
            &r,
            "a1",
            "A",
            &["orders.Place"],
            vec![contract("orders.Place", 2, 2, "{}", "{}")],
            true,
        )
        .unwrap();
        reg_contracts(
            &r,
            "a2",
            "A",
            &["orders.Place"],
            vec![contract("orders.Place", 1, 1, "{}", "{}")],
            true,
        )
        .unwrap();
        reg_contracts(
            &r,
            "b1",
            "B",
            &["orders.PlaceMore"],
            vec![contract("orders.PlaceMore", 9, 9, "{}", "{}")],
            true,
        )
        .unwrap();
        let (live, _) = r.unserved(&D, "orders.Place");
        assert_eq!(live, [(1, 1), (2, 2)]);
        assert_eq!(
            r.unserved(&D, "orders.Nope"),
            (Vec::new(), PickError::UnknownType)
        );
        let now = Instant::now();
        r.unregister(&D, "a1", now);
        r.unregister(&D, "a2", now);
        assert_eq!(
            r.unserved(&D, "orders.Place"),
            (
                Vec::new(),
                PickError::NoLiveInstance {
                    service: "A".into()
                }
            )
        );
    }

    fn candidate_ids_for(r: &Registry, t: &str, pv: u32, rv: u32) -> Vec<String> {
        match r.pick_target_for(&D, t, pv, rv, "").unwrap().1 {
            Target::Candidates { candidates, .. } => candidates.into_iter().map(|c| c.id).collect(),
            Target::Keyed(id) => panic!("keyed target {id}"),
        }
    }

    #[test]
    fn two_contract_versions_route_to_their_own_instances() {
        let r = reg();
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        reg_contracts(
            &r,
            "b",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                2,
                2,
                r#"{"v":2}"#,
                r#"{"r":2}"#,
            )],
            true,
        )
        .unwrap();

        // Keyed: each contract's ring holds only its own instance.
        let (_, t) = r
            .pick_target_for(&D, "orders.PlaceOrder", 1, 1, "k")
            .unwrap();
        assert_eq!(t, Target::Keyed("a".to_string()));
        let (_, t) = r
            .pick_target_for(&D, "orders.PlaceOrder", 2, 2, "k")
            .unwrap();
        assert_eq!(t, Target::Keyed("b".to_string()));

        // Unkeyed, scatter and stream all filter by the contract.
        assert_eq!(candidate_ids_for(&r, "orders.PlaceOrder", 1, 1), ["a"]);
        assert_eq!(candidate_ids_for(&r, "orders.PlaceOrder", 2, 2), ["b"]);
        let ids: Vec<String> = r
            .scatter_targets_for(&D, "orders.PlaceOrder", 1, 1)
            .unwrap()
            .targets
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert_eq!(ids, ["a"]);
        let pool = r
            .stream_candidates_for(&D, "orders.PlaceOrder", 2, 2)
            .unwrap();
        let ids: Vec<&str> = pool.candidates.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["b"]);

        // A version nobody serves is unknown.
        assert_eq!(
            r.pick_target_for(&D, "orders.PlaceOrder", 3, 3, ""),
            Err(PickError::UnknownType)
        );
    }

    #[test]
    fn a_conflicting_contract_schema_is_refused() {
        let r = reg();
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        let err = reg_contracts(
            &r,
            "b",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":2}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap_err();
        assert_eq!(
            err,
            RegisterError::ContractConflict {
                contract: ConflictingContract::Message(ContractKey {
                    type_name: "orders.PlaceOrder".into(),
                    payload_version: 1,
                    response_version: 1,
                }),
                reason: ContractConflictReason::DifferentSchema,
            }
        );
        assert_eq!(r.service_of(&D, "b"), None, "the refusal is atomic");
        // The same content from a second instance is idempotent, not a conflict.
        reg_contracts(
            &r,
            "c",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        assert_eq!(r.catalog()[0].instances.len(), 2);
    }

    #[test]
    fn a_contract_is_required_or_optional_by_flag() {
        let r = reg();
        let err =
            reg_contracts(&r, "a", "orders", &["orders.PlaceOrder"], vec![], true).unwrap_err();
        assert_eq!(
            err,
            RegisterError::MissingContract {
                type_name: "orders.PlaceOrder".into()
            }
        );
        assert_eq!(r.service_of(&D, "a"), None);

        // With the flag off a type without a contract registers name-only, stored as an implicit
        // (1,1) with empty schemas.
        reg_contracts(&r, "a", "orders", &["orders.PlaceOrder"], vec![], false).unwrap();
        assert!(
            r.pick_for(&D, "orders.PlaceOrder", 1, 1, "k").is_ok(),
            "name-only routing"
        );
        let contract = &r.catalog()[0];
        assert_eq!(
            (contract.key.payload_version, contract.key.response_version),
            (1, 1)
        );
        assert_eq!(&*contract.payload_schema, "");
    }

    #[test]
    fn a_declared_version_of_zero_reads_as_one() {
        let r = reg();
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                0,
                0,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        let versions: Vec<(u32, u32)> = r
            .catalog()
            .iter()
            .map(|c| (c.key.payload_version, c.key.response_version))
            .collect();
        assert_eq!(versions, [(1, 1)], "0 reads as 1, no distinct contract");
        assert!(r.pick_target_for(&D, "orders.PlaceOrder", 1, 1, "").is_ok());
    }

    #[test]
    fn extra_duplicate_and_disagreeing_contracts_are_refused() {
        let r = reg();
        // Extra: a contract for a type this Register does not declare.
        let err = reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract("orders.Other", 1, 1, r#"{"v":1}"#, r#"{"r":1}"#)],
            true,
        )
        .unwrap_err();
        assert_eq!(
            err,
            RegisterError::UnknownContract {
                key: ContractKey {
                    type_name: "orders.Other".into(),
                    payload_version: 1,
                    response_version: 1,
                }
            }
        );

        // Duplicate: two contracts for one type.
        let err = reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![
                contract("orders.PlaceOrder", 1, 1, r#"{"v":1}"#, r#"{"r":1}"#),
                contract("orders.PlaceOrder", 2, 2, r#"{"v":2}"#, r#"{"r":2}"#),
            ],
            true,
        )
        .unwrap_err();
        assert_eq!(
            err,
            RegisterError::ContractConflict {
                contract: ConflictingContract::Message(ContractKey {
                    type_name: "orders.PlaceOrder".into(),
                    payload_version: 2,
                    response_version: 2,
                }),
                reason: ContractConflictReason::Duplicate,
            }
        );

        // Disagreeing: the type is a command, the contract says query.
        let mut c = contract("orders.PlaceOrder", 1, 1, r#"{"v":1}"#, r#"{"r":1}"#);
        c.kind = Kind::Query;
        let err =
            reg_contracts(&r, "a", "orders", &["orders.PlaceOrder"], vec![c], true).unwrap_err();
        assert_eq!(
            err,
            RegisterError::ContractConflict {
                contract: ConflictingContract::Message(ContractKey {
                    type_name: "orders.PlaceOrder".into(),
                    payload_version: 1,
                    response_version: 1,
                }),
                reason: ContractConflictReason::Disagrees,
            }
        );
        assert_eq!(r.service_of(&D, "a"), None);
    }

    #[test]
    fn every_register_error_names_a_contract_as_type_payload_response() {
        let key = |t: &str, p: u32, r: u32| ContractKey {
            type_name: t.into(),
            payload_version: p,
            response_version: r,
        };
        assert_eq!(
            RegisterError::UnknownContract {
                key: key("orders.Other", 2, 3)
            }
            .to_string(),
            "orders.Other (payload 2, response 3) names a type that is not declared as a command or query"
        );
        let conflict = |reason| {
            RegisterError::ContractConflict {
                contract: ConflictingContract::Message(key("orders.Place", 2, 3)),
                reason,
            }
            .to_string()
        };
        assert_eq!(
            conflict(ContractConflictReason::Duplicate),
            "orders.Place (payload 2, response 3) is declared more than once: a type has one contract"
        );
        assert_eq!(
            conflict(ContractConflictReason::Disagrees),
            "orders.Place (payload 2, response 3) disagrees with its declared kind, shared or subscription flag"
        );
        assert_eq!(
            conflict(ContractConflictReason::DifferentSchema),
            "orders.Place (payload 2, response 3) already has a live definition with a different schema; a changed schema needs a new version"
        );
        let event = RegisterError::ContractConflict {
            contract: ConflictingContract::Event(EventKey {
                type_name: "orders.Placed".into(),
                payload_version: 4,
            }),
            reason: ContractConflictReason::Duplicate,
        };
        assert_eq!(
            event.to_string(),
            "event orders.Placed (payload 4) is declared more than once: an event type has one contract"
        );
        assert_eq!(
            RegisterError::MissingContract {
                type_name: "orders.Place".into()
            }
            .to_string(),
            "type orders.Place is declared without a contract; this hub's catalogue requires one contract per handled type (upgrade the library or set SNODRA_SERVER_CATALOG=off)"
        );
    }

    #[test]
    fn a_schema_conflict_is_remembered_without_its_schema_and_the_list_is_bounded() {
        let r = reg();
        let find = |schema: &str| RegisteredContract {
            kind: Kind::Query,
            shared: true,
            ..contract("search.Find", 1, 1, schema, "{}")
        };
        let register_find = |id: &str, service: &str, schema: &str| {
            r.register_contracts(
                &D,
                id,
                service,
                &RegisteredTypes {
                    shared_query_types: s(&["search.Find"]),
                    contracts: vec![find(schema)],
                    ..RegisteredTypes::default()
                },
                Placement::default(),
                true,
            )
        };
        register_find("a1", "orders", r#"{"v":1}"#).unwrap();
        assert!(r.conflicts().is_empty());

        // A refused Register that is not a conflict is not remembered.
        let _ = reg_contracts(&r, "x", "orders", &["orders.Place"], vec![], true);
        assert!(r.conflicts().is_empty());

        for n in 0..25 {
            let err = register_find(
                &format!("b{n}"),
                "billing",
                &format!(r#"{{"v":{}}}"#, n + 2),
            )
            .unwrap_err();
            assert_eq!(err.reason(), "schema_conflict");
        }
        let conflicts = r.conflicts();
        assert_eq!(conflicts.len(), MAX_CONFLICTS, "the oldest are dropped");
        assert_eq!(conflicts[0].instance, "b24", "newest first");
        assert_eq!(conflicts[MAX_CONFLICTS - 1].instance, "b5");
        let c = &conflicts[0];
        assert_eq!(c.service, "billing");
        assert_eq!(c.live_services, ["orders"]);
        assert_eq!(
            c.contract,
            ConflictingContract::Message(ContractKey {
                type_name: "search.Find".into(),
                payload_version: 1,
                response_version: 1,
            })
        );
        // The live contract is untouched.
        assert_eq!(&*r.catalog()[0].payload_schema, r#"{"v":1}"#);

        // An event conflict is remembered as an event.
        let ev = |schema: &str| RegisteredEvent {
            key: EventKey {
                type_name: "orders.Placed".into(),
                payload_version: 1,
            },
            payload_schema: schema.into(),
            schema_override: false,
        };
        let register_event = |id: &str, service: &str, schema: &str| {
            r.register_contracts(
                &D,
                id,
                service,
                &RegisteredTypes {
                    events: vec![ev(schema)],
                    ..RegisteredTypes::default()
                },
                Placement::default(),
                true,
            )
        };
        register_event("e1", "audit", "{}").unwrap();
        register_event("e2", "billing", r#"{"a":1}"#).unwrap_err();
        let newest = &r.conflicts()[0];
        assert!(newest.contract.is_event());
        assert_eq!(newest.live_services, ["audit"]);
        assert_eq!(newest.instance, "e2");
    }

    #[test]
    fn a_recorded_conflict_caps_every_client_chosen_name() {
        let r = reg();
        let long = |c: char| c.to_string().repeat(300);
        let (kind_type, event_type) = (format!("t.{}", long('a')), format!("e.{}", long('b')));
        let register = |id: &str, service: &str, schema: &str| {
            let mut find = contract(&kind_type, 1, 1, schema, "{}");
            find.kind = Kind::Query;
            find.shared = true;
            r.register_contracts(
                &D,
                id,
                service,
                &RegisteredTypes {
                    shared_query_types: vec![kind_type.clone()],
                    contracts: vec![find],
                    events: vec![event(&event_type, 1, schema)],
                    ..RegisteredTypes::default()
                },
                Placement::default(),
                true,
            )
        };
        register("i1", &long('s'), r#"{"v":1}"#).unwrap();
        let err = register(&long('i'), &long('r'), r#"{"v":2}"#).unwrap_err();
        // The refused client is told the whole name.
        assert!(err.to_string().contains(&kind_type), "{err}");

        let c = &r.conflicts()[0];
        let ConflictingContract::Message(key) = &c.contract else {
            panic!("a contract conflict: {c:?}");
        };
        assert_eq!(key.type_name.chars().count(), 128);
        assert!(kind_type.starts_with(&key.type_name));
        assert_eq!(c.service.chars().count(), 128);
        assert_eq!(c.instance.chars().count(), 128);
        assert_eq!(c.live_services[0].chars().count(), 128);

        // An event type is capped the same way.
        let other = |schema: &str| {
            r.register_contracts(
                &D,
                "e2",
                "audit",
                &RegisteredTypes {
                    events: vec![event(&event_type, 1, schema)],
                    ..RegisteredTypes::default()
                },
                Placement::default(),
                true,
            )
        };
        other(r#"{"v":3}"#).unwrap_err();
        let c = &r.conflicts()[0];
        let ConflictingContract::Event(key) = &c.contract else {
            panic!("an event conflict: {c:?}");
        };
        assert_eq!(key.type_name.chars().count(), 128);
    }

    #[test]
    fn only_an_exclusive_command_contract_has_a_ring() {
        let r = reg();
        let mut types = RegisteredTypes {
            command_types: s(&["c.Do"]),
            query_types: s(&["q.Own"]),
            shared_query_types: s(&["q.Find"]),
            ..RegisteredTypes::default()
        };
        types.contracts = vec![
            contract("c.Do", 1, 1, "{}", "{}"),
            RegisteredContract {
                kind: Kind::Query,
                ..contract("q.Own", 1, 1, "{}", "{}")
            },
            RegisteredContract {
                kind: Kind::Query,
                shared: true,
                ..contract("q.Find", 1, 1, "{}", "{}")
            },
        ];
        r.register_contracts(&D, "a", "A", &types, Placement::default(), true)
            .unwrap();
        let inner = r.inner.lock().unwrap();
        let points = |t: &str| {
            let key = ContractKey {
                type_name: t.into(),
                payload_version: 1,
                response_version: 1,
            };
            inner.contracts[&key].ring.points.len()
        };
        assert_eq!(points("c.Do"), vnodes_for(100));
        assert_eq!(points("q.Own"), 0);
        assert_eq!(points("q.Find"), 0);
        drop(inner);
        // A keyed command still finds its instance; a keyed query ignores the key.
        assert_eq!(r.pick_for(&D, "c.Do", 1, 1, "k").unwrap().1, "a");
        assert_eq!(r.pick_for(&D, "q.Own", 1, 1, "k").unwrap().1, "a");
        // Leaving takes the instance off the ring with the contract.
        r.unregister(&D, "a", Instant::now());
        assert!(r.inner.lock().unwrap().contracts.is_empty());
    }

    #[test]
    fn the_contracts_and_events_of_one_type_are_a_range_of_the_catalogue() {
        let r = reg();
        let types =
            |commands: &[&str], contracts: Vec<RegisteredContract>, v: u32| RegisteredTypes {
                command_types: s(commands),
                contracts,
                events: vec![event("orders.Placed", v, "{}")],
                ..RegisteredTypes::default()
            };
        for (id, v) in [("a", 1), ("b", 2)] {
            r.register_contracts(
                &D,
                id,
                "A",
                &types(
                    &["orders.Place", "orders.PlaceAll"],
                    vec![
                        contract("orders.Place", v, 1, "{}", "{}"),
                        contract("orders.PlaceAll", 1, 1, "{}", "{}"),
                    ],
                    v,
                ),
                Placement::default(),
                true,
            )
            .unwrap();
        }
        let one = r.catalog_of("orders.Place");
        let versions: Vec<_> = one.iter().map(|c| c.key.payload_version).collect();
        assert_eq!(
            versions,
            [1, 2],
            "a longer name sharing the prefix is not it"
        );
        assert_eq!(one[0].payload_hash, schema_hash("{}"));
        assert!(r.contracts_of("orders.Place")[0].payload_hash.is_empty());
        assert!(r.catalog_of("orders.Nope").is_empty());
        let events = r.events_of("orders.Placed");
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].payload_hash, schema_hash("{}"));
        assert!(r.events_of("orders.Other").is_empty());
    }

    #[test]
    fn the_last_instance_strips_the_contract_and_the_number_is_reused() {
        let r = reg();
        let c11 = || contract("orders.PlaceOrder", 1, 1, r#"{"v":1}"#, r#"{"r":1}"#);
        reg_contracts(&r, "a", "orders", &["orders.PlaceOrder"], vec![c11()], true).unwrap();
        reg_contracts(&r, "b", "orders", &["orders.PlaceOrder"], vec![c11()], true).unwrap();
        assert_eq!(r.catalog()[0].instances.len(), 2);

        let t0 = Instant::now();
        r.unregister(&D, "a", t0);
        assert_eq!(
            r.catalog()[0].instances.len(),
            1,
            "one instance still serves it"
        );
        r.unregister(&D, "b", t0);
        assert!(
            r.catalog().is_empty(),
            "the last instance stripped the contract"
        );
        assert_eq!(
            r.pick_target_for(&D, "orders.PlaceOrder", 1, 1, ""),
            Err(PickError::UnknownType)
        );

        // The (1,1) number is reusable with different content.
        reg_contracts(
            &r,
            "c",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":9}"#,
                r#"{"r":9}"#,
            )],
            true,
        )
        .unwrap();
        assert_eq!(&*r.catalog()[0].payload_schema, r#"{"v":9}"#);
    }

    #[test]
    fn a_shared_query_contract_serves_every_owner() {
        let r = reg();
        let mut c = contract("search.Find", 1, 1, r#"{"q":1}"#, r#"{"r":1}"#);
        c.kind = Kind::Query;
        c.shared = true;
        r.register_contracts(
            &D,
            "a1",
            "A",
            &RegisteredTypes {
                shared_query_types: s(&["search.Find"]),
                contracts: vec![c.clone()],
                ..RegisteredTypes::default()
            },
            Placement::default(),
            true,
        )
        .unwrap();
        r.register_contracts(
            &D,
            "b1",
            "B",
            &RegisteredTypes {
                shared_query_types: s(&["search.Find"]),
                contracts: vec![c],
                ..RegisteredTypes::default()
            },
            Placement::default(),
            true,
        )
        .unwrap();
        assert_eq!(candidate_ids_for(&r, "search.Find", 1, 1), ["a1", "b1"]);
    }

    #[test]
    fn catalog_lists_contracts_with_kind_schemas_and_instances() {
        let r = reg();
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        let mut q = contract("orders.FindOrder", 1, 2, r#"{"q":1}"#, r#"{"r":2}"#);
        q.kind = Kind::Query;
        r.register_contracts(
            &D,
            "b",
            "orders",
            &RegisteredTypes {
                query_types: s(&["orders.FindOrder"]),
                contracts: vec![q],
                ..RegisteredTypes::default()
            },
            Placement::default(),
            true,
        )
        .unwrap();

        let cat = r.catalog();
        assert_eq!(cat.len(), 2);
        // Sorted by type name: FindOrder before PlaceOrder.
        let query = &cat[0];
        assert_eq!(query.key.type_name, "orders.FindOrder");
        assert_eq!(query.kind, ContractKind::Query);
        assert_eq!(&*query.payload_schema, r#"{"q":1}"#);
        assert_eq!(query.instances, BTreeSet::from(["b".to_string()]));
        let command = &cat[1];
        assert_eq!(command.key.type_name, "orders.PlaceOrder");
        assert_eq!(command.kind, ContractKind::Command);
        assert_eq!(command.services, BTreeSet::from(["orders".to_string()]));
        assert_eq!(command.payload_hash, schema_hash(r#"{"v":1}"#));
    }

    #[test]
    fn one_contract_is_read_by_its_exact_key_and_the_unhashed_snapshot_has_no_hashes() {
        let r = reg();
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![contract(
                "orders.PlaceOrder",
                1,
                1,
                r#"{"v":1}"#,
                r#"{"r":1}"#,
            )],
            true,
        )
        .unwrap();
        let key = |pv, rv| ContractKey {
            type_name: "orders.PlaceOrder".into(),
            payload_version: pv,
            response_version: rv,
        };
        let one = r.contract(&key(1, 1)).expect("live");
        assert_eq!(&*one.payload_schema, r#"{"v":1}"#);
        assert_eq!(one.instances, BTreeSet::from(["a".to_string()]));
        assert!(one.payload_hash.is_empty() && one.response_hash.is_empty());
        assert!(r.contract(&key(2, 1)).is_none());
        assert!(r.contract(&key(1, 2)).is_none());
        let unhashed = r.catalog_unhashed();
        assert_eq!(unhashed, [one]);
        let hashed = r.catalog();
        assert_eq!(hashed[0].payload_hash, schema_hash(r#"{"v":1}"#));
        assert_eq!(hashed[0].response_hash, schema_hash(r#"{"r":1}"#));
    }

    #[test]
    fn subscription_is_reported_only_for_the_contract_version() {
        let r = reg();
        let mut c = contract("q.W", 1, 1, r#"{"q":1}"#, r#"{"r":1}"#);
        c.kind = Kind::Query;
        c.subscription = true;
        r.register_contracts(
            &D,
            "a",
            "A",
            &RegisteredTypes {
                query_types: s(&["q.W"]),
                subscription_query_types: s(&["q.W"]),
                contracts: vec![c],
                ..RegisteredTypes::default()
            },
            Placement::default(),
            true,
        )
        .unwrap();

        assert!(r.is_subscription_type_for(&D, "q.W", 1, 1));
        assert!(r.is_subscription_type_for(&D, "q.W", 1, 1));
        assert!(
            !r.is_subscription_type_for(&D, "q.W", 2, 2),
            "a type subscribed at (1,1) is not reported for (2,2)"
        );
        assert!(r.is_subscription_type_for(&D, "q.W", 0, 0), "0 reads as 1");
        assert!(!r.is_subscription_type_for(&D, "q.Nope", 1, 1));
    }

    #[test]
    fn pick_for_round_robins_over_the_contract_instances() {
        let r = reg();
        let c11 = contract("orders.PlaceOrder", 1, 1, r#"{"v":1}"#, r#"{"r":1}"#);
        reg_contracts(
            &r,
            "a",
            "orders",
            &["orders.PlaceOrder"],
            vec![c11.clone()],
            true,
        )
        .unwrap();
        reg_contracts(&r, "b", "orders", &["orders.PlaceOrder"], vec![c11], true).unwrap();

        // Both instances serve (1,1): the plain choice round-robins over them.
        assert_eq!(
            r.pick_for(&D, "orders.PlaceOrder", 1, 1, "").unwrap(),
            (Kind::Command, "a".to_string())
        );
        assert_eq!(
            r.pick_for(&D, "orders.PlaceOrder", 1, 1, "").unwrap(),
            (Kind::Command, "b".to_string())
        );
        // A keyed command is sticky on the contract's ring.
        let first = r.pick_for(&D, "orders.PlaceOrder", 1, 1, "k").unwrap();
        assert_eq!(
            first,
            r.pick_for(&D, "orders.PlaceOrder", 1, 1, "k").unwrap()
        );
        // A version nobody serves is unknown.
        assert_eq!(
            r.pick_for(&D, "orders.PlaceOrder", 2, 2, ""),
            Err(PickError::UnknownType)
        );
    }

    // ------------------------------------------------------------------------------------
    // Event contracts

    fn event(t: &str, pv: u32, payload: &str) -> RegisteredEvent {
        RegisteredEvent {
            key: EventKey {
                type_name: t.to_string(),
                payload_version: pv,
            },
            payload_schema: payload.into(),
            schema_override: false,
        }
    }

    fn reg_events(
        r: &Registry,
        id: &str,
        service: &str,
        events: Vec<RegisteredEvent>,
    ) -> Result<(), RegisterError> {
        let types = RegisteredTypes {
            events,
            ..RegisteredTypes::default()
        };
        r.register_contracts(&D, id, service, &types, Placement::default(), true)
    }

    /// Usage is counted per live contract (by key, or through the pick's handle), is never a
    /// catalogue change, and goes with the contract: registered again, it starts at 0.
    #[test]
    fn usage_is_per_live_contract_and_not_a_change() {
        let r = reg();
        r.register(&D, "a", "orders", &s(&["t.Cmd"]), &[]).unwrap();
        let key = ContractKey {
            type_name: "t.Cmd".into(),
            payload_version: 1,
            response_version: 1,
        };
        let (_, mut changes) = r.watch_catalog();
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(1_000);
        r.record_routed(&key, at);
        let picked = r.pick_contract(&D, "t.Cmd", 1, 1, "").unwrap();
        picked.usage.record(at + Duration::from_millis(5));
        let contract = r.contract(&key).unwrap();
        assert_eq!(contract.requests_routed, 2);
        assert_eq!(contract.last_routed_at, Some(at + Duration::from_millis(5)));
        // A second instance is a change; the usage alone was not.
        r.register(&D, "b", "orders", &s(&["t.Cmd"]), &[]).unwrap();
        assert!(matches!(
            changes.try_recv(),
            Ok(CatalogChangeEvent::Changed(_))
        ));
        assert!(changes.try_recv().is_err());

        r.unregister(&D, "a", Instant::now());
        r.unregister(&D, "b", Instant::now());
        // A handle kept past the strip counts for a contract that is gone.
        picked.usage.record(at);
        r.record_routed(&key, at);
        r.register(&D, "c", "orders", &s(&["t.Cmd"]), &[]).unwrap();
        let again = r.contract(&key).unwrap();
        assert_eq!((again.requests_routed, again.last_routed_at), (0, None));
    }

    #[test]
    fn an_event_contract_is_registered_listed_and_stripped() {
        let r = reg();
        reg_events(
            &r,
            "a",
            "orders",
            vec![event("orders.OrderPlaced", 2, r#"{"orderId":"string"}"#)],
        )
        .unwrap();
        reg_events(
            &r,
            "b",
            "orders",
            vec![event("orders.OrderPlaced", 2, r#"{"orderId":"string"}"#)],
        )
        .unwrap();
        // Events are catalogued separately from command/query contracts, keyed by (type, version).
        assert!(r.catalog().is_empty());
        let events = r.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].key.type_name, "orders.OrderPlaced");
        assert_eq!(events[0].key.payload_version, 2);
        assert_eq!(&*events[0].payload_schema, r#"{"orderId":"string"}"#);
        assert_eq!(events[0].services, BTreeSet::from(["orders".to_string()]));
        assert_eq!(
            events[0].instances,
            BTreeSet::from(["a".to_string(), "b".to_string()])
        );
        // The last consumer strips it.
        r.unregister(&D, "a", Instant::now());
        assert_eq!(r.events()[0].instances, BTreeSet::from(["b".to_string()]));
        r.unregister(&D, "b", Instant::now());
        assert!(r.events().is_empty());
    }

    #[test]
    fn an_event_version_of_zero_reads_as_one_and_a_conflict_is_refused() {
        let r = reg();
        reg_events(
            &r,
            "a",
            "orders",
            vec![event("orders.OrderPlaced", 0, r#"{"orderId":"string"}"#)],
        )
        .unwrap();
        let versions: Vec<u32> = r.events().iter().map(|e| e.key.payload_version).collect();
        assert_eq!(versions, [1], "0 reads as 1");
        // A different schema for the same live event is refused atomically.
        let err = reg_events(
            &r,
            "b",
            "orders",
            vec![event("orders.OrderPlaced", 1, r#"{"other":1}"#)],
        )
        .unwrap_err();
        assert_eq!(
            err,
            RegisterError::ContractConflict {
                contract: ConflictingContract::Event(EventKey {
                    type_name: "orders.OrderPlaced".into(),
                    payload_version: 1,
                }),
                reason: ContractConflictReason::DifferentSchema,
            }
        );
        assert_eq!(r.service_of(&D, "b"), None);
        // An identical document is idempotent.
        reg_events(
            &r,
            "b",
            "orders",
            vec![event("orders.OrderPlaced", 1, r#"{"orderId":"string"}"#)],
        )
        .unwrap();
        assert_eq!(r.events()[0].instances.len(), 2);
    }

    #[test]
    fn two_event_contracts_for_one_type_in_a_register_are_refused() {
        let r = reg();
        for (second_version, shown) in [(1, 1), (2, 2)] {
            let err = reg_events(
                &r,
                "a",
                "orders",
                vec![
                    event("orders.OrderPlaced", 1, r#"{"orderId":"string"}"#),
                    event(
                        "orders.OrderPlaced",
                        second_version,
                        r#"{"orderId":"string"}"#,
                    ),
                ],
            )
            .unwrap_err();
            assert_eq!(
                err,
                RegisterError::ContractConflict {
                    contract: ConflictingContract::Event(EventKey {
                        type_name: "orders.OrderPlaced".into(),
                        payload_version: shown,
                    }),
                    reason: ContractConflictReason::Duplicate,
                }
            );
            assert_eq!(r.service_of(&D, "a"), None);
            assert!(r.events().is_empty(), "the refusal is atomic");
        }
    }

    #[test]
    fn an_event_shared_by_two_services_outlives_one_consumer() {
        let r = reg();
        let payload = r#"{"orderId":"string"}"#;
        reg_events(
            &r,
            "a",
            "orders",
            vec![event("orders.OrderPlaced", 1, payload)],
        )
        .unwrap();
        reg_events(
            &r,
            "b",
            "billing",
            vec![event("orders.OrderPlaced", 1, payload)],
        )
        .unwrap();
        let events = r.events();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].services,
            BTreeSet::from(["orders".to_string(), "billing".to_string()])
        );
        r.unregister(&D, "a", Instant::now());
        let events = r.events();
        assert_eq!(events.len(), 1, "still listed while one consumer remains");
        assert_eq!(events[0].services, BTreeSet::from(["billing".to_string()]));
        r.unregister(&D, "b", Instant::now());
        assert!(r.events().is_empty(), "stripped with the last consumer");
    }

    #[test]
    fn conflict_messages_name_the_contract_or_event_and_its_versions() {
        let message = RegisterError::ContractConflict {
            contract: ConflictingContract::Message(ContractKey {
                type_name: "orders.PlaceOrder".into(),
                payload_version: 3,
                response_version: 2,
            }),
            reason: ContractConflictReason::Duplicate,
        }
        .to_string();
        assert!(
            message.starts_with("orders.PlaceOrder (payload 3, response 2) "),
            "{message}"
        );
        let event = RegisterError::ContractConflict {
            contract: ConflictingContract::Event(EventKey {
                type_name: "orders.OrderPlaced".into(),
                payload_version: 4,
            }),
            reason: ContractConflictReason::DifferentSchema,
        }
        .to_string();
        assert!(
            event.starts_with("event orders.OrderPlaced (payload 4) "),
            "{event}"
        );
        assert!(!event.contains("response"), "{event}");
    }
}
