//! Schema documents of the live catalogue: canonicalisation, limits, hashes and the view types.
//!
//! A command or query contract is `(type, payload_version, response_version)`; an event contract is
//! `(type, payload_version)`. Each carries one or two JSON Schema documents. The hub never parses a
//! payload: it canonicalises the schemas (sorted object keys, no insignificant whitespace) so two
//! registrations of one contract are compared by content, and hashes each canonical document with
//! SHA-256 for display only. The registry holds the live contracts and hands out [`Contract`] and
//! [`EventEntry`] snapshots for the dashboard and the `Catalog` service. A contract is live only
//! while at least one instance serves it; the last instance to leave strips it, and a stripped
//! contract may be registered again with different content.
//!
//! Usage: each live contract carries a [`Usage`], the requests the router routed to it and when
//! the last one was routed. The router counts through the handle it is given with a pick, never
//! through the registry's lock, and the counters go with the live contract: one registered again
//! after it was stripped starts at 0. Usage is not a catalogue change; watchers are not told.
//!
//! Limits: a schema document is at most [`MAX_SCHEMA_BYTES`], nested at most [`MAX_SCHEMA_DEPTH`]
//! levels deep, and must be a JSON object. Versions are resolved before they are stored (a version
//! of 0 reads as 1).

use std::collections::BTreeSet;
use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::proto::ContractKind;

/// The largest accepted schema document, in bytes (64 KiB).
pub const MAX_SCHEMA_BYTES: usize = 64 * 1024;
/// The deepest accepted nesting of a schema document.
pub const MAX_SCHEMA_DEPTH: usize = 100;

/// The identity of a live command or query contract: the type and its payload and response
/// versions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContractKey {
    pub type_name: String,
    pub payload_version: u32,
    pub response_version: u32,
}

impl fmt::Display for ContractKey {
    /// `type (payload N, response M)`: how every message names a contract.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}",
            self.type_name,
            versions_label(self.payload_version, self.response_version)
        )
    }
}

/// `(payload N, response M)`: a pair of contract versions, as every message spells it.
pub fn versions_label(payload_version: u32, response_version: u32) -> String {
    format!("(payload {payload_version}, response {response_version})")
}

/// One live command or query contract, as the catalogue shows it: the type and versions, the
/// canonical JSON Schema of the payload and of the response, their SHA-256 digests, and the
/// services and instances serving it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contract {
    pub key: ContractKey,
    pub kind: ContractKind,
    pub payload_schema: Arc<str>,
    pub response_schema: Arc<str>,
    pub payload_hash: String,
    pub response_hash: String,
    /// Registered through `Register.shared_query_types`: many services may own it.
    pub shared: bool,
    /// Registered through `Register.subscription_query_types`.
    pub subscription: bool,
    /// The schemas are checked-in overrides, as the first instance declared them. Informational.
    pub schema_override: bool,
    pub services: BTreeSet<String>,
    pub instances: BTreeSet<String>,
    /// Requests this hub routed to the contract since it became live here.
    pub requests_routed: u64,
    /// When the last of them was routed (millisecond precision); `None` before the first.
    pub last_routed_at: Option<SystemTime>,
}

impl Contract {
    /// Whether `self` and `other` are the same catalogue entry, usage aside: what a watcher is
    /// told about. Every field is named, so a new one has to be placed on one side or the other.
    /// The derived `PartialEq` compares the usage too, so change detection must use this, never
    /// `==`.
    pub fn same_entry(&self, other: &Contract) -> bool {
        let Contract {
            key,
            kind,
            payload_schema,
            response_schema,
            payload_hash,
            response_hash,
            shared,
            subscription,
            schema_override,
            services,
            instances,
            requests_routed: _,
            last_routed_at: _,
        } = self;
        *key == other.key
            && *kind == other.kind
            && *payload_schema == other.payload_schema
            && *response_schema == other.response_schema
            && *payload_hash == other.payload_hash
            && *response_hash == other.response_hash
            && *shared == other.shared
            && *subscription == other.subscription
            && *schema_override == other.schema_override
            && *services == other.services
            && *instances == other.instances
    }
}

/// The usage counters of one live contract, shared by the registry entry and the router. Cloning
/// shares the counters; two handles are equal when they count for the same live contract.
#[derive(Clone)]
pub struct Usage(Arc<UsageCounters>);

struct UsageCounters {
    key: ContractKey,
    routed: AtomicU64,
    /// Unix milliseconds of the last routed request; 0 before the first.
    last_ms: AtomicI64,
    /// Whether this contract's label set is exported in the metric, decided on its first routed
    /// request.
    exported: OnceLock<bool>,
}

impl Usage {
    /// Fresh counters (0, never routed) for the live contract `key`.
    pub fn new(key: ContractKey) -> Self {
        Self(Arc::new(UsageCounters {
            key,
            routed: AtomicU64::new(0),
            last_ms: AtomicI64::new(0),
            exported: OnceLock::new(),
        }))
    }

    /// The contract these counters belong to.
    pub fn key(&self) -> &ContractKey {
        &self.0.key
    }

    /// Counts one routed request at `now`. Lock-free.
    pub fn record(&self, now: SystemTime) {
        self.0.routed.fetch_add(1, Ordering::Relaxed);
        self.0
            .last_ms
            .fetch_max(unix_ms(Some(now)), Ordering::Relaxed);
    }

    /// `(requests routed, last routed at)`.
    pub fn read(&self) -> (u64, Option<SystemTime>) {
        let routed = self.0.routed.load(Ordering::Relaxed);
        let last = self.0.last_ms.load(Ordering::Relaxed);
        let at = u64::try_from(last)
            .ok()
            .filter(|&ms| ms > 0)
            .map(|ms| UNIX_EPOCH + Duration::from_millis(ms));
        (routed, at)
    }

    /// Whether the contract's metric label set is exported: `decide` runs once per live contract,
    /// on its first routed request, and its answer is kept.
    pub fn exported(&self, decide: impl FnOnce(&ContractKey) -> bool) -> bool {
        *self.0.exported.get_or_init(|| decide(&self.0.key))
    }
}

impl PartialEq for Usage {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Usage {}

impl fmt::Debug for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (routed, at) = self.read();
        f.debug_struct("Usage")
            .field("key", &self.0.key)
            .field("routed", &routed)
            .field("last_routed_at", &at)
            .finish()
    }
}

/// Unix milliseconds of `at`; 0 for `None`.
pub fn unix_ms(at: Option<SystemTime>) -> i64 {
    at.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The identity of a live event contract: the event type and its payload version. Events have no
/// response and are never routed through the hub; they are catalogued for display only.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventKey {
    pub type_name: String,
    pub payload_version: u32,
}

impl fmt::Display for EventKey {
    /// `event type (payload N)`: how every message names an event contract.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "event {} (payload {})",
            self.type_name, self.payload_version
        )
    }
}

/// One live event contract, as the catalogue shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventEntry {
    pub key: EventKey,
    pub payload_schema: Arc<str>,
    pub payload_hash: String,
    /// The schema is a checked-in override, as the first consumer declared it. Informational.
    pub schema_override: bool,
    pub services: BTreeSet<String>,
    pub instances: BTreeSet<String>,
}

/// How many catalogue changes a watcher may fall behind before it is closed.
pub const WATCH_BUFFER: usize = 1024;

/// What a catalogue change is about: a command or query contract, or an event contract. The
/// snapshot carries no hashes (empty strings).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subject {
    Contract(Contract),
    Event(EventEntry),
}

/// One change of the live catalogue, as the registry publishes it to watchers. `Removed` carries
/// the contract as it was, with no service and no instance left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogChangeEvent {
    Added(Subject),
    Removed(Subject),
    Changed(Subject),
}

/// Why a schema document was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// The document is larger than [`MAX_SCHEMA_BYTES`].
    TooLarge,
    /// The document is nested deeper than [`MAX_SCHEMA_DEPTH`].
    TooDeep,
    /// The document is not valid JSON.
    NotJson,
    /// The document is valid JSON whose top level is not an object.
    NotAnObject,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "schema document is larger than 64 KiB"),
            Self::TooDeep => write!(f, "schema document is nested deeper than 100 levels"),
            Self::NotJson => write!(f, "schema document is not valid JSON"),
            Self::NotAnObject => write!(f, "schema document's top level is not a JSON object"),
        }
    }
}

/// Canonicalises a schema document: parses it as JSON, checks the limits, sorts every object's
/// keys and serialises without insignificant whitespace. Two documents that differ only in key
/// order or whitespace canonicalise to one string.
pub fn canonical_json(bytes: &[u8]) -> Result<String, CatalogError> {
    if bytes.len() > MAX_SCHEMA_BYTES {
        return Err(CatalogError::TooLarge);
    }
    if bracket_depth(bytes) > MAX_SCHEMA_DEPTH {
        return Err(CatalogError::TooDeep);
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| CatalogError::NotJson)?;
    if !value.is_object() {
        return Err(CatalogError::NotAnObject);
    }
    let sorted = sort_value(value, 1)?;
    Ok(serde_json::to_string(&sorted).expect("a parsed JSON value always serialises"))
}

/// The deepest nesting of `{` and `[` outside strings, counted without parsing, so a document far
/// past the parser's own recursion limit is still measured. A closing bracket never takes the depth
/// below zero (the parser refuses such a document anyway).
fn bracket_depth(bytes: &[u8]) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for &b in bytes {
        if in_string {
            match (escaped, b) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// Recursively sorts the object keys of `value`, rejecting documents nested deeper than
/// [`MAX_SCHEMA_DEPTH`]. `depth` is the nesting level of `value`, 1 at the top.
fn sort_value(value: Value, depth: usize) -> Result<Value, CatalogError> {
    match value {
        Value::Object(map) => {
            if depth > MAX_SCHEMA_DEPTH {
                return Err(CatalogError::TooDeep);
            }
            let mut sorted = serde_json::Map::new();
            for (key, child) in map {
                sorted.insert(key, sort_value(child, depth + 1)?);
            }
            Ok(Value::Object(sorted))
        }
        Value::Array(items) => {
            if depth > MAX_SCHEMA_DEPTH {
                return Err(CatalogError::TooDeep);
            }
            let mut sorted = Vec::with_capacity(items.len());
            for child in items {
                sorted.push(sort_value(child, depth + 1)?);
            }
            Ok(Value::Array(sorted))
        }
        other => Ok(other),
    }
}

/// The lowercase hexadecimal SHA-256 of a canonical schema document. The digest is for display
/// and duplicate detection only; it is never a routing key and is never sent by clients.
pub fn schema_hash(canonical: &str) -> String {
    let digest = Sha256::digest(canonical.as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `{"a":` + `depth` nested arrays around `0` + `}`: the root object is level 1, so `depth`
    /// arrays reach level `depth + 1`.
    fn nested(depth: usize) -> Vec<u8> {
        format!(
            "{{\"a\":{}{}{}}}",
            "[".repeat(depth),
            "0",
            "]".repeat(depth)
        )
        .into_bytes()
    }

    #[test]
    fn key_order_and_whitespace_canonicalise_to_one_string() {
        let a = canonical_json(br#"{"b": 1, "a": 2}"#).unwrap();
        let b = canonical_json(br#"{ "a" : 2 , "b" : 1 }"#).unwrap();
        assert_eq!(a, r#"{"a":2,"b":1}"#);
        assert_eq!(b, r#"{"a":2,"b":1}"#);
        // A nested object sorts its keys too.
        assert_eq!(
            canonical_json(br#"{"b":{"z":1,"y":2},"a":1}"#).unwrap(),
            r#"{"a":1,"b":{"y":2,"z":1}}"#
        );
    }

    #[test]
    fn oversized_document_is_too_large() {
        // `{"a":"` (6 bytes) + the string + `"}` (2 bytes): 64 KiB exactly is accepted, one more
        // byte is refused.
        let exact = format!("{{\"a\":\"{}\"}}", "x".repeat(MAX_SCHEMA_BYTES - 8));
        assert!(canonical_json(exact.as_bytes()).is_ok());
        let over = format!("{{\"a\":\"{}\"}}", "x".repeat(MAX_SCHEMA_BYTES - 7));
        assert_eq!(canonical_json(over.as_bytes()), Err(CatalogError::TooLarge));
    }

    #[test]
    fn too_deep_document_is_too_deep() {
        // 99 nested arrays reach depth 100 (accepted); one more reaches depth 101 (refused).
        assert!(canonical_json(&nested(99)).is_ok());
        assert_eq!(canonical_json(&nested(100)), Err(CatalogError::TooDeep));
    }

    #[test]
    fn a_document_far_past_the_parser_limit_is_still_too_deep() {
        // serde_json's own recursion limit is 128: both sides of it are TooDeep, not NotJson.
        for depth in [127, 128, 200, 5000] {
            assert_eq!(
                canonical_json(&nested(depth)),
                Err(CatalogError::TooDeep),
                "depth {depth}"
            );
        }
        let objects = format!("{}0{}", "{\"a\":".repeat(200), "}".repeat(200));
        assert_eq!(
            canonical_json(objects.as_bytes()),
            Err(CatalogError::TooDeep)
        );
    }

    #[test]
    fn brackets_inside_strings_do_not_count_toward_depth() {
        let text = format!(
            "{{\"a\":\"{}\",\"b\":\"\\\"{}\"}}",
            "[".repeat(500),
            "{".repeat(500)
        );
        assert!(canonical_json(text.as_bytes()).is_ok());
    }

    #[test]
    fn a_top_level_that_is_not_an_object_is_not_an_object() {
        for doc in [
            &b"[]"[..],
            &b"42"[..],
            &b"\"x\""[..],
            &b"null"[..],
            &b"true"[..],
        ] {
            assert_eq!(
                canonical_json(doc),
                Err(CatalogError::NotAnObject),
                "{doc:?}"
            );
        }
    }

    #[test]
    fn malformed_input_is_not_json() {
        for doc in [
            &b"{not json"[..],
            &b""[..],
            &b"{\"a\":1"[..],
            &b"{\"a\":1}}"[..],
            &b"}{"[..],
            &[0xff, 0xfe][..],
        ] {
            assert_eq!(canonical_json(doc), Err(CatalogError::NotJson), "{doc:?}");
        }
    }

    #[test]
    fn the_messages_tell_the_three_refusals_apart() {
        assert_eq!(
            CatalogError::NotJson.to_string(),
            "schema document is not valid JSON"
        );
        assert_eq!(
            CatalogError::NotAnObject.to_string(),
            "schema document's top level is not a JSON object"
        );
        assert_eq!(
            CatalogError::TooDeep.to_string(),
            "schema document is nested deeper than 100 levels"
        );
    }

    #[test]
    fn equal_documents_share_a_hash() {
        let a = canonical_json(br#"{"a":1,"b":2}"#).unwrap();
        let b = canonical_json(br#"{"b":2,"a":1}"#).unwrap();
        assert_eq!(schema_hash(&a), schema_hash(&b));
        assert_ne!(schema_hash(&a), schema_hash(r#"{"a":2,"b":1}"#));
        // SHA-256 of the empty string: a sanity check that the digest really is SHA-256.
        assert_eq!(
            schema_hash(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }
}
