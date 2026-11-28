//! The live schema catalogue: canonical JSON Schema documents and the in-memory store of the
//! contracts and events the connected services declared.
//!
//! A command or query contract is `(type, payload_version, response_version)`; an event contract is
//! `(type, payload_version)`. Each carries one or two JSON Schema documents. The hub never parses a
//! payload: it canonicalises the schemas (sorted object keys, no insignificant whitespace) so two
//! registrations of one contract are compared by content, hashes each canonical document with
//! SHA-256 for display and conflict detection only, and stores them for the dashboard and the
//! `Catalog` service. A contract is live only while at least one instance serves it; the last
//! instance to leave strips it, and a stripped contract may be registered again with different
//! content.
//!
//! Limits: a schema document is at most [`MAX_SCHEMA_BYTES`], nested at most [`MAX_SCHEMA_DEPTH`]
//! levels deep, and must be a JSON object. Versions are resolved before they reach this module
//! (an absent or zero version reads as 1), so the store trusts them as given.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Mutex;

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

/// One live command or query contract, as the catalogue shows it: the type and versions, the
/// canonical JSON Schema of the payload and of the response, their SHA-256 digests, and the
/// services and instances serving it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contract {
    pub key: ContractKey,
    pub kind: ContractKind,
    pub payload_schema: String,
    pub response_schema: String,
    pub payload_hash: String,
    pub response_hash: String,
    pub services: BTreeSet<String>,
    pub instances: BTreeSet<String>,
}

/// The identity of a live event contract: the event type and its payload version. Events have no
/// response and are never routed through the hub; they are catalogued for display only.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventKey {
    pub type_name: String,
    pub payload_version: u32,
}

/// One live event contract, as the catalogue shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventEntry {
    pub key: EventKey,
    pub payload_schema: String,
    pub payload_hash: String,
    pub services: BTreeSet<String>,
    pub instances: BTreeSet<String>,
}

/// Why a schema document or a catalogue write was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// The document is larger than [`MAX_SCHEMA_BYTES`].
    TooLarge,
    /// The document is nested deeper than [`MAX_SCHEMA_DEPTH`].
    TooDeep,
    /// The document is not a JSON object (or is not JSON at all).
    NotAnObject,
    /// A live contract already exists for the type with a different canonical schema.
    DuplicateSchemaMismatch { type_name: String },
    /// An event contract was malformed.
    InvalidEvent { type_name: String },
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "schema document is larger than 64 KiB"),
            Self::TooDeep => write!(f, "schema document is nested deeper than 100 levels"),
            Self::NotAnObject => write!(f, "schema document is not a JSON object"),
            Self::DuplicateSchemaMismatch { type_name } => write!(
                f,
                "type {type_name} already has a live contract with a different schema"
            ),
            Self::InvalidEvent { type_name } => {
                write!(f, "invalid event contract for type {type_name}")
            }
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
    let value: Value = serde_json::from_slice(bytes).map_err(|_| CatalogError::NotAnObject)?;
    if !value.is_object() {
        return Err(CatalogError::NotAnObject);
    }
    let sorted = sort_value(value, 1)?;
    Ok(serde_json::to_string(&sorted).expect("a parsed JSON value always serialises"))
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

struct StoredContract {
    kind: ContractKind,
    payload_schema: String,
    response_schema: String,
    payload_hash: String,
    response_hash: String,
    /// Instance id -> service name. The instance sets are derived from this.
    instances: BTreeMap<String, String>,
}

impl StoredContract {
    fn to_contract(&self, key: &ContractKey) -> Contract {
        Contract {
            key: key.clone(),
            kind: self.kind,
            payload_schema: self.payload_schema.clone(),
            response_schema: self.response_schema.clone(),
            payload_hash: self.payload_hash.clone(),
            response_hash: self.response_hash.clone(),
            services: self.instances.values().cloned().collect(),
            instances: self.instances.keys().cloned().collect(),
        }
    }
}

struct StoredEvent {
    payload_schema: String,
    payload_hash: String,
    instances: BTreeMap<String, String>,
}

impl StoredEvent {
    fn to_event(&self, key: &EventKey) -> EventEntry {
        EventEntry {
            key: key.clone(),
            payload_schema: self.payload_schema.clone(),
            payload_hash: self.payload_hash.clone(),
            services: self.instances.values().cloned().collect(),
            instances: self.instances.keys().cloned().collect(),
        }
    }
}

#[derive(Default)]
struct Inner {
    contracts: BTreeMap<ContractKey, StoredContract>,
    events: BTreeMap<EventKey, StoredEvent>,
}

/// The in-memory store of the live contracts and events. Insertion is idempotent for an identical
/// canonical document and refuses a different one; the last instance to leave a contract strips it.
#[derive(Default)]
pub struct Catalogue {
    inner: Mutex<Inner>,
}

impl Catalogue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores (or extends) the contract `key`, served by `instance` of `service`. `payload_schema`
    /// and `response_schema` must be canonical documents ([`canonical_json`] output). An existing
    /// live contract with the same canonical documents is idempotent; a different document is
    /// [`CatalogError::DuplicateSchemaMismatch`].
    pub fn insert_contract(
        &self,
        key: ContractKey,
        kind: ContractKind,
        payload_schema: &str,
        response_schema: &str,
        service: &str,
        instance: &str,
    ) -> Result<(), CatalogError> {
        let payload_hash = schema_hash(payload_schema);
        let response_hash = schema_hash(response_schema);
        let mut inner = self.inner.lock().unwrap();
        if let Some(stored) = inner.contracts.get_mut(&key) {
            if stored.payload_schema != payload_schema || stored.response_schema != response_schema
            {
                return Err(CatalogError::DuplicateSchemaMismatch {
                    type_name: key.type_name.clone(),
                });
            }
            stored
                .instances
                .entry(instance.to_string())
                .or_insert_with(|| service.to_string());
            return Ok(());
        }
        let mut instances = BTreeMap::new();
        instances.insert(instance.to_string(), service.to_string());
        inner.contracts.insert(
            key,
            StoredContract {
                kind,
                payload_schema: payload_schema.to_string(),
                response_schema: response_schema.to_string(),
                payload_hash,
                response_hash,
                instances,
            },
        );
        Ok(())
    }

    /// Stores (or extends) the event contract `key`, consumed by `instance` of `service`. Like
    /// [`Catalogue::insert_contract`], an existing live event with the same canonical document is
    /// idempotent and a different one is refused. An empty event type is
    /// [`CatalogError::InvalidEvent`].
    pub fn insert_event(
        &self,
        key: EventKey,
        payload_schema: &str,
        service: &str,
        instance: &str,
    ) -> Result<(), CatalogError> {
        if key.type_name.is_empty() {
            return Err(CatalogError::InvalidEvent {
                type_name: key.type_name.clone(),
            });
        }
        let payload_hash = schema_hash(payload_schema);
        let mut inner = self.inner.lock().unwrap();
        if let Some(stored) = inner.events.get_mut(&key) {
            if stored.payload_schema != payload_schema {
                return Err(CatalogError::DuplicateSchemaMismatch {
                    type_name: key.type_name.clone(),
                });
            }
            stored
                .instances
                .entry(instance.to_string())
                .or_insert_with(|| service.to_string());
            return Ok(());
        }
        let mut instances = BTreeMap::new();
        instances.insert(instance.to_string(), service.to_string());
        inner.events.insert(
            key,
            StoredEvent {
                payload_schema: payload_schema.to_string(),
                payload_hash,
                instances,
            },
        );
        Ok(())
    }

    /// Removes `instance` from every contract and event it serves; a contract or event left with
    /// no instance is stripped.
    pub fn remove_instance(&self, instance: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.contracts.retain(|_, stored| {
            stored.instances.remove(instance);
            !stored.instances.is_empty()
        });
        inner.events.retain(|_, stored| {
            stored.instances.remove(instance);
            !stored.instances.is_empty()
        });
    }

    /// One live contract, if any.
    pub fn get(&self, key: &ContractKey) -> Option<Contract> {
        let inner = self.inner.lock().unwrap();
        inner
            .contracts
            .get(key)
            .map(|stored| stored.to_contract(key))
    }

    /// Every live command and query contract, sorted by type name, then payload version, then
    /// response version.
    pub fn list(&self) -> Vec<Contract> {
        let inner = self.inner.lock().unwrap();
        inner
            .contracts
            .iter()
            .map(|(key, stored)| stored.to_contract(key))
            .collect()
    }

    /// Every live event contract, sorted by type name, then payload version.
    pub fn list_events(&self) -> Vec<EventEntry> {
        let inner = self.inner.lock().unwrap();
        inner
            .events
            .iter()
            .map(|(key, stored)| stored.to_event(key))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(type_name: &str, payload_version: u32, response_version: u32) -> ContractKey {
        ContractKey {
            type_name: type_name.to_string(),
            payload_version,
            response_version,
        }
    }

    fn event_key(type_name: &str, payload_version: u32) -> EventKey {
        EventKey {
            type_name: type_name.to_string(),
            payload_version,
        }
    }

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
    fn non_object_is_not_an_object() {
        for doc in [
            &b"[]"[..],
            &b"42"[..],
            &b"\"x\""[..],
            &b"null"[..],
            &b"true"[..],
            &b"{not json"[..],
        ] {
            assert_eq!(
                canonical_json(doc),
                Err(CatalogError::NotAnObject),
                "{doc:?}"
            );
        }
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

    #[test]
    fn identical_contract_insert_is_idempotent_and_a_mismatch_conflicts() {
        let cat = Catalogue::new();
        let payload = canonical_json(br#"{"a":1}"#).unwrap();
        let response = canonical_json(br#"{"b":2}"#).unwrap();
        let k = key("orders.PlaceOrder", 1, 1);
        cat.insert_contract(
            k.clone(),
            ContractKind::Command,
            &payload,
            &response,
            "orders-service",
            "i-1",
        )
        .unwrap();
        // The same document from a second instance of the same service is idempotent.
        cat.insert_contract(
            k.clone(),
            ContractKind::Command,
            &payload,
            &response,
            "orders-service",
            "i-2",
        )
        .unwrap();
        let contract = cat.get(&k).unwrap();
        assert_eq!(contract.instances.len(), 2);
        assert_eq!(contract.services.len(), 1);
        assert!(contract.services.contains("orders-service"));
        assert_eq!(contract.payload_hash, schema_hash(&payload));
        // A different payload document for the same live contract is refused.
        let other = canonical_json(br#"{"a":2}"#).unwrap();
        assert_eq!(
            cat.insert_contract(
                k,
                ContractKind::Command,
                &other,
                &response,
                "orders-service",
                "i-3"
            ),
            Err(CatalogError::DuplicateSchemaMismatch {
                type_name: "orders.PlaceOrder".into()
            })
        );
    }

    #[test]
    fn removing_the_last_instance_strips_the_contract() {
        let cat = Catalogue::new();
        let payload = canonical_json(br#"{"a":1}"#).unwrap();
        let response = canonical_json(br#"{"b":2}"#).unwrap();
        let k = key("orders.PlaceOrder", 1, 1);
        cat.insert_contract(
            k.clone(),
            ContractKind::Command,
            &payload,
            &response,
            "orders-service",
            "i-1",
        )
        .unwrap();
        cat.insert_contract(
            k.clone(),
            ContractKind::Command,
            &payload,
            &response,
            "orders-service",
            "i-2",
        )
        .unwrap();
        cat.remove_instance("i-1");
        assert!(cat.get(&k).is_some(), "one instance still serves it");
        cat.remove_instance("i-2");
        assert_eq!(cat.get(&k), None);
        assert!(cat.list().is_empty());
        // A stripped contract may be re-registered with different content.
        let changed = canonical_json(br#"{"a":9}"#).unwrap();
        cat.insert_contract(
            k.clone(),
            ContractKind::Command,
            &changed,
            &response,
            "orders-service",
            "i-3",
        )
        .unwrap();
        assert_eq!(cat.get(&k).unwrap().payload_schema, changed);
    }

    #[test]
    fn an_event_is_listed_separately() {
        let cat = Catalogue::new();
        let payload = canonical_json(br#"{"a":1}"#).unwrap();
        let response = canonical_json(br#"{"b":2}"#).unwrap();
        cat.insert_contract(
            key("orders.PlaceOrder", 1, 1),
            ContractKind::Command,
            &payload,
            &response,
            "orders-service",
            "i-1",
        )
        .unwrap();
        let event = canonical_json(br#"{"orderId":"string"}"#).unwrap();
        cat.insert_event(
            event_key("orders.OrderPlaced", 2),
            &event,
            "orders-service",
            "i-1",
        )
        .unwrap();
        // Events are a separate list, never a command/query contract.
        assert_eq!(cat.list().len(), 1);
        assert_eq!(cat.list_events().len(), 1);
        let e = &cat.list_events()[0];
        assert_eq!(e.key.type_name, "orders.OrderPlaced");
        assert_eq!(e.key.payload_version, 2);
        assert_eq!(e.payload_schema, event);
        assert_eq!(e.services, BTreeSet::from(["orders-service".to_string()]));
        assert_eq!(e.instances, BTreeSet::from(["i-1".to_string()]));
        // The last consumer strips the event too.
        cat.remove_instance("i-1");
        assert!(cat.list_events().is_empty());
    }

    #[test]
    fn an_event_with_an_empty_type_is_invalid() {
        let cat = Catalogue::new();
        let event = canonical_json(br#"{"a":1}"#).unwrap();
        assert_eq!(
            cat.insert_event(event_key("", 1), &event, "svc", "i-1"),
            Err(CatalogError::InvalidEvent {
                type_name: String::new()
            })
        );
    }

    #[test]
    fn list_sorts_by_type_then_versions() {
        let cat = Catalogue::new();
        let payload = canonical_json(br#"{"a":1}"#).unwrap();
        let response = canonical_json(br#"{"b":2}"#).unwrap();
        for (t, pv, rv) in [
            ("orders.PlaceOrder", 2, 1),
            ("orders.PlaceOrder", 1, 1),
            ("billing.Charge", 1, 1),
        ] {
            cat.insert_contract(
                key(t, pv, rv),
                ContractKind::Command,
                &payload,
                &response,
                "svc",
                &format!("i-{t}-{pv}-{rv}"),
            )
            .unwrap();
        }
        let names: Vec<(String, u32, u32)> = cat
            .list()
            .iter()
            .map(|c| {
                (
                    c.key.type_name.clone(),
                    c.key.payload_version,
                    c.key.response_version,
                )
            })
            .collect();
        assert_eq!(
            names,
            [
                ("billing.Charge".to_string(), 1, 1),
                ("orders.PlaceOrder".to_string(), 1, 1),
                ("orders.PlaceOrder".to_string(), 2, 1),
            ]
        );
    }
}
