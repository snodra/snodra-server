//! The JSON view of the live schema catalogue behind `GET /api/v1/catalog`: every command and
//! query contract and every event contract the connected services declared, with their canonical
//! JSON Schemas (as JSON objects), hashes, services and instances. Never a message payload.

use serde::Serialize;
use serde_json::Value;

use crate::catalog::{Contract, EventEntry};
use crate::proto::ContractKind;
use crate::registry::{ConflictingContract, SchemaConflict};
use crate::topology::ClockAnchor;

/// One command or query contract.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryView {
    #[serde(rename = "type")]
    pub type_name: String,
    pub kind: &'static str,
    pub payload_version: u32,
    pub response_version: u32,
    pub payload_schema: Value,
    pub response_schema: Value,
    pub payload_hash: String,
    pub response_hash: String,
    /// The schemas are checked-in overrides rather than generated from the message types.
    pub schema_override: bool,
    pub services: Vec<String>,
    pub instances: Vec<String>,
}

/// One event contract.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EventView {
    #[serde(rename = "type")]
    pub type_name: String,
    pub version: u32,
    pub schema: Value,
    pub hash: String,
    /// The schema is a checked-in override rather than generated from the message type.
    pub schema_override: bool,
    pub services: Vec<String>,
    pub instances: Vec<String>,
}

/// One recent refusal of a `Register` whose contract clashed with a live one of a different
/// schema. It names the contract, who was refused and who serves the live one, and carries no
/// schema or hash.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConflictView {
    /// Epoch milliseconds.
    pub at_ms: i64,
    /// `contract` or `event`.
    pub kind: &'static str,
    #[serde(rename = "type")]
    pub type_name: String,
    pub payload_version: u32,
    /// Absent for an event, which has no response.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_version: Option<u32>,
    /// The refused service and instance.
    pub service: String,
    pub instance: String,
    /// The services serving the live contract.
    pub live_services: Vec<String>,
}

impl ConflictView {
    pub fn of(conflict: &SchemaConflict, anchor: &ClockAnchor) -> Self {
        let (kind, type_name, payload_version, response_version) = match &conflict.contract {
            ConflictingContract::Message(k) => (
                "contract",
                k.type_name.clone(),
                k.payload_version,
                Some(k.response_version),
            ),
            ConflictingContract::Event(k) => {
                ("event", k.type_name.clone(), k.payload_version, None)
            }
        };
        Self {
            at_ms: anchor.to_epoch_ms(conflict.at),
            kind,
            type_name,
            payload_version,
            response_version,
            service: conflict.service.clone(),
            instance: conflict.instance.clone(),
            live_services: conflict.live_services.clone(),
        }
    }
}

/// The whole catalogue, or the part of it for one type.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CatalogView {
    /// False when the hub runs with `SNODRA_SERVER_CATALOG=off`: the lists are then empty.
    pub enabled: bool,
    pub entries: Vec<EntryView>,
    pub events: Vec<EventView>,
    /// The most recent schema conflicts, newest first (at most 20); empty when there are none and
    /// with the catalogue off.
    pub conflicts: Vec<ConflictView>,
}

/// A stored schema is canonical JSON the catalogue already validated; one that somehow is not
/// reads as `null` rather than failing the whole listing.
fn schema(canonical: &str) -> Value {
    serde_json::from_str(canonical).unwrap_or(Value::Null)
}

impl CatalogView {
    /// The view of `contracts` and `events`, sorted by type, then versions.
    pub fn of(contracts: &[Contract], events: &[EventEntry]) -> Self {
        let mut entries: Vec<EntryView> = contracts
            .iter()
            .map(|c| EntryView {
                type_name: c.key.type_name.clone(),
                kind: match c.kind {
                    ContractKind::Command => "command",
                    ContractKind::Query => "query",
                    ContractKind::Unspecified => "unspecified",
                },
                payload_version: c.key.payload_version,
                response_version: c.key.response_version,
                payload_schema: schema(&c.payload_schema),
                response_schema: schema(&c.response_schema),
                payload_hash: c.payload_hash.clone(),
                response_hash: c.response_hash.clone(),
                schema_override: c.schema_override,
                services: c.services.iter().cloned().collect(),
                instances: c.instances.iter().cloned().collect(),
            })
            .collect();
        entries.sort_by(|a, b| {
            (&a.type_name, a.payload_version, a.response_version).cmp(&(
                &b.type_name,
                b.payload_version,
                b.response_version,
            ))
        });
        let mut events: Vec<EventView> = events
            .iter()
            .map(|e| EventView {
                type_name: e.key.type_name.clone(),
                version: e.key.payload_version,
                schema: schema(&e.payload_schema),
                hash: e.payload_hash.clone(),
                schema_override: e.schema_override,
                services: e.services.iter().cloned().collect(),
                instances: e.instances.iter().cloned().collect(),
            })
            .collect();
        events.sort_by(|a, b| (&a.type_name, a.version).cmp(&(&b.type_name, b.version)));
        Self {
            enabled: true,
            entries,
            events,
            conflicts: Vec::new(),
        }
    }

    /// The view of a hub whose catalogue is off.
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            entries: Vec::new(),
            events: Vec::new(),
            conflicts: Vec::new(),
        }
    }

    /// The view with its recent schema conflicts.
    pub fn with_conflicts(mut self, conflicts: Vec<ConflictView>) -> Self {
        self.conflicts = conflicts;
        self
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.events.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ContractKey, EventKey, schema_hash};
    use std::collections::BTreeSet;

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn contract(t: &str, pv: u32, rv: u32, kind: ContractKind, services: &[&str]) -> Contract {
        let payload = r#"{"properties":{"id":{"type":"string"}},"type":"object"}"#;
        let response = r#"{"type":"object"}"#;
        Contract {
            key: ContractKey {
                type_name: t.into(),
                payload_version: pv,
                response_version: rv,
            },
            kind,
            payload_schema: payload.into(),
            response_schema: response.into(),
            payload_hash: schema_hash(payload),
            response_hash: schema_hash(response),
            schema_override: kind == ContractKind::Query,
            services: set(services),
            instances: set(&["i-2", "i-1"]),
        }
    }

    fn event(t: &str, v: u32) -> EventEntry {
        let schema = r#"{"type":"object"}"#;
        EventEntry {
            key: EventKey {
                type_name: t.into(),
                payload_version: v,
            },
            payload_schema: schema.into(),
            payload_hash: schema_hash(schema),
            schema_override: v == 2,
            services: set(&["billing", "audit"]),
            instances: set(&["b-1"]),
        }
    }

    #[test]
    fn two_contracts_make_two_sorted_entries_with_schema_objects() {
        let view = CatalogView::of(
            &[
                contract(
                    "orders.PlaceOrder",
                    1,
                    1,
                    ContractKind::Command,
                    &["orders"],
                ),
                contract("billing.GetInvoice", 1, 1, ContractKind::Query, &["b", "a"]),
            ],
            &[],
        );
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["events"], serde_json::json!([]));
        let entries = json["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["type"], "billing.GetInvoice");
        assert_eq!(entries[0]["kind"], "query");
        assert_eq!(entries[0]["services"], serde_json::json!(["a", "b"]));
        assert_eq!(entries[1]["type"], "orders.PlaceOrder");
        assert_eq!(entries[1]["kind"], "command");
        assert_eq!(entries[1]["payloadVersion"], 1);
        assert_eq!(entries[1]["responseVersion"], 1);
        assert_eq!(
            entries[1]["payloadSchema"]["properties"]["id"]["type"],
            "string"
        );
        assert_eq!(
            entries[1]["responseSchema"],
            serde_json::json!({"type":"object"})
        );
        assert_eq!(entries[1]["instances"], serde_json::json!(["i-1", "i-2"]));
        assert_eq!(
            entries[1]["payloadHash"],
            schema_hash(r#"{"properties":{"id":{"type":"string"}},"type":"object"}"#)
        );
        assert!(entries[1]["responseHash"].is_string());
        assert_eq!(entries[0]["schemaOverride"], true);
        assert_eq!(entries[1]["schemaOverride"], false);
    }

    #[test]
    fn versions_of_one_type_sort_by_payload_then_response_version() {
        let view = CatalogView::of(
            &[
                contract("t.A", 2, 1, ContractKind::Command, &["s"]),
                contract("t.A", 1, 2, ContractKind::Command, &["s"]),
                contract("t.A", 1, 1, ContractKind::Command, &["s"]),
            ],
            &[],
        );
        let versions: Vec<(u32, u32)> = view
            .entries
            .iter()
            .map(|e| (e.payload_version, e.response_version))
            .collect();
        assert_eq!(versions, [(1, 1), (1, 2), (2, 1)]);
    }

    #[test]
    fn events_are_listed_with_a_version_schema_and_hash() {
        let view = CatalogView::of(&[], &[event("orders.OrderPlaced", 2), event("a.B", 1)]);
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["entries"], serde_json::json!([]));
        let events = json["events"].as_array().unwrap();
        assert_eq!(events[0]["type"], "a.B");
        assert_eq!(events[1]["type"], "orders.OrderPlaced");
        assert_eq!(events[1]["version"], 2);
        assert_eq!(events[1]["schema"], serde_json::json!({"type":"object"}));
        assert_eq!(events[1]["hash"], schema_hash(r#"{"type":"object"}"#));
        assert_eq!(
            events[1]["services"],
            serde_json::json!(["audit", "billing"])
        );
        assert_eq!(events[1]["instances"], serde_json::json!(["b-1"]));
        assert_eq!(events[0]["schemaOverride"], false);
        assert_eq!(events[1]["schemaOverride"], true);
    }

    #[test]
    fn a_view_is_empty_only_without_entries_and_events() {
        assert!(CatalogView::of(&[], &[]).is_empty());
        let one = contract("t.A", 1, 1, ContractKind::Command, &["s"]);
        assert!(!CatalogView::of(&[one], &[]).is_empty());
        assert!(!CatalogView::of(&[], &[event("t.A", 1)]).is_empty());
    }

    #[test]
    fn an_empty_catalogue_is_two_empty_lists() {
        let json = serde_json::to_string(&CatalogView::of(&[], &[])).unwrap();
        assert_eq!(
            json,
            r#"{"enabled":true,"entries":[],"events":[],"conflicts":[]}"#
        );
    }

    #[test]
    fn a_disabled_catalogue_says_so() {
        let json = serde_json::to_string(&CatalogView::disabled()).unwrap();
        assert_eq!(
            json,
            r#"{"enabled":false,"entries":[],"events":[],"conflicts":[]}"#
        );
    }
}
