//! Protocol contract messages: a `Register` round-trips its message and event contracts, and a
//! `CatalogEntry` carries both schema documents and both versions.

use prost::Message;
use snodra_server::proto::{CatalogEntry, ContractKind, EventContract, MessageContract, Register};

fn schema(title: &str) -> Vec<u8> {
    format!(r#"{{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"{title}"}}"#)
        .into_bytes()
}

#[test]
fn register_round_trips_contracts() {
    let register = Register {
        service_name: "orders-service".into(),
        instance_id: "i-1".into(),
        contracts: vec![MessageContract {
            r#type: "orders.PlaceOrder".into(),
            kind: ContractKind::Command as i32,
            shared: true,
            subscription: true,
            payload_version: 1,
            response_version: 1,
            payload_schema: schema("PlaceOrder"),
            response_schema: schema("PlaceOrderResult"),
            schema_override: true,
        }],
        event_contracts: vec![EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: 2,
            payload_schema: schema("OrderPlaced"),
            schema_override: true,
        }],
        ..Register::default()
    };

    let encoded = register.encode_to_vec();
    let decoded = Register::decode(&encoded[..]).expect("decode");

    assert_eq!(decoded, register);
    assert!(decoded.contracts[0].shared);
    assert!(decoded.contracts[0].subscription);
    assert!(decoded.contracts[0].schema_override);
    assert!(decoded.event_contracts[0].schema_override);
}

#[test]
fn catalog_entry_carries_schemas_and_versions() {
    let entry = CatalogEntry {
        r#type: "orders.PlaceOrder".into(),
        kind: ContractKind::Command as i32,
        payload_version: 2,
        response_version: 3,
        payload_schema: schema("PlaceOrder-v2"),
        response_schema: schema("PlaceOrderResult-v3"),
        services: vec!["orders-service".into()],
        instances: vec!["i-1".into(), "i-2".into()],
    };

    let encoded = entry.encode_to_vec();
    let decoded = CatalogEntry::decode(&encoded[..]).expect("decode");

    assert_eq!(decoded, entry);
    assert_eq!(decoded.payload_version, 2);
    assert_eq!(decoded.response_version, 3);
    assert!(!decoded.payload_schema.is_empty());
    assert!(!decoded.response_schema.is_empty());
}
