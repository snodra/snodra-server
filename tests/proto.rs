//! Protocol contract messages: a `Register` round-trips its message and event contracts, and a
//! `CatalogEntry` carries both schema documents, both versions, its usage, lifecycle, flags and
//! hashes, and a `ServerMessage` carries a `Notice`.

use prost::Message;
use snodra_server::proto::{
    CatalogEntry, CompatibilityCheck, CompatibilityVerdict, ContractKind, ContractLifecycle,
    ContractVersions, EventCatalogEntry, EventContract, GetEventCatalogRequest, ListCatalogRequest,
    ListCatalogResponse, MessageContract, Notice, NoticeKind, Register, ServerMessage,
    TypeOwnership, server_message,
};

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
        requests_routed: 42,
        last_routed_at_ms: 1_800_000_000_000,
        lifecycle: ContractLifecycle::Deprecated as i32,
        deprecation_message: "use version 3".into(),
        retire_at_ms: 1_900_000_000_000,
        last_check: Some(CompatibilityCheck {
            verdict: CompatibilityVerdict::Incompatible as i32,
            reasons: vec!["payload: /properties/id was removed".into()],
            checked_at_ms: 1_800_000_000_000,
        }),
        shared: true,
        subscription: true,
        schema_override: true,
        payload_hash: "a".repeat(64),
        response_hash: "b".repeat(64),
    };

    let encoded = entry.encode_to_vec();
    let decoded = CatalogEntry::decode(&encoded[..]).expect("decode");

    assert_eq!(decoded, entry);
    assert_eq!(decoded.payload_version, 2);
    assert_eq!(decoded.response_version, 3);
    assert!(!decoded.payload_schema.is_empty());
    assert!(!decoded.response_schema.is_empty());
}

#[test]
fn server_message_carries_a_notice() {
    let message = ServerMessage {
        message: Some(server_message::Message::Notice(Notice {
            kind: NoticeKind::Deprecated as i32,
            r#type: "orders.PlaceOrder".into(),
            payload_version: 1,
            response_version: 1,
            event: false,
            message: "use version 2".into(),
            retire_at_ms: 1_900_000_000_000,
        })),
    };

    let decoded = ServerMessage::decode(&message.encode_to_vec()[..]).expect("decode");

    assert_eq!(decoded, message);
}

#[test]
fn the_last_check_has_its_field_numbers_and_verdicts() {
    // CatalogEntry.last_check = 14, EventCatalogEntry.last_check = 9 (field key = number << 3 | 2).
    let check = Some(CompatibilityCheck {
        verdict: CompatibilityVerdict::New as i32,
        reasons: vec![],
        checked_at_ms: 1,
    });
    let entry = CatalogEntry {
        last_check: check.clone(),
        ..CatalogEntry::default()
    };
    assert_eq!(entry.encode_to_vec()[0], 14 << 3 | 2);
    let event = EventCatalogEntry {
        last_check: check,
        ..EventCatalogEntry::default()
    };
    assert_eq!(event.encode_to_vec()[0], 9 << 3 | 2);
    let numbers: Vec<i32> = [
        CompatibilityVerdict::Unchecked,
        CompatibilityVerdict::Compatible,
        CompatibilityVerdict::Incompatible,
        CompatibilityVerdict::CannotProve,
        CompatibilityVerdict::ContentChanged,
        CompatibilityVerdict::New,
    ]
    .into_iter()
    .map(|v| v as i32)
    .collect();
    assert_eq!(numbers, [0, 1, 2, 3, 4, 5]);
    assert_eq!(
        CompatibilityVerdict::CannotProve.as_str_name(),
        "COMPATIBILITY_VERDICT_CANNOT_PROVE"
    );
}

/// The first byte of `message` encoded: the key of its only set field.
fn key(message: impl Message) -> u8 {
    message.encode_to_vec()[0]
}

#[test]
fn the_discovery_fields_have_their_numbers() {
    // Varint fields: number << 3; length-delimited: number << 3 | 2.
    let varint = |n: u8| n << 3;
    let bytes = |n: u8| n << 3 | 2;
    let entry = CatalogEntry::default;
    assert_eq!(
        key(CatalogEntry {
            shared: true,
            ..entry()
        }),
        varint(15)
    );
    assert_eq!(
        key(CatalogEntry {
            subscription: true,
            ..entry()
        }),
        varint(16)
    );
    assert_eq!(
        key(CatalogEntry {
            schema_override: true,
            ..entry()
        }),
        varint(17)
    );
    assert_eq!(
        key(CatalogEntry {
            payload_hash: "h".into(),
            ..entry()
        }),
        bytes(18)
    );
    assert_eq!(
        key(CatalogEntry {
            response_hash: "h".into(),
            ..entry()
        }),
        bytes(19)
    );
    let event = EventCatalogEntry::default;
    assert_eq!(
        key(EventCatalogEntry {
            schema_override: true,
            ..event()
        }),
        varint(10)
    );
    assert_eq!(
        key(EventCatalogEntry {
            payload_hash: "h".into(),
            ..event()
        }),
        bytes(11)
    );
    assert_eq!(
        key(ListCatalogRequest {
            include_events: true
        }),
        varint(1)
    );
    let events = ListCatalogResponse {
        events: vec![EventCatalogEntry::default()],
        ..ListCatalogResponse::default()
    };
    assert_eq!(key(events), bytes(2));
    assert_eq!(
        key(GetEventCatalogRequest {
            r#type: "t".into(),
            payload_version: 0
        }),
        bytes(1)
    );
    assert_eq!(
        key(GetEventCatalogRequest {
            r#type: String::new(),
            payload_version: 2
        }),
        varint(2)
    );
    let contracts = TypeOwnership {
        contracts: vec![ContractVersions::default()],
        ..TypeOwnership::default()
    };
    assert_eq!(key(contracts), bytes(9));
    let v = ContractVersions::default;
    assert_eq!(
        key(ContractVersions {
            payload_version: 1,
            ..v()
        }),
        varint(1)
    );
    assert_eq!(
        key(ContractVersions {
            response_version: 1,
            ..v()
        }),
        varint(2)
    );
    assert_eq!(
        key(ContractVersions {
            live_instances: 1,
            ..v()
        }),
        varint(3)
    );
}
