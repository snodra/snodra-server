mod common;

use std::time::Duration;

use common::{FakeClient, start_hub};
use snodra_server::catalog::MAX_SCHEMA_BYTES;
use snodra_server::config::Config;
use snodra_server::proto::{
    ClientMessage, ContractKind, EventContract, Heartbeat, MessageContract, Register,
    client_message, server_message,
};
use tonic::Code;

const SHORT: Duration = Duration::from_millis(1500);

fn message_contract(type_name: &str, payload: &[u8], response: &[u8]) -> MessageContract {
    MessageContract {
        r#type: type_name.to_string(),
        kind: ContractKind::Command as i32,
        shared: false,
        subscription: false,
        payload_version: 1,
        response_version: 1,
        payload_schema: payload.to_vec(),
        response_schema: response.to_vec(),
        schema_override: false,
    }
}

fn register_with_contract(instance_id: &str, service: &str, contract: MessageContract) -> Register {
    Register {
        instance_id: instance_id.to_string(),
        service_name: service.to_string(),
        command_types: vec![contract.r#type.clone()],
        contracts: vec![contract],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    }
}

/// A `Register` with a valid contract is acked: the handshake accepts it.
#[tokio::test]
async fn a_register_with_a_valid_contract_is_acked() {
    let addr = start_hub(Config::default()).await;
    let mut c = FakeClient::connect(addr).await;
    let id = c.instance_id.clone();
    c.send_raw_register(register_with_contract(
        &id,
        "orders",
        message_contract("orders.PlaceOrder", br#"{"v":1}"#, br#"{"r":1}"#),
    ))
    .await;
    c.expect_ack().await;
}

/// A type listed without a contract is refused as INVALID_ARGUMENT.
#[tokio::test]
async fn a_type_without_a_contract_is_refused() {
    let addr = start_hub(Config::default()).await;
    let mut c = FakeClient::connect(addr).await;
    c.send_raw_register(Register {
        instance_id: c.instance_id.clone(),
        service_name: "orders".into(),
        command_types: vec!["orders.PlaceOrder".into()],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    })
    .await;
    let status = c.expect_closed().await;
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("without a contract"),
        "{}",
        status.message()
    );
}

/// A malformed or oversized schema is refused as INVALID_ARGUMENT, naming the type and versions.
#[tokio::test]
async fn a_malformed_or_oversized_schema_is_refused() {
    let addr = start_hub(Config::default()).await;

    let mut malformed = FakeClient::connect(addr).await;
    let id = malformed.instance_id.clone();
    malformed
        .send_raw_register(register_with_contract(
            &id,
            "orders",
            message_contract("orders.PlaceOrder", b"not json", br#"{"r":1}"#),
        ))
        .await;
    let status = malformed.expect_closed().await;
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("orders.PlaceOrder"),
        "{}",
        status.message()
    );
    assert!(
        status.message().contains("(payload 1, response 1)"),
        "{}",
        status.message()
    );
    assert!(
        status.message().contains("is not valid JSON"),
        "{}",
        status.message()
    );

    let deep = format!("{}0{}", "{\"a\":".repeat(200), "}".repeat(200));
    let mut too_deep = FakeClient::connect(addr).await;
    let id = too_deep.instance_id.clone();
    too_deep
        .send_raw_register(register_with_contract(
            &id,
            "orders",
            message_contract("orders.PlaceOrder", deep.as_bytes(), br#"{"r":1}"#),
        ))
        .await;
    let status = too_deep.expect_closed().await;
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("nested deeper than 100 levels"),
        "{}",
        status.message()
    );

    let over = format!("{{\"a\":\"{}\"}}", "x".repeat(MAX_SCHEMA_BYTES - 7));
    let mut oversized = FakeClient::connect(addr).await;
    let id = oversized.instance_id.clone();
    oversized
        .send_raw_register(register_with_contract(
            &id,
            "orders",
            message_contract("orders.PlaceOrder", over.as_bytes(), br#"{"r":1}"#),
        ))
        .await;
    let status = oversized.expect_closed().await;
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("larger than 64 KiB"),
        "{}",
        status.message()
    );
}

/// A conflicting live contract is refused as FAILED_PRECONDITION and the first instance stays up.
#[tokio::test]
async fn a_conflicting_live_contract_is_refused() {
    let addr = start_hub(Config::default()).await;
    let mut first = FakeClient::connect(addr).await;
    let id1 = first.instance_id.clone();
    first
        .send_raw_register(register_with_contract(
            &id1,
            "orders",
            message_contract("orders.PlaceOrder", br#"{"v":1}"#, br#"{"r":1}"#),
        ))
        .await;
    first.expect_ack().await;

    let mut second = FakeClient::connect(addr).await;
    let id2 = second.instance_id.clone();
    second
        .send_raw_register(register_with_contract(
            &id2,
            "orders",
            message_contract("orders.PlaceOrder", br#"{"v":2}"#, br#"{"r":1}"#),
        ))
        .await;
    let status = second.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status.message().contains("different schema"),
        "{}",
        status.message()
    );

    // The first instance is still alive: its heartbeat is echoed.
    first
        .tx
        .send(ClientMessage {
            message: Some(client_message::Message::Heartbeat(Heartbeat {
                sent_at_ms: 42,
            })),
        })
        .await
        .unwrap();
    match first.next_within(SHORT).await.unwrap().unwrap().message {
        Some(server_message::Message::Heartbeat(h)) => assert_eq!(h.sent_at_ms, 42),
        other => panic!("expected heartbeat, got {other:?}"),
    }
}

/// An event contract is acked without requiring a command or query handler.
#[tokio::test]
async fn an_event_contract_is_acked_without_a_handler() {
    let addr = start_hub(Config::default()).await;
    let mut c = FakeClient::connect(addr).await;
    let reg = Register {
        instance_id: c.instance_id.clone(),
        service_name: "orders".into(),
        event_contracts: vec![EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: 1,
            payload_schema: br#"{"orderId":"string"}"#.to_vec(),
            schema_override: false,
        }],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    };
    c.send_raw_register(reg).await;
    c.expect_ack().await;
}

/// An event contract with an empty type is refused as INVALID_ARGUMENT.
#[tokio::test]
async fn an_event_contract_without_a_type_is_refused() {
    let addr = start_hub(Config::default()).await;
    let mut c = FakeClient::connect(addr).await;
    let reg = Register {
        instance_id: c.instance_id.clone(),
        service_name: "orders".into(),
        event_contracts: vec![EventContract {
            r#type: String::new(),
            payload_version: 1,
            payload_schema: br#"{"a":1}"#.to_vec(),
            schema_override: false,
        }],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    };
    c.send_raw_register(reg).await;
    let status = c.expect_closed().await;
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("no type"), "{}", status.message());
}
