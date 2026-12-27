//! The schema catalogue end to end through the real hub: two versions of one type served side
//! by side, exact routing by the version headers, the catalogue views, a contract leaving with
//! its last instance, event contracts, and the hub with the catalogue switched off.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::{FakeClient, http_get, start_hub_with_http};
use snodra_server::config::Config;
use snodra_server::proto::catalog_client::CatalogClient;
use snodra_server::proto::{
    ContractKind, ErrorCode, EventContract, GetCatalogRequest, ListCatalogRequest, MessageContract,
    Register, RequestKind, RequestMode, client_message, server_message,
};
use tonic::Code;

const SHORT: Duration = Duration::from_millis(1500);
const TYPE: &str = "orders.PlaceOrder";
const QUERY: &str = "search.FindOrders";
const V1_PAYLOAD: &[u8] = br#"{"properties":{"id":{"type":"string"}},"type":"object"}"#;
const V1_RESPONSE: &[u8] = br#"{"type":"object"}"#;
const V2_PAYLOAD: &[u8] =
    br#"{"properties":{"id":{"type":"string"},"lines":{"type":"array"}},"type":"object"}"#;
const V2_RESPONSE: &[u8] = br#"{"properties":{"total":{"type":"integer"}},"type":"object"}"#;

fn contract(versions: (u32, u32), payload: &[u8], response: &[u8]) -> MessageContract {
    MessageContract {
        r#type: TYPE.to_string(),
        kind: ContractKind::Command as i32,
        shared: false,
        subscription: false,
        payload_version: versions.0,
        response_version: versions.1,
        payload_schema: payload.to_vec(),
        response_schema: response.to_vec(),
        schema_override: false,
    }
}

fn register(c: &FakeClient, contract: MessageContract) -> Register {
    Register {
        instance_id: c.instance_id.clone(),
        service_name: "orders".to_string(),
        command_types: vec![TYPE.to_string()],
        contracts: vec![contract],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    }
}

async fn serve(addr: SocketAddr, contract: MessageContract) -> FakeClient {
    let mut c = FakeClient::connect(addr).await;
    let reg = register(&c, contract);
    c.send_raw_register(reg).await;
    c.expect_ack().await;
    c
}

async fn send(sender: &FakeClient, id: &str, type_name: &str, headers: &[(&str, &str)]) {
    let mut message = FakeClient::request(id, RequestKind::Command, type_name, "", 0);
    if let Some(client_message::Message::Request(r)) = message.message.as_mut() {
        for (name, value) in headers {
            r.headers.insert(name.to_string(), value.to_string());
        }
    }
    sender.tx.send(message).await.unwrap();
}

/// The id of the request `handler` is handed next.
async fn received(handler: &mut FakeClient) -> String {
    match handler.next_within(SHORT).await.unwrap().unwrap().message {
        Some(server_message::Message::Request(r)) => r.id,
        other => panic!("expected a request, got {other:?}"),
    }
}

/// The error the sender is answered with.
async fn refused(sender: &mut FakeClient) -> snodra_server::proto::Error {
    match sender.next_within(SHORT).await.unwrap().unwrap().message {
        Some(server_message::Message::Reply(r)) => match r.result {
            Some(snodra_server::proto::reply::Result::Error(e)) => e,
            other => panic!("expected an error result, got {other:?}"),
        },
        Some(server_message::Message::Error(e)) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

async fn answer(handler: &FakeClient, sender: &mut FakeClient, id: &str) {
    handler
        .tx
        .send(FakeClient::reply_ok(id, b"{}"))
        .await
        .unwrap();
    match sender.next_within(SHORT).await.unwrap().unwrap().message {
        Some(server_message::Message::Reply(r)) => assert_eq!(r.request_id, id),
        other => panic!("expected a reply, got {other:?}"),
    }
}

async fn json(http: SocketAddr, path: &str) -> (u16, serde_json::Value) {
    let (status, body) = http_get(http, path).await;
    (status, serde_json::from_str(&body).unwrap_or_default())
}

async fn catalog_client(addr: SocketAddr) -> CatalogClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    CatalogClient::new(channel)
}

async fn wait_for(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !done().await {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn two_versions_of_one_type_route_exactly_and_the_last_instance_strips_its_contract() {
    let (grpc, http) = start_hub_with_http(Config::default()).await;
    let http = http.unwrap();
    let mut v1 = serve(grpc, contract((1, 1), V1_PAYLOAD, V1_RESPONSE)).await;
    let mut v2 = serve(grpc, contract((2, 2), V2_PAYLOAD, V2_RESPONSE)).await;
    let mut sender = FakeClient::register(grpc, "web", &[], &[]).await;

    // Missing headers read as 1 and 1; each header pair reaches exactly its instance.
    send(&sender, "r-none", TYPE, &[]).await;
    assert_eq!(received(&mut v1).await, "r-none");
    answer(&v1, &mut sender, "r-none").await;

    let both = [
        ("snodra-schema-version", "1"),
        ("snodra-response-schema-version", "1"),
    ];
    send(&sender, "r-one", TYPE, &both).await;
    assert_eq!(received(&mut v1).await, "r-one");
    answer(&v1, &mut sender, "r-one").await;

    let two = [
        ("snodra-schema-version", "2"),
        ("snodra-response-schema-version", "2"),
    ];
    for n in 0..3 {
        let id = format!("r-two-{n}");
        send(&sender, &id, TYPE, &two).await;
        assert_eq!(received(&mut v2).await, id);
        answer(&v2, &mut sender, &id).await;
    }
    assert!(v1.silent_for(Duration::from_millis(200)).await);

    // A pair nobody serves is refused, naming what is live.
    send(
        &sender,
        "r-mixed",
        TYPE,
        &[
            ("snodra-schema-version", "2"),
            ("snodra-response-schema-version", "1"),
        ],
    )
    .await;
    let e = refused(&mut sender).await;
    assert_eq!(e.code, ErrorCode::NoHandler as i32);
    assert!(
        e.message
            .contains("live: (payload 1, response 1), (payload 2, response 2)"),
        "{}",
        e.message
    );

    // The catalogue lists both, over HTTP and gRPC.
    let (status, body) = json(http, "/api/v1/catalog").await;
    assert_eq!(status, 200);
    assert_eq!(body["enabled"], true);
    let entries = body["entries"].as_array().unwrap();
    let versions: Vec<_> = entries
        .iter()
        .map(|e| (e["payloadVersion"].as_u64(), e["responseVersion"].as_u64()))
        .collect();
    assert_eq!(versions, [(Some(1), Some(1)), (Some(2), Some(2))]);
    assert_eq!(
        entries[1]["payloadSchema"]["properties"]["lines"]["type"],
        "array"
    );
    let mut catalog = catalog_client(grpc).await;
    let listed = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].payload_schema, V1_PAYLOAD);
    assert_eq!(listed[1].payload_schema, V2_PAYLOAD);

    // The last (1,1) instance leaves: its contract is stripped from the catalogue and from routing.
    drop(v1);
    wait_for("the (1,1) contract is still listed", async || {
        catalog
            .list(ListCatalogRequest::default())
            .await
            .unwrap()
            .into_inner()
            .entries
            .len()
            == 1
    })
    .await;
    let (_, body) = json(http, "/api/v1/catalog").await;
    assert_eq!(body["entries"].as_array().unwrap().len(), 1);
    assert_eq!(body["entries"][0]["payloadVersion"], 2);
    send(&sender, "r-gone", TYPE, &[]).await;
    let e = refused(&mut sender).await;
    assert_eq!(e.code, ErrorCode::NoHandler as i32);
    assert!(
        e.message.contains(&format!(
            "no handler for {TYPE} (payload 1, response 1); live: (payload 2, response 2)"
        )),
        "{}",
        e.message
    );
    let status = catalog
        .get(GetCatalogRequest {
            r#type: TYPE.into(),
            payload_version: 1,
            response_version: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);

    // A new (1,1) with a different schema is accepted now that the old one is gone.
    let mut again = serve(grpc, contract((1, 1), br#"{"type":"string"}"#, V1_RESPONSE)).await;
    send(&sender, "r-new", TYPE, &[]).await;
    assert_eq!(received(&mut again).await, "r-new");
    answer(&again, &mut sender, "r-new").await;
    let listed = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].payload_schema, br#"{"type":"string"}"#);
}

#[tokio::test]
async fn an_event_contract_is_catalogued_never_routed_and_leaves_with_its_consumer() {
    let (grpc, http) = start_hub_with_http(Config::default()).await;
    let http = http.unwrap();
    let mut consumer = FakeClient::connect(grpc).await;
    let reg = Register {
        instance_id: consumer.instance_id.clone(),
        service_name: "audit".into(),
        event_contracts: vec![EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: 2,
            payload_schema: br#"{"type":"object"}"#.to_vec(),
            schema_override: false,
        }],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    };
    consumer.send_raw_register(reg).await;
    consumer.expect_ack().await;

    let (_, body) = json(http, "/api/v1/catalog").await;
    assert_eq!(body["entries"], serde_json::json!([]));
    let events = body["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "orders.OrderPlaced");
    assert_eq!(events[0]["version"], 2);
    assert_eq!(events[0]["services"], serde_json::json!(["audit"]));

    let mut sender = FakeClient::register(grpc, "web", &[], &[]).await;
    send(&sender, "r-event", "orders.OrderPlaced", &[]).await;
    let e = refused(&mut sender).await;
    assert_eq!(e.code, ErrorCode::NoHandler as i32);
    assert!(consumer.silent_for(Duration::from_millis(200)).await);

    drop(consumer);
    wait_for("the event is still listed", async || {
        json(http, "/api/v1/catalog").await.1["events"]
            .as_array()
            .unwrap()
            .is_empty()
    })
    .await;
}

#[tokio::test]
async fn with_the_catalogue_off_contracts_and_version_headers_are_ignored() {
    let config = Config {
        catalog: false,
        ..Config::default()
    };
    let (grpc, http) = start_hub_with_http(config).await;
    let http = http.unwrap();

    // Contracts are neither validated nor stored: a malformed schema, a conflicting second
    // contract and a type without any contract are all accepted.
    let mut a = serve(grpc, contract((1, 1), b"not json", b"{}")).await;
    let mut b = serve(grpc, contract((2, 2), V2_PAYLOAD, V2_RESPONSE)).await;
    let mut c = FakeClient::connect(grpc).await;
    let reg = Register {
        contracts: vec![],
        ..register(&c, contract((1, 1), b"", b""))
    };
    c.send_raw_register(reg).await;
    c.expect_ack().await;
    let mut sender = FakeClient::register(grpc, "web", &[], &[]).await;

    // Whatever the headers say, even garbage, a unary request is served. Which instance answers
    // depends on load and tags, so only the success is asserted.
    for (n, headers) in [
        vec![],
        vec![
            ("snodra-schema-version", "2"),
            ("snodra-response-schema-version", "2"),
        ],
        vec![("snodra-schema-version", "9")],
        vec![("snodra-schema-version", "not a number")],
        vec![("snodra-response-schema-version", "0")],
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("r-{n}");
        send(&sender, &id, TYPE, &headers).await;
        let (idx, handler) = tokio::select! {
            r = received(&mut a) => (0, r),
            r = received(&mut b) => (1, r),
            r = received(&mut c) => (2, r),
        };
        assert_eq!(handler, id);
        answer([&a, &b, &c][idx], &mut sender, &id).await;
    }

    // A scatter-gather and a stream with an invalid version header are served too: the headers
    // are ignored, so the gather reaches every instance of the query and the stream one of them.
    let mut f1 = FakeClient::register(grpc, "search", &[], &[QUERY]).await;
    let mut f2 = FakeClient::register(grpc, "search", &[], &[QUERY]).await;
    let versions = ("snodra-schema-version", "not a number");
    let query = |id: &str, mode: RequestMode| {
        let mut m = FakeClient::request(id, RequestKind::Query, QUERY, "", 2_000);
        if let Some(client_message::Message::Request(r)) = m.message.as_mut() {
            r.mode = mode as i32;
            r.initial_credit = 8;
            r.headers.insert(versions.0.into(), versions.1.into());
        }
        m
    };
    sender
        .tx
        .send(query("g-bad", RequestMode::ScatterGather))
        .await
        .unwrap();
    for finder in [&mut f1, &mut f2] {
        let id = received(finder).await;
        finder
            .tx
            .send(FakeClient::reply_ok(&id, b"{}"))
            .await
            .unwrap();
    }
    let (mut parts, mut ended) = (0, false);
    while !ended {
        match sender.next_within(SHORT).await.unwrap().unwrap().message {
            Some(server_message::Message::Part(p)) => {
                assert!(p.error.is_none(), "{p:?}");
                parts += 1;
            }
            Some(server_message::Message::End(e)) => {
                assert!(e.error.is_none(), "{e:?}");
                ended = true;
            }
            other => panic!("expected a part or the end, got {other:?}"),
        }
    }
    assert_eq!(parts, 2, "the gather reached both instances");

    sender
        .tx
        .send(query("s-bad", RequestMode::Streaming))
        .await
        .unwrap();
    let (idx, id) = tokio::select! {
        r = received(&mut f1) => (0, r),
        r = received(&mut f2) => (1, r),
    };
    let finder = if idx == 0 { &f1 } else { &f2 };
    finder
        .tx
        .send(FakeClient::part_ok(&id, 1, b"{}"))
        .await
        .unwrap();
    finder.tx.send(FakeClient::end(&id, None)).await.unwrap();
    let mut got_part = false;
    loop {
        match sender.next_within(SHORT).await.unwrap().unwrap().message {
            Some(server_message::Message::Part(_)) => got_part = true,
            Some(server_message::Message::End(e)) => {
                assert!(e.error.is_none(), "{e:?}");
                break;
            }
            other => panic!("expected a part or the end, got {other:?}"),
        }
    }
    assert!(got_part, "the stream delivered its part");

    // The catalogue does not exist on this hub.
    let (status, body) = json(http, "/api/v1/catalog").await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        serde_json::json!({"enabled": false, "entries": [], "events": [], "conflicts": [], "addon": {"state": "absent", "uncheckedRegistrations": 0, "policies": [], "policiesTruncated": false, "catalogAdmin": false}})
    );
    let (status, body) = json(http, &format!("/api/v1/catalog/{TYPE}")).await;
    assert_eq!(status, 404);
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|m| m.contains("catalogue is off")),
        "{body}"
    );
    let mut catalog = catalog_client(grpc).await;
    assert!(
        catalog
            .list(ListCatalogRequest::default())
            .await
            .unwrap()
            .into_inner()
            .entries
            .is_empty()
    );
    let status = catalog
        .get(GetCatalogRequest {
            r#type: TYPE.into(),
            payload_version: 1,
            response_version: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "the catalogue is off on this hub");

    // Event contracts are ignored as well.
    let mut consumer = FakeClient::connect(grpc).await;
    let reg = Register {
        instance_id: consumer.instance_id.clone(),
        service_name: "audit".into(),
        event_contracts: vec![EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: 1,
            payload_schema: b"not json".to_vec(),
            schema_override: false,
        }],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    };
    consumer.send_raw_register(reg).await;
    consumer.expect_ack().await;
    let (_, body) = json(http, "/api/v1/catalog").await;
    assert_eq!(body["events"], serde_json::json!([]));

    // An unknown type keeps the plain name-only answer.
    send(&sender, "r-unknown", "orders.Unknown", &[]).await;
    let e = refused(&mut sender).await;
    assert_eq!(e.code, ErrorCode::NoHandler as i32);
    assert_eq!(e.message, "no handler registered for type orders.Unknown");
}
