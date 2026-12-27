//! The hub with the snodra-catalog add-on: a fake add-on (a client registering the reserved
//! `snodra.catalog.*` types as service `snodra-catalog`) checks and records the registrations the
//! hub sees, holds the lifecycle the hub caches, and the hub enforces it and sends `Notice`s.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::catalog::{self, Answer, FakeCatalog, defaults, no_lifecycle, verdicts};
use common::{FakeClient, Spec, TempDir, acl_entry, auth_config, http_get, start_hub_with_http};
use serde_json::{Value, json};
use snodra_server::auth::AuthMode;
use snodra_server::config::Config;
use snodra_server::proto::catalog_client::CatalogClient;
use snodra_server::proto::{
    ClientMessage, CompatibilityVerdict, ContractLifecycle, Credentials, ErrorCode, EventContract,
    ListCatalogRequest, Notice, NoticeKind, Register, RequestKind, ServerMessage, client_message,
    credentials, server_message,
};
use tonic::Code;
use tonic::transport::Endpoint;

const PLACE: &str = "orders.PlaceOrder";
const PLACED: &str = "orders.OrderPlaced";

fn config() -> Config {
    Config {
        otlp_endpoint: None,
        catalog_refresh: Duration::from_millis(100),
        ..Config::default()
    }
}

/// A hub with the dashboard API on an ephemeral port: `(grpc, http)`.
async fn hub(config: Config) -> (SocketAddr, SocketAddr) {
    let (grpc, http) = start_hub_with_http(Config {
        http_listen: Some("127.0.0.1:0".parse().unwrap()),
        ..config
    })
    .await;
    (grpc, http.unwrap())
}

/// A `Register` of `service` handling [`PLACE`] and consuming [`PLACED`].
fn orders(instance_id: &str, service: &str, token: Option<&str>) -> Register {
    let mut reg = Spec {
        service,
        commands: vec![PLACE],
        token,
        ..Spec::default()
    }
    .register(instance_id);
    reg.event_contracts = vec![EventContract {
        r#type: PLACED.into(),
        payload_version: 1,
        payload_schema: br#"{"type":"object"}"#.to_vec(),
        schema_override: true,
    }];
    reg
}

async fn register_orders(addr: SocketAddr) -> FakeClient {
    let c = FakeClient::connect(addr).await;
    c.send_raw_register(orders(&c.instance_id, "orders", None))
        .await;
    c
}

/// The next message that is not a heartbeat echo.
async fn next(c: &mut FakeClient) -> Result<ServerMessage, tonic::Status> {
    loop {
        match c.next_within(Duration::from_secs(5)).await {
            Some(Ok(ServerMessage {
                message: Some(server_message::Message::Heartbeat(_)),
            })) => continue,
            Some(other) => return other,
            None => panic!("the stream ended"),
        }
    }
}

async fn expect_notice(c: &mut FakeClient) -> Notice {
    match next(c).await {
        Ok(ServerMessage {
            message: Some(server_message::Message::Notice(n)),
        }) => n,
        other => panic!("expected a Notice, got {other:?}"),
    }
}

/// The `addon` of `GET /api/v1/catalog`.
async fn addon_view(http: SocketAddr) -> Value {
    let (status, body) = http_get(http, "/api/v1/catalog").await;
    assert_eq!(status, 200, "{body}");
    serde_json::from_str::<Value>(&body).unwrap()["addon"].clone()
}

/// Waits (5 s at most) until the dashboard reports the add-on `state`.
async fn wait_for_state(http: SocketAddr, state: &str) {
    for _ in 0..500 {
        if addon_view(http).await["state"] == state {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the add-on never became {state}: {}",
        addon_view(http).await
    );
}

/// The fake's answer to `Lifecycle` with `entries`.
fn lifecycle(entries: Value) -> Value {
    json!({"entries": entries, "policies": [], "at": "2026-12-27T00:00:00Z"})
}

fn place_entry(state: &str, message: &str, retire_at: Option<&str>) -> Value {
    json!({"type": PLACE, "kind": "command", "payloadVersion": 1, "responseVersion": 1,
        "lifecycle": state, "message": message, "retireAt": retire_at})
}

/// Waits until the hub has read the fake's lifecycle `n` times and taken the answer in.
async fn wait_for_lifecycle(fake: &FakeCatalog, n: usize) {
    fake.wait_for(catalog::LIFECYCLE, n).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
}

/// A client request (no reply wanted) of `type_name` with `kind`.
fn request(id: &str, kind: RequestKind, type_name: &str, payload: Value) -> ClientMessage {
    let mut msg = FakeClient::request(id, kind, type_name, "", 3000);
    if let Some(client_message::Message::Request(r)) = &mut msg.message {
        r.payload = payload.to_string().into_bytes();
    }
    msg
}

#[tokio::test]
async fn register_is_checked_and_recorded() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;

    let checks = fake.wait_for(catalog::CHECK, 1).await;
    let asked = checks[0]["contracts"].as_array().unwrap();
    assert_eq!(asked.len(), 2, "{asked:?}");
    let command = asked.iter().find(|c| c["kind"] == "command").unwrap();
    assert_eq!(
        (
            &command["type"],
            &command["payloadVersion"],
            &command["responseVersion"]
        ),
        (&json!(PLACE), &json!(1), &json!(1))
    );
    assert_eq!(command["payloadSchema"], json!({"p": 1}));
    assert_eq!(command["responseSchema"], json!({"r": 1}));
    assert_eq!(command["service"], "orders");
    assert_eq!(command["instance"], pod.instance_id.as_str());
    assert_eq!(command["schemaOverride"], false);
    let event = asked.iter().find(|c| c["kind"] == "event").unwrap();
    assert_eq!(
        (&event["type"], &event["responseVersion"]),
        (&json!(PLACED), &json!(0))
    );
    assert_eq!(event["responseSchema"], Value::Null);
    assert_eq!(event["schemaOverride"], true);

    let records = fake.wait_for(catalog::RECORD, 1).await;
    let record = &records[0];
    assert_eq!(record["contracts"].as_array().unwrap().len(), 2);
    assert_eq!(record["verdicts"], json!(["new", "new"]));
    assert_eq!(record["unchecked"], false);
    assert!(record["hubId"].as_str().is_some_and(|h| !h.is_empty()));
    assert!(record["at"].as_str().unwrap().ends_with('Z'));
    // A new or compatible contract gets no notice.
    assert!(pod.silent_for(Duration::from_millis(200)).await);

    // A second pod with the same documents is not checked again, only recorded.
    let mut second = register_orders(addr).await;
    second.expect_ack().await;
    let records = fake.wait_for(catalog::RECORD, 2).await;
    assert_eq!(fake.of(catalog::CHECK).len(), 1, "checked once");
    assert_eq!(records[1]["verdicts"], json!([]));
    assert_eq!(
        records[1]["contracts"][0]["instance"],
        second.instance_id.as_str()
    );
}

#[tokio::test]
async fn incompatible_warn_accepts_and_sends_notice() {
    let (addr, http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Json(verdicts(
            r,
            "incompatible",
            &["payload: /properties/id was removed"],
            "warn",
        )),
        _ => defaults(t, r),
    })
    .await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let first = expect_notice(&mut pod).await;
    let second = expect_notice(&mut pod).await;
    for n in [&first, &second] {
        assert_eq!(n.kind, NoticeKind::Incompatible as i32);
        assert!(n.message.contains("incompatible"), "{}", n.message);
        assert!(
            n.message.contains("/properties/id was removed"),
            "{}",
            n.message
        );
        assert!(n.message.contains("BACKWARD"), "{}", n.message);
    }
    let command = [&first, &second]
        .into_iter()
        .find(|n| !n.event)
        .expect("a notice for the command");
    assert_eq!(
        (
            command.r#type.as_str(),
            command.payload_version,
            command.response_version
        ),
        (PLACE, 1, 1)
    );
    // Accepted: the pod keeps its session, and the record carries the verdicts.
    let records = fake.wait_for(catalog::RECORD, 1).await;
    assert_eq!(
        records[0]["verdicts"],
        json!(["incompatible", "incompatible"])
    );
    // The dashboard shows the last check.
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    let entry = &view["entries"][0];
    assert_eq!(entry["lastCheck"]["verdict"], "incompatible");
    assert_eq!(
        entry["lastCheck"]["reasons"],
        json!(["payload: /properties/id was removed"])
    );
    assert_eq!(entry["lifecycle"], "active");
    assert_eq!(view["events"][0]["lastCheck"]["verdict"], "incompatible");
    assert!(pod.silent_for(Duration::from_millis(200)).await);
}

#[tokio::test]
async fn incompatible_refuse_refuses_register() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Json(verdicts(
            r,
            "incompatible",
            &["payload: /properties/id was removed"],
            "refuse",
        )),
        _ => defaults(t, r),
    })
    .await;
    let mut pod = register_orders(addr).await;
    let status = pod.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains(PLACE), "{}", status.message());
    assert!(
        status.message().contains("/properties/id was removed"),
        "{}",
        status.message()
    );
    // Refused: nothing is recorded.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(fake.of(catalog::RECORD).is_empty());
}

#[tokio::test]
async fn retired_contract_refused_even_when_live_on_this_hub() {
    let (addr, http) = hub(config()).await;
    let retired = Arc::new(AtomicBool::new(false));
    let fake = {
        let retired = Arc::clone(&retired);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE if retired.load(Ordering::SeqCst) => Answer::Json(lifecycle(json!(
                [place_entry("retired", "use orders.PlaceOrder v2", None)]
            ))),
            _ => defaults(t, r),
        })
        .await
    };
    let mut live = register_orders(addr).await;
    live.expect_ack().await;
    let reads = fake.wait_for(catalog::LIFECYCLE, 1).await.len();

    retired.store(true, Ordering::SeqCst);
    wait_for_lifecycle(&fake, reads + 1).await;
    // The same documents as the live pod: no check is asked, the cache refuses it.
    let checks = fake.of(catalog::CHECK).len();
    let mut late = register_orders(addr).await;
    let status = late.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("retired"), "{}", status.message());
    assert!(status.message().contains(PLACE), "{}", status.message());
    assert!(
        status.message().contains("use orders.PlaceOrder v2"),
        "{}",
        status.message()
    );
    assert_eq!(fake.of(catalog::CHECK).len(), checks);
    // The live pod keeps serving, and the page shows the retirement.
    assert!(live.silent_for(Duration::from_millis(200)).await);
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(view["entries"][0]["lifecycle"], "retired");
    assert_eq!(view["entries"][0]["instances"], json!([live.instance_id]));
}

#[tokio::test]
async fn check_timeout_accepts_unchecked() {
    let (addr, http) = hub(Config {
        catalog_check_timeout: Duration::from_millis(300),
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Silent,
        _ => defaults(t, r),
    })
    .await;
    let started = Instant::now();
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(250), "{took:?}");
    assert!(took < Duration::from_secs(2), "{took:?}");
    fake.wait_for(catalog::CHECK, 1).await;
    // No notice for an unchecked registration; the page counts it.
    assert!(pod.silent_for(Duration::from_millis(200)).await);
    let addon = addon_view(http).await;
    assert_eq!(addon["state"], "live");
    assert_eq!(addon["uncheckedRegistrations"], 1);
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(view["entries"][0]["lastCheck"]["verdict"], "unchecked");
    assert_eq!(view["entries"][0]["lastCheck"]["checkedAt"], Value::Null);
}

#[tokio::test]
async fn addon_absent_accepts_without_notice_and_reports_absent() {
    let (addr, http) = hub(config()).await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    assert!(pod.silent_for(Duration::from_millis(200)).await);
    let addon = addon_view(http).await;
    assert_eq!(addon["state"], "absent");
    assert_eq!(addon["uncheckedRegistrations"], 0);
}

#[tokio::test]
async fn addon_lost_reports_lost_and_counts_unchecked() {
    let (addr, http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    wait_for_state(http, "live").await;
    fake.disconnect();
    wait_for_state(http, "lost").await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    assert!(pod.silent_for(Duration::from_millis(200)).await);
    let addon = addon_view(http).await;
    assert_eq!(addon["state"], "lost");
    assert_eq!(addon["uncheckedRegistrations"], 1);
    // A pod that leaves is no longer waiting for a check once the add-on is back.
    drop(pod);
}

#[tokio::test]
async fn unchecked_registrations_are_checked_and_recorded_when_addon_returns() {
    let (addr, http) = hub(config()).await;
    let first = FakeCatalog::start(addr, defaults).await;
    wait_for_state(http, "live").await;
    first.disconnect();
    wait_for_state(http, "lost").await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 1);

    // The add-on is back and finds the registration incompatible.
    let second = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Json(verdicts(
            r,
            "incompatible",
            &["response: /properties/total changed type"],
            "refuse",
        )),
        _ => defaults(t, r),
    })
    .await;
    let records = second.wait_for(catalog::RECORD, 1).await;
    assert_eq!(
        records[0]["verdicts"],
        json!(["incompatible", "incompatible"])
    );
    assert_eq!(
        records[0]["contracts"][0]["instance"],
        pod.instance_id.as_str()
    );
    // The pod is told and keeps its session, even under `refuse`.
    let notice = expect_notice(&mut pod).await;
    assert_eq!(notice.kind, NoticeKind::Incompatible as i32);
    assert!(
        notice.message.contains("/properties/total changed type"),
        "{}",
        notice.message
    );
    expect_notice(&mut pod).await;
    assert!(pod.silent_for(Duration::from_millis(200)).await);
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 0);
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(view["entries"][0]["lastCheck"]["verdict"], "incompatible");
}

#[tokio::test]
async fn deprecated_send_gets_one_notice_per_hour() {
    let (addr, http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::LIFECYCLE => Answer::Json(lifecycle(json!([place_entry(
            "deprecated",
            "move to v2",
            Some("2099-01-01T00:00:00Z")
        )]))),
        _ => defaults(t, r),
    })
    .await;
    wait_for_lifecycle(&fake, 1).await;

    // Registering a deprecated contract: one notice, after the ack.
    let mut handler = register_orders(addr).await;
    handler.expect_ack().await;
    let n = expect_notice(&mut handler).await;
    assert_eq!(n.kind, NoticeKind::Deprecated as i32);
    assert_eq!((n.r#type.as_str(), n.event), (PLACE, false));
    assert!(n.message.contains("move to v2"), "{}", n.message);
    assert_eq!(n.retire_at_ms, 4_070_908_800_000);
    let handler_task = tokio::spawn(async move {
        loop {
            match handler.next_within(Duration::from_secs(30)).await {
                Some(Ok(ServerMessage {
                    message: Some(server_message::Message::Request(r)),
                })) => {
                    let _ = handler.tx.send(FakeClient::reply_ok(&r.id, b"{}")).await;
                    let _ = handler
                        .tx
                        .send(ClientMessage {
                            message: Some(client_message::Message::Permits(
                                snodra_server::proto::Permits { count: 1, grant: 0 },
                            )),
                        })
                        .await;
                }
                Some(Ok(_)) => continue,
                _ => return,
            }
        }
    });

    // A sender: routed as usual, one notice for any number of sends.
    let mut sender = FakeClient::register(addr, "billing", &[], &[]).await;
    let mut notices = 0;
    for i in 0..3 {
        let id = format!("r{i}");
        sender
            .tx
            .send(request(&id, RequestKind::Command, PLACE, json!({})))
            .await
            .unwrap();
        loop {
            match next(&mut sender).await.unwrap().message {
                Some(server_message::Message::Notice(n)) => {
                    assert_eq!(n.kind, NoticeKind::Deprecated as i32);
                    assert!(n.message.contains("move to v2"), "{}", n.message);
                    notices += 1;
                }
                Some(server_message::Message::Reply(r)) => {
                    assert_eq!(r.request_id, id);
                    break;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    }
    assert_eq!(notices, 1);
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(view["entries"][0]["lifecycle"], "deprecated");
    assert_eq!(view["entries"][0]["deprecationMessage"], "move to v2");
    assert_eq!(view["entries"][0]["retireAt"], "2099-01-01T00:00:00.000Z");
    handler_task.abort();
}

#[tokio::test]
async fn only_snodra_catalog_may_register_the_namespace() {
    // With access control off: by service name.
    let (addr, _http) = hub(config()).await;
    let mut impostor = FakeClient::register_no_wait(addr, "orders", &[], &[catalog::CHECK]).await;
    let status = impostor.expect_closed().await;
    assert_eq!(status.code(), Code::PermissionDenied);
    assert!(
        status.message().contains("snodra.catalog."),
        "{}",
        status.message()
    );
    let mut ok = FakeClient::register(addr, catalog::SERVICE, &[], &[catalog::CHECK]).await;
    assert!(ok.silent_for(Duration::from_millis(100)).await);

    // Under access control: the add-on's entry needs `catalog = true`.
    let dir = TempDir::new();
    let entry = |token: &str, extra: &str| {
        format!(
            "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"snodra-catalog\"\nhandle = [\"*\"]\n{extra}\n\n",
            snodra_server::auth::hash_token(token)
        )
    };
    let acl = dir.write(
        "acl.toml",
        &format!(
            "{}{}",
            entry("tok-with", "catalog = true"),
            entry("tok-without", "")
        ),
    );
    let (addr, _http) = hub(Config {
        catalog_refresh: Duration::from_millis(100),
        http_listen: Some("127.0.0.1:0".parse().unwrap()),
        ..auth_config(AuthMode::Enforce, &acl)
    })
    .await;
    let spec = |token| Spec {
        service: catalog::SERVICE,
        queries: catalog::QUERIES.to_vec(),
        commands: catalog::COMMANDS.to_vec(),
        token: Some(token),
        ..Spec::default()
    };
    let mut without = FakeClient::register_spec(addr, &spec("tok-without")).await;
    let status = without.expect_closed().await;
    assert_eq!(status.code(), Code::PermissionDenied);
    assert!(
        status.message().contains("catalog right"),
        "{}",
        status.message()
    );
    let mut with = FakeClient::register_spec(addr, &spec("tok-with")).await;
    with.expect_ack().await;
}

#[tokio::test]
async fn external_record_is_refused() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let mut client = FakeClient::register(addr, "orders-tool", &[], &[]).await;
    let record = json!({"hubId": "forged", "at": "2026-12-27T00:00:00Z", "contracts": []});
    client
        .tx
        .send(request("r1", RequestKind::Command, catalog::RECORD, record))
        .await
        .unwrap();
    let error = client.expect_error().await;
    assert_eq!(error.code, ErrorCode::PermissionDenied as i32);
    assert!(error.message.contains("hub only"), "{}", error.message);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        fake.of(catalog::RECORD).is_empty(),
        "never reached the add-on"
    );
}

#[tokio::test]
async fn catalog_types_are_sent_by_the_rights_access_control_gives() {
    let dir = TempDir::new();
    let mut text = acl_entry("tok-ci", "ci", &[], &[]);
    text.push_str(&format!(
        "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"admin\"\ncatalog-admin = true\n\n",
        snodra_server::auth::hash_token("tok-admin")
    ));
    text.push_str(&format!(
        "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"snodra-catalog\"\ncatalog = true\n\n",
        snodra_server::auth::hash_token("tok-catalog")
    ));
    let acl = dir.write("acl.toml", &text);
    let (addr, _http) = hub(Config {
        catalog_refresh: Duration::from_millis(100),
        ..auth_config(AuthMode::Enforce, &acl)
    })
    .await;
    let addon = FakeClient::register_spec(
        addr,
        &Spec {
            service: catalog::SERVICE,
            queries: catalog::QUERIES.to_vec(),
            commands: catalog::COMMANDS.to_vec(),
            token: Some("tok-catalog"),
            ..Spec::default()
        },
    )
    .await;
    let mut addon = addon;
    addon.expect_ack().await;
    let fake = FakeCatalog::run(addon, defaults);

    let client = |service: &'static str, token: &'static str| async move {
        let mut c = FakeClient::register_spec(
            addr,
            &Spec {
                service,
                token: Some(token),
                ..Spec::default()
            },
        )
        .await;
        c.expect_ack().await;
        c
    };
    // Any authenticated client may read: Check without any send pattern.
    let mut ci = client("ci", "tok-ci").await;
    let check = json!({"contracts": []});
    ci.tx
        .send(request("c1", RequestKind::Query, catalog::CHECK, check))
        .await
        .unwrap();
    match next(&mut ci).await.unwrap().message {
        Some(server_message::Message::Reply(r)) => assert_eq!(r.request_id, "c1"),
        other => panic!("expected the add-on's answer, got {other:?}"),
    }
    // Audit and the admin commands need catalog-admin.
    for (id, kind, t) in [
        ("a1", RequestKind::Query, catalog::AUDIT),
        ("a2", RequestKind::Command, catalog::RETIRE),
    ] {
        ci.tx.send(request(id, kind, t, json!({}))).await.unwrap();
        let e = ci.expect_error().await;
        assert_eq!(e.code, ErrorCode::PermissionDenied as i32, "{t}");
        assert!(e.message.contains("catalog-admin"), "{}", e.message);
    }
    let mut admin = client("admin", "tok-admin").await;
    admin
        .tx
        .send(request(
            "s1",
            RequestKind::Command,
            catalog::SET_POLICY,
            json!({}),
        ))
        .await
        .unwrap();
    match next(&mut admin).await.unwrap().message {
        Some(server_message::Message::Reply(r)) => assert_eq!(r.request_id, "s1"),
        other => panic!("expected the add-on's answer, got {other:?}"),
    }
    // Record stays the hub's, even for an admin.
    admin
        .tx
        .send(request(
            "x1",
            RequestKind::Command,
            catalog::RECORD,
            json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(
        admin.expect_error().await.code,
        ErrorCode::PermissionDenied as i32
    );
    assert_eq!(fake.of(catalog::CHECK).len(), 1);
    assert_eq!(fake.of(catalog::SET_POLICY).len(), 1);
    assert!(fake.of(catalog::AUDIT).is_empty());
    assert!(fake.of(catalog::RETIRE).is_empty());
}

#[tokio::test]
async fn the_grpc_catalogue_carries_the_last_check_and_the_lifecycle() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Json(verdicts(r, "cannot-prove", &["payload: $ref"], "warn")),
        catalog::LIFECYCLE => Answer::Json(lifecycle(json!([place_entry(
            "deprecated",
            "move to v2",
            None
        )]))),
        _ => defaults(t, r),
    })
    .await;
    wait_for_lifecycle(&fake, 1).await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let list = CatalogClient::new(channel)
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner();
    let entry = list.entries.iter().find(|e| e.r#type == PLACE).unwrap();
    assert_eq!(entry.lifecycle, ContractLifecycle::Deprecated as i32);
    assert_eq!(entry.deprecation_message, "move to v2");
    let check = entry.last_check.as_ref().expect("a last check");
    assert_eq!(check.verdict, CompatibilityVerdict::CannotProve as i32);
    assert_eq!(check.reasons, ["payload: $ref"]);
    assert!(check.checked_at_ms > 0);
    // `cannot-prove` is accepted without an incompatible notice; the deprecation is told.
    let n = expect_notice(&mut pod).await;
    assert_eq!(n.kind, NoticeKind::Deprecated as i32);
    assert!(pod.silent_for(Duration::from_millis(200)).await);
}

#[tokio::test]
async fn a_lifecycle_answer_the_hub_cannot_read_keeps_the_last_cache() {
    let (addr, http) = hub(config()).await;
    let broken = Arc::new(AtomicBool::new(false));
    let fake = {
        let broken = Arc::clone(&broken);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE if broken.load(Ordering::SeqCst) => {
                Answer::Json(json!({"garbage": true}))
            }
            catalog::LIFECYCLE => Answer::Json(lifecycle(json!([place_entry(
                "deprecated",
                "move to v2",
                None
            )]))),
            _ => defaults(t, r),
        })
        .await
    };
    let reads = fake.wait_for(catalog::LIFECYCLE, 1).await.len();
    broken.store(true, Ordering::SeqCst);
    wait_for_lifecycle(&fake, reads + 2).await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    assert_eq!(
        expect_notice(&mut pod).await.kind,
        NoticeKind::Deprecated as i32
    );
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(view["entries"][0]["lifecycle"], "deprecated");
    let _ = no_lifecycle();
}

#[tokio::test]
async fn credentials_are_never_sent_to_the_add_on() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let c = FakeClient::connect(addr).await;
    let mut reg = orders(&c.instance_id, "orders", None);
    reg.credentials = Some(Credentials {
        kind: Some(credentials::Kind::Token("s3cret-token".into())),
    });
    c.send_raw_register(reg).await;
    let mut c = c;
    c.expect_ack().await;
    fake.wait_for(catalog::RECORD, 1).await;
    for seen in fake.seen() {
        assert!(!seen.request.to_string().contains("s3cret-token"));
    }
}

#[tokio::test]
async fn required_mode_refuses_until_addon_connects() {
    let (addr, _http) = hub(Config {
        catalog_addon: snodra_server::config::AddonMode::Required,
        catalog_check_timeout: Duration::from_millis(300),
        ..config()
    })
    .await;
    let mut early = register_orders(addr).await;
    let status = early.expect_closed().await;
    assert_eq!(status.code(), Code::Unavailable);
    assert!(
        status.message().contains("snodra-catalog"),
        "{}",
        status.message()
    );
    let silent = Arc::new(AtomicBool::new(false));
    let _fake = {
        let silent = Arc::clone(&silent);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::CHECK if silent.load(Ordering::SeqCst) => Answer::Silent,
            _ => defaults(t, r),
        })
        .await
    };
    let mut late = register_orders(addr).await;
    late.expect_ack().await;
    // A check the add-on does not answer in time refuses too.
    silent.store(true, Ordering::SeqCst);
    let c = FakeClient::connect(addr).await;
    let mut reg = orders(&c.instance_id, "billing", None);
    reg.command_types = vec!["billing.Charge".into()];
    reg.contracts[0].r#type = "billing.Charge".into();
    reg.event_contracts.clear();
    c.send_raw_register(reg).await;
    let mut c = c;
    assert_eq!(c.expect_closed().await.code(), Code::Unavailable);
}

#[tokio::test]
async fn required_mode_lets_the_addons_register_first() {
    let (addr, _http) = hub(Config {
        catalog_addon: snodra_server::config::AddonMode::Required,
        ..config()
    })
    .await;
    let mut browser =
        FakeClient::register_no_wait(addr, "snodra-event-browser", &[], &["snodra.events.Search"])
            .await;
    browser.expect_ack().await;
    let fake = FakeCatalog::start(addr, defaults).await;
    assert!(fake.of(catalog::CHECK).is_empty());
}

/// A `Register` of `orders` (same instance) with `commands`, each with a contract: a re-register.
fn reregister(c: &FakeClient, commands: &[&str]) -> Register {
    c.register_message("orders", commands, &[])
}

#[tokio::test]
async fn admin_commands_carry_the_actor_the_hub_writes() {
    let (addr, _http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let mut admin = FakeClient::register(addr, "platform-admin", &[], &[]).await;
    let forged = json!({"type": "orders.PlaceOrder", "policy": "NONE",
        "actor": "someone-else", "hubId": "another-hub"});
    admin
        .tx
        .send(request(
            "p1",
            RequestKind::Command,
            catalog::SET_POLICY,
            forged,
        ))
        .await
        .unwrap();
    match next(&mut admin).await.unwrap().message {
        Some(server_message::Message::Reply(r)) => assert_eq!(r.request_id, "p1"),
        other => panic!("expected the add-on's answer, got {other:?}"),
    }
    let seen = fake.of(catalog::SET_POLICY);
    assert_eq!(seen[0]["actor"], "platform-admin");
    assert_ne!(seen[0]["hubId"], "another-hub");
    assert!(seen[0]["hubId"].as_str().is_some_and(|h| !h.is_empty()));
    assert_eq!(seen[0]["policy"], "NONE");
    // A payload that is not a JSON object is refused before the add-on sees it.
    admin
        .tx
        .send(request(
            "p2",
            RequestKind::Command,
            catalog::RETIRE,
            json!([1]),
        ))
        .await
        .unwrap();
    let e = admin.expect_error().await;
    assert_eq!(e.code, ErrorCode::InvalidRequest as i32);
    assert!(fake.of(catalog::RETIRE).is_empty());
}

#[tokio::test]
async fn required_mode_keeps_sessions_whose_re_registers_come_while_the_addon_is_lost() {
    let (addr, http) = hub(Config {
        catalog_addon: snodra_server::config::AddonMode::Required,
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let mut pod = FakeClient::register(addr, "orders", &[PLACE], &[]).await;
    fake.disconnect();
    wait_for_state(http, "lost").await;
    // A re-register adding a contract: accepted unchecked, the session stays.
    pod.send_raw_register(reregister(&pod, &[PLACE, "orders.CancelOrder"]))
        .await;
    pod.expect_ack().await;
    // The graceful drain (no types): its ack, and the session stays.
    pod.send_raw_register(reregister(&pod, &[])).await;
    pod.expect_ack().await;
    assert!(
        pod.silent_for(Duration::from_millis(300)).await,
        "still open"
    );
    pod.heartbeat(1).await;
    match pod.next().await {
        Some(Ok(ServerMessage {
            message: Some(server_message::Message::Heartbeat(_)),
        })) => {}
        other => panic!("the session answers heartbeats, got {other:?}"),
    }
}

#[tokio::test]
async fn a_re_register_is_acknowledged_before_a_slow_addon_answers() {
    let (addr, _http) = hub(Config {
        catalog_check_timeout: Duration::from_secs(5),
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Delay(
            Duration::from_secs(1),
            Box::new(Answer::Json(verdicts(
                r,
                "incompatible",
                &["payload: /x"],
                "warn",
            ))),
        ),
        _ => defaults(t, r),
    })
    .await;
    let mut pod = FakeClient::register(addr, "orders", &[PLACE], &[]).await;
    let checks = fake.wait_for(catalog::CHECK, 1).await.len();
    let _ = expect_notice(&mut pod).await;
    let started = Instant::now();
    pod.send_raw_register(reregister(&pod, &[PLACE, "orders.CancelOrder"]))
        .await;
    pod.expect_ack().await;
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "acked at once: {:?}",
        started.elapsed()
    );
    // Only the new contract is asked about, and its notice follows the slow answer.
    let asked = fake.wait_for(catalog::CHECK, checks + 1).await;
    let contracts = asked[checks]["contracts"].as_array().unwrap().clone();
    assert_eq!(contracts.len(), 1, "{contracts:?}");
    assert_eq!(contracts[0]["type"], "orders.CancelOrder");
    let n = expect_notice(&mut pod).await;
    assert_eq!(n.r#type, "orders.CancelOrder");
}

#[tokio::test]
async fn a_re_register_the_addon_refuses_closes_the_session_afterwards() {
    let (addr, _http) = hub(config()).await;
    let _fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK
            if r["contracts"]
                .as_array()
                .is_some_and(|c| c.iter().any(|c| c["type"] == "orders.CancelOrder")) =>
        {
            Answer::Json(verdicts(r, "incompatible", &["payload: /y"], "refuse"))
        }
        _ => defaults(t, r),
    })
    .await;
    let mut pod = FakeClient::register(addr, "orders", &[PLACE], &[]).await;
    pod.send_raw_register(reregister(&pod, &[PLACE, "orders.CancelOrder"]))
        .await;
    pod.expect_ack().await;
    let status = pod.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status.message().contains("orders.CancelOrder"),
        "{}",
        status.message()
    );
}

#[tokio::test]
async fn the_first_connection_records_what_registered_while_the_addon_was_absent() {
    let (addr, _http) = hub(config()).await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let fake = FakeCatalog::start(addr, defaults).await;
    let records = fake.wait_for(catalog::RECORD, 1).await;
    assert_eq!(
        records[0]["contracts"][0]["instance"],
        pod.instance_id.as_str()
    );
    assert_eq!(fake.of(catalog::CHECK).len(), 1);
    assert_eq!(records[0]["verdicts"], json!(["new", "new"]));
}

#[tokio::test]
async fn a_contract_the_addon_leaves_out_is_recorded_unchecked_and_checked_again() {
    let (addr, _http) = hub(config()).await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fake = {
        let calls = Arc::clone(&calls);
        FakeCatalog::start(addr, move |t, r| match t {
            // The first answer leaves the event out.
            catalog::CHECK if calls.fetch_add(1, Ordering::SeqCst) == 0 => {
                let mut a = verdicts(r, "new", &[], "warn");
                let only: Vec<Value> = a["results"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|x| x["contract"]["kind"] != "event")
                    .cloned()
                    .collect();
                a["results"] = json!(only);
                Answer::Json(a)
            }
            _ => defaults(t, r),
        })
        .await
    };
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let checks = fake.wait_for(catalog::CHECK, 2).await;
    assert_eq!(checks[1]["contracts"].as_array().unwrap().len(), 2);
    let records = fake.wait_for(catalog::RECORD, 2).await;
    assert_eq!(records[0]["contracts"].as_array().unwrap().len(), 1);
    assert_eq!(records[1]["verdicts"], json!(["new", "new"]));
}

#[tokio::test]
async fn an_absent_hub_keeps_nothing_and_a_lost_hub_drops_ended_sessions() {
    // Absent: nothing is queued, whatever registers.
    let (addr, http) = hub(config()).await;
    let mut pods = Vec::new();
    for _ in 0..3 {
        let mut p = register_orders(addr).await;
        p.expect_ack().await;
        pods.push(p);
    }
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 0);

    // Lost: one entry per session, gone with the session (the worker's sweep).
    let fake = FakeCatalog::start(addr, defaults).await;
    fake.wait_for(catalog::RECORD, 1).await;
    fake.disconnect();
    wait_for_state(http, "lost").await;
    let mut lost = Vec::new();
    for t in ["orders.ShipOrder", "orders.ReturnOrder"] {
        let c = FakeClient::connect(addr).await;
        let mut reg = orders(&c.instance_id, "orders", None);
        reg.command_types = vec![t.into()];
        reg.contracts[0].r#type = t.into();
        reg.event_contracts.clear();
        c.send_raw_register(reg).await;
        let mut c = c;
        c.expect_ack().await;
        lost.push(c);
    }
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 2);
    drop(lost.pop());
    for _ in 0..300 {
        if addon_view(http).await["uncheckedRegistrations"] == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the ended session was never swept: {}",
        addon_view(http).await
    );
}

#[tokio::test]
async fn a_retired_contract_still_routed_is_told_as_retired() {
    let (addr, _http) = hub(config()).await;
    let retired = Arc::new(AtomicBool::new(false));
    let fake = {
        let retired = Arc::clone(&retired);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE if retired.load(Ordering::SeqCst) => {
                Answer::Json(lifecycle(json!([place_entry("retired", "use v2", None)])))
            }
            _ => defaults(t, r),
        })
        .await
    };
    let mut handler = register_orders(addr).await;
    handler.expect_ack().await;
    let reads = fake.wait_for(catalog::LIFECYCLE, 1).await.len();
    retired.store(true, Ordering::SeqCst);
    wait_for_lifecycle(&fake, reads + 1).await;
    let mut sender = FakeClient::register(addr, "billing", &[], &[]).await;
    sender
        .tx
        .send(request("r1", RequestKind::Command, PLACE, json!({})))
        .await
        .unwrap();
    let n = expect_notice(&mut sender).await;
    assert_eq!(n.kind, NoticeKind::Deprecated as i32);
    assert!(n.message.contains("is retired"), "{}", n.message);
    assert!(!n.message.contains("deprecated"), "{}", n.message);
}

#[tokio::test]
async fn the_addon_s_own_ordinary_contracts_are_checked() {
    let (addr, _http) = hub(config()).await;
    let mut types: Vec<&str> = catalog::COMMANDS.to_vec();
    types.push("catalog.Ping");
    let client = FakeClient::register(addr, catalog::SERVICE, &types, &catalog::QUERIES).await;
    let fake = FakeCatalog::run(client, defaults);
    let checks = fake.wait_for(catalog::CHECK, 1).await;
    let asked = checks[0]["contracts"].as_array().unwrap();
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert_eq!(asked[0]["type"], "catalog.Ping");
}

#[tokio::test]
async fn a_stale_re_register_check_never_closes_the_session_over_a_dropped_contract() {
    let (addr, _http) = hub(Config {
        catalog_check_timeout: Duration::from_secs(5),
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        // The check of the first re-register (it adds CancelOrder) is slow and refuses it.
        catalog::CHECK
            if r["contracts"]
                .as_array()
                .is_some_and(|c| c.iter().any(|c| c["type"] == "orders.CancelOrder")) =>
        {
            Answer::Delay(
                Duration::from_millis(800),
                Box::new(Answer::Json(verdicts(
                    r,
                    "incompatible",
                    &["payload: /z"],
                    "refuse",
                ))),
            )
        }
        _ => defaults(t, r),
    })
    .await;
    let mut pod = FakeClient::register(addr, "orders", &[PLACE], &[]).await;
    let checks = fake.wait_for(catalog::CHECK, 1).await.len();
    pod.send_raw_register(reregister(&pod, &[PLACE, "orders.CancelOrder"]))
        .await;
    pod.expect_ack().await;
    fake.wait_for(catalog::CHECK, checks + 1).await;
    // The second re-register no longer declares CancelOrder.
    pod.send_raw_register(reregister(&pod, &[PLACE])).await;
    pod.expect_ack().await;
    // The first check's refusal arrives after it: stale, about a dropped contract.
    assert!(
        pod.silent_for(Duration::from_millis(1500)).await,
        "the session stays"
    );
    pod.heartbeat(7).await;
    match pod.next().await {
        Some(Ok(ServerMessage {
            message: Some(server_message::Message::Heartbeat(_)),
        })) => {}
        other => panic!("the session answers heartbeats, got {other:?}"),
    }
}

#[tokio::test]
async fn two_refusing_re_register_checks_close_the_session_once() {
    let (addr, _http) = hub(Config {
        catalog_check_timeout: Duration::from_secs(5),
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK
            if r["contracts"]
                .as_array()
                .is_some_and(|c| c.iter().any(|c| c["type"] == "orders.CancelOrder")) =>
        {
            Answer::Delay(
                Duration::from_millis(400),
                Box::new(Answer::Json(verdicts(
                    r,
                    "incompatible",
                    &["payload: /z"],
                    "refuse",
                ))),
            )
        }
        _ => defaults(t, r),
    })
    .await;
    let mut pod = FakeClient::register(addr, "orders", &[PLACE], &[]).await;
    fake.wait_for(catalog::CHECK, 1).await;
    // Both re-registers declare the refused contract (each check refuses it).
    pod.send_raw_register(reregister(&pod, &[PLACE, "orders.CancelOrder"]))
        .await;
    pod.send_raw_register(reregister(
        &pod,
        &[PLACE, "orders.CancelOrder", "orders.ShipOrder"],
    ))
    .await;
    let mut statuses = 0;
    loop {
        match pod.next_within(Duration::from_secs(5)).await {
            Some(Err(_)) => statuses += 1,
            Some(Ok(_)) => continue,
            None => break,
        }
    }
    assert_eq!(statuses, 1, "one closing status");
}

#[tokio::test]
async fn the_unchecked_metric_counts_each_session_once() {
    // A lost add-on; one session registers, then re-registers more unchecked contracts: one
    // waiting session, whatever the number of its registrations.
    let (addr, http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, defaults).await;
    wait_for_state(http, "live").await;
    fake.disconnect();
    wait_for_state(http, "lost").await;
    let mut pod = FakeClient::register(addr, "orders", &["orders.ShipOrder"], &[]).await;
    pod.send_raw_register(reregister(
        &pod,
        &["orders.ShipOrder", "orders.ReturnOrder"],
    ))
    .await;
    pod.expect_ack().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 1);
}

#[tokio::test]
async fn a_slow_addon_holds_the_first_catch_up_for_one_check_only() {
    let (addr, http) = hub(Config {
        catalog_check_timeout: Duration::from_millis(300),
        ..config()
    })
    .await;
    let mut pods = Vec::new();
    for t in ["a.One", "a.Two", "a.Three"] {
        let c = FakeClient::connect(addr).await;
        let mut reg = orders(&c.instance_id, "orders", None);
        reg.command_types = vec![t.into()];
        reg.contracts[0].r#type = t.into();
        reg.event_contracts.clear();
        c.send_raw_register(reg).await;
        let mut c = c;
        c.expect_ack().await;
        pods.push(c);
    }
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Silent,
        _ => defaults(t, r),
    })
    .await;
    // One unanswered check, then the rest are queued at once (not one timeout each).
    let started = Instant::now();
    for _ in 0..200 {
        if addon_view(http).await["uncheckedRegistrations"] == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 3);
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "{:?}",
        started.elapsed()
    );
    // The first check was for one session alone (the late checks of the queue follow it).
    let checks = fake.of(catalog::CHECK);
    assert_eq!(checks[0]["contracts"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_record_queued_while_the_addon_is_lost_is_sent_with_the_documents() {
    let (addr, http) = hub(config()).await;
    let first = FakeCatalog::start(addr, defaults).await;
    let mut live = register_orders(addr).await;
    live.expect_ack().await;
    first.wait_for(catalog::RECORD, 1).await;
    first.disconnect();
    wait_for_state(http, "lost").await;
    // Same documents as the live pod: nothing to check, only a record to send later.
    let mut second = register_orders(addr).await;
    second.expect_ack().await;
    let back = FakeCatalog::start(addr, defaults).await;
    let records = back.wait_for(catalog::RECORD, 1).await;
    let mine = records
        .iter()
        .find(|r| r["contracts"][0]["instance"] == second.instance_id.as_str())
        .expect("the second pod's record");
    assert_eq!(mine["contracts"].as_array().unwrap().len(), 2);
    let command = mine["contracts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["kind"] == "command")
        .unwrap();
    assert_eq!(command["payloadSchema"], json!({"p": 1}));
}

// ---- Lifecycle refresh, the publish path to Watch and the HTTP admin API ---------------------

const WRITE: &str = "write-token-0123456789abcdef";
const READ: &str = "read-token-0123456789abcdef";

/// `method` `path` on the dashboard API with `token` as the bearer and `body` as JSON.
async fn http_json(
    http: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    let auth = token.map(|t| format!("Bearer {t}"));
    let mut headers: Vec<(&str, &str)> = Vec::new();
    if let Some(a) = &auth {
        headers.push(("Authorization", a.as_str()));
    }
    let bytes = body.map(|b| b.to_string()).unwrap_or_default();
    if !bytes.is_empty() {
        headers.push(("Content-Type", "application/json"));
    }
    let r = common::http_send(
        http,
        method,
        path,
        &headers,
        bytes.as_bytes(),
        Duration::from_secs(10),
    )
    .await;
    let v = serde_json::from_str(&r.body).unwrap_or(Value::Null);
    (r.status, v)
}

#[tokio::test]
async fn lifecycle_cache_refreshes_and_survives_addon_loss() {
    let (addr, http) = hub(config()).await;
    let deprecated = Arc::new(AtomicBool::new(false));
    let fake = {
        let deprecated = Arc::clone(&deprecated);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE if deprecated.load(Ordering::SeqCst) => Answer::Json(lifecycle(
                json!([place_entry("deprecated", "move to v2", None)]),
            )),
            _ => defaults(t, r),
        })
        .await
    };
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let reads = fake.wait_for(catalog::LIFECYCLE, 1).await.len();
    let entry = |http| async move {
        let (_, body) = http_get(http, "/api/v1/catalog").await;
        serde_json::from_str::<Value>(&body).unwrap()["entries"][0].clone()
    };
    assert_eq!(entry(http).await["lifecycle"], "active");
    // The next refresh (every 100 ms here) takes the deprecation in.
    deprecated.store(true, Ordering::SeqCst);
    wait_for_lifecycle(&fake, reads + 1).await;
    assert_eq!(entry(http).await["lifecycle"], "deprecated");
    assert_eq!(entry(http).await["deprecationMessage"], "move to v2");
    // The add-on goes away: the last cache is kept, and enforced.
    fake.disconnect();
    wait_for_state(http, "lost").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(entry(http).await["lifecycle"], "deprecated");
    let mut sender = FakeClient::register(addr, "billing", &[], &[]).await;
    sender
        .tx
        .send(request("r1", RequestKind::Command, PLACE, json!({})))
        .await
        .unwrap();
    assert_eq!(
        expect_notice(&mut sender).await.kind,
        NoticeKind::Deprecated as i32
    );
}

#[tokio::test]
async fn retire_at_in_the_past_refuses_new_registrations() {
    let (addr, _http) = hub(config()).await;
    // Deprecated with a retirement date one second ahead: it passes while the pod serves.
    let at = std::time::SystemTime::now() + Duration::from_secs(1);
    let retire_at = snodra_server::catalog_api::rfc3339(at);
    let fake = {
        let retire_at = retire_at.clone();
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE => Answer::Json(lifecycle(json!([place_entry(
                "deprecated",
                "move to v2",
                Some(&retire_at)
            )]))),
            _ => defaults(t, r),
        })
        .await
    };
    wait_for_lifecycle(&fake, 1).await;
    let mut serving = register_orders(addr).await;
    serving.expect_ack().await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    // The serving pod keeps serving and requests still route to it.
    let sender = FakeClient::register(addr, "billing", &[], &[]).await;
    sender
        .tx
        .send(request("r1", RequestKind::Command, PLACE, json!({})))
        .await
        .unwrap();
    loop {
        match serving.next_within(Duration::from_secs(5)).await {
            Some(Ok(ServerMessage {
                message: Some(server_message::Message::Request(r)),
            })) => {
                assert_eq!(r.r#type, PLACE);
                break;
            }
            Some(Ok(_)) => continue,
            other => panic!("the request was not routed: {other:?}"),
        }
    }
    // A new registration of the contract is refused.
    let mut late = register_orders(addr).await;
    let status = late.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("retired"), "{}", status.message());
}

#[tokio::test]
async fn watch_reports_lifecycle_change() {
    use snodra_server::proto::{CatalogChangeOp, WatchCatalogRequest, catalog_change};
    use tokio_stream::StreamExt;
    let (addr, _http) = hub(config()).await;
    let deprecated = Arc::new(AtomicBool::new(false));
    let fake = {
        let deprecated = Arc::clone(&deprecated);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::LIFECYCLE if deprecated.load(Ordering::SeqCst) => {
                Answer::Json(lifecycle(json!([place_entry(
                    "deprecated",
                    "move to v2",
                    Some("2099-01-01T00:00:00Z")
                )])))
            }
            _ => defaults(t, r),
        })
        .await
    };
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    fake.wait_for(catalog::RECORD, 1).await;
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut watch = CatalogClient::new(channel)
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();
    // The snapshot, then SYNCED.
    loop {
        let c = watch.next().await.unwrap().unwrap();
        if c.op() == CatalogChangeOp::Synced {
            break;
        }
    }
    deprecated.store(true, Ordering::SeqCst);
    let changed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let c = watch.next().await.unwrap().unwrap();
            if c.op() == CatalogChangeOp::Changed
                && let Some(catalog_change::Subject::Entry(e)) = &c.subject
                && e.r#type == PLACE
            {
                return e.clone();
            }
        }
    })
    .await
    .expect("a CHANGED for the deprecated contract");
    assert_eq!(changed.lifecycle, ContractLifecycle::Deprecated as i32);
    assert_eq!(changed.deprecation_message, "move to v2");
    assert!(changed.retire_at_ms > 0);
    let check = changed.last_check.expect("its last check");
    assert_eq!(check.verdict, CompatibilityVerdict::New as i32);
    // Refreshes that change nothing tell nothing.
    let quiet = tokio::time::timeout(Duration::from_millis(400), watch.next()).await;
    assert!(quiet.is_err(), "no CHANGED without a change: {quiet:?}");
}

/// A hub with the add-on, a write token and an ACL in `enforce` with an admin and a plain entry.
async fn admin_hub(write: Option<&str>) -> (SocketAddr, SocketAddr, TempDir) {
    let dir = TempDir::new();
    let mut text = acl_entry("tok-plain", "plain", &[], &[]);
    text.push_str(&format!(
        "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"platform-admin\"\ncatalog-admin = true\n\n",
        snodra_server::auth::hash_token("tok-admin")
    ));
    text.push_str(&format!(
        "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"snodra-catalog\"\ncatalog = true\n\n",
        snodra_server::auth::hash_token("tok-catalog")
    ));
    let acl = dir.write("acl.toml", &text);
    let (addr, http) = hub(Config {
        catalog_refresh: Duration::from_millis(100),
        dashboard_token: Some(snodra_server::auth::Secret::new(READ)),
        dashboard_write_token: write.map(snodra_server::auth::Secret::new),
        ..auth_config(AuthMode::Enforce, &acl)
    })
    .await;
    (addr, http, dir)
}

async fn admin_fake(
    addr: SocketAddr,
    answer: impl Fn(&str, &Value) -> Answer + Send + Sync + 'static,
) -> FakeCatalog {
    let mut c = FakeClient::register_spec(
        addr,
        &Spec {
            service: catalog::SERVICE,
            queries: catalog::QUERIES.to_vec(),
            commands: catalog::COMMANDS.to_vec(),
            token: Some("tok-catalog"),
            ..Spec::default()
        },
    )
    .await;
    c.expect_ack().await;
    FakeCatalog::run(c, answer)
}

fn place_ref() -> Value {
    json!({"type": PLACE, "kind": "command", "payloadVersion": 1, "responseVersion": 1})
}

#[tokio::test]
async fn admin_write_needs_catalog_admin_or_write_token() {
    let (addr, http, _dir) = admin_hub(Some(WRITE)).await;
    let fake = admin_fake(addr, defaults).await;
    let policy = || Some(json!({"policy": "FULL"}));
    let path = "/api/v1/catalog/policies/orders.PlaceOrder";
    assert_eq!(http_json(http, "PUT", path, None, policy()).await.0, 401);
    assert_eq!(
        http_json(http, "PUT", path, Some("nope"), policy()).await.0,
        401
    );
    let (status, body) = http_json(http, "PUT", path, Some(READ), policy()).await;
    assert_eq!(status, 403, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("read-only"),
        "{body}"
    );
    let (status, body) = http_json(http, "PUT", path, Some("tok-plain"), policy()).await;
    assert_eq!(status, 403, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("catalog-admin"),
        "{body}"
    );
    assert!(fake.of(catalog::SET_POLICY).is_empty());
    assert_eq!(
        http_json(http, "PUT", path, Some(WRITE), policy()).await.0,
        200
    );
    assert_eq!(
        http_json(http, "PUT", path, Some("tok-admin"), policy())
            .await
            .0,
        200
    );
    assert_eq!(fake.of(catalog::SET_POLICY).len(), 2);
    // Reads take the dashboard token, like every other read.
    assert_eq!(
        http_json(http, "GET", "/api/v1/catalog/history", None, None)
            .await
            .0,
        401
    );
    let (status, body) = http_json(
        http,
        "GET",
        "/api/v1/catalog/audit?limit=5",
        Some(READ),
        None,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["entries"], json!([]));
    assert_eq!(fake.of(catalog::AUDIT)[0]["limit"], 5);
    // Without a write token or any catalog-admin entry the actions are disabled.
    let (_addr2, http2) = hub(config()).await;
    let (status, body) = http_json(http2, "PUT", path, Some(WRITE), policy()).await;
    assert_eq!(status, 403, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("disabled"),
        "{body}"
    );
}

#[tokio::test]
async fn admin_action_is_forwarded_with_actor() {
    let (addr, http, _dir) = admin_hub(Some(WRITE)).await;
    let fake = admin_fake(addr, |t, r| match t {
        catalog::RETIRE => Answer::Refuse(
            "INVALID_REQUEST",
            "orders.PlaceOrder is not deprecated".into(),
        ),
        catalog::HISTORY => Answer::Json(json!({"versions": [], "next": "c2"})),
        _ => defaults(t, r),
    })
    .await;
    let (status, body) = http_json(
        http,
        "POST",
        "/api/v1/catalog/lifecycle/deprecate",
        Some(WRITE),
        Some(json!({"contract": place_ref(), "message": "move to v2",
            "retireAt": "2099-01-01T00:00:00Z", "actor": "forged"})),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let seen = fake.of(catalog::DEPRECATE);
    assert_eq!(seen[0]["actor"], "write-token");
    assert!(seen[0]["hubId"].as_str().is_some_and(|h| !h.is_empty()));
    assert_eq!(seen[0]["message"], "move to v2");
    assert_eq!(seen[0]["retireAt"], "2099-01-01T00:00:00Z");
    assert_eq!(seen[0]["contract"], place_ref());
    for (action, token, actor) in [
        ("undeprecate", "tok-admin", "platform-admin"),
        ("accept", "tok-admin", "platform-admin"),
        ("retire", "tok-admin", "platform-admin"),
    ] {
        let (status, body) = http_json(
            http,
            "POST",
            &format!("/api/v1/catalog/lifecycle/{action}"),
            Some(token),
            Some(json!({"contract": place_ref()})),
        )
        .await;
        if action == "retire" {
            // The add-on's refusal is a 400 with its message.
            assert_eq!(status, 400, "{body}");
            assert_eq!(body["error"], "orders.PlaceOrder is not deprecated");
        } else {
            assert_eq!(status, 200, "{body}");
        }
        let t = match action {
            "retire" => catalog::RETIRE,
            "accept" => catalog::ACCEPT,
            _ => catalog::UNDEPRECATE,
        };
        assert_eq!(fake.of(t)[0]["actor"], actor);
    }
    let (_, _) = http_json(
        http,
        "PUT",
        "/api/v1/catalog/policies/orders.PlaceOrder",
        Some("tok-admin"),
        Some(json!({"policy": "BACKWARD_TRANSITIVE"})),
    )
    .await;
    let set = fake.of(catalog::SET_POLICY);
    assert_eq!(
        (&set[0]["type"], &set[0]["policy"], &set[0]["actor"]),
        (
            &json!(PLACE),
            &json!("BACKWARD_TRANSITIVE"),
            &json!("platform-admin")
        )
    );
    // A malformed body never reaches the add-on.
    let (status, _) = http_json(
        http,
        "POST",
        "/api/v1/catalog/lifecycle/retire",
        Some(WRITE),
        Some(json!({"contract": "nope"})),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(fake.of(catalog::RETIRE).len(), 1);
    // History passes its filters and the cursor through.
    let (status, body) = http_json(
        http,
        "GET",
        "/api/v1/catalog/history?type=orders.PlaceOrder&limit=10&after=c1",
        Some(READ),
        None,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["next"], "c2");
    assert_eq!(
        fake.of(catalog::HISTORY)[0],
        json!({"type": PLACE, "limit": 10, "after": "c1"})
    );
}

/// Waits until the add-on state (read with the dashboard token) is `state`.
async fn wait_for_state_read(http: SocketAddr, state: &str) {
    for _ in 0..500 {
        let (_, v) = http_json(http, "GET", "/api/v1/catalog", Some(READ), None).await;
        if v["addon"]["state"] == state {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the add-on never became {state}");
}

#[tokio::test]
async fn admin_without_addon_is_503() {
    let (addr, http, _dir) = admin_hub(Some(WRITE)).await;
    let body = || Some(json!({"contract": place_ref()}));
    let path = "/api/v1/catalog/lifecycle/retire";
    let expect_503 = |(status, body): (u16, Value)| {
        assert_eq!(status, 503, "{body}");
        assert_eq!(body["error"], "snodra-catalog is not connected");
    };
    // Absent.
    expect_503(http_json(http, "POST", path, Some(WRITE), body()).await);
    expect_503(http_json(http, "GET", "/api/v1/catalog/history", Some(READ), None).await);
    // Lost.
    let fake = admin_fake(addr, defaults).await;
    wait_for_state_read(http, "live").await;
    fake.disconnect();
    wait_for_state_read(http, "lost").await;
    expect_503(http_json(http, "POST", path, Some(WRITE), body()).await);
    expect_503(http_json(http, "GET", "/api/v1/catalog/audit", Some(READ), None).await);
    // Live, but its database is down: the add-on answers UNAVAILABLE, a 503 too.
    let _down = admin_fake(addr, |t, r| match t {
        catalog::RETIRE => Answer::Refuse("UNAVAILABLE", "the database is unreachable".into()),
        _ => defaults(t, r),
    })
    .await;
    wait_for_state_read(http, "live").await;
    let (status, body) = http_json(http, "POST", path, Some(WRITE), body()).await;
    assert_eq!(status, 503, "{body}");
}

#[tokio::test]
async fn the_catalogue_says_whether_its_actions_are_configured() {
    let catalog_admin = |http| async move {
        let (_, v) = http_json(http, "GET", "/api/v1/catalog", Some(READ), None).await;
        v["addon"]["catalogAdmin"].clone()
    };
    // A write token.
    let (_, http, _dir) = admin_hub(Some(WRITE)).await;
    assert_eq!(catalog_admin(http).await, json!(true));
    // No write token, but an ACL entry with catalog-admin.
    let (_, http, _dir) = admin_hub(None).await;
    assert_eq!(catalog_admin(http).await, json!(true));
    // Neither: the page hides the actions.
    let (_, http) = hub(config()).await;
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["addon"]["catalogAdmin"], json!(false));
}

#[tokio::test]
async fn the_catalogue_lists_at_most_a_thousand_policies() {
    let (addr, http) = hub(config()).await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::LIFECYCLE => {
            let policies: Vec<Value> = (0..1001)
                .map(|n| json!({"type": format!("t.T{n:04}"), "policy": "FULL"}))
                .collect();
            Answer::Json(json!({"entries": [], "policies": policies, "at": "2026-12-27T00:00:00Z"}))
        }
        _ => defaults(t, r),
    })
    .await;
    wait_for_lifecycle(&fake, 1).await;
    let addon = addon_view(http).await;
    assert_eq!(addon["policies"].as_array().unwrap().len(), 1000);
    assert_eq!(addon["policies"][0]["type"], "t.T0000");
    assert_eq!(addon["policiesTruncated"], json!(true));
}

#[tokio::test]
async fn an_admin_action_answers_without_waiting_for_the_lifecycle_reading() {
    let (addr, http, _dir) = admin_hub(Some(WRITE)).await;
    let fake = admin_fake(addr, |t, r| match t {
        catalog::LIFECYCLE => Answer::Delay(Duration::from_secs(3), Box::new(defaults(t, r))),
        _ => defaults(t, r),
    })
    .await;
    wait_for_state_read(http, "live").await;
    let started = Instant::now();
    let (status, body) = http_json(
        http,
        "POST",
        "/api/v1/catalog/lifecycle/retire",
        Some(WRITE),
        Some(json!({"contract": place_ref()})),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(fake.of(catalog::RETIRE).len(), 1);
}

#[tokio::test]
async fn a_late_check_the_addon_refuses_leaves_the_queue_as_not_proved() {
    let (addr, http) = hub(config()).await;
    let first = FakeCatalog::start(addr, defaults).await;
    wait_for_state(http, "live").await;
    first.disconnect();
    wait_for_state(http, "lost").await;
    let mut early = register_orders(addr).await;
    early.expect_ack().await;
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 1);
    // The add-on is back and refuses every check: the queue still drains, the head never
    // blocks it.
    let second = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Refuse("INVALID_REQUEST", "payloadSchema is too large".into()),
        _ => defaults(t, r),
    })
    .await;
    second.wait_for(catalog::CHECK, 1).await;
    for _ in 0..200 {
        if addon_view(http).await["uncheckedRegistrations"] == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 0);
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let view: Value = serde_json::from_str(&body).unwrap();
    let check = &view["entries"][0]["lastCheck"];
    assert_eq!(check["verdict"], "cannot-prove", "{view}");
    assert!(
        check["reasons"][0]
            .as_str()
            .unwrap()
            .starts_with("refused by snodra-catalog: payloadSchema is too large"),
        "{check}"
    );
    // A check refused at registration accepts it as not proved, never queued.
    let mut other = FakeClient::connect(addr).await;
    let mut reg = orders(&other.instance_id, "billing", None);
    reg.event_contracts.clear();
    reg.command_types = vec!["billing.Charge".into()];
    reg.contracts[0].r#type = "billing.Charge".into();
    other.send_raw_register(reg).await;
    other.expect_ack().await;
    second.wait_for(catalog::CHECK, 2).await;
    assert_eq!(addon_view(http).await["uncheckedRegistrations"], 0);
    drop(early);
}

#[tokio::test]
async fn an_accept_makes_the_last_check_compatible() {
    let (addr, http) = hub(Config {
        dashboard_write_token: Some(snodra_server::auth::Secret::new(WRITE)),
        ..config()
    })
    .await;
    let fake = FakeCatalog::start(addr, |t, r| match t {
        catalog::CHECK => Answer::Json(verdicts(r, "incompatible", &["payload v1: /x"], "warn")),
        _ => defaults(t, r),
    })
    .await;
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    let place = |v: &Value| {
        v["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == PLACE)
            .cloned()
            .unwrap()
    };
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let entry = place(&serde_json::from_str(&body).unwrap());
    assert_eq!(entry["lastCheck"]["verdict"], "incompatible");
    // The verdict and its reasons are recorded for the add-on to keep.
    let records = fake.wait_for(catalog::RECORD, 1).await;
    assert_eq!(records[0]["verdicts"][0], "incompatible");
    assert_eq!(records[0]["reasons"][0], json!(["payload v1: /x"]));
    let (status, body) = http_json(
        http,
        "POST",
        "/api/v1/catalog/lifecycle/accept",
        Some(WRITE),
        Some(json!({"contract": place_ref(), "actor": "forged"})),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let seen = fake.of(catalog::ACCEPT);
    assert_eq!(seen[0]["actor"], "write-token");
    assert_eq!(seen[0]["contract"], place_ref());
    let (_, body) = http_get(http, "/api/v1/catalog").await;
    let entry = place(&serde_json::from_str(&body).unwrap());
    assert_eq!(entry["lastCheck"]["verdict"], "compatible", "{entry}");
    assert_eq!(entry["lastCheck"]["reasons"][0], "accepted by write-token");
}

#[tokio::test]
async fn a_failing_record_waits_as_its_keys_and_is_sent_with_the_documents() {
    let (addr, _http) = hub(config()).await;
    let fail = Arc::new(AtomicBool::new(true));
    let fake = {
        let fail = Arc::clone(&fail);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::RECORD if fail.load(Ordering::SeqCst) => {
                Answer::Refuse("UNAVAILABLE", "the catalogue's database failed".into())
            }
            _ => defaults(t, r),
        })
        .await
    };
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    fake.wait_for(catalog::RECORD, 2).await;
    fail.store(false, Ordering::SeqCst);
    // Once the add-on records again, the documents are read from the registry and sent.
    for _ in 0..300 {
        let ok = fake.of(catalog::RECORD).len();
        tokio::time::sleep(Duration::from_millis(20)).await;
        if fake.of(catalog::RECORD).len() == ok && ok >= 3 {
            break;
        }
    }
    let last = fake.of(catalog::RECORD).pop().unwrap();
    assert_eq!(last["contracts"][0]["instance"], pod.instance_id.as_str());
    assert!(last["contracts"][0]["payloadSchema"].is_object(), "{last}");
    assert_eq!(last["verdicts"][0], "new");
}

#[tokio::test]
async fn a_late_incompatible_verdict_refuses_new_pods_until_an_admin_accepts_it() {
    let (addr, http) = hub(Config {
        dashboard_write_token: Some(snodra_server::auth::Secret::new(WRITE)),
        ..config()
    })
    .await;
    let first = FakeCatalog::start(addr, defaults).await;
    wait_for_state(http, "live").await;
    first.disconnect();
    wait_for_state(http, "lost").await;
    // Registered unchecked while the add-on is away.
    let mut pod = register_orders(addr).await;
    pod.expect_ack().await;
    // The add-on comes back: as snodra-catalog does, it keeps the recorded verdict and answers
    // it for the same documents until an Accept.
    let accepted = Arc::new(AtomicBool::new(false));
    let fake = {
        let accepted = Arc::clone(&accepted);
        FakeCatalog::start(addr, move |t, r| match t {
            catalog::CHECK if accepted.load(Ordering::SeqCst) => {
                Answer::Json(verdicts(r, "compatible", &[], "refuse"))
            }
            catalog::CHECK => Answer::Json(verdicts(
                r,
                "incompatible",
                &["payload v1: /properties/id: required by the reader"],
                "refuse",
            )),
            catalog::ACCEPT => {
                accepted.store(true, Ordering::SeqCst);
                Answer::Json(json!({}))
            }
            _ => defaults(t, r),
        })
        .await
    };
    // The late check is recorded with its verdict and reasons.
    let records = fake.wait_for(catalog::RECORD, 1).await;
    assert_eq!(records[0]["verdicts"][0], "incompatible");
    assert!(
        records[0]["reasons"][0][0]
            .as_str()
            .unwrap()
            .contains("/properties/id")
    );
    expect_notice(&mut pod).await;
    // A new pod with the same documents, on another instance: refused (the first pod is live
    // with them, so the check is asked only once it leaves).
    drop(pod);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut refused = register_orders(addr).await;
    let status = refused.expect_closed().await;
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert!(
        status.message().contains("incompatible"),
        "{}",
        status.message()
    );
    let (status, body) = http_json(
        http,
        "POST",
        "/api/v1/catalog/lifecycle/accept",
        Some(WRITE),
        Some(json!({"contract": place_ref()})),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let mut ok = register_orders(addr).await;
    ok.expect_ack().await;
}
