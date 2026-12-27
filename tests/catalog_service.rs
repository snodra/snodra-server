//! The `Catalog` gRPC service (List, Get and Watch) against an in-process hub: contracts
//! registered through the real `Register` path, read back over tonic.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::{
    FakeClient, TempDir, acl_entry, auth_config, http_get, start_hub, start_hub_with_http,
};
use snodra_server::auth::AuthMode;
use snodra_server::config::Config;
use snodra_server::proto::catalog_client::CatalogClient;
use snodra_server::proto::{
    CatalogChange, CatalogChangeOp, CatalogEntry, ContractKind, ContractLifecycle, Credentials,
    ErrorCode, EventContract, GetCatalogRequest, GetEventCatalogRequest, ListCatalogRequest,
    MessageContract, Register, RequestKind, RequestMode, WatchCatalogRequest, catalog_change,
    client_message, credentials, server_message,
};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status, Streaming};

const PLACE_PAYLOAD: &[u8] = br#"{"properties":{"id":{"type":"string"}},"type":"object"}"#;
const PLACE_RESPONSE: &[u8] = br#"{"type":"object"}"#;
const GET_PAYLOAD: &[u8] = br#"{"type":"string"}"#;
const GET_RESPONSE: &[u8] = br#"{"properties":{"total":{"type":"integer"}},"type":"object"}"#;

fn contract(
    type_name: &str,
    kind: ContractKind,
    versions: (u32, u32),
    payload: &[u8],
    response: &[u8],
) -> MessageContract {
    MessageContract {
        r#type: type_name.to_string(),
        kind: kind as i32,
        shared: false,
        subscription: false,
        payload_version: versions.0,
        response_version: versions.1,
        payload_schema: payload.to_vec(),
        response_schema: response.to_vec(),
        schema_override: false,
    }
}

fn register(instance_id: &str, token: Option<&str>) -> Register {
    Register {
        instance_id: instance_id.to_string(),
        service_name: "orders".to_string(),
        command_types: vec!["orders.PlaceOrder".to_string()],
        query_types: vec!["orders.GetOrder".to_string()],
        contracts: vec![
            contract(
                "orders.PlaceOrder",
                ContractKind::Command,
                (1, 1),
                PLACE_PAYLOAD,
                PLACE_RESPONSE,
            ),
            contract(
                "orders.GetOrder",
                ContractKind::Query,
                (2, 1),
                GET_PAYLOAD,
                GET_RESPONSE,
            ),
        ],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        credentials: token.map(|t| Credentials {
            kind: Some(credentials::Kind::Token(t.to_string())),
        }),
        ..Register::default()
    }
}

/// Registers one instance of `orders` with two contracts and keeps it connected.
async fn serve_orders(addr: SocketAddr, token: Option<&str>) -> FakeClient {
    let mut c = FakeClient::connect(addr).await;
    let id = c.instance_id.clone();
    c.send_raw_register(register(&id, token)).await;
    c.expect_ack().await;
    c
}

async fn client(addr: SocketAddr) -> CatalogClient<Channel> {
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    CatalogClient::new(channel)
}

fn get(type_name: &str, payload_version: u32, response_version: u32) -> GetCatalogRequest {
    GetCatalogRequest {
        r#type: type_name.to_string(),
        payload_version,
        response_version,
    }
}

fn with_token<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

fn assert_get_order(entry: &CatalogEntry, instance: &str) {
    assert_eq!(entry.r#type, "orders.GetOrder");
    assert_eq!(entry.kind, ContractKind::Query as i32);
    assert_eq!((entry.payload_version, entry.response_version), (2, 1));
    assert_eq!(entry.payload_schema, GET_PAYLOAD);
    assert_eq!(entry.response_schema, GET_RESPONSE);
    assert_eq!(entry.services, ["orders"]);
    assert_eq!(entry.instances, [instance]);
}

#[tokio::test]
async fn list_returns_every_live_contract_sorted_by_type() {
    let addr = start_hub(Config::default()).await;
    let orders = serve_orders(addr, None).await;

    let entries = client(addr)
        .await
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;

    let types: Vec<_> = entries.iter().map(|e| e.r#type.as_str()).collect();
    assert_eq!(types, ["orders.GetOrder", "orders.PlaceOrder"]);
    assert_get_order(&entries[0], &orders.instance_id);
    let place = &entries[1];
    assert_eq!(place.kind, ContractKind::Command as i32);
    assert_eq!((place.payload_version, place.response_version), (1, 1));
    assert_eq!(place.payload_schema, PLACE_PAYLOAD);
    assert_eq!(place.response_schema, PLACE_RESPONSE);
    assert_eq!(place.services, ["orders"]);
    assert_eq!(place.instances, [orders.instance_id.as_str()]);
}

#[tokio::test]
async fn list_of_an_empty_hub_is_empty() {
    let addr = start_hub(Config::default()).await;
    let entries = client(addr)
        .await
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert!(entries.is_empty());
}

#[tokio::test]
async fn list_names_every_instance_serving_a_contract() {
    let addr = start_hub(Config::default()).await;
    let first = serve_orders(addr, None).await;
    let second = serve_orders(addr, None).await;

    let entries = client(addr)
        .await
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;

    let mut ids = vec![first.instance_id.clone(), second.instance_id.clone()];
    ids.sort();
    assert_eq!(entries.len(), 2);
    for entry in &entries {
        assert_eq!(entry.services, ["orders"]);
        assert_eq!(entry.instances, ids);
    }
}

#[tokio::test]
async fn get_matches_the_type_and_both_versions() {
    let addr = start_hub(Config::default()).await;
    let orders = serve_orders(addr, None).await;

    let entry = client(addr)
        .await
        .get(get("orders.GetOrder", 2, 1))
        .await
        .unwrap()
        .into_inner();

    assert_get_order(&entry, &orders.instance_id);
}

#[tokio::test]
async fn get_reads_absent_versions_as_one() {
    let addr = start_hub(Config::default()).await;
    let _orders = serve_orders(addr, None).await;

    let entry = client(addr)
        .await
        .get(get("orders.PlaceOrder", 0, 0))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(entry.r#type, "orders.PlaceOrder");
    assert_eq!((entry.payload_version, entry.response_version), (1, 1));
    assert_eq!(entry.payload_schema, PLACE_PAYLOAD);
}

#[tokio::test]
async fn get_of_an_unknown_type_is_not_found() {
    let addr = start_hub(Config::default()).await;
    let _orders = serve_orders(addr, None).await;

    let status = client(addr)
        .await
        .get(get("orders.Unknown", 1, 1))
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::NotFound);
    assert!(status.message().contains("orders.Unknown"));
}

#[tokio::test]
async fn get_of_an_unserved_version_is_not_found() {
    let addr = start_hub(Config::default()).await;
    let _orders = serve_orders(addr, None).await;

    // orders.GetOrder is served at 2/1 only.
    for (payload, response) in [(1, 1), (2, 2), (3, 1)] {
        let status = client(addr)
            .await
            .get(get("orders.GetOrder", payload, response))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound, "{payload}/{response}");
        assert_eq!(
            status.message(),
            format!("no live contract orders.GetOrder (payload {payload}, response {response})")
        );
    }
}

#[tokio::test]
async fn get_without_a_type_is_invalid_argument() {
    let addr = start_hub(Config::default()).await;
    let status = client(addr).await.get(get("", 1, 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn a_contract_leaves_the_catalogue_with_its_last_instance() {
    let addr = start_hub(Config::default()).await;
    let orders = serve_orders(addr, None).await;
    let mut catalog = client(addr).await;
    assert_eq!(
        catalog
            .list(ListCatalogRequest::default())
            .await
            .unwrap()
            .into_inner()
            .entries
            .len(),
        2
    );

    drop(orders);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let entries = catalog
            .list(ListCatalogRequest::default())
            .await
            .unwrap()
            .into_inner()
            .entries;
        if entries.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "contracts still listed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let status = catalog.get(get("orders.GetOrder", 2, 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
}

async fn auth_hub(mode: AuthMode) -> (SocketAddr, TempDir) {
    let dir = TempDir::new();
    let acl = dir.write(
        "acl.toml",
        &acl_entry("tok-orders", "orders", &["orders.*"], &[]),
    );
    let addr = start_hub(auth_config(mode, &acl)).await;
    (addr, dir)
}

#[tokio::test]
async fn enforce_refuses_a_catalog_call_without_a_valid_credential() {
    let (addr, _dir) = auth_hub(AuthMode::Enforce).await;
    let _orders = serve_orders(addr, Some("tok-orders")).await;
    let mut catalog = client(addr).await;

    let status = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = catalog.get(get("orders.GetOrder", 2, 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = catalog
        .list(with_token(ListCatalogRequest::default(), "not-a-token"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

#[tokio::test]
async fn enforce_serves_a_catalog_call_with_a_registered_token() {
    let (addr, _dir) = auth_hub(AuthMode::Enforce).await;
    let orders = serve_orders(addr, Some("tok-orders")).await;
    let mut catalog = client(addr).await;

    let entries = catalog
        .list(with_token(ListCatalogRequest::default(), "tok-orders"))
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(entries.len(), 2);
    let entry = catalog
        .get(with_token(get("orders.GetOrder", 2, 1), "tok-orders"))
        .await
        .unwrap()
        .into_inner();
    assert_get_order(&entry, &orders.instance_id);
}

#[tokio::test]
async fn permissive_serves_an_unauthenticated_catalog_call() {
    let (addr, _dir) = auth_hub(AuthMode::Permissive).await;
    let _orders = serve_orders(addr, Some("tok-orders")).await;
    let mut catalog = client(addr).await;

    let entries = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(entries.len(), 2);
    assert!(catalog.get(get("orders.GetOrder", 2, 1)).await.is_ok());
}

/// The next message of a `Watch` stream (3 s at most): a change, or the status that ended it.
async fn next_change(stream: &mut Streaming<CatalogChange>) -> Result<CatalogChange, Status> {
    tokio::time::timeout(Duration::from_secs(3), stream.message())
        .await
        .expect("a watch message within 3 s")
        .map(|m| m.expect("the watch stream is still open"))
}

/// The op and the subject's type, versions and instances of a change.
fn summary(change: &CatalogChange) -> (CatalogChangeOp, String, u32, Vec<String>) {
    let op = change.op();
    match &change.subject {
        Some(catalog_change::Subject::Entry(e)) => {
            (op, e.r#type.clone(), e.payload_version, e.instances.clone())
        }
        Some(catalog_change::Subject::Event(e)) => {
            (op, e.r#type.clone(), e.payload_version, e.instances.clone())
        }
        None => (op, String::new(), 0, vec![]),
    }
}

fn sorted(ids: &[&str]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(|s| s.to_string()).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn watch_sends_snapshot_then_synced() {
    let addr = start_hub(Config::default()).await;
    let mut orders = FakeClient::connect(addr).await;
    let id = orders.instance_id.clone();
    let mut reg = register(&id, None);
    reg.event_contracts = vec![EventContract {
        r#type: "orders.OrderPlaced".to_string(),
        payload_version: 3,
        payload_schema: PLACE_RESPONSE.to_vec(),
        schema_override: false,
    }];
    orders.send_raw_register(reg).await;
    orders.expect_ack().await;

    let mut stream = client(addr)
        .await
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();

    let first = next_change(&mut stream).await.unwrap();
    assert_eq!(first.op(), CatalogChangeOp::Added);
    let Some(catalog_change::Subject::Entry(entry)) = &first.subject else {
        panic!("a contract first, got {first:?}");
    };
    assert_get_order(entry, &id);
    assert_eq!(entry.lifecycle(), ContractLifecycle::Active);
    assert_eq!(
        (
            entry.requests_routed,
            entry.last_routed_at_ms,
            entry.retire_at_ms
        ),
        (0, 0, 0)
    );
    assert!(entry.deprecation_message.is_empty());

    let second = next_change(&mut stream).await.unwrap();
    assert_eq!(
        summary(&second),
        (
            CatalogChangeOp::Added,
            "orders.PlaceOrder".to_string(),
            1,
            vec![id.clone()]
        )
    );

    let third = next_change(&mut stream).await.unwrap();
    assert_eq!(third.op(), CatalogChangeOp::Added);
    let Some(catalog_change::Subject::Event(event)) = &third.subject else {
        panic!("the event contract third, got {third:?}");
    };
    assert_eq!(event.r#type, "orders.OrderPlaced");
    assert_eq!(event.payload_version, 3);
    assert_eq!(event.payload_schema, PLACE_RESPONSE);
    assert_eq!(event.services, ["orders"]);
    assert_eq!(event.instances, [id.as_str()]);
    assert_eq!(event.lifecycle(), ContractLifecycle::Active);

    let synced = next_change(&mut stream).await.unwrap();
    assert_eq!(synced.op(), CatalogChangeOp::Synced);
    assert!(synced.subject.is_none());
}

#[tokio::test]
async fn watch_reports_added_changed_removed() {
    let addr = start_hub(Config::default()).await;
    let first = serve_orders(addr, None).await;
    let mut stream = client(addr)
        .await
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();
    for _ in 0..2 {
        assert_eq!(
            next_change(&mut stream).await.unwrap().op(),
            CatalogChangeOp::Added
        );
    }
    assert_eq!(
        next_change(&mut stream).await.unwrap().op(),
        CatalogChangeOp::Synced
    );

    // A second instance of both live contracts: each is CHANGED, served by two instances.
    let second = serve_orders(addr, None).await;
    let both = sorted(&[&first.instance_id, &second.instance_id]);
    for (type_name, version) in [("orders.GetOrder", 2), ("orders.PlaceOrder", 1)] {
        assert_eq!(
            summary(&next_change(&mut stream).await.unwrap()),
            (
                CatalogChangeOp::Changed,
                type_name.to_string(),
                version,
                both.clone()
            )
        );
    }

    // The first leaves: CHANGED, served by the second alone.
    let second_id = second.instance_id.clone();
    drop(first);
    for (type_name, version) in [("orders.GetOrder", 2), ("orders.PlaceOrder", 1)] {
        assert_eq!(
            summary(&next_change(&mut stream).await.unwrap()),
            (
                CatalogChangeOp::Changed,
                type_name.to_string(),
                version,
                vec![second_id.clone()]
            )
        );
    }

    // The last one leaves: REMOVED.
    drop(second);
    for (type_name, version) in [("orders.GetOrder", 2), ("orders.PlaceOrder", 1)] {
        let removed = next_change(&mut stream).await.unwrap();
        let (op, t, v, instances) = summary(&removed);
        assert_eq!(
            (op, t.as_str(), v),
            (CatalogChangeOp::Removed, type_name, version)
        );
        // The subject as it was, with no instance and no service left.
        assert!(instances.is_empty());
        let Some(catalog_change::Subject::Entry(entry)) = &removed.subject else {
            panic!("a contract, got {removed:?}");
        };
        assert!(entry.services.is_empty());
    }

    // A new contract: ADDED.
    let mut billing = FakeClient::connect(addr).await;
    let billing_id = billing.instance_id.clone();
    billing
        .send_raw_register(Register {
            instance_id: billing_id.clone(),
            service_name: "billing".to_string(),
            command_types: vec!["billing.Charge".to_string()],
            contracts: vec![contract(
                "billing.Charge",
                ContractKind::Command,
                (1, 1),
                PLACE_PAYLOAD,
                PLACE_RESPONSE,
            )],
            initial_permits: common::PERMITS,
            client_version: "fake-client/1.0".into(),
            ..Register::default()
        })
        .await;
    billing.expect_ack().await;
    assert_eq!(
        summary(&next_change(&mut stream).await.unwrap()),
        (
            CatalogChangeOp::Added,
            "billing.Charge".to_string(),
            1,
            vec![billing_id]
        )
    );
}

#[tokio::test]
async fn watch_with_catalogue_off_sends_only_synced() {
    let addr = start_hub(Config {
        catalog: false,
        ..Config::default()
    })
    .await;
    let _orders = serve_orders(addr, None).await;
    let mut stream = client(addr)
        .await
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();

    let synced = next_change(&mut stream).await.unwrap();
    assert_eq!(synced.op(), CatalogChangeOp::Synced);
    assert!(synced.subject.is_none());
    // Nothing else, and the stream stays open (a new instance changes nothing visible).
    let _more = serve_orders(addr, None).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.message())
            .await
            .is_err(),
        "nothing after SYNCED"
    );
}

#[tokio::test]
async fn watch_requires_authentication_like_list() {
    let (addr, _dir) = auth_hub(AuthMode::Enforce).await;
    let _orders = serve_orders(addr, Some("tok-orders")).await;
    let mut catalog = client(addr).await;

    let status = catalog.watch(WatchCatalogRequest {}).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = catalog
        .watch(with_token(WatchCatalogRequest {}, "not-a-token"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);

    let mut stream = catalog
        .watch(with_token(WatchCatalogRequest {}, "tok-orders"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        next_change(&mut stream).await.unwrap().op(),
        CatalogChangeOp::Added
    );
}

/// A schema of about `size` bytes: an object with one long description.
fn big_schema(size: usize) -> Vec<u8> {
    format!(
        r#"{{"description":"{}","type":"object"}}"#,
        "x".repeat(size)
    )
    .into_bytes()
}

fn single(instance_id: &str, type_name: &str, schema: &[u8]) -> Register {
    Register {
        instance_id: instance_id.to_string(),
        service_name: "orders".to_string(),
        command_types: vec![type_name.to_string()],
        contracts: vec![contract(
            type_name,
            ContractKind::Command,
            (1, 1),
            schema,
            schema,
        )],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    }
}

#[tokio::test]
async fn watch_lagging_watcher_is_closed() {
    let addr = start_hub(Config::default()).await;
    let big = big_schema(16 * 1024);
    let small = PLACE_RESPONSE;

    // A serves orders.Big for the whole test; B moves between orders.Big and orders.Small.
    let mut a = FakeClient::connect(addr).await;
    let a_id = a.instance_id.clone();
    a.send_raw_register(single(&a_id, "orders.Big", &big)).await;
    a.expect_ack().await;
    let mut b = FakeClient::connect(addr).await;
    let b_id = b.instance_id.clone();
    b.send_raw_register(single(&b_id, "orders.Small", small))
        .await;
    b.expect_ack().await;

    // Small HTTP/2 windows: a watcher that does not read stops the hub's sends almost at once,
    // so the changes pile up in the hub's watch buffer.
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .connect()
        .await
        .unwrap();
    let mut stream = CatalogClient::new(channel)
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();

    // 1500 moves of B, two changes each (orders.Big CHANGED, orders.Small ADDED or REMOVED): 3000
    // changes, the watcher reading none of them.
    for i in 0..1500 {
        let reg = if i % 2 == 0 {
            single(&b_id, "orders.Big", &big)
        } else {
            single(&b_id, "orders.Small", small)
        };
        b.send_raw_register(reg).await;
        b.expect_ack().await;
    }

    let mut read = 0;
    let status = loop {
        match next_change(&mut stream).await {
            Ok(_) => read += 1,
            Err(status) => break status,
        }
        assert!(read < 3000, "the lagging watcher was never closed");
    };
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), "catalog watcher fell behind; watch again");
    // The stream ends after the status.
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.message())
            .await
            .map(|m| matches!(m, Ok(None) | Err(_)))
            .unwrap_or(false)
    );
}

#[tokio::test]
async fn watch_ends_when_the_hub_shuts_down() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(snodra_server::serve_with_shutdown(
        Config::default(),
        listener,
        None,
        async move {
            let _ = stop_rx.await;
        },
    ));
    let mut stream = client(addr)
        .await
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        next_change(&mut stream).await.unwrap().op(),
        CatalogChangeOp::Synced
    );

    stop_tx.send(()).unwrap();
    let status = next_change(&mut stream).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "hub shutting down");
    // Well before the drain bound: the open watch was closed, not waited on.
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("serve returned")
        .unwrap()
        .unwrap();
}

mod mtls {
    use std::path::PathBuf;

    use super::*;
    use common::{ClientSpec, Pki, start_hub_with_http};
    use snodra_server::client::{ClientIdentity, Target, Trust};
    use snodra_server::tls::ClientAuthMode;

    const ACL: &str = "[[service]]\nname = \"orders\"\nhandle = [\"orders.*\"]\n";

    struct TlsHub {
        addr: SocketAddr,
        dir: TempDir,
        server_ca: PathBuf,
        clients: Pki,
    }

    async fn start() -> TlsHub {
        let dir = TempDir::new();
        let server = Pki::new("hub CA");
        let (server_ca, cert, key) = server.write(&dir, "hub");
        let clients = Pki::new("client CA");
        let client_ca = dir.write("client-ca.pem", &clients.ca_pem);
        let acl = dir.write("acl.toml", ACL);
        let config = Config {
            tls_cert: Some(cert),
            tls_key: Some(key),
            tls_client_ca: Some(client_ca),
            tls_client_auth: Some(ClientAuthMode::Required),
            ..auth_config(AuthMode::Enforce, &acl)
        };
        let (addr, _) = start_hub_with_http(config).await;
        TlsHub {
            addr,
            dir,
            server_ca,
            clients,
        }
    }

    impl TlsHub {
        fn identity(&self, name: &str, spec: &ClientSpec) -> (PathBuf, PathBuf) {
            let (cert, key) = self.clients.client(spec);
            (
                self.dir.write(&format!("{name}-cert.pem"), &cert),
                self.dir.write(&format!("{name}-key.pem"), &key),
            )
        }

        async fn catalog(&self, id: &(PathBuf, PathBuf)) -> CatalogClient<Channel> {
            let target = Target {
                address: self.addr.to_string(),
                tls: Some(Trust::Ca(self.server_ca.clone())),
                identity: Some(ClientIdentity::new(id.0.clone(), id.1.clone())),
            };
            CatalogClient::new(target.connect().await.unwrap())
        }
    }

    #[tokio::test]
    async fn enforce_serves_a_certificate_whose_service_has_a_table_and_refuses_others() {
        let hub = start().await;
        let orders_id = hub.identity("orders", &ClientSpec::service("orders"));
        let client = FakeClient::connect_mtls(
            hub.addr,
            &hub.server_ca,
            Some((orders_id.0.as_path(), orders_id.1.as_path())),
        )
        .await
        .unwrap();
        let mut orders = client;
        let id = orders.instance_id.clone();
        orders.send_raw_register(register(&id, None)).await;
        orders.expect_ack().await;

        let entries = hub
            .catalog(&orders_id)
            .await
            .list(ListCatalogRequest::default())
            .await
            .unwrap()
            .into_inner()
            .entries;
        assert_eq!(entries.len(), 2);

        // A certificate whose service has no table, or that names none: UNAUTHENTICATED.
        for spec in [ClientSpec::service("nobody"), ClientSpec::default()] {
            let other = hub.identity("other", &spec);
            let mut catalog = hub.catalog(&other).await;
            let status = catalog
                .list(ListCatalogRequest::default())
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::Unauthenticated);
            let status = catalog.get(get("orders.GetOrder", 2, 1)).await.unwrap_err();
            assert_eq!(status.code(), Code::Unauthenticated);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Usage: requests routed per live contract.

/// One instance of `orders` serving `orders.PlaceOrder` at `versions` alone.
async fn serve_place(addr: SocketAddr, versions: (u32, u32)) -> FakeClient {
    let mut c = FakeClient::connect(addr).await;
    let id = c.instance_id.clone();
    let mut reg = single(&id, "orders.PlaceOrder", PLACE_PAYLOAD);
    reg.contracts[0].payload_version = versions.0;
    reg.contracts[0].response_version = versions.1;
    reg.contracts[0].response_schema = PLACE_RESPONSE.to_vec();
    c.send_raw_register(reg).await;
    c.expect_ack().await;
    c
}

/// Sends a command to `type_name` at `versions` (the version headers) from `sender`.
async fn send_at(sender: &FakeClient, id: &str, type_name: &str, versions: (u32, u32)) {
    let mut message = FakeClient::request(id, RequestKind::Command, type_name, "", 0);
    if let Some(client_message::Message::Request(r)) = message.message.as_mut() {
        r.headers
            .insert("snodra-schema-version".to_string(), versions.0.to_string());
        r.headers.insert(
            "snodra-response-schema-version".to_string(),
            versions.1.to_string(),
        );
    }
    sender.tx.send(message).await.unwrap();
}

/// The id of the next request `handler` is handed.
async fn handed(handler: &mut FakeClient) -> String {
    match handler.next().await.unwrap().unwrap().message {
        Some(server_message::Message::Request(r)) => r.id,
        other => panic!("expected a request, got {other:?}"),
    }
}

/// `(requests_routed, last_routed_at_ms)` of the listed contract of `type_name` at `versions`.
async fn usage_of(
    catalog: &mut CatalogClient<Channel>,
    type_name: &str,
    versions: (u32, u32),
) -> (u64, i64) {
    let entries = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner()
        .entries;
    let entry = entries
        .iter()
        .find(|e| e.r#type == type_name && (e.payload_version, e.response_version) == versions)
        .unwrap_or_else(|| panic!("no live contract {type_name} {versions:?}"));
    (entry.requests_routed, entry.last_routed_at_ms)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn usage_counts_routed_requests() {
    let addr = start_hub(Config::default()).await;
    let mut v1 = serve_place(addr, (1, 1)).await;
    let mut v2 = serve_place(addr, (2, 1)).await;
    let sender = FakeClient::register(addr, "web", &[], &[]).await;
    let mut catalog = client(addr).await;
    assert_eq!(
        usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await,
        (0, 0)
    );

    let before = now_ms();
    for id in ["r1", "r2", "r3"] {
        send_at(&sender, id, "orders.PlaceOrder", (1, 1)).await;
        assert_eq!(handed(&mut v1).await, id);
    }
    send_at(&sender, "r4", "orders.PlaceOrder", (2, 1)).await;
    assert_eq!(handed(&mut v2).await, "r4");
    let after = now_ms();

    let (routed, last) = usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await;
    assert_eq!(routed, 3);
    assert!(
        (before..=after).contains(&last),
        "{before} <= {last} <= {after}"
    );
    let (routed, last) = usage_of(&mut catalog, "orders.PlaceOrder", (2, 1)).await;
    assert_eq!(routed, 1);
    assert!((before..=after).contains(&last));

    let entry = catalog
        .get(get("orders.PlaceOrder", 1, 1))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(entry.requests_routed, 3);

    // A watcher's snapshot carries the usage too.
    let mut stream = catalog
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();
    let mut seen = Vec::new();
    loop {
        let change = next_change(&mut stream).await.unwrap();
        match change.subject {
            Some(catalog_change::Subject::Entry(e)) => {
                seen.push((e.payload_version, e.requests_routed));
            }
            _ => break,
        }
    }
    assert_eq!(seen, [(1, 3), (2, 1)]);
}

#[tokio::test]
async fn usage_resets_when_contract_is_stripped() {
    let addr = start_hub(Config::default()).await;
    let mut v1 = serve_place(addr, (1, 1)).await;
    let sender = FakeClient::register(addr, "web", &[], &[]).await;
    let mut catalog = client(addr).await;
    let mut stream = catalog
        .watch(WatchCatalogRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        next_change(&mut stream).await.unwrap().op(),
        CatalogChangeOp::Added
    );
    assert_eq!(
        next_change(&mut stream).await.unwrap().op(),
        CatalogChangeOp::Synced
    );

    for id in ["r1", "r2"] {
        send_at(&sender, id, "orders.PlaceOrder", (1, 1)).await;
        assert_eq!(handed(&mut v1).await, id);
    }
    assert_eq!(
        usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await.0,
        2
    );

    // Usage is no catalogue change: the next one the watcher sees is the contract leaving.
    drop(v1);
    let removed = next_change(&mut stream).await.unwrap();
    assert_eq!(
        summary(&removed),
        (
            CatalogChangeOp::Removed,
            "orders.PlaceOrder".to_string(),
            1,
            vec![]
        )
    );

    // Registered again: a new live contract, its usage from 0.
    let again = serve_place(addr, (1, 1)).await;
    let added = next_change(&mut stream).await.unwrap();
    assert_eq!(added.op(), CatalogChangeOp::Added);
    let Some(catalog_change::Subject::Entry(entry)) = &added.subject else {
        panic!("a contract, got {added:?}");
    };
    assert_eq!(entry.instances, [again.instance_id.as_str()]);
    assert_eq!((entry.requests_routed, entry.last_routed_at_ms), (0, 0));
    assert_eq!(
        usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await,
        (0, 0)
    );
}

#[tokio::test]
async fn usage_counts_one_per_scatter_target_contract() {
    let addr = start_hub(Config::default()).await;
    let mut handlers = Vec::new();
    for service in ["svc-a", "svc-b", "svc-b"] {
        let mut c = FakeClient::connect(addr).await;
        c.send_raw_register(common::with_contracts(Register {
            shared_query_types: vec!["search.Find".to_string()],
            ..c.register_message(service, &[], &[])
        }))
        .await;
        c.expect_ack().await;
        handlers.push(c);
    }
    let sender = FakeClient::register(addr, "web", &[], &[]).await;
    let mut message = FakeClient::request("g1", RequestKind::Query, "search.Find", "", 2_000);
    if let Some(client_message::Message::Request(r)) = message.message.as_mut() {
        r.mode = RequestMode::ScatterGather as i32;
    }
    sender.tx.send(message).await.unwrap();
    let mut targets = Vec::new();
    for h in &mut handlers {
        targets.push(handed(h).await);
    }
    targets.sort();
    assert_eq!(targets, ["g1#0", "g1#1", "g1#2"]);

    let mut catalog = client(addr).await;
    assert_eq!(usage_of(&mut catalog, "search.Find", (1, 1)).await.0, 1);
}

#[tokio::test]
async fn no_handler_is_not_counted() {
    let addr = start_hub(Config::default()).await;
    let _v1 = serve_place(addr, (1, 1)).await;
    let mut sender = FakeClient::register(addr, "web", &[], &[]).await;

    // An unserved version of a live type, then a type nobody serves.
    send_at(&sender, "r1", "orders.PlaceOrder", (2, 1)).await;
    send_at(&sender, "r2", "orders.Unknown", (1, 1)).await;
    for id in ["r1", "r2"] {
        let error = sender.expect_error().await;
        assert_eq!(
            (error.request_id.as_str(), error.code()),
            (id, ErrorCode::NoHandler)
        );
    }

    let mut catalog = client(addr).await;
    assert_eq!(
        usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await,
        (0, 0)
    );
}

/// Sends a heartbeat and reads up to its echo: everything `c` sent before it was handled.
async fn echo(c: &mut FakeClient, n: i64) {
    c.heartbeat(n).await;
    loop {
        if let Some(server_message::Message::Heartbeat(h)) =
            c.next().await.unwrap().unwrap().message
            && h.sent_at_ms == n
        {
            return;
        }
    }
}

#[tokio::test]
async fn usage_counts_a_streaming_query_once() {
    let addr = start_hub(Config::default()).await;
    let mut handler = FakeClient::register(addr, "search", &[], &["search.Find"]).await;
    let mut sender = FakeClient::register(addr, "web", &[], &[]).await;
    let mut message = FakeClient::request("s1", RequestKind::Query, "search.Find", "", 2_000);
    if let Some(client_message::Message::Request(r)) = message.message.as_mut() {
        r.mode = RequestMode::Streaming as i32;
    }
    sender.tx.send(message).await.unwrap();
    let target = handed(&mut handler).await;
    assert_eq!(target, "s1#1");
    // Every part and the end belong to the one routed request.
    for seq in 0..3 {
        handler
            .tx
            .send(FakeClient::part_ok(&target, seq, b"{}"))
            .await
            .unwrap();
    }
    handler
        .tx
        .send(FakeClient::end(&target, None))
        .await
        .unwrap();
    loop {
        match sender.next().await.unwrap().unwrap().message {
            Some(server_message::Message::End(_)) => break,
            Some(server_message::Message::Part(_) | server_message::Message::Heartbeat(_)) => {}
            other => panic!("expected parts and an end, got {other:?}"),
        }
    }

    let mut catalog = client(addr).await;
    assert_eq!(usage_of(&mut catalog, "search.Find", (1, 1)).await.0, 1);
}

#[tokio::test]
async fn usage_counts_a_request_routed_again_after_a_queue_once() {
    let addr = start_hub(Config::default()).await;
    // One permit: the first request is forwarded to `a`, the second waits in its queue.
    let mut a = FakeClient::register_flow(addr, "orders", &["orders.PlaceOrder"], 1, &[]).await;
    a.expect_ack().await;
    let mut sender = FakeClient::register(addr, "web", &[], &[]).await;
    for id in ["forwarded", "queued"] {
        sender
            .tx
            .send(FakeClient::request(
                id,
                RequestKind::Command,
                "orders.PlaceOrder",
                "",
                5_000,
            ))
            .await
            .unwrap();
    }
    echo(&mut sender, 1).await; // both routed
    assert_eq!(handed(&mut a).await, "forwarded");

    // A second instance comes up, then `a` leaves: the queued request is routed again to `b`.
    let mut b = FakeClient::register(addr, "orders", &["orders.PlaceOrder"], &[]).await;
    drop(a);
    assert_eq!(handed(&mut b).await, "queued");
    let error = sender.expect_error().await;
    assert_eq!(
        (error.request_id.as_str(), error.code()),
        ("forwarded", ErrorCode::HandlerDisconnected)
    );

    let mut catalog = client(addr).await;
    assert_eq!(
        usage_of(&mut catalog, "orders.PlaceOrder", (1, 1)).await.0,
        2,
        "two requests, the one routed again counted once"
    );
}

// ---------------------------------------------------------------------------------------------
// Discovery: every flag and hash, the event contracts, and one event contract by key.

const SHARED_PAYLOAD: &[u8] = br#"{"properties":{"q":{"type":"string"}},"type":"object"}"#;
const PLACED_SCHEMA: &[u8] = br#"{"properties":{"orderId":{"type":"string"}},"type":"object"}"#;

/// A `Register` of `orders` with a shared query (`orders.Search`), a subscription query
/// (`orders.Watch`), a command whose schemas are overrides (`orders.Cancel`), and an event contract
/// (`orders.OrderPlaced`, payload 2, an override).
fn discovery(instance_id: &str) -> Register {
    let mut search = contract(
        "orders.Search",
        ContractKind::Query,
        (1, 1),
        SHARED_PAYLOAD,
        GET_RESPONSE,
    );
    search.shared = true;
    let mut watch = contract(
        "orders.Watch",
        ContractKind::Query,
        (1, 1),
        GET_PAYLOAD,
        GET_RESPONSE,
    );
    watch.subscription = true;
    let mut cancel = contract(
        "orders.Cancel",
        ContractKind::Command,
        (1, 1),
        PLACE_PAYLOAD,
        PLACE_RESPONSE,
    );
    cancel.schema_override = true;
    Register {
        instance_id: instance_id.to_string(),
        service_name: "orders".to_string(),
        command_types: vec!["orders.Cancel".to_string()],
        query_types: vec!["orders.Watch".to_string()],
        shared_query_types: vec!["orders.Search".to_string()],
        subscription_query_types: vec!["orders.Watch".to_string()],
        contracts: vec![search, watch, cancel],
        event_contracts: vec![EventContract {
            r#type: "orders.OrderPlaced".to_string(),
            payload_version: 2,
            payload_schema: PLACED_SCHEMA.to_vec(),
            schema_override: true,
        }],
        initial_permits: common::PERMITS,
        client_version: "fake-client/1.0".into(),
        ..Register::default()
    }
}

async fn serve_discovery(addr: SocketAddr) -> FakeClient {
    let mut c = FakeClient::connect(addr).await;
    let id = c.instance_id.clone();
    c.send_raw_register(discovery(&id)).await;
    c.expect_ack().await;
    c
}

fn list_with_events() -> ListCatalogRequest {
    ListCatalogRequest {
        include_events: true,
    }
}

fn get_event(type_name: &str, payload_version: u32) -> GetEventCatalogRequest {
    GetEventCatalogRequest {
        r#type: type_name.to_string(),
        payload_version,
    }
}

#[tokio::test]
async fn list_carries_flags_and_hashes() {
    let (addr, http) = start_hub_with_http(Config {
        http_listen: Some("127.0.0.1:0".parse().unwrap()),
        ..Config::default()
    })
    .await;
    let _orders = serve_discovery(addr).await;

    let listed = client(addr)
        .await
        .list(list_with_events())
        .await
        .unwrap()
        .into_inner();
    let (status, body) = http_get(http.unwrap(), "/api/v1/catalog").await;
    assert_eq!(status, 200, "{body}");
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    let types: Vec<_> = listed.entries.iter().map(|e| e.r#type.as_str()).collect();
    assert_eq!(types, ["orders.Cancel", "orders.Search", "orders.Watch"]);
    let flags: Vec<_> = listed
        .entries
        .iter()
        .map(|e| (e.shared, e.subscription, e.schema_override))
        .collect();
    assert_eq!(
        flags,
        [
            (false, false, true),
            (true, false, false),
            (false, true, false)
        ]
    );
    let entries = json["entries"].as_array().unwrap();
    assert_eq!(entries.len(), listed.entries.len());
    for (entry, view) in listed.entries.iter().zip(entries) {
        assert_eq!(view["type"], entry.r#type.as_str());
        assert_eq!(view["payloadHash"], entry.payload_hash.as_str());
        assert_eq!(view["responseHash"], entry.response_hash.as_str());
        assert_eq!(view["schemaOverride"], entry.schema_override);
        assert_eq!(entry.payload_hash.len(), 64, "{entry:?}");
        assert_eq!(entry.response_hash.len(), 64, "{entry:?}");
    }

    assert_eq!(listed.events.len(), 1);
    let event = &listed.events[0];
    let view = &json["events"][0];
    assert_eq!(view["type"], event.r#type.as_str());
    assert_eq!(view["hash"], event.payload_hash.as_str());
    assert_eq!(event.payload_hash.len(), 64);
    assert!(event.schema_override);
    assert_eq!(view["schemaOverride"], true);
}

#[tokio::test]
async fn list_includes_events_only_when_asked() {
    let addr = start_hub(Config::default()).await;
    let orders = serve_discovery(addr).await;
    let mut catalog = client(addr).await;

    let plain = catalog
        .list(ListCatalogRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(plain.entries.len(), 3);
    assert!(plain.events.is_empty(), "{:?}", plain.events);

    let with_events = catalog.list(list_with_events()).await.unwrap().into_inner();
    assert_eq!(with_events.entries, plain.entries);
    assert_eq!(with_events.events.len(), 1);
    let event = &with_events.events[0];
    assert_eq!(event.r#type, "orders.OrderPlaced");
    assert_eq!(event.payload_version, 2);
    assert_eq!(event.payload_schema, PLACED_SCHEMA);
    assert_eq!(event.services, ["orders"]);
    assert_eq!(event.instances, [orders.instance_id.as_str()]);
    assert_eq!(event.lifecycle(), ContractLifecycle::Active);
}

#[tokio::test]
async fn get_event_reads_one_event_contract() {
    let addr = start_hub(Config::default()).await;
    let orders = serve_discovery(addr).await;
    let mut catalog = client(addr).await;

    let event = catalog
        .get_event(get_event("orders.OrderPlaced", 2))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(event.r#type, "orders.OrderPlaced");
    assert_eq!(event.payload_version, 2);
    assert_eq!(event.payload_schema, PLACED_SCHEMA);
    assert_eq!(event.instances, [orders.instance_id.as_str()]);
    assert!(event.schema_override);
    assert_eq!(event.payload_hash.len(), 64);

    for (type_name, version) in [
        ("orders.OrderPlaced", 1),
        ("orders.OrderPlaced", 0),
        ("orders.Unknown", 2),
        // A command is not an event contract.
        ("orders.Cancel", 1),
    ] {
        let status = catalog
            .get_event(get_event(type_name, version))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound, "{type_name} {version}");
    }
    assert_eq!(
        catalog
            .get_event(get_event("orders.OrderPlaced", 1))
            .await
            .unwrap_err()
            .message(),
        "no live event contract orders.OrderPlaced (payload 1)"
    );
    let status = catalog.get_event(get_event("", 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);

    // The last consumer leaves: NOT_FOUND.
    drop(orders);
    for _ in 0..300 {
        if catalog
            .get_event(get_event("orders.OrderPlaced", 2))
            .await
            .is_err_and(|s| s.code() == Code::NotFound)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the event contract outlived its last consumer");
}

#[tokio::test]
async fn list_keeps_an_event_and_a_command_of_one_name_apart() {
    let addr = start_hub(Config::default()).await;
    let mut c = FakeClient::connect(addr).await;
    let id = c.instance_id.clone();
    let mut reg = single(&id, "orders.Placed", PLACE_PAYLOAD);
    reg.event_contracts = vec![EventContract {
        r#type: "orders.Placed".to_string(),
        payload_version: 1,
        payload_schema: PLACED_SCHEMA.to_vec(),
        schema_override: false,
    }];
    c.send_raw_register(reg).await;
    c.expect_ack().await;
    let mut catalog = client(addr).await;

    let listed = catalog.list(list_with_events()).await.unwrap().into_inner();
    assert_eq!(listed.entries.len(), 1);
    assert_eq!(listed.entries[0].r#type, "orders.Placed");
    assert_eq!(listed.entries[0].kind, ContractKind::Command as i32);
    assert_eq!(listed.entries[0].payload_schema, PLACE_PAYLOAD);
    assert_eq!(listed.events.len(), 1);
    assert_eq!(listed.events[0].r#type, "orders.Placed");
    assert_eq!(listed.events[0].payload_schema, PLACED_SCHEMA);

    let command = catalog
        .get(get("orders.Placed", 1, 1))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(command.payload_schema, PLACE_PAYLOAD);
    let event = catalog
        .get_event(get_event("orders.Placed", 1))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(event.payload_schema, PLACED_SCHEMA);
}

#[tokio::test]
async fn catalogue_off_lists_no_events() {
    let addr = start_hub(Config {
        catalog: false,
        ..Config::default()
    })
    .await;
    let _orders = serve_discovery(addr).await;
    let mut catalog = client(addr).await;

    let listed = catalog.list(list_with_events()).await.unwrap().into_inner();
    assert!(listed.entries.is_empty());
    assert!(listed.events.is_empty());
    let status = catalog
        .get_event(get_event("orders.OrderPlaced", 2))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    let status = catalog.get(get("orders.Cancel", 1, 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
}

#[tokio::test]
async fn get_event_requires_authentication_like_list() {
    let (addr, _dir) = auth_hub(AuthMode::Enforce).await;
    let mut catalog = client(addr).await;
    let status = catalog
        .get_event(get_event("orders.OrderPlaced", 1))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}
