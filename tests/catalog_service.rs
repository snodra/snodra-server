//! The `Catalog` gRPC service (List and Get) against an in-process hub: contracts registered
//! through the real `Register` path, read back over tonic.

mod common;

use std::net::SocketAddr;

use common::{FakeClient, TempDir, acl_entry, auth_config, start_hub};
use snodra_server::auth::AuthMode;
use snodra_server::config::Config;
use snodra_server::proto::catalog_client::CatalogClient;
use snodra_server::proto::{
    CatalogEntry, ContractKind, Credentials, GetCatalogRequest, ListCatalogRequest,
    MessageContract, Register, credentials,
};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request};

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
        .list(ListCatalogRequest {})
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
        .list(ListCatalogRequest {})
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
        .list(ListCatalogRequest {})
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
        assert!(status.message().contains("orders.GetOrder"));
        assert!(
            status.message().contains(&payload.to_string())
                && status.message().contains(&response.to_string()),
            "{}",
            status.message()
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
            .list(ListCatalogRequest {})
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
            .list(ListCatalogRequest {})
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

    let status = catalog.list(ListCatalogRequest {}).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = catalog.get(get("orders.GetOrder", 2, 1)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = catalog
        .list(with_token(ListCatalogRequest {}, "not-a-token"))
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
        .list(with_token(ListCatalogRequest {}, "tok-orders"))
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
        .list(ListCatalogRequest {})
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(entries.len(), 2);
    assert!(catalog.get(get("orders.GetOrder", 2, 1)).await.is_ok());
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
            .list(ListCatalogRequest {})
            .await
            .unwrap()
            .into_inner()
            .entries;
        assert_eq!(entries.len(), 2);

        // A certificate whose service has no table, or that names none: UNAUTHENTICATED.
        for spec in [ClientSpec::service("nobody"), ClientSpec::default()] {
            let other = hub.identity("other", &spec);
            let mut catalog = hub.catalog(&other).await;
            let status = catalog.list(ListCatalogRequest {}).await.unwrap_err();
            assert_eq!(status.code(), Code::Unauthenticated);
            let status = catalog.get(get("orders.GetOrder", 2, 1)).await.unwrap_err();
            assert_eq!(status.code(), Code::Unauthenticated);
        }
    }
}
