//! The `snodra.hub.v1.Catalog` gRPC service: a read-only view of the live command and query
//! contracts, served beside `Hub` on the same port. It reads the registry, the one live store,
//! so what it lists is what the dashboard shows. Never a message payload; schemas are returned
//! to the caller but never logged.

use std::sync::Arc;

use tonic::{Request, Response, Status};
use tracing::debug;

use crate::auth::{Authorizer, bearer};
use crate::catalog::{Contract, ContractKey};
use crate::mtls::PeerCertificate;
use crate::proto::catalog_server::Catalog;
use crate::proto::{CatalogEntry, GetCatalogRequest, ListCatalogRequest, ListCatalogResponse};
use crate::registry::Registry;

pub struct CatalogService {
    pub registry: Arc<Registry>,
    /// Access control: a catalogue call is judged like a client of the hub.
    pub auth: Arc<Authorizer>,
    /// False with `SNODRA_SERVER_CATALOG=off`: the catalogue does not exist on this hub.
    pub enabled: bool,
}

impl CatalogService {
    async fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let presented = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(bearer);
        // A service's JWT is judged against its current signing key; fetch a rotated one first.
        self.auth.prepare_bearer(presented).await;
        let peer = request.extensions().get::<PeerCertificate>();
        self.auth
            .check_catalog_peer(presented, peer.and_then(PeerCertificate::der))
    }
}

fn entry(contract: Contract) -> CatalogEntry {
    CatalogEntry {
        r#type: contract.key.type_name,
        kind: contract.kind as i32,
        payload_version: contract.key.payload_version,
        response_version: contract.key.response_version,
        payload_schema: contract.payload_schema.as_bytes().to_vec(),
        response_schema: contract.response_schema.as_bytes().to_vec(),
        services: contract.services.into_iter().collect(),
        instances: contract.instances.into_iter().collect(),
    }
}

#[tonic::async_trait]
impl Catalog for CatalogService {
    async fn list(
        &self,
        request: Request<ListCatalogRequest>,
    ) -> Result<Response<ListCatalogResponse>, Status> {
        self.authorize(&request).await?;
        if !self.enabled {
            return Ok(Response::new(ListCatalogResponse { entries: vec![] }));
        }
        let entries: Vec<CatalogEntry> = self
            .registry
            .catalog_unhashed()
            .into_iter()
            .map(entry)
            .collect();
        debug!(entries = entries.len(), "catalog listed");
        Ok(Response::new(ListCatalogResponse { entries }))
    }

    async fn get(
        &self,
        request: Request<GetCatalogRequest>,
    ) -> Result<Response<CatalogEntry>, Status> {
        self.authorize(&request).await?;
        if !self.enabled {
            return Err(Status::not_found("the catalogue is off on this hub"));
        }
        let wanted = request.into_inner();
        if wanted.r#type.is_empty() {
            return Err(Status::invalid_argument("type must not be empty"));
        }
        let key = ContractKey {
            type_name: wanted.r#type,
            payload_version: wanted.payload_version.max(1),
            response_version: wanted.response_version.max(1),
        };
        match self.registry.contract(&key) {
            Some(contract) => Ok(Response::new(entry(contract))),
            None => Err(Status::not_found(format!(
                "no live contract for {} with payload version {} and response version {}",
                key.type_name, key.payload_version, key.response_version
            ))),
        }
    }
}
