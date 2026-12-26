//! The `snodra.hub.v1.Catalog` gRPC service: a read-only view of the live command and query
//! contracts, served beside `Hub` on the same port. It reads the registry, the one live store,
//! so what it lists is what the dashboard shows. `Watch` streams the live catalogue, events
//! included, then every change the registry publishes. Never a message payload; schemas are
//! returned to the caller but never logged.

use std::pin::Pin;
use std::sync::Arc;

use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use tracing::debug;

use crate::auth::{Authorizer, bearer};
use crate::catalog::{CatalogChangeEvent, Contract, ContractKey, EventEntry, Subject, unix_ms};
use crate::mtls::PeerCertificate;
use crate::proto::catalog_server::Catalog;
use crate::proto::{
    CatalogChange, CatalogChangeOp, CatalogEntry, ContractLifecycle, EventCatalogEntry,
    GetCatalogRequest, ListCatalogRequest, ListCatalogResponse, WatchCatalogRequest,
    catalog_change,
};
use crate::registry::Registry;

/// What a watcher is told when it fell [`crate::catalog::WATCH_BUFFER`] changes behind.
const LAGGED: &str = "catalog watcher fell behind; watch again";

pub struct CatalogService {
    pub registry: Arc<Registry>,
    /// Access control: a catalogue call is judged like a client of the hub.
    pub auth: Arc<Authorizer>,
    /// False with `SNODRA_SERVER_CATALOG=off`: the catalogue does not exist on this hub.
    pub enabled: bool,
    /// Cancelled when the hub shuts down: every open `Watch` ends with UNAVAILABLE, so it never
    /// holds the drain.
    pub stopping: CancellationToken,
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
        requests_routed: contract.requests_routed,
        last_routed_at_ms: unix_ms(contract.last_routed_at),
        lifecycle: ContractLifecycle::Active as i32,
        deprecation_message: String::new(),
        retire_at_ms: 0,
    }
}

fn event_entry(event: EventEntry) -> EventCatalogEntry {
    EventCatalogEntry {
        r#type: event.key.type_name,
        payload_version: event.key.payload_version,
        payload_schema: event.payload_schema.as_bytes().to_vec(),
        services: event.services.into_iter().collect(),
        instances: event.instances.into_iter().collect(),
        lifecycle: ContractLifecycle::Active as i32,
        deprecation_message: String::new(),
        retire_at_ms: 0,
    }
}

fn change(op: CatalogChangeOp, subject: Option<Subject>) -> CatalogChange {
    CatalogChange {
        op: op as i32,
        subject: subject.map(|s| match s {
            Subject::Contract(c) => catalog_change::Subject::Entry(entry(c)),
            Subject::Event(e) => catalog_change::Subject::Event(event_entry(e)),
        }),
    }
}

fn from_event(event: CatalogChangeEvent) -> CatalogChange {
    match event {
        CatalogChangeEvent::Added(s) => change(CatalogChangeOp::Added, Some(s)),
        CatalogChangeEvent::Removed(s) => change(CatalogChangeOp::Removed, Some(s)),
        CatalogChangeEvent::Changed(s) => change(CatalogChangeOp::Changed, Some(s)),
    }
}

/// One UNAVAILABLE once `stopping` is cancelled; nothing before.
fn shutdown(stopping: CancellationToken) -> impl Stream<Item = Result<CatalogChange, Status>> {
    tokio_stream::once(()).then(move |()| {
        let stopping = stopping.clone();
        async move {
            stopping.cancelled().await;
            Err(Status::unavailable("hub shutting down"))
        }
    })
}

type WatchStream = Pin<Box<dyn Stream<Item = Result<CatalogChange, Status>> + Send>>;

#[tonic::async_trait]
impl Catalog for CatalogService {
    type WatchStream = WatchStream;

    async fn watch(
        &self,
        request: Request<WatchCatalogRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        self.authorize(&request).await?;
        let synced = change(CatalogChangeOp::Synced, None);
        let shutdown = shutdown(self.stopping.clone());
        if !self.enabled {
            // SYNCED, then an open stream that carries nothing until the hub stops.
            let stream = tokio_stream::once(Ok(synced)).chain(shutdown);
            return Ok(Response::new(Box::pin(stream)));
        }
        let (snapshot, changes) = self.registry.watch_catalog();
        debug!(entries = snapshot.len(), "catalog watched");
        let initial: Vec<Result<CatalogChange, Status>> = snapshot
            .into_iter()
            .map(|s| Ok(change(CatalogChangeOp::Added, Some(s))))
            .chain(std::iter::once(Ok(synced)))
            .collect();
        // The receiver is read only as fast as the caller reads: a slow caller lags its own
        // receiver, never the registry, and is closed with RESOURCE_EXHAUSTED. The hub stopping
        // closes it too; the first error ends the stream.
        let changes = BroadcastStream::new(changes).map(|item| match item {
            Ok(event) => Ok(from_event(event)),
            Err(BroadcastStreamRecvError::Lagged(_)) => {
                debug!("catalog watcher fell behind");
                Err(Status::resource_exhausted(LAGGED))
            }
        });
        let mut ended = false;
        let live = changes.merge(shutdown).map_while(move |item| {
            if ended {
                return None;
            }
            ended = item.is_err();
            Some(item)
        });
        Ok(Response::new(Box::pin(
            tokio_stream::iter(initial).chain(live),
        )))
    }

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
            None => Err(Status::not_found(format!("no live contract {key}"))),
        }
    }
}
