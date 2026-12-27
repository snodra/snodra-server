//! The `snodra.hub.v1.Catalog` gRPC service: a read-only view of the live command and query
//! contracts, served beside `Hub` on the same port. It reads the registry, the one live store,
//! so what it lists is what the dashboard shows, flags and hashes included. `List` lists the event
//! contracts too when asked, `GetEvent` reads one, and `Watch` streams the live catalogue, events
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
use crate::catalog::{
    CatalogChangeEvent, Contract, ContractKey, EventEntry, EventKey, Subject, schema_hash, unix_ms,
};
use crate::catalog_addon::{CatalogAddon, SubjectKey};
use crate::mtls::PeerCertificate;
use crate::proto::catalog_server::Catalog;
use crate::proto::{
    CatalogChange, CatalogChangeOp, CatalogEntry, ContractLifecycle, EventCatalogEntry,
    GetCatalogRequest, GetEventCatalogRequest, ListCatalogRequest, ListCatalogResponse,
    WatchCatalogRequest, catalog_change,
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
    /// The snodra-catalog add-on's caches: each entry's lifecycle and last check.
    pub addon: Arc<CatalogAddon>,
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

/// What the add-on's caches say about `key`: the lifecycle (active without the add-on), the
/// deprecation message, the retirement time and the last check.
fn lifecycle_of(
    addon: &CatalogAddon,
    key: SubjectKey,
) -> (
    ContractLifecycle,
    String,
    i64,
    Option<crate::proto::CompatibilityCheck>,
) {
    let now = std::time::SystemTime::now();
    let last = addon.last_check(&key).map(|c| c.proto());
    match addon.lifecycle(&key) {
        Some(info) => (
            info.proto_state(now),
            info.message.clone().unwrap_or_default(),
            info.retire_at.map_or(0, |at| unix_ms(Some(at))),
            last,
        ),
        None => (ContractLifecycle::Active, String::new(), 0, last),
    }
}

/// The entry of `contract`. The registry hands out snapshots without hashes; they are computed
/// here, outside its lock, the same digests the JSON API shows.
fn entry(addon: &CatalogAddon, contract: Contract) -> CatalogEntry {
    let (lifecycle, deprecation_message, retire_at_ms, last_check) =
        lifecycle_of(addon, SubjectKey::Contract(contract.key.clone()));
    CatalogEntry {
        payload_hash: schema_hash(&contract.payload_schema),
        response_hash: schema_hash(&contract.response_schema),
        shared: contract.shared,
        subscription: contract.subscription,
        schema_override: contract.schema_override,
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
        lifecycle: lifecycle as i32,
        deprecation_message,
        retire_at_ms,
        last_check,
    }
}

fn event_entry(addon: &CatalogAddon, event: EventEntry) -> EventCatalogEntry {
    let (lifecycle, deprecation_message, retire_at_ms, last_check) =
        lifecycle_of(addon, SubjectKey::Event(event.key.clone()));
    EventCatalogEntry {
        payload_hash: schema_hash(&event.payload_schema),
        schema_override: event.schema_override,
        r#type: event.key.type_name,
        payload_version: event.key.payload_version,
        payload_schema: event.payload_schema.as_bytes().to_vec(),
        services: event.services.into_iter().collect(),
        instances: event.instances.into_iter().collect(),
        lifecycle: lifecycle as i32,
        deprecation_message,
        retire_at_ms,
        last_check,
    }
}

fn change(addon: &CatalogAddon, op: CatalogChangeOp, subject: Option<Subject>) -> CatalogChange {
    CatalogChange {
        op: op as i32,
        subject: subject.map(|s| match s {
            Subject::Contract(c) => catalog_change::Subject::Entry(entry(addon, c)),
            Subject::Event(e) => catalog_change::Subject::Event(event_entry(addon, e)),
        }),
    }
}

fn from_event(addon: &CatalogAddon, event: CatalogChangeEvent) -> CatalogChange {
    match event {
        CatalogChangeEvent::Added(s) => change(addon, CatalogChangeOp::Added, Some(s)),
        CatalogChangeEvent::Removed(s) => change(addon, CatalogChangeOp::Removed, Some(s)),
        CatalogChangeEvent::Changed(s) => change(addon, CatalogChangeOp::Changed, Some(s)),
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
        let addon = Arc::clone(&self.addon);
        let synced = change(&addon, CatalogChangeOp::Synced, None);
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
            .map(|s| Ok(change(&addon, CatalogChangeOp::Added, Some(s))))
            .chain(std::iter::once(Ok(synced)))
            .collect();
        // The receiver is read only as fast as the caller reads: a slow caller lags its own
        // receiver, never the registry, and is closed with RESOURCE_EXHAUSTED. The hub stopping
        // closes it too; the first error ends the stream.
        let changes = BroadcastStream::new(changes).map(move |item| match item {
            Ok(event) => Ok(from_event(&addon, event)),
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
            return Ok(Response::new(ListCatalogResponse::default()));
        }
        let include_events = request.into_inner().include_events;
        let entries: Vec<CatalogEntry> = self
            .registry
            .catalog_unhashed()
            .into_iter()
            .map(|c| entry(&self.addon, c))
            .collect();
        let events: Vec<EventCatalogEntry> = if include_events {
            self.registry
                .events_unhashed()
                .into_iter()
                .map(|e| event_entry(&self.addon, e))
                .collect()
        } else {
            Vec::new()
        };
        debug!(
            entries = entries.len(),
            events = events.len(),
            "catalog listed"
        );
        Ok(Response::new(ListCatalogResponse { entries, events }))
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
            Some(contract) => Ok(Response::new(entry(&self.addon, contract))),
            None => Err(Status::not_found(format!("no live contract {key}"))),
        }
    }

    async fn get_event(
        &self,
        request: Request<GetEventCatalogRequest>,
    ) -> Result<Response<EventCatalogEntry>, Status> {
        self.authorize(&request).await?;
        if !self.enabled {
            return Err(Status::not_found("the catalogue is off on this hub"));
        }
        let wanted = request.into_inner();
        if wanted.r#type.is_empty() {
            return Err(Status::invalid_argument("type must not be empty"));
        }
        let key = EventKey {
            type_name: wanted.r#type,
            payload_version: wanted.payload_version.max(1),
        };
        match self.registry.event(&key) {
            Some(event) => Ok(Response::new(event_entry(&self.addon, event))),
            None => Err(Status::not_found(format!(
                "no live event contract {} (payload {})",
                key.type_name, key.payload_version
            ))),
        }
    }
}
