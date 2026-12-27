//! gRPC service implementation: the `Hub.Connect` stream.
//!
//! Each connected stream is driven by one task (`run_stream`). The task owns the inbound half;
//! the outbound half is the receiver of a per-session channel whose only long-lived sender is the
//! one stored in [`Sessions`]. Every session carries a [`CancellationToken`]: removing or
//! replacing the session cancels it, and the task exits at once, without waiting for the client
//! to drain the response body (a stalled client may never do that). Dropping the response body
//! (client went away) cancels the same token.
//!
//! Lock order is sessions -> registry, never the reverse: registry registration and
//! unregistration for an instance run inside [`Sessions::with_current`] /
//! [`Sessions::remove_if_then`], so only the stream that currently owns an instance id can change
//! its registration.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::auth::{
    AuthMode, Authorizer, CredentialKind, Denied, Disposition, Expiry, Principal, Refresh,
    RefreshGate,
};
use crate::catalog::{CatalogError, ContractKey, EventKey, canonical_json};
use crate::catalog_addon::{Phase, RegistrationCheck};
use crate::config::Config;
use crate::context::ContextId;
use crate::mtls::PeerCertificate;
use crate::proto::hub_server::Hub;
use crate::proto::{
    ClientMessage, ContractKind, EventContract, Heartbeat, MessageContract, Register,
    ServerMessage, TopologyRequest, TopologyResponse, client_message, server_message,
};
use crate::protocol;
use crate::registry::{
    ContractConflictReason, Kind, Placement, RegisterError, RegisteredContract, RegisteredEvent,
    RegisteredTypes, Registry, effective_load_factor,
};
use crate::router::{OpenRefused, Router};
use crate::session::{SessionMeta, Sessions, Superseded};
use crate::topology::{ClockAnchor, snapshot};

/// How long a credentials refresh may wait for a rotated signing key to be fetched. The stream
/// loop also answers heartbeats (timeout 10 s by default) and the fetch itself may take 10 s.
const REFRESH_KEY_WAIT: Duration = Duration::from_millis(1500);

pub struct HubService {
    pub registry: Arc<Registry>,
    pub sessions: Arc<Sessions>,
    pub router: Arc<Router>,
    pub config: Arc<Config>,
    /// Access control for `Register`; the router holds the same one for requests.
    pub auth: Arc<Authorizer>,
    /// Anchor for converting monotonic instants to wall-clock time in topology snapshots.
    pub anchor: ClockAnchor,
    /// When this hub started serving (monotonic).
    pub started: Instant,
    pub heartbeat_timeout: Duration,
}

type ServerStream = Pin<Box<dyn Stream<Item = Result<ServerMessage, Status>> + Send + 'static>>;
type Outbound = mpsc::Sender<Result<ServerMessage, Status>>;

/// The one disconnect sequence: stream end, inbound error, rejected register, watchdog eviction
/// and shutdown all go through here. It only acts if the session identified by `token` is still
/// the registered one, so a late disconnect of an old stream never touches a newer stream that
/// reused the instance id.
///
/// Removing the session cancels it (the stream task exits) and drops its sender (the client's
/// inbound stream ends once drained). The registry unregister runs under the same sessions lock,
/// so no newer stream for the id can register in between and be unregistered by this one.
/// `router.on_disconnect` runs right after the lock is released, because it sends terminal
/// errors through [`Sessions`] (whose mutex is not reentrant).
pub fn disconnect(
    registry: &Registry,
    sessions: &Sessions,
    router: &Router,
    ctx: &ContextId,
    instance_id: &str,
    token: u64,
) -> bool {
    let Some(service) = sessions.remove_if_then(ctx, instance_id, token, |session| {
        registry.unregister(ctx, instance_id, Instant::now());
        session.service
    }) else {
        return false;
    };
    router.on_disconnect(ctx, instance_id, token);
    router.catalog_addon().session_ended(instance_id, token);
    router.refresh_gauges();
    info!(instance = %instance_id, service = %service, "disconnect");
    true
}

/// What ends with a session that a newer stream of the same instance replaced: its requests (nobody
/// can answer what was forwarded to the old stream) and its catalogue add-on state (notice slots,
/// `Register` numbers), which the replaced stream's task never cleans because it skips the
/// disconnect sequence.
fn end_replaced(router: &Router, ctx: &ContextId, instance_id: &str, old: u64) {
    router.on_disconnect(ctx, instance_id, old);
    router.catalog_addon().session_ended(instance_id, old);
}

/// Checks a later `Register` of the session `token` with the snodra-catalog add-on off the
/// stream's read loop, after it was recorded and acknowledged: a refusal (an incompatible
/// contract under `refuse`, a retirement the add-on reports) closes the session with its status,
/// as a refused `Register` does; otherwise the records and the notices follow as usual.
#[allow(clippy::too_many_arguments)] // the parts of a stream a spawned task needs
async fn check_again(
    registry: Arc<Registry>,
    sessions: Arc<Sessions>,
    router: Arc<Router>,
    ctx: ContextId,
    service: String,
    instance_id: String,
    token: u64,
    types: RegisteredTypes,
    phase: Phase,
    generation: u64,
) {
    let addon = Arc::clone(router.catalog_addon());
    let mut check = addon
        .check_registration(&router, &service, &instance_id, &types, phase)
        .await;
    if sessions.token_of(&ctx, &instance_id) != Some(token) {
        return;
    }
    // A newer `Register` overtook this one while it was checked: judge only what the session
    // still registers (its own check judges the rest).
    if !addon.is_latest(&instance_id, token, generation) {
        addon.keep_current(&ctx, &instance_id, &mut check);
    }
    if let Some((reason, status)) = check.refusal.take() {
        // One refusal per session: only the check whose disconnect closes it reports it.
        let tx = sessions
            .weak_sender_if_current(&ctx, &instance_id, token)
            .and_then(|w| w.upgrade());
        if disconnect(&registry, &sessions, &router, &ctx, &instance_id, token) {
            router.metrics().register_refused(reason);
            warn!(
                service = %crate::auth::clip(&service),
                instance = %crate::auth::clip(&instance_id),
                reason,
                error = %status.message(),
                "re-register rejected; session closed"
            );
            if let Some(tx) = tx {
                let _ = tx.try_send(Err(status));
            }
        }
        return;
    }
    addon.accepted(&ctx, &instance_id, token, &check);
    addon.send_notices(&ctx, &instance_id, token, check);
}

/// Re-judges every session against the current ACL after a reload. In `enforce`, a
/// session whose token is gone or whose registration is no longer allowed is closed with the
/// matching status (`UNAUTHENTICATED` or `PERMISSION_DENIED`) and its pending requests end as on
/// any disconnect; in `permissive` the violation is only logged. Returns the sessions closed.
pub fn reevaluate_sessions(
    auth: &Authorizer,
    registry: &Registry,
    sessions: &Sessions,
    router: &Router,
) -> usize {
    if auth.mode() == AuthMode::Off {
        return 0;
    }
    let mut closed = 0;
    for view in sessions.auth_views() {
        let denials = auth.recheck(view.principal.as_deref(), &view.service, &view.handled);
        let Some(first) = denials.first() else {
            continue;
        };
        if auth.mode() != AuthMode::Enforce {
            auth.report(
                &denials,
                &view.service,
                view.principal.as_deref(),
                Disposition::Kept,
            );
            continue;
        }
        auth.report(
            &denials,
            &view.service,
            view.principal.as_deref(),
            Disposition::Closed,
        );
        if let Some(tx) = sessions.sender(&view.context, &view.instance_id) {
            let _ = tx.try_send(Err(first.to_status()));
        }
        if disconnect(
            registry,
            sessions,
            router,
            &view.context,
            &view.instance_id,
            view.token,
        ) {
            closed += 1;
        }
    }
    closed
}

/// Every type a `Register` handles, once each: the types it lists as commands, queries and shared
/// queries, plus, with the catalogue on, the types its contracts name. The access check judges all
/// of them, so a type listed without a contract, or a contract for an unlisted type, is judged
/// before the registry refuses it. With the catalogue off the contracts are ignored, so a type
/// only a contract names is not handled.
fn handled_types(catalog: bool, reg: &Register) -> Vec<String> {
    let contracted = reg.contracts.iter().filter(|_| catalog).map(|c| &c.r#type);
    let mut seen: HashSet<&String> = HashSet::new();
    contracted
        .chain(&reg.command_types)
        .chain(&reg.query_types)
        .chain(&reg.shared_query_types)
        .filter(|t| seen.insert(t))
        .cloned()
        .collect()
}

/// A `Register` the hub refuses before or while recording it: the status to close the stream with
/// and the label it counts under in `snodra_server_register_refused_total`.
#[derive(Debug)]
struct Refusal {
    reason: &'static str,
    status: Status,
}

impl Refusal {
    fn new(reason: &'static str, status: Status) -> Self {
        Self { reason, status }
    }
}

/// The longest contract type a `Register` may declare (the catalogue add-on's bound).
pub const MAX_CONTRACT_TYPE_BYTES: usize = 1024;
/// The longest `Register.instance_id` (the catalogue add-on's bound).
pub const MAX_INSTANCE_ID_BYTES: usize = 4096;

/// The key of a declared contract, a version of 0 read as 1.
fn contract_key(c: &MessageContract) -> ContractKey {
    ContractKey {
        type_name: c.r#type.clone(),
        payload_version: c.payload_version.max(1),
        response_version: c.response_version.max(1),
    }
}

fn event_key(e: &EventContract) -> EventKey {
    EventKey {
        type_name: e.r#type.clone(),
        payload_version: e.payload_version.max(1),
    }
}

/// Why a schema document was refused, without the document: the reason and the versions (a
/// protobuf version of 0 reads as 1), ready for a `Status::invalid_argument` message.
fn contract_schema_error(c: &MessageContract, err: &CatalogError) -> Refusal {
    Refusal::new(
        "invalid_schema",
        Status::invalid_argument(format!("{}: {err}", contract_key(c))),
    )
}

fn event_schema_error(e: &EventContract, err: &CatalogError) -> Refusal {
    Refusal::new(
        "invalid_schema",
        Status::invalid_argument(format!("{}: {err}", event_key(e))),
    )
}

/// Parses and validates the contracts and events a `Register` declares: each schema is
/// canonicalised and checked against the limits, the kind of each contract must be command or
/// query, and an event contract must name the event type its consumer registers. Returns the
/// registry input, or the status to refuse the `Register` with. Nothing is stored here: the
/// registry's own checks (kind agreement with the lists, one contract per type, live conflicts)
/// run atomically in [`Registry::register_contracts`].
fn validated_registration(reg: &Register) -> Result<RegisteredTypes, Refusal> {
    // What the snodra-catalog add-on refuses is refused here first, naming the limit, so a
    // registration it could never judge is not accepted to fail its checks later.
    if reg.instance_id.len() > MAX_INSTANCE_ID_BYTES {
        return Err(Refusal::new(
            "invalid_register",
            Status::invalid_argument(format!(
                "Register.instance_id is longer than {MAX_INSTANCE_ID_BYTES} bytes"
            )),
        ));
    }
    let versions = reg
        .contracts
        .iter()
        .map(|c| (c.r#type.as_str(), c.payload_version.max(c.response_version)))
        .chain(
            reg.event_contracts
                .iter()
                .map(|e| (e.r#type.as_str(), e.payload_version)),
        );
    for (type_name, version) in versions {
        if type_name.len() > MAX_CONTRACT_TYPE_BYTES {
            return Err(Refusal::new(
                "invalid_contract",
                Status::invalid_argument(format!(
                    "a contract type is longer than {MAX_CONTRACT_TYPE_BYTES} bytes"
                )),
            ));
        }
        if version > i32::MAX as u32 {
            return Err(Refusal::new(
                "invalid_contract",
                Status::invalid_argument(format!(
                    "{}: a contract version is at most {}",
                    crate::auth::clip(type_name),
                    i32::MAX
                )),
            ));
        }
    }
    let mut contracts = Vec::with_capacity(reg.contracts.len());
    for c in &reg.contracts {
        let kind = match c.kind() {
            ContractKind::Command => Kind::Command,
            ContractKind::Query => Kind::Query,
            ContractKind::Unspecified => {
                return Err(Refusal::new(
                    "invalid_contract",
                    Status::invalid_argument(format!(
                        "{} has no kind: a contract is a command or a query",
                        contract_key(c)
                    )),
                ));
            }
        };
        let payload_schema =
            canonical_json(&c.payload_schema).map_err(|e| contract_schema_error(c, &e))?;
        let response_schema =
            canonical_json(&c.response_schema).map_err(|e| contract_schema_error(c, &e))?;
        contracts.push(RegisteredContract {
            key: ContractKey {
                type_name: c.r#type.clone(),
                payload_version: c.payload_version,
                response_version: c.response_version,
            },
            kind,
            shared: c.shared,
            subscription: c.subscription,
            payload_schema: payload_schema.into(),
            response_schema: response_schema.into(),
            schema_override: c.schema_override,
        });
    }
    let mut events = Vec::with_capacity(reg.event_contracts.len());
    for e in &reg.event_contracts {
        if e.r#type.is_empty() {
            return Err(Refusal::new(
                "invalid_contract",
                Status::invalid_argument(
                    "event contract has no type: a consumer must name the event type it registers",
                ),
            ));
        }
        let payload_schema =
            canonical_json(&e.payload_schema).map_err(|err| event_schema_error(e, &err))?;
        events.push(RegisteredEvent {
            key: EventKey {
                type_name: e.r#type.clone(),
                payload_version: e.payload_version,
            },
            payload_schema: payload_schema.into(),
            schema_override: e.schema_override,
        });
    }
    Ok(RegisteredTypes {
        command_types: reg.command_types.clone(),
        query_types: reg.query_types.clone(),
        shared_query_types: reg.shared_query_types.clone(),
        subscription_query_types: reg.subscription_query_types.clone(),
        contracts,
        events,
    })
}

/// [`validated_registration`] for a hub whose catalogue is `catalog`. With the catalogue off the
/// contracts and event contracts of the `Register` are ignored whole (neither validated nor
/// kept), so only the type lists remain and each type is served as the implicit `(1, 1)`.
fn registration(catalog: bool, reg: &Register) -> Result<RegisteredTypes, Refusal> {
    if catalog {
        return validated_registration(reg);
    }
    if !reg.contracts.is_empty() || !reg.event_contracts.is_empty() {
        debug!(
            contracts = reg.contracts.len(),
            events = reg.event_contracts.len(),
            "the catalogue is off: contracts ignored"
        );
    }
    Ok(RegisteredTypes {
        command_types: reg.command_types.clone(),
        query_types: reg.query_types.clone(),
        shared_query_types: reg.shared_query_types.clone(),
        subscription_query_types: reg.subscription_query_types.clone(),
        contracts: Vec::new(),
        events: Vec::new(),
    })
}

/// Refuses a `Register` that handles a type of the catalogue add-on's reserved namespace from any
/// service but `snodra-catalog`, whatever the access-control mode.
fn reserved_namespace(catalog: bool, reg: &Register) -> Result<(), Refusal> {
    if reg.service_name == crate::auth::CATALOG_SERVICE {
        return Ok(());
    }
    match handled_types(catalog, reg)
        .into_iter()
        .find(|t| crate::auth::is_catalog_type(t))
    {
        Some(t) => Err(Refusal::new(
            "reserved_namespace",
            Status::permission_denied(format!(
                "service {} may not handle {}: {}* types are the {} add-on's",
                crate::auth::clip(&reg.service_name),
                crate::auth::clip(&t),
                crate::auth::CATALOG_NAMESPACE,
                crate::auth::CATALOG_SERVICE
            )),
        )),
        None => Ok(()),
    }
}

/// Response stream; dropping it (the client went away, or hyper finished the body) cancels the
/// stream task.
struct ResponseStream {
    inner: ReceiverStream<Result<ServerMessage, Status>>,
    _cancel_on_drop: DropGuard,
}

impl Stream for ResponseStream {
    type Item = Result<ServerMessage, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

#[tonic::async_trait]
impl Hub for HubService {
    type ConnectStream = ServerStream;

    async fn connect(
        &self,
        request: Request<Streaming<ClientMessage>>,
    ) -> Result<Response<Self::ConnectStream>, Status> {
        // The client certificate of the connection, when there is one.
        let peer = request
            .extensions()
            .get::<PeerCertificate>()
            .and_then(|p| p.0.clone());
        let inbound = request.into_inner();
        let mut buffer = self.config.session_buffer;
        if buffer == 0 {
            warn!("session_buffer is 0; using 1");
            buffer = 1;
        }
        let (tx, rx) = mpsc::channel(buffer);
        let cancel = CancellationToken::new();
        info!("connect");

        let ctx = StreamCtx {
            registry: Arc::clone(&self.registry),
            sessions: Arc::clone(&self.sessions),
            router: Arc::clone(&self.router),
            config: Arc::clone(&self.config),
            auth: Arc::clone(&self.auth),
            context: ContextId::default(),
        };
        tokio::spawn(run_stream(ctx, inbound, peer, tx, cancel.clone()));

        let stream = ResponseStream {
            inner: ReceiverStream::new(rx),
            _cancel_on_drop: cancel.drop_guard(),
        };
        Ok(Response::new(Box::pin(stream) as ServerStream))
    }

    async fn topology(
        &self,
        request: Request<TopologyRequest>,
    ) -> Result<Response<TopologyResponse>, Status> {
        // The same data as `GET /api/v1/topology`, so the same dashboard token (the CLI sends it
        // as metadata); in permissive and enforce mode an ACL token reads it too.
        let presented = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(crate::auth::bearer);
        // A service's JWT reads it like an ACL token; its rotated key is fetched first.
        self.auth.prepare_bearer(presented).await;
        // A client certificate of the connection counts too.
        let peer = request.extensions().get::<PeerCertificate>();
        self.auth.check_topology_peer(
            presented,
            peer.and_then(PeerCertificate::der),
            self.config.dashboard_token.as_ref(),
        )?;
        debug!("topology requested");
        let topology = snapshot(
            &self.registry,
            &self.sessions,
            &self.router,
            self.anchor,
            self.started,
            &self.config.hub_id,
            self.heartbeat_timeout,
            Instant::now(),
        );
        Ok(Response::new(topology.to_proto()))
    }
}

struct StreamCtx {
    registry: Arc<Registry>,
    sessions: Arc<Sessions>,
    router: Arc<Router>,
    config: Arc<Config>,
    auth: Arc<Authorizer>,
    /// Every stream lives in the default context (contexts are deferred; the API keeps the door open).
    context: ContextId,
}

impl StreamCtx {
    /// Registers `reg` while the session `token` is provably the current one for its instance
    /// id. `None` means the session was removed or replaced meanwhile (nothing was changed).
    /// `placement` is the session's (from its first `Register`), not `reg`'s; `types` are the
    /// validated contracts and events of this `Register` (see [`validated_registration`]).
    fn register(
        &self,
        token: u64,
        reg: &Register,
        types: &RegisteredTypes,
        placement: &Placement,
    ) -> Option<Result<(), Status>> {
        let result = self
            .sessions
            .with_current(&self.context, &reg.instance_id, token, || {
                self.registry.register_contracts(
                    &self.context,
                    &reg.instance_id,
                    &reg.service_name,
                    types,
                    placement.clone(),
                    self.config.catalog,
                )
            })?;
        Some(match result {
            Ok(()) => {
                self.sessions.set_handled(
                    &self.context,
                    &reg.instance_id,
                    token,
                    handled_types(self.config.catalog, reg),
                );
                // Never log `reg` itself (it may carry credentials) or the schemas.
                info!(
                    service = %reg.service_name,
                    instance = %reg.instance_id,
                    commands = reg.command_types.len(),
                    queries = reg.query_types.len(),
                    shared_queries = reg.shared_query_types.len(),
                    subscription_queries = reg.subscription_query_types.len(),
                    contracts = types.contracts.len(),
                    events = types.events.len(),
                    client_version = %reg.client_version,
                    "register"
                );
                Ok(())
            }
            Err(e) => {
                self.router.metrics().register_refused(e.reason());
                warn!(error = %e, service = %reg.service_name, instance = %reg.instance_id, "register rejected");
                Err(match e {
                    RegisterError::ContractConflict {
                        reason: ContractConflictReason::DifferentSchema,
                        ..
                    } => Status::failed_precondition(e.to_string()),
                    RegisterError::DuplicateTypeAcrossKinds { .. }
                    | RegisterError::SharedAndExclusive { .. }
                    | RegisterError::SubscriptionNotAQuery { .. }
                    | RegisterError::UnknownContract { .. }
                    | RegisterError::MissingContract { .. }
                    | RegisterError::ContractConflict {
                        reason:
                            ContractConflictReason::Duplicate | ContractConflictReason::Disagrees,
                        ..
                    } => Status::invalid_argument(e.to_string()),
                    RegisterError::TypeOwnedByOtherService { .. }
                    | RegisterError::KindConflict { .. }
                    | RegisterError::SharingConflict { .. }
                    | RegisterError::SubscriptionConflict { .. } => {
                        Status::already_exists(e.to_string())
                    }
                })
            }
        })
    }

    /// Judges a registration once more after it was recorded, in `enforce` mode: the status to
    /// close the session with when the current ACL no longer allows it, already reported and
    /// counted. A reload that ran between the first judgement and the recording could not judge
    /// types that were not recorded yet (it uses the session's recorded types), so every path
    /// that records a registration, the first `Register` and each re-register, calls this after.
    fn judge_again(
        &self,
        principal: Option<&Principal>,
        service: &str,
        handled: &[String],
    ) -> Option<Status> {
        if self.auth.mode() != AuthMode::Enforce {
            return None;
        }
        let late = self.auth.recheck(principal, service, handled);
        let first = late.first()?;
        self.auth
            .report(&late, service, principal, Disposition::Closed);
        Some(first.to_status())
    }

    /// Asks the snodra-catalog add-on about a `Register` before it is recorded (see
    /// [`crate::catalog_addon::CatalogAddon::check_registration`]); `Err` refuses it, already
    /// logged and counted.
    async fn catalog_check(
        &self,
        reg: &Register,
        types: &RegisteredTypes,
    ) -> Result<RegistrationCheck, Status> {
        if !self.config.catalog {
            return Ok(RegistrationCheck::default());
        }
        let mut check = self
            .router
            .catalog_addon()
            .check_registration(
                &self.router,
                &reg.service_name,
                &reg.instance_id,
                types,
                Phase::First,
            )
            .await;
        match check.refusal.take() {
            Some((reason, status)) => {
                self.router.metrics().register_refused(reason);
                warn!(
                    service = %crate::auth::clip(&reg.service_name),
                    instance = %crate::auth::clip(&reg.instance_id),
                    reason,
                    error = %status.message(),
                    "register rejected"
                );
                Err(status)
            }
            None => Ok(check),
        }
    }

    fn disconnect(&self, instance_id: &str, token: u64) -> bool {
        disconnect(
            &self.registry,
            &self.sessions,
            &self.router,
            &self.context,
            instance_id,
            token,
        )
    }
}

/// Points `timer` at the expiry of `principal` (`exp` plus the grace); false, and nothing to
/// wait for, when it never expires.
fn arm_expiry(
    auth: &Authorizer,
    principal: Option<&Principal>,
    timer: Pin<&mut tokio::time::Sleep>,
) -> bool {
    match auth.expiry_deadline(principal) {
        Some(deadline) => {
            timer.reset(deadline);
            true
        }
        None => false,
    }
}

/// Closes a handshake that failed access control: the status goes to the client and the stream
/// ends. No session exists yet. The authorizer has already logged and counted the refusal (once
/// per `Register`, rate-limited), so nothing is logged here.
async fn refuse(tx: &Outbound, denied: &Denied) {
    let _ = tx.send(Err(denied.to_status())).await;
}

async fn run_stream(
    ctx: StreamCtx,
    mut inbound: Streaming<ClientMessage>,
    peer: Option<Arc<[u8]>>,
    tx: Outbound,
    cancel: CancellationToken,
) {
    // Handshake: the first message must be a Register, within the handshake timeout. No session
    // state exists yet, so every failure here just reports the status and ends the stream.
    let handshake_timeout = ctx.config.handshake_timeout;
    let first = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        first = tokio::time::timeout(handshake_timeout, inbound.next()) => first,
    };
    let first = match first {
        Err(_elapsed) => {
            warn!(timeout = ?handshake_timeout, "no Register within handshake timeout");
            let _ = tx
                .send(Err(Status::deadline_exceeded(format!(
                    "no Register within {:?}",
                    handshake_timeout
                ))))
                .await;
            return;
        }
        Ok(Some(Ok(ClientMessage {
            message: Some(client_message::Message::Register(reg)),
        }))) => reg,
        Ok(other) => {
            if let Some(Err(status)) = &other {
                warn!(%status, "client stream error before register");
            } else {
                warn!("first message was not Register");
            }
            let _ = tx
                .send(Err(Status::failed_precondition(
                    "first message must be Register",
                )))
                .await;
            return;
        }
    };
    if first.instance_id.is_empty() || first.service_name.is_empty() {
        warn!(service = %crate::auth::clip(&first.service_name), instance = %crate::auth::clip(&first.instance_id), "register with empty identity");
        ctx.router.metrics().register_refused("invalid_register");
        let _ = tx
            .send(Err(Status::invalid_argument(
                "Register.instance_id and Register.service_name must not be empty",
            )))
            .await;
        return;
    }
    // The hub's own request sessions are `snodra-server/<uuid>`: a client's id must not
    // be able to collide with one.
    if first
        .instance_id
        .starts_with(crate::router::HUB_INSTANCE_PREFIX)
    {
        warn!(service = %crate::auth::clip(&first.service_name), instance = %crate::auth::clip(&first.instance_id), "register with the hub's reserved instance prefix");
        ctx.router.metrics().register_refused("invalid_register");
        let _ = tx
            .send(Err(Status::invalid_argument(format!(
                "Register.instance_id must not start with {}: the hub's own requests use it",
                crate::router::HUB_INSTANCE_PREFIX
            ))))
            .await;
        return;
    }
    // ...and the hub sends them as service `snodra-server`: no client may claim that name.
    if first.service_name == crate::router::HUB_SERVICE {
        warn!(service = %crate::auth::clip(&first.service_name), instance = %crate::auth::clip(&first.instance_id), "register with the hub's own service name");
        ctx.router.metrics().register_refused("invalid_register");
        let _ = tx
            .send(Err(Status::invalid_argument(format!(
                "Register.service_name must not be {}: the hub's own requests use it",
                crate::router::HUB_SERVICE
            ))))
            .await;
        return;
    }
    if first.initial_permits == 0 {
        warn!(service = %crate::auth::clip(&first.service_name), instance = %crate::auth::clip(&first.instance_id), "register without permits");
        ctx.router.metrics().register_refused("invalid_register");
        let _ = tx
            .send(Err(Status::invalid_argument(
                "Register.initial_permits must be at least 1",
            )))
            .await;
        return;
    }
    // Validate the contracts and events before any session or registry state exists: a
    // malformed or oversized schema refuses the handshake outright.
    let types = match registration(ctx.config.catalog, &first)
        .and_then(|types| reserved_namespace(ctx.config.catalog, &first).map(|()| types))
    {
        Ok(types) => types,
        Err(refusal) => {
            warn!(service = %crate::auth::clip(&first.service_name), instance = %crate::auth::clip(&first.instance_id), reason = refusal.reason, "register rejected");
            ctx.router.metrics().register_refused(refusal.reason);
            let _ = tx.send(Err(refusal.status)).await;
            return;
        }
    };
    let instance_id = first.instance_id.clone();
    let service = first.service_name.clone();
    // Access control: the credentials and the claimed service and types are judged
    // before any session state exists. Like the client version, the permits and the placement,
    // the credentials are read from the first Register only; a later one cannot change who the
    // session is.
    let mut handled = handled_types(ctx.config.catalog, &first);
    // A rotated signing key is fetched before the credentials are judged.
    ctx.auth.prepare(first.credentials.as_ref()).await;
    let admission = ctx.auth.admit_peer(
        peer.as_deref(),
        first.credentials.as_ref(),
        &service,
        &handled,
    );
    if let Some(denied) = &admission.refused {
        refuse(&tx, denied).await;
        return;
    }
    let mut principal = admission.principal;
    // The catalogue add-on's check, before any session state exists: bounded by its timeout, and
    // a retired (or, under `refuse`, incompatible) contract refuses the handshake.
    let check = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        check = ctx.catalog_check(&first, &types) => check,
    };
    let check = match check {
        Ok(check) => check,
        Err(status) => {
            let _ = tx.send(Err(status)).await;
            return;
        }
    };
    let ack = protocol::register_ack(&ctx.config, &ctx.context);
    // So is the placement.
    let placement = Placement {
        load_factor: effective_load_factor(first.load_factor),
        tags: first
            .tags
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    };
    let meta = SessionMeta {
        client_version: first.client_version.clone(),
        placement: placement.clone(),
        principal: principal.clone(),
        auth: admission.status.clone(),
    };
    // Flow state, then the session, then the registration under it: a request routed
    // to the session always finds its flow, and a late disconnect of an older stream with the
    // same instance id can never unregister this stream's registration. Tokens grow per stream,
    // so of two concurrent handshakes of one instance id the newer wins in both maps.
    let token = ctx.sessions.allocate_token();
    match ctx.router.open_session(
        &ctx.context,
        &instance_id,
        token,
        &service,
        first.initial_permits,
    ) {
        Ok(()) => {}
        Err(OpenRefused::Superseded) => {
            debug!(instance = %instance_id, "superseded by a newer stream during handshake");
            return;
        }
        Err(OpenRefused::OtherService) => {
            // Nothing was changed: the holder keeps its session, its queue and its pending
            // entries. Refused in `permissive` too.
            let denied = ctx.auth.instance_takeover(&service, &instance_id);
            refuse(&tx, &denied).await;
            return;
        }
    }
    let replaced = match ctx.sessions.insert_with_token(
        &ctx.context,
        &instance_id,
        &service,
        meta,
        tx.clone(),
        cancel.clone(),
        token,
    ) {
        Ok(replaced) => replaced,
        Err(Superseded) => {
            // The newer stream opened its flow after ours (replacing it); nothing to undo, but
            // end anything that may still be keyed by our token.
            ctx.router.on_disconnect(&ctx.context, &instance_id, token);
            debug!(instance = %instance_id, "superseded by a newer stream during handshake");
            return;
        }
    };
    // The replaced stream's task sees itself replaced and skips the disconnect sequence, so its
    // requests are ended here: nobody can answer requests forwarded to the old stream.
    if let Some(old) = replaced {
        end_replaced(&ctx.router, &ctx.context, &instance_id, old);
    }
    match ctx.register(token, &first, &types, &placement) {
        Some(Ok(())) => {}
        Some(Err(status)) => {
            // The replaced session's registration (if any) may still be in the registry; the
            // full disconnect removes it along with this session.
            ctx.disconnect(&instance_id, token);
            // Best effort: the buffer may hold requests routed to this id meanwhile.
            let _ = tx.try_send(Err(status));
            return;
        }
        None => {
            debug!(instance = %instance_id, "session replaced during handshake");
            return;
        }
    }
    // A reload may have run between the check above and the insert, when no session existed for
    // it to re-judge; judge once more now that the session and its types are recorded.
    if let Some(status) = ctx.judge_again(principal.as_deref(), &service, &handled) {
        ctx.disconnect(&instance_id, token);
        let _ = tx.try_send(Err(status));
        return;
    }
    // The ack is queued before this task reads the next inbound message, so it precedes the echo
    // of the heartbeat that follows the Register (the stream's messages are handled in order):
    // the client waits for it. Requests routed to this instance meanwhile may come first;
    // clients handle them anyway.
    let sent = tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        sent = tx.send(Ok(ack.clone())) => sent.is_ok(),
    };
    if !sent {
        ctx.disconnect(&instance_id, token);
        return;
    }
    ctx.router.refresh_gauges();
    let addon = ctx.router.catalog_addon();
    addon.accepted(&ctx.context, &instance_id, token, &check);
    addon.send_notices(&ctx.context, &instance_id, token, check);
    if service == crate::auth::CATALOG_SERVICE {
        addon.addon_connected();
    }
    // Requests taken over from a replaced session go out now that the ack is queued.
    ctx.router.start_session(&ctx.context, &instance_id, token);
    // From here on the sessions map holds the only strong sender, so removing the session ends
    // the outbound stream; this task keeps a weak handle for its own replies.
    let out = tx.downgrade();
    drop(tx);

    // A JWT session is judged expired at `exp` plus the grace unless a refresh moved it. One
    // timer per stream, re-armed by a refresh: no sweeper, and a token session or a hub in `off`
    // never arms it.
    let expiry = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(expiry);
    let mut expiry_armed = arm_expiry(&ctx.auth, principal.as_deref(), expiry.as_mut());
    let mut refresh_gate = RefreshGate::default();

    loop {
        let msg = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = &mut expiry, if expiry_armed => {
                // Asked once: permissive counts and keeps the session, enforce closes it. Not
                // expired by the wall clock yet: the timer is armed again.
                expiry_armed = false;
                match principal.as_deref().map(|p| ctx.auth.expired(p, &service)) {
                    Some(Expiry::Close(denied)) => {
                        if let Some(tx) = out.upgrade() {
                            let _ = tx.try_send(Err(denied.to_status()));
                        }
                        break;
                    }
                    Some(Expiry::NotYet) => {
                        expiry_armed =
                            arm_expiry(&ctx.auth, principal.as_deref(), expiry.as_mut());
                    }
                    Some(Expiry::Keep) | None => {}
                }
                continue;
            }
            msg = inbound.next() => msg,
        };
        let msg = match msg {
            None => break,
            Some(Err(status)) => {
                warn!(%status, instance = %instance_id, "client stream error");
                break;
            }
            Some(Ok(m)) => m,
        };
        match msg.message {
            Some(client_message::Message::Register(mut reg)) => {
                if reg.instance_id != instance_id || reg.service_name != service {
                    warn!(instance = %instance_id, "re-register changed identity; keeping original");
                    reg.instance_id = instance_id.clone();
                    reg.service_name = service.clone();
                }
                // The contracts and events are validated before anything is recorded; a bad
                // re-register closes the stream like a bad first `Register`.
                let types = match registration(ctx.config.catalog, &reg)
                    .and_then(|types| reserved_namespace(ctx.config.catalog, &reg).map(|()| types))
                {
                    Ok(types) => types,
                    Err(refusal) => {
                        ctx.router.metrics().register_refused(refusal.reason);
                        if let Some(tx) = out.upgrade() {
                            let _ = tx.try_send(Err(refusal.status));
                        }
                        break;
                    }
                };
                // A re-register may add types: they are judged against the current ACL too.
                let denials = ctx.auth.recheck(
                    principal.as_deref(),
                    &service,
                    &handled_types(ctx.config.catalog, &reg),
                );
                if let Some(first) = denials.first() {
                    if ctx.auth.mode() == AuthMode::Enforce {
                        ctx.auth.report(
                            &denials,
                            &service,
                            principal.as_deref(),
                            Disposition::Closed,
                        );
                        if let Some(tx) = out.upgrade() {
                            let _ = tx.try_send(Err(first.to_status()));
                        }
                        break;
                    }
                    ctx.auth.report(
                        &denials,
                        &service,
                        principal.as_deref(),
                        Disposition::Allowed,
                    );
                }
                // A retirement the cache knows refuses at once; the add-on's own check runs off
                // this loop once the registration is acknowledged, so a slow add-on never holds
                // the session's heartbeats and replies.
                if ctx.config.catalog
                    && let Some(status) = ctx
                        .router
                        .catalog_addon()
                        .retired_in_cache(&service, &types)
                {
                    ctx.router.metrics().register_refused("retired_contract");
                    warn!(service = %crate::auth::clip(&service), instance = %crate::auth::clip(&instance_id), error = %status.message(), "register rejected");
                    if let Some(tx) = out.upgrade() {
                        let _ = tx.try_send(Err(status));
                    }
                    break;
                }
                let previous = ctx
                    .config
                    .catalog
                    .then(|| ctx.registry.registration_of(&ctx.context, &instance_id))
                    .flatten();
                // Numbered before it is recorded: an older check still running never sees this
                // registration in the registry while it still counts as the latest.
                let generation = ctx.config.catalog.then(|| {
                    ctx.router
                        .catalog_addon()
                        .next_generation(&ctx.context, &instance_id, token)
                });
                match ctx.register(token, &reg, &types, &placement) {
                    Some(Ok(())) => {
                        // The same late judgement as after the first `Register`: a reload may
                        // have overtaken the check above (the recorded types it judged were the
                        // previous ones).
                        if let Some(status) = ctx.judge_again(
                            principal.as_deref(),
                            &service,
                            &handled_types(ctx.config.catalog, &reg),
                        ) {
                            if let Some(tx) = out.upgrade() {
                                let _ = tx.try_send(Err(status));
                            }
                            break;
                        }
                        handled = handled_types(ctx.config.catalog, &reg);
                        // No types left: a graceful stop. Its queue goes to other instances.
                        if reg.command_types.is_empty()
                            && reg.query_types.is_empty()
                            && reg.shared_query_types.is_empty()
                        {
                            ctx.router.on_stopping(&ctx.context, &instance_id, token);
                        }
                        ctx.router.refresh_gauges();
                        // Best effort like the heartbeat echo: a full buffer drops this ack.
                        if let Some(tx) = out.upgrade()
                            && let Err(mpsc::error::TrySendError::Full(_)) =
                                tx.try_send(Ok(ack.clone()))
                        {
                            debug!(instance = %instance_id, "outbound buffer full, re-register ack dropped");
                        }
                        if service == crate::auth::CATALOG_SERVICE {
                            ctx.router.catalog_addon().addon_connected();
                        }
                        if let Some(generation) = generation {
                            tokio::spawn(check_again(
                                Arc::clone(&ctx.registry),
                                Arc::clone(&ctx.sessions),
                                Arc::clone(&ctx.router),
                                ctx.context.clone(),
                                service.clone(),
                                instance_id.clone(),
                                token,
                                types,
                                Phase::again(previous),
                                generation,
                            ));
                        }
                    }
                    Some(Err(status)) => {
                        // Best effort: a full buffer must not keep this task alive.
                        if let Some(tx) = out.upgrade() {
                            let _ = tx.try_send(Err(status));
                        }
                        break;
                    }
                    None => break,
                }
            }
            Some(client_message::Message::Heartbeat(hb)) => {
                ctx.sessions
                    .touch(&ctx.context, &instance_id, Instant::now());
                let Some(tx) = out.upgrade() else { break };
                let echo = ServerMessage {
                    message: Some(server_message::Message::Heartbeat(Heartbeat {
                        sent_at_ms: hb.sent_at_ms,
                    })),
                };
                match tx.try_send(Ok(echo)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        debug!(instance = %instance_id, "outbound buffer full, heartbeat echo dropped");
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => break,
                }
            }
            Some(client_message::Message::Request(req)) => {
                ctx.router.route(&ctx.context, &instance_id, req)
            }
            Some(client_message::Message::Reply(reply)) => {
                ctx.router
                    .on_reply_from(&ctx.context, &instance_id, token, reply)
            }
            Some(client_message::Message::Permits(p)) => {
                ctx.router
                    .on_permits(&ctx.context, &instance_id, token, p.count, p.grant)
            }
            Some(client_message::Message::Status(status)) => {
                ctx.sessions
                    .set_status(&ctx.context, &instance_id, token, &status, Instant::now());
            }
            // Multi-part messages from a client: a handler's streamed parts and end (or
            // pushed updates), a sender's credits and cancellation.
            Some(client_message::Message::Part(part)) => {
                ctx.router
                    .on_stream_part_from(&ctx.context, &instance_id, token, part)
            }
            Some(client_message::Message::End(end)) => {
                ctx.router
                    .on_stream_end_from(&ctx.context, &instance_id, token, end)
            }
            Some(client_message::Message::Flow(flow)) => {
                ctx.router
                    .on_flow_from(&ctx.context, &instance_id, token, flow)
            }
            Some(client_message::Message::Cancel(cancel)) => {
                ctx.router
                    .on_cancel_from(&ctx.context, &instance_id, token, cancel)
            }
            Some(client_message::Message::ControlReply(reply)) => {
                ctx.router
                    .control()
                    .on_reply(&ctx.context, &instance_id, token, reply)
            }
            Some(client_message::Message::Credentials(new)) => {
                // `off` checks nothing, so there is nothing to refresh.
                if ctx.auth.mode() == AuthMode::Off {
                    debug!(instance = %instance_id, "credentials refresh ignored: access control is off");
                    continue;
                }
                // A TLS session cannot be refreshed on a live stream: the certificate is the
                // principal until the connection ends, and no message replaces it. It
                // costs no verification, so it needs no throttle.
                if principal
                    .as_deref()
                    .is_some_and(|p| p.kind() == CredentialKind::Certificate)
                {
                    ctx.auth.refresh_ignored_for_certificate();
                    debug!(instance = %instance_id, "credentials refresh ignored: the session is authenticated by its certificate");
                    continue;
                }
                // One refresh per second is looked at: verifying a signature is work a client
                // must not be able to ask for in a loop.
                if !refresh_gate.allow(Instant::now()) {
                    ctx.auth.refresh_throttled();
                    debug!(instance = %instance_id, "credentials refresh throttled");
                    continue;
                }
                // The loop answers heartbeats too: waiting here for a slow key route would get
                // the session evicted. A key not known after the bound is judged as not known
                // yet (the session keeps its credentials); the fetch goes on without us.
                ctx.auth.prepare_within(Some(&new), REFRESH_KEY_WAIT).await;
                match ctx.auth.refresh(Some(&new), &service, &handled) {
                    Refresh::Accepted {
                        principal: fresh,
                        status,
                    } => {
                        principal = Some(fresh);
                        ctx.sessions.set_credentials(
                            &ctx.context,
                            &instance_id,
                            token,
                            principal.clone(),
                            status,
                        );
                        expiry_armed = arm_expiry(&ctx.auth, principal.as_deref(), expiry.as_mut());
                        // A reload that ran while the refresh was judged saw the old principal.
                        if let Some(status) =
                            ctx.judge_again(principal.as_deref(), &service, &handled)
                        {
                            if let Some(tx) = out.upgrade() {
                                let _ = tx.try_send(Err(status));
                            }
                            break;
                        }
                    }
                    Refresh::Kept => {}
                    Refresh::Close(denied) => {
                        if let Some(tx) = out.upgrade() {
                            let _ = tx.try_send(Err(denied.to_status()));
                        }
                        break;
                    }
                }
            }
            None => {}
        }
    }
    ctx.disconnect(&instance_id, token);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Acl, AuthStatus, Principal, digest_of, hash_token};
    use crate::session::SessionMeta;
    use crate::telemetry::test_support::test_metrics;

    /// A command contract for `type_name`, at payload and response version 1.
    fn command_contract(type_name: &str) -> MessageContract {
        MessageContract {
            r#type: type_name.to_string(),
            kind: ContractKind::Command as i32,
            shared: false,
            subscription: false,
            payload_version: 1,
            response_version: 1,
            payload_schema: br#"{"a":1}"#.to_vec(),
            response_schema: br#"{"b":1}"#.to_vec(),
            schema_override: false,
        }
    }

    /// A command contract for `type_name` with the given payload and response schemas, at version 1.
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

    /// A `Register` for `instance_id`/`service` declaring `contracts` as command types and
    /// `events` as event contracts.
    fn register_with(
        instance_id: &str,
        service: &str,
        contracts: Vec<MessageContract>,
        events: Vec<EventContract>,
    ) -> Register {
        Register {
            instance_id: instance_id.to_string(),
            service_name: service.to_string(),
            command_types: contracts.iter().map(|c| c.r#type.clone()).collect(),
            contracts,
            event_contracts: events,
            initial_permits: 1024,
            ..Register::default()
        }
    }

    /// Opens a session `instance_id` of `service` and returns its token (the receiver is dropped;
    /// registration never writes to it).
    fn open_session(ctx: &StreamCtx, sessions: &Sessions, instance_id: &str, service: &str) -> u64 {
        let (tx, _rx) = mpsc::channel(4);
        sessions.insert(
            &ctx.context,
            instance_id,
            service,
            SessionMeta::default(),
            tx,
            CancellationToken::new(),
        )
    }

    fn acl(service: &str, handle: &str) -> Acl {
        Acl::parse(&format!(
            "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"{service}\"\nhandle = [\"{handle}\"]\n",
            hash_token("tok")
        ))
        .unwrap()
    }

    /// One session of `orders` handling `orders.Place`, registered with the token `tok`.
    fn session(sessions: &Sessions) -> mpsc::Receiver<Result<ServerMessage, Status>> {
        let ctx = ContextId::default();
        let (tx, rx) = mpsc::channel(4);
        let meta = SessionMeta {
            principal: Some(Arc::new(Principal::token(digest_of("tok"), "orders"))),
            auth: AuthStatus::Authenticated {
                service: "orders".into(),
            },
            ..SessionMeta::default()
        };
        let token = sessions.insert(&ctx, "i1", "orders", meta, tx, CancellationToken::new());
        sessions.set_handled(&ctx, "i1", token, vec!["orders.Place".into()]);
        rx
    }

    fn parts(
        mode: AuthMode,
        acl: Acl,
    ) -> (
        Arc<Authorizer>,
        Arc<Registry>,
        Arc<Sessions>,
        Arc<Router>,
        crate::telemetry::test_support::TestMetrics,
    ) {
        let m = test_metrics();
        let auth = Authorizer::with_acl(mode, acl, m.metrics.clone());
        let registry = Arc::new(Registry::new(Duration::from_secs(60)));
        let sessions = Arc::new(Sessions::new());
        let router = Router::with_auth(
            Arc::clone(&registry),
            Arc::clone(&sessions),
            Arc::new(Config::default()),
            m.metrics.clone(),
            Arc::clone(&auth),
        );
        (auth, registry, sessions, router, m)
    }

    #[tokio::test]
    async fn a_reload_closes_sessions_the_acl_no_longer_allows_and_counts_them() {
        let (auth, registry, sessions, router, m) =
            parts(AuthMode::Enforce, acl("orders", "orders.*"));
        let mut rx = session(&sessions);
        // Unchanged rules: nothing is closed.
        assert_eq!(reevaluate_sessions(&auth, &registry, &sessions, &router), 0);
        assert!(rx.try_recv().is_err());

        // The reload narrows `handle`: the session is closed with PERMISSION_DENIED.
        let narrowed = Authorizer::with_acl(
            AuthMode::Enforce,
            acl("orders", "orders.Get"),
            m.metrics.clone(),
        );
        assert_eq!(
            reevaluate_sessions(&narrowed, &registry, &sessions, &router),
            1
        );
        let status = rx.try_recv().expect("a closing status").unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert!(status.message().contains("orders.Place"));
        assert_eq!(
            m.counter(
                "snodra_server_auth_violations_total",
                "reason",
                "handle_denied"
            ),
            Some(1)
        );
        assert!(sessions.auth_views().is_empty(), "the session is gone");

        // A removed token: UNAUTHENTICATED, counted as token_revoked.
        let mut rx = session(&sessions);
        let empty = Authorizer::with_acl(AuthMode::Enforce, Acl::default(), m.metrics.clone());
        assert_eq!(
            reevaluate_sessions(&empty, &registry, &sessions, &router),
            1
        );
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            m.counter(
                "snodra_server_auth_violations_total",
                "reason",
                "token_revoked"
            ),
            Some(1)
        );
    }

    /// A `StreamCtx` over `parts`-like state, for the registration interleaving tests.
    fn stream_ctx(
        auth: &Arc<Authorizer>,
        registry: &Arc<Registry>,
        sessions: &Arc<Sessions>,
        router: &Arc<Router>,
    ) -> StreamCtx {
        StreamCtx {
            registry: Arc::clone(registry),
            sessions: Arc::clone(sessions),
            router: Arc::clone(router),
            config: Arc::new(Config::default()),
            auth: Arc::clone(auth),
            context: ContextId::default(),
        }
    }

    /// The re-register of review finding 4, step by step. The stream judges the new types against
    /// the ACL, a reload then narrows the ACL, and only afterwards does the stream record the
    /// registration. The reload judged the session by its old types (the new ones were not
    /// recorded yet), so it kept the session; the late judgement after `register` must close it.
    #[tokio::test]
    async fn a_re_register_that_a_reload_overtook_is_judged_again_once_recorded() {
        let dir = std::env::temp_dir().join(format!("snodra-server-race-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("acl.toml");
        let entry = |handle: &str| {
            format!(
                "[[token]]\ntoken_sha256 = \"{}\"\nservice = \"orders\"\nhandle = [{handle}]\n",
                hash_token("tok")
            )
        };
        std::fs::write(&file, entry("\"orders.*\"")).unwrap();
        let m = test_metrics();
        let config = Config {
            auth_mode: AuthMode::Enforce,
            acl_file: Some(file.clone()),
            ..Config::default()
        };
        let auth = Authorizer::from_config(&config, m.metrics.clone()).unwrap();
        let registry = Arc::new(Registry::new(Duration::from_secs(60)));
        let sessions = Arc::new(Sessions::new());
        let router = Router::with_auth(
            Arc::clone(&registry),
            Arc::clone(&sessions),
            Arc::new(Config::default()),
            m.metrics.clone(),
            Arc::clone(&auth),
        );
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let principal = Principal::token(digest_of("tok"), "orders");

        // The session registered with orders.Place.
        let (tx, mut rx) = mpsc::channel(4);
        let meta = SessionMeta {
            principal: Some(Arc::new(principal.clone())),
            ..SessionMeta::default()
        };
        let token = sessions.insert(
            &ctx.context,
            "i1",
            "orders",
            meta,
            tx,
            CancellationToken::new(),
        );
        let first = Register {
            instance_id: "i1".into(),
            service_name: "orders".into(),
            command_types: vec!["orders.Place".into()],
            contracts: vec![command_contract("orders.Place")],
            ..Register::default()
        };
        let first_types = validated_registration(&first).unwrap();
        assert!(matches!(
            ctx.register(token, &first, &first_types, &Placement::default()),
            Some(Ok(()))
        ));

        // Step 1: a re-register adds orders.Cancel; the ACL of the moment allows it.
        let second = Register {
            command_types: vec!["orders.Place".into(), "orders.Cancel".into()],
            contracts: vec![
                command_contract("orders.Place"),
                command_contract("orders.Cancel"),
            ],
            ..first.clone()
        };
        assert!(
            auth.recheck(Some(&principal), "orders", &handled_types(true, &second))
                .is_empty(),
            "allowed by the ACL as it is"
        );
        // Step 2: the ACL is narrowed and reloaded; the reload judges the session by the types
        // it has recorded so far (orders.Place), which are still allowed.
        std::fs::write(&file, entry("\"orders.Place\"")).unwrap();
        assert!(auth.reload());
        assert_eq!(reevaluate_sessions(&auth, &registry, &sessions, &router), 0);
        assert!(rx.try_recv().is_err());
        // Step 3: the stream records the registration it judged in step 1.
        let second_types = validated_registration(&second).unwrap();
        assert!(matches!(
            ctx.register(token, &second, &second_types, &Placement::default()),
            Some(Ok(()))
        ));
        // Step 4: the late judgement sees what the reload could not.
        let status = ctx
            .judge_again(Some(&principal), "orders", &handled_types(true, &second))
            .expect("the registration is no longer allowed");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert!(
            status.message().contains("orders.Cancel"),
            "{}",
            status.message()
        );
        assert_eq!(
            m.counter(
                "snodra_server_auth_violations_total",
                "reason",
                "handle_denied"
            ),
            Some(1)
        );
        // And what the ACL allows is not judged at all.
        assert!(
            ctx.judge_again(Some(&principal), "orders", &handled_types(true, &first))
                .is_none()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn closing_a_refused_handshake_adds_no_log_line_of_its_own() {
        // The authorizer logged the refusal once (review finding 6); the stream only reports the
        // status.
        crate::telemetry::test_support::capture_logs();
        let m = test_metrics();
        let auth = Authorizer::with_acl(AuthMode::Enforce, Acl::default(), m.metrics.clone());
        let denied = auth.admit(None, "orders", &[]).refused.expect("refused");
        let logged_by_admit = crate::telemetry::test_support::logged()
            .iter()
            .filter(|l| l.field("reason").is_some())
            .count();
        assert_eq!(logged_by_admit, 1);
        let (tx, mut rx) = mpsc::channel(1);
        refuse(&tx, &denied).await;
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        let after = crate::telemetry::test_support::logged()
            .iter()
            .filter(|l| l.field("reason").is_some())
            .count();
        assert_eq!(after, 1, "refuse() logs nothing more");
    }

    #[tokio::test]
    async fn permissive_and_off_never_close_a_session_on_reload() {
        for mode in [AuthMode::Permissive, AuthMode::Off] {
            let (auth, registry, sessions, router, m) = parts(mode, Acl::default());
            let mut rx = session(&sessions);
            assert_eq!(reevaluate_sessions(&auth, &registry, &sessions, &router), 0);
            assert!(rx.try_recv().is_err());
            assert_eq!(sessions.auth_views().len(), 1);
            assert_eq!(
                m.counter(
                    "snodra_server_auth_violations_total",
                    "reason",
                    "token_revoked"
                ),
                None
            );
        }
    }

    // ------------------------------------------------------------------------------------
    // Contract and event registration

    #[test]
    fn handled_types_derive_from_the_contracts() {
        let reg = register_with(
            "i1",
            "orders",
            vec![command_contract("orders.Place")],
            vec![],
        );
        assert_eq!(handled_types(true, &reg), ["orders.Place"]);
        // A listed type with no contract is still judged (once), then refused by the registry; a
        // contract for an unlisted type is judged too.
        let mixed = Register {
            command_types: vec!["orders.Place".into(), "orders.Cancel".into()],
            contracts: vec![
                command_contract("orders.Place"),
                command_contract("orders.Ship"),
            ],
            ..Register::default()
        };
        assert_eq!(
            handled_types(true, &mixed),
            ["orders.Place", "orders.Ship", "orders.Cancel"]
        );
        // With the catalogue off the contracts are ignored: only the lists count.
        assert_eq!(
            handled_types(false, &mixed),
            ["orders.Place", "orders.Cancel"]
        );
    }

    #[test]
    fn a_valid_contract_is_acked_and_catalogued() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let reg = register_with(
            "i1",
            "orders",
            vec![message_contract(
                "orders.PlaceOrder",
                br#"{"v":1}"#,
                br#"{"r":1}"#,
            )],
            vec![],
        );
        let types = validated_registration(&reg).unwrap();
        assert!(matches!(
            ctx.register(token, &reg, &types, &Placement::default()),
            Some(Ok(()))
        ));
        let cat = registry.catalog();
        assert_eq!(cat.len(), 1);
        assert_eq!(cat[0].key.type_name, "orders.PlaceOrder");
        assert_eq!(
            (cat[0].key.payload_version, cat[0].key.response_version),
            (1, 1)
        );
        assert_eq!(&*cat[0].payload_schema, r#"{"v":1}"#);
        assert_eq!(&*cat[0].response_schema, r#"{"r":1}"#);
        assert_eq!(cat[0].instances.len(), 1);
        assert!(cat[0].instances.contains("i1"));
        assert!(!cat[0].schema_override);
    }

    #[test]
    fn schema_override_is_stored_with_a_contract_and_an_event() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let mut contract = message_contract("orders.PlaceOrder", br#"{"v":1}"#, br#"{"r":1}"#);
        contract.schema_override = true;
        let reg = Register {
            event_contracts: vec![EventContract {
                r#type: "orders.OrderPlaced".into(),
                payload_version: 1,
                payload_schema: br#"{"a":1}"#.to_vec(),
                schema_override: true,
            }],
            ..register_with("i1", "orders", vec![contract], vec![])
        };
        let types = validated_registration(&reg).unwrap();
        assert!(matches!(
            ctx.register(token, &reg, &types, &Placement::default()),
            Some(Ok(()))
        ));
        assert!(registry.catalog()[0].schema_override);
        assert!(registry.events()[0].schema_override);
    }

    #[test]
    fn every_refused_register_is_counted_by_a_bounded_reason() {
        const NAME: &str = "snodra_server_register_refused_total";
        let (auth, registry, sessions, router, m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let refuse = |reg: Register| {
            let token = open_session(&ctx, &sessions, &reg.instance_id, &reg.service_name);
            match registration(true, &reg) {
                Err(refusal) => router.metrics().register_refused(refusal.reason),
                Ok(types) => {
                    let _ = ctx
                        .register(token, &reg, &types, &Placement::default())
                        .unwrap();
                }
            }
        };
        let reason = |r: &str| m.counter(NAME, "reason", r);
        let place = || message_contract("orders.Place", br#"{"v":1}"#, br#"{"r":1}"#);
        let listed = |instance: &str, service: &str, contracts: Vec<MessageContract>| Register {
            command_types: vec!["orders.Place".into()],
            ..register_with(instance, service, contracts, vec![])
        };

        // Missing: a listed type with no contract.
        refuse(listed("i1", "orders", vec![]));
        assert_eq!(reason("missing_contract"), Some(1));
        // Unknown: a contract for a type that is not listed.
        refuse(Register {
            command_types: vec![],
            ..register_with("i1", "orders", vec![place()], vec![])
        });
        assert_eq!(reason("unknown_contract"), Some(1));
        // Duplicate, and disagreeing.
        refuse(listed("i1", "orders", vec![place(), place()]));
        assert_eq!(reason("duplicate_contract"), Some(1));
        let mut query = place();
        query.kind = ContractKind::Query as i32;
        refuse(listed("i1", "orders", vec![query]));
        assert_eq!(reason("disagreeing_contract"), Some(1));
        // Invalid schema, and a contract without a kind.
        let mut bad = place();
        bad.payload_schema = b"not json".to_vec();
        refuse(listed("i1", "orders", vec![bad]));
        assert_eq!(reason("invalid_schema"), Some(1));
        let mut kindless = place();
        kindless.kind = ContractKind::Unspecified as i32;
        refuse(listed("i1", "orders", vec![kindless]));
        assert_eq!(reason("invalid_contract"), Some(1));
        // A good Register counts nothing; a conflict with its live contract does.
        refuse(listed("o1", "orders", vec![place()]));
        assert_eq!(m.counter_total(NAME), Some(6));
        let mut changed = place();
        changed.payload_schema = br#"{"v":2}"#.to_vec();
        refuse(listed("o2", "orders", vec![changed]));
        assert_eq!(reason("schema_conflict"), Some(1));
        // Another service's exclusive type.
        refuse(listed("b1", "billing", vec![place()]));
        assert_eq!(reason("type_conflict"), Some(1));
        assert_eq!(m.counter_total(NAME), Some(8));
    }

    #[test]
    fn a_type_listed_without_a_contract_is_refused() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let reg = Register {
            instance_id: "i1".into(),
            service_name: "orders".into(),
            command_types: vec!["orders.PlaceOrder".into()],
            initial_permits: 1024,
            ..Register::default()
        };
        let types = validated_registration(&reg).unwrap();
        let status = ctx
            .register(token, &reg, &types, &Placement::default())
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status.message().contains("orders.PlaceOrder"),
            "{}",
            status.message()
        );
        assert!(
            status.message().contains("without a contract"),
            "{}",
            status.message()
        );
        // All-or-nothing: nothing was recorded.
        assert_eq!(registry.service_of(&ctx.context, "i1"), None);
        assert!(registry.catalog().is_empty());
    }

    #[test]
    fn a_malformed_or_oversized_schema_is_refused() {
        let deep = format!("{}0{}", "{\"a\":".repeat(200), "}".repeat(200));
        for (payload, response, reason) in [
            (&b"not json"[..], &br#"{"r":1}"#[..], "is not valid JSON"),
            (
                &br#"[]"#[..],
                &br#"{"r":1}"#[..],
                "top level is not a JSON object",
            ),
            (
                &br#"{"v":1}"#[..],
                &b"[]"[..],
                "top level is not a JSON object",
            ),
            (
                deep.as_bytes(),
                &br#"{"r":1}"#[..],
                "nested deeper than 100 levels",
            ),
        ] {
            let reg = register_with(
                "i1",
                "orders",
                vec![message_contract("orders.PlaceOrder", payload, response)],
                vec![],
            );
            let status = validated_registration(&reg).unwrap_err().status;
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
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
            assert!(status.message().contains(reason), "{}", status.message());
        }
        // Oversized: a 64 KiB document is accepted, one byte more is refused.
        let exact = format!(
            "{{\"a\":\"{}\"}}",
            "x".repeat(crate::catalog::MAX_SCHEMA_BYTES - 8)
        );
        let over = format!(
            "{{\"a\":\"{}\"}}",
            "x".repeat(crate::catalog::MAX_SCHEMA_BYTES - 7)
        );
        let ok = register_with(
            "i1",
            "orders",
            vec![message_contract(
                "orders.PlaceOrder",
                exact.as_bytes(),
                br#"{"r":1}"#,
            )],
            vec![],
        );
        assert!(validated_registration(&ok).is_ok());
        // The catalogue add-on's bounds: a type name, a version, an instance id.
        let long_type = "t".repeat(MAX_CONTRACT_TYPE_BYTES + 1);
        let mut high = message_contract("orders.PlaceOrder", br#"{"a":1}"#, br#"{"r":1}"#);
        high.payload_version = i32::MAX as u32 + 1;
        for (reg, needle) in [
            (
                register_with(
                    "i1",
                    "orders",
                    vec![message_contract(&long_type, br#"{"a":1}"#, br#"{"r":1}"#)],
                    vec![],
                ),
                "longer than 1024 bytes",
            ),
            (
                register_with("i1", "orders", vec![high], vec![]),
                "a contract version is at most 2147483647",
            ),
            (
                register_with(
                    &"i".repeat(MAX_INSTANCE_ID_BYTES + 1),
                    "orders",
                    vec![],
                    vec![],
                ),
                "longer than 4096 bytes",
            ),
        ] {
            let status = validated_registration(&reg).unwrap_err().status;
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert!(status.message().contains(needle), "{}", status.message());
        }
        let bad = register_with(
            "i1",
            "orders",
            vec![message_contract(
                "orders.PlaceOrder",
                over.as_bytes(),
                br#"{"r":1}"#,
            )],
            vec![],
        );
        let status = validated_registration(&bad).unwrap_err().status;
        assert!(
            status.message().contains("larger than 64 KiB"),
            "{}",
            status.message()
        );
    }

    #[test]
    fn a_conflicting_live_contract_is_refused_with_no_partial_registration() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let first = register_with(
            "i1",
            "orders",
            vec![message_contract(
                "orders.PlaceOrder",
                br#"{"v":1}"#,
                br#"{"r":1}"#,
            )],
            vec![],
        );
        let types = validated_registration(&first).unwrap();
        assert!(matches!(
            ctx.register(token, &first, &types, &Placement::default()),
            Some(Ok(()))
        ));

        let token2 = open_session(&ctx, &sessions, "i2", "orders");
        let second = register_with(
            "i2",
            "orders",
            vec![message_contract(
                "orders.PlaceOrder",
                br#"{"v":2}"#,
                br#"{"r":1}"#,
            )],
            vec![],
        );
        let types2 = validated_registration(&second).unwrap();
        let status = ctx
            .register(token2, &second, &types2, &Placement::default())
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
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
            status.message().contains("different schema"),
            "{}",
            status.message()
        );
        // No partial registration: only the first instance serves the contract.
        assert_eq!(registry.service_of(&ctx.context, "i2"), None);
        assert_eq!(registry.catalog().len(), 1);
        assert!(registry.catalog()[0].instances.contains("i1"));
        assert!(!registry.catalog()[0].instances.contains("i2"));
    }

    #[test]
    fn a_contract_with_an_unspecified_kind_is_refused() {
        let mut c = command_contract("orders.PlaceOrder");
        c.kind = ContractKind::Unspecified as i32;
        let reg = register_with("i1", "orders", vec![c], vec![]);
        let status = validated_registration(&reg).unwrap_err().status;
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("no kind"), "{}", status.message());
    }

    #[test]
    fn an_event_contract_is_catalogued_and_stripped_with_its_consumer() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let reg = register_with(
            "i1",
            "orders",
            vec![],
            vec![EventContract {
                r#type: "orders.OrderPlaced".into(),
                payload_version: 2,
                payload_schema: br#"{"orderId":"string"}"#.to_vec(),
                schema_override: false,
            }],
        );
        let types = validated_registration(&reg).unwrap();
        assert!(matches!(
            ctx.register(token, &reg, &types, &Placement::default()),
            Some(Ok(()))
        ));
        // Events are catalogued but never command/query contracts.
        assert!(registry.catalog().is_empty());
        let events = registry.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].key.type_name, "orders.OrderPlaced");
        assert_eq!(events[0].key.payload_version, 2);
        assert_eq!(&*events[0].payload_schema, r#"{"orderId":"string"}"#);
        assert!(events[0].instances.contains("i1"));
        // The last consumer strips it.
        registry.unregister(&ctx.context, "i1", Instant::now());
        assert!(registry.events().is_empty());
    }

    #[test]
    fn with_the_catalogue_off_contracts_are_ignored_and_types_are_implicit() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let mut ctx = stream_ctx(&auth, &registry, &sessions, &router);
        ctx.config = Arc::new(Config {
            catalog: false,
            ..Config::default()
        });
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let mut reg = register_with(
            "i1",
            "orders",
            vec![message_contract("orders.PlaceOrder", b"not json", b"{}")],
            vec![EventContract {
                r#type: "orders.OrderPlaced".into(),
                payload_version: 2,
                payload_schema: b"not json".to_vec(),
                schema_override: false,
            }],
        );
        reg.command_types.push("orders.Cancel".into());
        assert!(validated_registration(&reg).is_err(), "on, it is refused");
        let types = registration(ctx.config.catalog, &reg).unwrap();
        assert!(types.contracts.is_empty() && types.events.is_empty());
        assert!(matches!(
            ctx.register(token, &reg, &types, &Placement::default()),
            Some(Ok(()))
        ));
        // Both types are the implicit (1, 1) with no schema: the views of an off hub hide them.
        let keys: Vec<_> = registry
            .catalog()
            .iter()
            .map(|c| {
                (
                    c.key.type_name.clone(),
                    c.key.payload_version,
                    c.payload_schema.to_string(),
                )
            })
            .collect();
        assert_eq!(
            keys,
            [
                ("orders.Cancel".to_string(), 1, String::new()),
                ("orders.PlaceOrder".to_string(), 1, String::new()),
            ]
        );
        assert!(registry.events().is_empty());
        let picked = registry
            .pick_target_for(&ctx.context, "orders.Cancel", 1, 1, "")
            .unwrap();
        assert_eq!(picked.0, Kind::Command);
    }

    #[test]
    fn an_event_schema_conflict_is_failed_precondition_naming_the_event_and_version() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let event = |schema: &[u8]| EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: 0,
            payload_schema: schema.to_vec(),
            schema_override: false,
        };
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let first = register_with("i1", "orders", vec![], vec![event(br#"{"a":1}"#)]);
        let types = validated_registration(&first).unwrap();
        assert!(matches!(
            ctx.register(token, &first, &types, &Placement::default()),
            Some(Ok(()))
        ));

        let token2 = open_session(&ctx, &sessions, "i2", "billing");
        let second = register_with("i2", "billing", vec![], vec![event(br#"{"a":2}"#)]);
        let types2 = validated_registration(&second).unwrap();
        let status = ctx
            .register(token2, &second, &types2, &Placement::default())
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let m = status.message();
        assert!(m.contains("event orders.OrderPlaced (payload 1)"), "{m}");
        assert!(!m.contains("response"), "{m}");
        assert!(m.contains("different schema"), "{m}");
        assert_eq!(registry.service_of(&ctx.context, "i2"), None);
        assert_eq!(registry.events().len(), 1);
    }

    #[test]
    fn duplicate_event_contracts_are_invalid_argument() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let event = |version: u32| EventContract {
            r#type: "orders.OrderPlaced".into(),
            payload_version: version,
            payload_schema: br#"{"a":1}"#.to_vec(),
            schema_override: false,
        };
        let reg = register_with("i1", "orders", vec![], vec![event(1), event(2)]);
        let types = validated_registration(&reg).unwrap();
        let status = ctx
            .register(token, &reg, &types, &Placement::default())
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let m = status.message();
        assert!(m.contains("event orders.OrderPlaced (payload 2)"), "{m}");
        assert!(m.contains("more than once"), "{m}");
        assert!(registry.events().is_empty());
    }

    #[test]
    fn an_event_contract_without_a_type_is_refused() {
        let reg = register_with(
            "i1",
            "orders",
            vec![],
            vec![EventContract {
                r#type: String::new(),
                payload_version: 1,
                payload_schema: br#"{"a":1}"#.to_vec(),
                schema_override: false,
            }],
        );
        let status = validated_registration(&reg).unwrap_err().status;
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("no type"), "{}", status.message());
    }

    #[test]
    fn a_declared_contract_version_of_zero_reads_as_one() {
        let (auth, registry, sessions, router, _m) = parts(AuthMode::Off, Acl::default());
        let ctx = stream_ctx(&auth, &registry, &sessions, &router);
        let token = open_session(&ctx, &sessions, "i1", "orders");
        let mut c = message_contract("orders.PlaceOrder", br#"{"v":1}"#, br#"{"r":1}"#);
        c.payload_version = 0;
        c.response_version = 0;
        let reg = register_with("i1", "orders", vec![c], vec![]);
        let types = validated_registration(&reg).unwrap();
        assert!(matches!(
            ctx.register(token, &reg, &types, &Placement::default()),
            Some(Ok(()))
        ));
        let cat = registry.catalog();
        assert_eq!(
            (cat[0].key.payload_version, cat[0].key.response_version),
            (1, 1)
        );
    }
}
