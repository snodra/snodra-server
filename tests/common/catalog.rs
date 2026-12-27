//! A fake snodra-catalog add-on for the hub's tests: a client that registers as service
//! `snodra-catalog` with the reserved `snodra.catalog.*` types, answers each request as the test
//! says and records what it was asked.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use snodra_server::proto::{
    ClientMessage, Error, ErrorCode, Permits, Reply, client_message, reply, server_message,
};
use tokio::sync::mpsc;

use super::FakeClient;

pub const SERVICE: &str = "snodra-catalog";
pub const CHECK: &str = "snodra.catalog.Check";
pub const RECORD: &str = "snodra.catalog.Record";
pub const HISTORY: &str = "snodra.catalog.History";
pub const LIFECYCLE: &str = "snodra.catalog.Lifecycle";
pub const AUDIT: &str = "snodra.catalog.Audit";
pub const SET_POLICY: &str = "snodra.catalog.SetPolicy";
pub const DEPRECATE: &str = "snodra.catalog.Deprecate";
pub const UNDEPRECATE: &str = "snodra.catalog.Undeprecate";
pub const RETIRE: &str = "snodra.catalog.Retire";
pub const ACCEPT: &str = "snodra.catalog.Accept";
pub const QUERIES: [&str; 4] = [CHECK, HISTORY, LIFECYCLE, AUDIT];
pub const COMMANDS: [&str; 6] = [RECORD, SET_POLICY, DEPRECATE, UNDEPRECATE, RETIRE, ACCEPT];

/// How the fake answers one request.
pub enum Answer {
    Json(Value),
    /// A refusal as the add-on sends one: `HANDLER_ERROR` with details `{"code": code}`.
    Refuse(&'static str, String),
    /// No answer at all.
    Silent,
    /// This answer, after a delay (the fake keeps reading meanwhile).
    Delay(Duration, Box<Answer>),
}

/// One request the fake was asked.
#[derive(Debug, Clone)]
pub struct Seen {
    pub type_name: String,
    pub request: Value,
}

pub struct FakeCatalog {
    seen: Arc<Mutex<Vec<Seen>>>,
    task: tokio::task::JoinHandle<()>,
    _tx: mpsc::Sender<ClientMessage>,
}

/// The answer of a check that finds every contract `verdict`, under `enforcement`.
pub fn verdicts(request: &Value, verdict: &str, reasons: &[&str], enforcement: &str) -> Value {
    let results: Vec<Value> = request["contracts"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|c| {
            json!({
                "contract": {"type": c["type"], "kind": c["kind"],
                    "payloadVersion": c["payloadVersion"], "responseVersion": c["responseVersion"]},
                "verdict": verdict, "policy": "BACKWARD", "reasons": reasons,
                "lifecycle": "active", "message": null, "retireAt": null
            })
        })
        .collect();
    json!({"results": results, "enforcement": enforcement})
}

/// An empty lifecycle.
pub fn no_lifecycle() -> Value {
    json!({"entries": [], "policies": [], "at": "2026-12-27T00:00:00Z"})
}

/// What a fake answers when the test does not care: every contract new, nothing deprecated,
/// every command accepted.
pub fn defaults(type_name: &str, request: &Value) -> Answer {
    match type_name {
        CHECK => Answer::Json(verdicts(request, "new", &[], "warn")),
        LIFECYCLE => Answer::Json(no_lifecycle()),
        HISTORY => Answer::Json(json!({"versions": []})),
        AUDIT => Answer::Json(json!({"entries": []})),
        _ => Answer::Json(json!({})),
    }
}

impl FakeCatalog {
    /// Registers with the hub at `addr` (with `token` as its credentials when given) and answers
    /// every request with `answer(type, request)`.
    pub async fn start(
        addr: SocketAddr,
        answer: impl Fn(&str, &Value) -> Answer + Send + Sync + 'static,
    ) -> Self {
        let client = FakeClient::register(addr, SERVICE, &COMMANDS, &QUERIES).await;
        Self::run(client, answer)
    }

    /// Like [`FakeCatalog::start`] over a client that already registered.
    pub fn run(
        client: FakeClient,
        answer: impl Fn(&str, &Value) -> Answer + Send + Sync + 'static,
    ) -> Self {
        let FakeClient { tx, mut rx, .. } = client;
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let task = {
            let (seen, tx) = (Arc::clone(&seen), tx.clone());
            tokio::spawn(async move {
                while let Ok(Some(msg)) = rx.message().await {
                    let Some(server_message::Message::Request(r)) = msg.message else {
                        continue;
                    };
                    let request: Value = serde_json::from_slice(&r.payload).unwrap_or(Value::Null);
                    seen.lock().unwrap().push(Seen {
                        type_name: r.r#type.clone(),
                        request: request.clone(),
                    });
                    let _ = tx
                        .send(ClientMessage {
                            message: Some(client_message::Message::Permits(Permits {
                                count: 1,
                                grant: 0,
                            })),
                        })
                        .await;
                    let (delay, answer) = match answer(&r.r#type, &request) {
                        Answer::Delay(d, a) => (Some(d), *a),
                        a => (None, a),
                    };
                    let result = match answer {
                        Answer::Json(v) => reply::Result::Payload(v.to_string().into_bytes()),
                        Answer::Refuse(code, message) => reply::Result::Error(Error {
                            request_id: r.id.clone(),
                            code: ErrorCode::HandlerError as i32,
                            message,
                            details: json!({ "code": code }).to_string().into_bytes(),
                        }),
                        Answer::Silent | Answer::Delay(..) => continue,
                    };
                    let reply = ClientMessage {
                        message: Some(client_message::Message::Reply(Reply {
                            request_id: r.id,
                            result: Some(result),
                        })),
                    };
                    match delay {
                        Some(d) => {
                            let tx = tx.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(d).await;
                                let _ = tx.send(reply).await;
                            });
                        }
                        None => {
                            let _ = tx.send(reply).await;
                        }
                    }
                }
            })
        };
        Self {
            seen,
            task,
            _tx: tx,
        }
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// Every request of `type_name` so far.
    pub fn of(&self, type_name: &str) -> Vec<Value> {
        self.seen()
            .into_iter()
            .filter(|s| s.type_name == type_name)
            .map(|s| s.request)
            .collect()
    }

    /// Waits (5 s at most) until `n` requests of `type_name` arrived; returns them.
    pub async fn wait_for(&self, type_name: &str, n: usize) -> Vec<Value> {
        for _ in 0..500 {
            let got = self.of(type_name);
            if got.len() >= n {
                return got;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{n} {type_name} requests never arrived: {:?}", self.seen());
    }

    /// Goes away: the stream ends as a crashed add-on's would.
    pub fn disconnect(self) {
        self.task.abort();
    }
}
