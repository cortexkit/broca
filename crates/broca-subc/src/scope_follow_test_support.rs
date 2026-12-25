//! Test support for scoped opens that follow a run's scope to a later epoch its owner re-synced
//! it at: a scripted `scope.describe`, the stamps it answers with, and a scripted daemon end
//! that records the scope every `route.open` asked for.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_protocol::{BindPrincipal, SessionScope};
use serde_json::Value;
use subc_protocol::scope::{
    ScopeAttributes, ScopeKind, ScopeSelector, ScopeStamp, ScopeStatus, CAP_SCOPES_V1,
};
use subc_protocol::Principal;

use crate::connection::{InProcessModuleEnd, SubcConnection};
use crate::scope_describe::{DescribedScope, ScopeDescriber};

pub(crate) const OWNER: &str = "owner";
pub(crate) const REF: &str = "head";

/// The stamp attributes named `name` in the fixture file. They live in a JSON fixture because
/// `scope_stamp_source.rs` allows exactly one place in broca's source files to name the agent
/// attribute, and that place is not a test.
fn attributes(name: &str) -> ScopeAttributes {
    let all: HashMap<String, ScopeAttributes> =
        serde_json::from_str(include_str!("../tests/fixtures/scope_attributes.json")).unwrap();
    all.get(name).cloned().expect("a fixture attribute set")
}

fn owner() -> Principal {
    Principal::Reserved {
        module_id: OWNER.into(),
    }
}

/// The run's frozen head scope at `epoch`.
pub(crate) fn scope(epoch: u64) -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        agent_id_frozen: false,
        scope_ref: REF.into(),
        scope_epoch: epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    }
}

/// The selector a route open asks for at `epoch`, as JSON.
pub(crate) fn selector(epoch: u64) -> Value {
    serde_json::to_value(ScopeSelector::new(owner(), REF, Some(epoch))).unwrap()
}

/// `scope.describe` answering the scope live at `epoch`, with the fixture attributes `attrs`.
pub(crate) fn live(epoch: u64, attrs: &str) -> DescribedScope {
    DescribedScope {
        status: ScopeStatus::Live,
        scope_epoch: Some(epoch),
        owner_synced: true,
        owner_configured: true,
        stamp: Some(
            ScopeStamp::new(owner(), REF, epoch, ScopeKind::Head)
                .with_attributes(attributes(attrs))
                .with_owner_authorized(true),
        ),
    }
}

/// `scope.describe` answering that the scope's epoch `epoch` ended.
pub(crate) fn ended(epoch: u64) -> DescribedScope {
    DescribedScope {
        status: ScopeStatus::Ended,
        scope_epoch: Some(epoch),
        owner_synced: true,
        owner_configured: true,
        stamp: None,
    }
}

/// `scope.describe` as a script: answers in order, the last one repeating.
pub(crate) struct ScriptedDescriber(Mutex<VecDeque<DescribedScope>>);

impl ScriptedDescriber {
    pub(crate) fn new(answers: Vec<DescribedScope>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(answers.into())))
    }
}

#[async_trait]
impl ScopeDescriber for ScriptedDescriber {
    async fn describe(
        &self,
        _owner: &Principal,
        _scope_ref: &str,
    ) -> Result<DescribedScope, String> {
        let mut answers = self.0.lock().unwrap();
        Ok(if answers.len() > 1 {
            answers.pop_front().unwrap()
        } else {
            answers.front().cloned().expect("a scripted answer")
        })
    }
}

/// What the scripted daemon answers a request with.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    /// Open the route, or answer a provider request with `reply`'s bytes.
    Accept,
    /// Refuse with this code.
    Refuse(&'static str),
}

/// Serve `daemon` until the test ends: `server.describe` advertises scoped routes,
/// `catalog.list` lists `providers`, each `route.open` is answered from `opens` and records the
/// scope it asked for, and each provider request is answered from `requests` (accepted with
/// `reply`). Returns the scopes asked for, in order.
pub(crate) fn serve(
    conn: Arc<SubcConnection>,
    mut daemon: InProcessModuleEnd,
    providers: &'static [&'static str],
    opens: Vec<Answer>,
    requests: Vec<Answer>,
    reply: &'static [u8],
) -> (Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let recorded = asked.clone();
    let task = tokio::spawn(async move {
        let mut opens: VecDeque<_> = opens.into();
        let mut requests: VecDeque<_> = requests.into();
        let mut channel = 7u16;
        loop {
            let request = daemon.next_request().await;
            let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
            let answer = match body.get("op").and_then(Value::as_str) {
                Some("server.describe") => {
                    daemon.reply(&request, server_describe());
                    continue;
                }
                Some("catalog.list") => {
                    daemon.reply(&request, inventory(providers));
                    continue;
                }
                Some("route.open") => {
                    recorded
                        .lock()
                        .unwrap()
                        .push(body.get("scope").cloned().unwrap_or(Value::Null));
                    match opens.pop_front().expect("a scripted route.open answer") {
                        Answer::Accept => {
                            channel += 1;
                            conn.allow_test_route(channel, 1);
                            daemon.reply(
                                &request,
                                format!(
                                    r#"{{"op":"route.open","route_channel":{channel},"route_epoch":1}}"#
                                )
                                .into_bytes(),
                            );
                            continue;
                        }
                        refusal => refusal,
                    }
                }
                Some(_) => continue,
                None => requests
                    .pop_front()
                    .expect("a scripted provider request answer"),
            };
            match answer {
                Answer::Accept => daemon.reply(&request, reply.to_vec()),
                Answer::Refuse(code) => daemon.refuse(&request, code),
            };
        }
    });
    (asked, task)
}

pub(crate) fn server_describe() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "op": "server.describe", "protocol_ver": 1, "subc_ops": [],
        "capabilities": [CAP_SCOPES_V1], "connected_clients": 1,
    }))
    .unwrap()
}

pub(crate) fn inventory(providers: &[&str]) -> Vec<u8> {
    let modules: Vec<_> = providers
        .iter()
        .map(|provider| {
            let mut entry = subc_control::CatalogEntry::new(*provider, Vec::new(), Vec::new());
            entry.capabilities = Some(
                serde_json::from_value(serde_json::json!({"provides": ["tool-provider/v1"]}))
                    .unwrap(),
            );
            entry
        })
        .collect();
    serde_json::to_vec(&subc_control::ClientControlResponse::CatalogList {
        generation: 1,
        modules,
        subc_ops: Vec::new(),
    })
    .unwrap()
}
