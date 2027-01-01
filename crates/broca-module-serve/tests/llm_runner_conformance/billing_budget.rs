//! Spending peer for the paid conformance lanes. The daemon routes the real questions here.

use super::{json, Arc, HarnessError, Mutex, Path, Value};
use broca_protocol::spend_budget as wire;
use cortexkit_role_llm_runner_conformance::{
    BillingBudgetQuestion, BillingHoldRelease, BillingOwnerActivity, CardWithdrawalBudgetPeer,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use subc_client_rs::{HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
    ModuleManifest, ProviderRole,
};

pub(super) const MODULE: &str = "conformance-billing-budget";

#[derive(Default)]
pub(super) struct Budget {
    state: Mutex<State>,
    scripted_peer: Mutex<Option<CardWithdrawalBudgetPeer>>,
    pause_after_attempt: AtomicBool,
    received_attempts: AtomicUsize,
}

#[derive(Default)]
struct State {
    activity: BillingOwnerActivity,
    answers: HashMap<String, String>,
    #[cfg(all(debug_assertions, feature = "test-hooks", feature = "test-clock"))]
    verdict_wire: Vec<Vec<u8>>,
}

pub(super) struct Service(tokio::task::JoinHandle<()>);

impl Drop for Service {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Budget {
    pub(super) fn install_scripted_peer(
        &self,
        peer: CardWithdrawalBudgetPeer,
    ) -> Result<(), HarnessError> {
        let mut current = self.scripted_peer.lock().unwrap();
        if current.is_some() {
            return Err(HarnessError::new(
                "this billing fixture already has a scripted spending peer",
            ));
        }
        *current = Some(peer);
        Ok(())
    }

    #[cfg(all(debug_assertions, feature = "test-hooks", feature = "test-clock"))]
    pub(super) fn pause_after_first_attempt(&self, pause: bool) {
        self.pause_after_attempt.store(pause, Ordering::SeqCst);
    }

    #[cfg(all(debug_assertions, feature = "test-hooks", feature = "test-clock"))]
    pub(super) fn verdict_wire(&self) -> Vec<Vec<u8>> {
        self.state.lock().unwrap().verdict_wire.clone()
    }

    pub(super) fn record_attempt(&self) {
        self.received_attempts.fetch_add(1, Ordering::SeqCst);
    }

    pub(super) async fn register(
        self: &Arc<Self>,
        connection: &Path,
    ) -> Result<Service, HarnessError> {
        let manifest = ModuleManifest::builder(MODULE, env!("CARGO_PKG_VERSION"))
            .capabilities(Some(CapabilityDeclarations {
                provides: [
                    wire::CONTRACT,
                    wire::LIMITS_KNOWN_CAPABILITY,
                    wire::BUDGET_RUN_APPROVAL_CAPABILITY,
                    wire::BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
                    wire::BUDGET_UNPRICED_CAPABILITY,
                    wire::BUDGET_UNPRICED_EXTEND_CAPABILITY,
                ]
                .map(str::to_owned)
                .to_vec(),
                requires: vec![],
                must_never_reach: vec![],
            }))
            .provides(vec![ProviderRole::ManagementSurface {
                operations: [wire::VERDICT, wire::RELEASE, "budget.withdraw"]
                    .map(|name| ManagementOperation {
                        name: name.into(),
                        kind: ManagementOperationKind::Mutate,
                        description: None,
                    })
                    .to_vec(),
                config_schema: json!({}),
                observability: vec![],
                identity_scope: vec![],
                concurrency: Concurrency::ModuleManaged,
            }])
            .build();
        let (_, serve) =
            subc_client_rs::serve_with_handle(connection, manifest, Peer(self.clone()))
                .await
                .map_err(|error| {
                    HarnessError::new(format!("registering the billing peer: {error}"))
                })?;
        Ok(Service(tokio::spawn(async move {
            let _ = serve.await;
        })))
    }

    pub(super) fn activity(&self) -> BillingOwnerActivity {
        self.state.lock().unwrap().activity.clone()
    }

    async fn dispatch(&self, body: &[u8]) -> Result<Value, String> {
        let peer = self.scripted_peer.lock().unwrap().clone();
        let Some(peer) = peer else {
            return self.reply(body);
        };
        let request: Value = serde_json::from_slice(body).map_err(|error| error.to_string())?;
        let method = request["method"].as_str().ok_or("missing budget method")?;
        let params = &request["params"];
        let question_at = match method {
            wire::VERDICT => {
                wire::decode_verdict_ask(params).map_err(|error| error.to_string())?;
                let mut state = self.state.lock().unwrap();
                let at = state.activity.questions.len();
                state.activity.questions.push(question(params)?);
                Some(at)
            }
            wire::RELEASE => {
                self.state
                    .lock()
                    .unwrap()
                    .activity
                    .releases
                    .push(release(params)?);
                None
            }
            _ => None,
        };
        let answer = peer
            .request(method, params.clone())
            .await
            .map_err(|error| error.to_string())?;
        if let Some(at) = question_at {
            if answer["result"]["decision"] == "allow" {
                self.state.lock().unwrap().activity.questions[at].granted_hold_id =
                    member(&answer["result"], "hold_id");
            }
        }
        Ok(answer)
    }

    fn reply(&self, body: &[u8]) -> Result<Value, String> {
        let request: Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        let params = &request["params"];
        let mut state = self.state.lock().unwrap();
        match request["method"].as_str() {
            Some(wire::VERDICT) => {
                #[cfg(all(debug_assertions, feature = "test-hooks", feature = "test-clock"))]
                state.verdict_wire.push(body.to_vec());
                wire::decode_verdict_ask(params).map_err(|error| error.to_string())?;
                let mut question = question(params)?;
                let now = broca_core::clock::epoch_millis()
                    .ok_or("fixture clock precedes the Unix epoch")?;
                if self.pause_after_attempt.load(Ordering::SeqCst)
                    && self.received_attempts.load(Ordering::SeqCst) != 0
                    && question.hold_id.is_some()
                {
                    state.activity.questions.push(question);
                    let limit = wire::SpendLimit::new(
                        wire::Scope::Overall,
                        wire::Period::Day,
                        10,
                        10,
                        now + 60_000,
                    );
                    return Ok(json!({"result": wire::Verdict::Refuse { limit }}));
                }
                let next_hold = state.answers.len() + 1;
                let hold = state
                    .answers
                    .entry(question.request_id.clone())
                    .or_insert_with(|| {
                        question
                            .hold_id
                            .clone()
                            .unwrap_or_else(|| format!("fixture-hold-{next_hold}"))
                    });
                let answer = wire::Verdict::allow_with_hold(hold.clone(), now + 600_000);
                if let wire::Verdict::Allow { hold_id, .. } = &answer {
                    question.granted_hold_id.clone_from(hold_id);
                }
                state.activity.questions.push(question);
                Ok(json!({"result": answer}))
            }
            Some(wire::RELEASE) => {
                state.activity.releases.push(release(params)?);
                Ok(json!({"result": wire::ReleaseReply::new(true)}))
            }
            method => Err(format!("unexpected billing operation: {method:?}")),
        }
    }
}

fn question(params: &Value) -> Result<BillingBudgetQuestion, String> {
    let id = params["request_id"].as_str().ok_or("missing request_id")?;
    let mut question = BillingBudgetQuestion::new(id);
    question.run_id = member(params, "run_id").or_else(|| member(&params["run"], "run_id"));
    question.hold_id = member(params, "hold_id");
    question.agent_id = member(params, "agent_id");
    question.project_id = member(params, "project_id");
    question.credential_id = member(params, "credential_id");
    Ok(question)
}

fn release(params: &Value) -> Result<BillingHoldRelease, String> {
    let release: wire::ReleaseRequest =
        serde_json::from_value(params.clone()).map_err(|error| error.to_string())?;
    Ok(BillingHoldRelease::new(
        release.hold_id,
        release.ended_run_id,
    ))
}

fn member(params: &Value, name: &str) -> Option<String> {
    params[name].as_str().map(str::to_owned)
}

struct Peer(Arc<Budget>);

#[super::async_trait]
impl ModuleHandler for Peer {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        match self.0.dispatch(&body).await {
            Ok(reply) => HandlerOutcome::Response(serde_json::to_vec(&reply).unwrap()),
            Err(message) => HandlerOutcome::Error {
                code: "fixture_budget".into(),
                message,
            },
        }
    }
}
