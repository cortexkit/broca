//! Capture the body bytes the budget client puts on its management route.

use super::scoped_account_routing::{scope_stamp, DaemonScopes, OWNER};
use super::{fresh_vault_root, install_test_catalog, store_session, supervised_broca_identity};
use crate::spend_budget::Client;
use broca_core::{Provider, RunRequest, StubProvider, StubToolPlane};
use broca_protocol::content::{AssistantMessage, ContentBlock, ToolCall};
use broca_protocol::spend_budget::{
    decode_verdict_ask, ReleaseReply, ReleaseRequest, UnpricedVerdictRequest, Verdict, VerdictAsk,
    VerdictRequest,
};
use broca_protocol::{
    BindIdentity, BindPrincipal, FinishReason, MessageId, NormalizedEvent, PauseReason,
    ProviderControl, RunFinishReason, RunId, SessionScope, StepId, SubmissionId, ToolCallId, Usage,
};
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::{AccountContinue, Answer, Wall};
use broca_session_loop::spend_limit::RunBudget;
use broca_session_loop::{MemoryParts, Seams};
use broca_session_store::record::Record;
use broca_subc::{CatalogEntry, SubcConnection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::manifest::CapabilityDeclarations;
use subc_protocol::scope::ScopeKind;
use subc_protocol::{Frame, FrameType, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
use tokio::sync::{mpsc, oneshot};

#[path = "checked_spend_tests.rs"]
mod checked_spend_tests;
#[path = "late_grant_tests.rs"]
mod late_grant_tests;
#[path = "budget_request_samples/run_approval.rs"]
mod run_approval;

#[path = "ended_cards/tests.rs"]
mod ended_cards_tests;

const RUN: &str = "example-budget-run";
const FIRST_EXTENSION: &str = "example-budget-run:step-1";
const EXTENSION: &str = "example-budget-run:step-2";
pub(super) const HOLD: &str = "example-hold";
const ALFONSO: &str = "example-alfonso";
const PROJECT: &str = "example-project";
const CREDENTIAL: &str = "example-api-key";
const OWNER_MODULE: &str = "example-budget-owner";
const NOW: u64 = 1_900_000_000_000;

mod spending {
    use super::*;
    use broca_catalog::CatalogCache;
    use broca_protocol::error::AccountContinueAnswer;
    use broca_protocol::provider::{AccountLimitDisposition, AttemptAccountLimit};
    use broca_protocol::request::CallOptions;
    use broca_protocol::spend_budget::{Period, Scope, SpendLimit, SpendLimitReached};
    use broca_protocol::ProviderError;
    use broca_provider::spec::CostSchedule;
    use broca_session_loop::account_move::Move;
    use broca_session_loop::run::{Admission, Finished, ModelCallReady};
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
    use broca_session_store::backend::MemoryBackend;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::session::Session;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    mod paid_extras {
        include!("budget_request_samples/paid_extras.rs");
    }

    const MODEL: &str = "test-priced";
    const VENDOR: &str = "openai";
    const ALIAS: &str = "test-openai-alias";

    fn rate(units: u64) -> Value {
        json!({"currency": "USD", "exponent": 0, "state": "priced", "units": units})
    }

    fn catalog_facts() -> Value {
        json!({
            "existence": "present",
            "wire.npm": {"value": "@ai-sdk/openai-compatible", "from": "provider"},
            "wire.api": {"value": "https://example.invalid/v1", "from": "curated"},
            "rate.input": rate(1), "rate.output": rate(2),
            "rate.cache_read": rate(3), "rate.cache_write": rate(4),
            "rate.input.mode.fast": rate(5), "rate.output.mode.fast": rate(6),
            "rate.input.mode.priority": rate(7), "rate.output.mode.priority": rate(8),
            "rate.input.mode.ultrafast": rate(9), "rate.output.mode.ultrafast": rate(10),
        })
    }

    struct Owner {
        catalog: CatalogCache,
        requests: Mutex<Vec<VerdictRequest>>,
        /// Every question in the order asked: its id, and its estimate if it had one.
        asked: Mutex<Vec<(String, Option<u64>)>>,
        /// It declares that it takes a step's question without an estimate.
        takes_unpriced: AtomicBool,
        deny: Mutex<Option<&'static str>>,
        card: Mutex<Option<&'static str>>,
        /// The store whose reads are counted, and what it had read when a step's check began.
        store: Mutex<Option<&'static MemoryBackend>>,
        read_before: Mutex<Option<usize>>,
        /// The stored bytes read from the start of each check to its question, or to the send of
        /// a step that needs none.
        check_reads: Mutex<Vec<usize>>,
        removed: bool,
        removed_once: AtomicBool,
        missed_once: Mutex<Option<&'static str>>,
        unlimited: bool,
        unavailable: bool,
    }

    impl Owner {
        fn new() -> Self {
            let owner = Self {
                catalog: CatalogCache::empty(),
                requests: Mutex::default(),
                asked: Mutex::default(),
                takes_unpriced: AtomicBool::default(),
                deny: Mutex::default(),
                card: Mutex::default(),
                store: Mutex::default(),
                read_before: Mutex::default(),
                check_reads: Mutex::default(),
                removed: false,
                removed_once: AtomicBool::default(),
                missed_once: Mutex::default(),
                unlimited: false,
                unavailable: false,
            };
            owner.install(catalog_facts());
            owner
        }

        fn install(&self, facts: Value) {
            self.catalog.install_for_test(serde_json::from_value(json!({
                "source": "test", "resolved_at_ms": 0, "catalog_version": 1,
                "models": {format!("{VENDOR}/{MODEL}"): facts, format!("anthropic/{MODEL}"): facts}
            })).unwrap(), broca_catalog::CatalogSource::Fusiform).unwrap();
        }

        fn requests(&self) -> Vec<VerdictRequest> {
            self.requests.lock().unwrap().clone()
        }

        fn asked(&self) -> Vec<(String, Option<u64>)> {
            self.asked.lock().unwrap().clone()
        }

        fn stored_bytes_read(&self) -> Option<usize> {
            let store = (*self.store.lock().unwrap())?;
            Some(store.object_bytes_read() + store.log_bytes_read())
        }

        fn check_ends(&self) {
            if let Some(before) = self.read_before.lock().unwrap().take() {
                let read = self.stored_bytes_read().unwrap() - before;
                self.check_reads.lock().unwrap().push(read);
            }
        }

        /// The answer to a question. Like the Spending Tracker, it takes a repeat only in the
        /// form of the first question.
        fn answer(&self, id: &str, estimate: Option<u64>) -> BudgetReply {
            self.check_ends();
            let mut asked = self.asked.lock().unwrap();
            for (first, had) in asked.iter() {
                assert!(
                    first != id || had.is_some() == estimate.is_some(),
                    "{id} was asked with and without an estimate"
                );
            }
            asked.push((id.to_owned(), estimate));
            if self.unavailable
                || self
                    .missed_once
                    .lock()
                    .unwrap()
                    .take_if(|lost| *lost == id)
                    .is_some()
            {
                BudgetReply::Unavailable
            } else if *self.deny.lock().unwrap() == Some(id) {
                let limit = SpendLimit::new(Scope::Overall, Period::Day, 2, 1, NOW + 60_000);
                BudgetReply::answer(match *self.card.lock().unwrap() {
                    Some(card) => Verdict::Pending {
                        limit,
                        card_id: card.into(),
                    },
                    None => Verdict::Refuse { limit },
                })
            } else if self.unlimited {
                BudgetReply::answer(Verdict::allow())
            } else {
                BudgetReply::answer(Verdict::allow_with_hold(HOLD, NOW + 60_000))
            }
        }
    }

    #[async_trait::async_trait]
    impl BudgetOwner for Owner {
        fn needs_check(&self, selection: &AuthSelection) -> bool {
            *self.read_before.lock().unwrap() = self.stored_bytes_read();
            selection.auth_method.as_deref() == Some("apikey")
        }

        async fn removed(&self) -> bool {
            self.removed || self.removed_once.swap(false, SeqCst)
        }

        fn rates(&self, provider: &str, model: &str) -> Option<CostSchedule> {
            self.catalog
                .snapshot()
                .ok()?
                .warm_cost_schedule(provider, model)
        }

        fn step_rates(&self, provider: &str, model: &str, context: u64) -> Option<CostSchedule> {
            self.catalog
                .snapshot()
                .ok()?
                .spend_standard_rates(provider, model, context)
        }

        fn accelerated_rates(
            &self,
            provider: &str,
            model: &str,
            render: &Value,
            context: u64,
        ) -> Option<CostSchedule> {
            crate::spend_budget::accelerated_rates(
                &self.catalog.snapshot().ok()?,
                provider,
                model,
                render,
                context,
            )
        }

        async fn verdict(
            &self,
            _: &BindIdentity,
            _: Option<&SessionScope>,
            request: VerdictRequest,
            question: Question,
            _: tokio::time::Instant,
        ) -> BudgetReply {
            assert!(question != Question::Release);
            let answer = self.answer(&request.request_id, Some(request.est_cost_nanos));
            self.requests.lock().unwrap().push(request);
            answer
        }

        async fn unpriced_verdict(
            &self,
            _: &BindIdentity,
            _: Option<&SessionScope>,
            request: UnpricedVerdictRequest,
            question: Question,
            _: tokio::time::Instant,
        ) -> Option<BudgetReply> {
            assert!(question != Question::Release);
            if !self.takes_unpriced.load(SeqCst) {
                return None;
            }
            assert_eq!(request.hold_id.as_deref(), Some(HOLD));
            assert_eq!(request.credential_id.as_deref(), Some(CREDENTIAL));
            Some(self.answer(&request.request_id, None))
        }

        async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
            true
        }
    }

    #[derive(Default)]
    struct Model {
        render: Value,
        confirmed_output: Option<u32>,
        fail_render: AtomicBool,
        renders: AtomicUsize,
        sent: Arc<Mutex<Vec<StepId>>>,
        first_usage: Option<Usage>,
        /// With `first_usage`, how many steps call a tool. 0 counts as 1.
        tool_steps: u64,
        /// Told of each send, for its count of stored bytes.
        owner: Option<Arc<Owner>>,
        cut_before_first: Mutex<Option<oneshot::Sender<()>>>,
        cut_before_step_two: Mutex<Option<oneshot::Sender<()>>>,
        quota_wall: bool,
        record_complete_attempt: bool,
        prompt_sizes: Option<Mutex<Vec<usize>>>,
    }

    fn read_error() -> ProviderError {
        serde_json::from_value(
            json!({"class":"permanent", "message":"synthetic attachment read error"}),
        )
        .unwrap()
    }

    struct Readiness(AtomicBool);

    #[async_trait::async_trait]
    impl ModelCallReady for Readiness {
        async fn ready(&self) -> Result<(), ProviderError> {
            if self.0.load(SeqCst) {
                Ok(())
            } else {
                Err(read_error())
            }
        }
    }

    #[async_trait::async_trait]
    impl Provider for Model {
        fn render_config_blob(&self) -> Value {
            self.render.clone()
        }

        fn output_limits(&self) -> Option<broca_core::output_reservation::OutputLimits> {
            self.confirmed_output
                .map(|max| broca_core::output_reservation::OutputLimits::new(max, 0))
        }

        fn try_render_request(&self, opts: &CallOptions) -> Result<Vec<u8>, Box<ProviderError>> {
            self.renders.fetch_add(1, SeqCst);
            if self.fail_render.swap(false, SeqCst) {
                Err(Box::new(read_error()))
            } else if let Some(sizes) = &self.prompt_sizes {
                let body = serde_json::to_vec(&opts.prompt).unwrap();
                sizes.lock().unwrap().push(body.len());
                Ok(body)
            } else {
                Ok(vec![b' '; 40])
            }
        }

        fn reports_attempt_evidence(&self) -> bool {
            self.quota_wall || self.record_complete_attempt
        }

        async fn step(&self, step: StepId, _: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
            if let Some(owner) = &self.owner {
                owner.check_ends();
            }
            if step == StepId(1) {
                let cut = self.cut_before_first.lock().unwrap().take();
                if let Some(cut) = cut {
                    cut.send(()).unwrap();
                    return std::future::pending().await;
                }
            }
            if step == StepId(2) {
                let cut = self.cut_before_step_two.lock().unwrap().take();
                if let Some(cut) = cut {
                    cut.send(()).unwrap();
                    return std::future::pending().await;
                }
            }
            self.sent.lock().unwrap().push(step);
            if self.quota_wall {
                return quota_wall();
            }
            let tool = self
                .first_usage
                .filter(|_| step.0 <= self.tool_steps.max(1));
            let mut events = step_reply(tool.is_some());
            if self.record_complete_attempt {
                let attempt = serde_json::from_value(json!({
                    "attempt": 0, "request_body_len": 40, "request_body_sha256": "0".repeat(64),
                    "response_body_len": 1, "response_body_sha256": "1".repeat(64),
                    "outcome": "complete", "ts_ms": NOW, "sent_at_ms": NOW,
                }))
                .unwrap();
                events.insert(
                    0,
                    NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }),
                );
            }
            if let (Some(_), 2.., NormalizedEvent::Control(control)) =
                (tool, step.0, &mut events[0])
            {
                let ProviderControl::AssistantMessage { message } = control else {
                    unreachable!("a scripted step starts with its message")
                };
                message.message_id = MessageId(format!("example-tool-step-{}", step.0));
                let ContentBlock::ToolCall(call) = &mut message.content[0] else {
                    unreachable!("a tool step calls a tool")
                };
                call.tool_call_id = ToolCallId(format!("example-call-{}", step.0));
            }
            if let Some(usage) = tool {
                let terminal = events.pop().unwrap();
                let finish_reason = FinishReason::ToolCalls;
                events.push(NormalizedEvent::Control(ProviderControl::StepFinished {
                    step_id: step,
                    usage,
                    finish_reason,
                    raw_finish_reason: None,
                    service_tier_used: Some("default".into()),
                    speed_used: Some("standard".into()),
                    served_model: None,
                    usage_iterations: None,
                }));
                let NormalizedEvent::Control(ProviderControl::Finished { retries_used, .. }) =
                    terminal
                else {
                    unreachable!("scripted step has a terminal")
                };
                events.push(NormalizedEvent::Control(ProviderControl::Finished {
                    usage,
                    finish_reason,
                    retries_used,
                }));
            }
            let (tx, rx) = mpsc::channel(8);
            for event in events {
                tx.try_send(event).unwrap();
            }
            rx
        }
    }

    fn quota_wall() -> mpsc::Receiver<NormalizedEvent> {
        let reset = NOW + 60_000;
        let mut attempt: broca_protocol::ModelAttempt = serde_json::from_value(json!({
            "attempt":0, "request_body_len":40, "request_body_sha256":"0".repeat(64),
            "response_body_len":0, "response_body_sha256":broca_core::render::request_digest_hex(b""),
            "outcome":"http_error", "ts_ms":NOW,
            "sent_at_ms":NOW, "http_status":429, "served_account_ref":"first-account",
        }))
        .unwrap();
        attempt.account_observation.limit = Some(AttemptAccountLimit {
            disposition: AccountLimitDisposition::ACCOUNT,
            observed_at_ms: NOW,
            resets_at_ms: Some(reset),
            resets_at_source: None,
            limit_window: Some("seven_day".into()),
        });
        let error = serde_json::from_value(json!({
            "class":"transient", "message":"synthetic usage wall", "status":429,
            "provider_code":"account_limit_exhausted", "resets_at_ms":reset,
            "limit_window":"seven_day",
        }))
        .unwrap();
        let (tx, rx) = mpsc::channel(2);
        for control in [
            ProviderControl::AttemptFinished { attempt },
            ProviderControl::Error {
                error,
                retries_used: 0,
            },
        ] {
            tx.try_send(NormalizedEvent::Control(control)).unwrap();
        }
        rx
    }

    fn routed(account: &str) -> AuthSelection {
        serde_json::from_value(json!({
            "credential_id": format!("key-{account}"), "auth_method": "apikey", "account_ref": account,
            "account_decision": {"path":"routed", "admission_id":RUN,
                "decision_id":format!("decision-{account}"), "conversation_key":"test-conversation"},
        })).unwrap()
    }

    struct Continuation {
        budget: Accounts,
        offer: Mutex<Option<Model>>,
        adopted: Mutex<Vec<AuthSelection>>,
        admission_id: String,
    }

    #[async_trait::async_trait]
    impl AccountContinue<Model> for Continuation {
        async fn ask(&self, wall: &Wall<'_>) -> Answer<Model> {
            assert_eq!(wall.step_id, 1);
            assert_eq!(wall.account, "first-account");
            assert_eq!(wall.selection.auth_method.as_deref(), Some("apikey"));
            let request = broca_module_serve::account_routing::continue_request(wall).unwrap();
            assert_eq!(request.admission_id, self.admission_id);
            if let Some(provider) = self.offer.lock().unwrap().take() {
                let mut selection = routed("next-account");
                selection.account_decision.as_mut().unwrap().admission_id =
                    Some(self.admission_id.clone());
                Answer::Move(Box::new(Move {
                    selection,
                    account: "next-account".into(),
                    valid_until_ms: NOW + 60_000,
                    render: None,
                    context_limit: None,
                    provider,
                }))
            } else {
                Answer::Hold(AccountContinueAnswer {
                    routing_code: "spend_limit_reached".into(),
                    until_ms: Some(NOW + 60_000),
                    reason: None,
                    spend_limit: Some(Box::new(SpendLimitReached::new(SpendLimit::new(
                        Scope::Overall,
                        Period::Day,
                        2,
                        1,
                        NOW + 60_000,
                    )))),
                })
            }
        }

        fn adopted(&self, selection: &AuthSelection) {
            self.adopted.lock().unwrap().push(selection.clone());
        }

        fn spend_budget(&self) -> Option<&RunBudget> {
            Some(&self.budget.0)
        }
        fn recheck_spend_limit(&self) -> bool {
            true
        }
    }

    struct Run {
        session: Session<&'static MemoryBackend>,
        parts: MemoryParts,
        owner: Arc<Owner>,
        identity: BindIdentity,
        tools: StubToolPlane,
    }

    impl Run {
        async fn new(owner: Arc<Owner>) -> Self {
            let session = store_session().await;
            let triple = &session.head().triple;
            let identity =
                BindIdentity::new(&triple.project_root, &triple.harness, &triple.session);
            Self {
                session,
                parts: MemoryParts::default(),
                owner,
                identity,
                tools: StubToolPlane::new().with_canned_text("read", "example"),
            }
        }

        fn accounts(&self) -> Accounts {
            Accounts(Arc::new(RunBudget::new(
                self.owner.clone(),
                self.identity.clone(),
            )))
        }

        fn admission(
            &self,
            provider: &str,
            served: Option<&str>,
            method: &str,
            model: &Model,
        ) -> Admission {
            let mut request = RunRequest::from_submission(
                serde_json::from_value(json!({
                    "model": {"provider_module_id": provider, "model_id": MODEL},
                    "input": [{"role": "user", "content": [{"type":"text", "text":"Read the example."}]}],
                    "tools": [{"name":"read", "description":"Reads a file.", "input_schema": {"type":"object"}}],
                    "policy_allowed": ["read"], "generation": {"max_output_tokens": 20},
                    "service_tier_level": "ultrafast", "stop_when": [{"type":"step_count", "n":2}],
                })).unwrap(),
                RunId(RUN.into()), self.identity.clone(), SubmissionId("example-submission".into()),
            );
            let control = broca_core::RunControl {
                auth_selection: Some(
                    serde_json::from_value(json!({
                        "credential_id": CREDENTIAL, "auth_method": method,
                    }))
                    .unwrap(),
                ),
                ..Default::default()
            };
            let mut admission = broca_session_loop::admit::admission(
                &mut request,
                &control,
                model,
                &self.session.operations,
                Some(NOW),
            )
            .unwrap();
            admission.served_provider = served.map(str::to_owned);
            admission
        }

        async fn start(
            &mut self,
            model: &Model,
            accounts: &dyn AccountContinue<Model>,
            admission: Admission,
        ) -> Finished {
            let seams = seams(model, &self.tools, accounts, &self.identity);
            Box::pin(broca_session_loop::run(
                &mut self.session,
                &mut self.parts,
                admission,
                &seams,
            ))
            .await
            .unwrap()
        }

        async fn reload(&mut self) {
            self.session = Session::load(
                *self.session.backend(),
                self.session.address().clone(),
                &self.session.head().triple,
                &DeploymentKey::new(1, &[7; 32]),
            )
            .await
            .unwrap();
        }

        async fn resume(
            &mut self,
            model: &Model,
            accounts: &dyn AccountContinue<Model>,
        ) -> Finished {
            self.wake(model, accounts, None).await
        }

        async fn wake(
            &mut self,
            model: &Model,
            accounts: &dyn AccountContinue<Model>,
            ready: Option<Arc<dyn ModelCallReady>>,
        ) -> Finished {
            let mut seams = seams(model, &self.tools, accounts, &self.identity);
            seams.model_call_ready = ready;
            Box::pin(broca_session_loop::resume(
                &mut self.session,
                &self.parts,
                &seams,
            ))
            .await
            .unwrap()
        }

        async fn records(&self) -> Vec<(u64, Record)> {
            self.session.open_log_records().await.unwrap()
        }

        async fn seal_restart(&mut self, model: &Model, accounts: &Accounts) {
            let seams = seams(model, &self.tools, accounts, &self.identity);
            let sealed = Box::pin(broca_session_loop::seal(
                &mut self.session,
                &self.parts,
                &seams,
                broca_core::seal::SealCause::CrashOrphan,
            ))
            .await
            .unwrap();
            assert_eq!(sealed.paused, Some(PauseReason::Restart));
        }
    }

    fn assert_extension(request: &VerdictRequest, id: &str, cost: u64) {
        assert_eq!(request.request_id, id);
        assert_eq!(request.hold_id.as_deref(), Some(HOLD));
        assert_eq!(request.est_cost_nanos, cost);
    }

    #[tokio::test]
    async fn spend_limit_alias_uses_native_budget_on_fresh_run_and_after_restart() {
        async fn denied(provider: &str, served: Option<&str>) -> Vec<VerdictRequest> {
            let owner = Arc::new(Owner::new());
            *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
            let model = Model {
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(provider, served, "apikey", &model);
            let accounts = run.accounts();
            let paused = run.start(&model, &accounts, admission).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
            assert_eq!(owner.requests().len(), 2);
            assert_extension(&owner.requests()[1], FIRST_EXTENSION, 50_000);

            run.reload().await;
            let accounts = run.accounts();
            let paused = run.resume(&model, &accounts).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
            let requests = owner.requests();
            assert_eq!(
                requests.len(),
                4,
                "cold wake must check the same metered provider"
            );
            assert_extension(&requests[3], FIRST_EXTENSION, 50_000);
            requests
        }

        let native = denied(VENDOR, None).await;
        assert_eq!(denied(ALIAS, Some(VENDOR)).await, native);
    }

    #[tokio::test]
    async fn spend_limit_recovery_rejects_malformed_served_provider() {
        let owner = Arc::new(Owner::new());
        *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
        let model = Model {
            render: json!({}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
        let accounts = run.accounts();
        run.start(&model, &accounts, admission).await;
        let records = run.records().await;
        let start = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .unwrap();
        let with_served = |value: Option<Value>| {
            let mut start = start.clone();
            let mut choices = start.run_choices.take().unwrap();
            let config = choices.get_mut("config").unwrap().as_object_mut().unwrap();
            if let Some(value) = value {
                config.insert("served_provider".into(), value);
            } else {
                config.remove("served_provider");
            }
            start.run_choices = Some(choices);
            start
        };
        *owner.deny.lock().unwrap() = None;
        let asks = owner.requests();
        for value in [json!(false), json!(""), json!(" \t")] {
            let mut replay = Run::new(owner.clone()).await;
            replay.parts.parts = run.parts.parts.clone();
            let log: Vec<_> = records
                .iter()
                .map(|(_, record)| match record {
                    Record::RunStart(_) => Record::RunStart(with_served(Some(value.clone()))),
                    _ => record.clone(),
                })
                .collect();
            replay.session.append(&log, true).await.unwrap();
            let accounts = replay.accounts();
            let seams = seams(&model, &replay.tools, &accounts, &replay.identity);
            let recovered = Box::pin(broca_session_loop::resume(
                &mut replay.session,
                &replay.parts,
                &seams,
            ))
            .await;
            assert!(
                matches!(recovered, Err(broca_session_loop::run::LoopError::Parts(_))),
                "{value}"
            );
            assert_eq!(owner.requests(), asks);
            assert!(model.sent.lock().unwrap().is_empty());
        }
        let decode =
            |value| broca_session_loop::run::admission_of_start(&with_served(value), &run.parts);
        for value in [None, Some(Value::Null)] {
            let restored = decode(value).unwrap();
            assert_eq!(restored.model.provider_module_id, ALIAS);
            assert_eq!(restored.served_provider, None);
        }
        let restored = decode(Some(json!(" Vendor "))).unwrap();
        assert_eq!(restored.served_provider.as_deref(), Some(" Vendor "));
        assert!(model.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn spend_limit_render_failure_ends_unsent_without_dispatch_verdict() {
        for fail in [true, false] {
            let owner = Arc::new(Owner::new());
            let model = Model {
                fail_render: AtomicBool::new(fail),
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let accounts = run.accounts();
            accounts.0.learn_hold(HOLD.into());
            let finished = run.start(&model, &accounts, admission).await;
            assert!(finished.paused.is_none());
            if fail {
                assert!(
                    model.sent.lock().unwrap().is_empty(),
                    "the failed estimate must not dispatch"
                );
                assert_eq!(model.renders.load(SeqCst), 1);
                assert!(owner.requests().is_empty());
                let records = run.records().await;
                assert!(!records
                    .iter()
                    .any(|(_, record)| matches!(record, Record::Attempt(_))));
                assert!(records.iter().any(|(_, record)| matches!(record, Record::RunEnd(end)
                    if end.error.as_ref().is_some_and(|error| error.parse()["message"] == read_error().message))));
            } else {
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                assert_eq!(owner.requests().len(), 1);
                assert_extension(&owner.requests()[0], FIRST_EXTENSION, 50_000);
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_only_confirmed_removal_waives_a_missing_accelerated_price() {
        for removed in [false, true] {
            let owner = Arc::new(Owner {
                unavailable: true,
                removed,
                ..Owner::new()
            });
            let mut facts = catalog_facts();
            facts["rate.output.mode.ultrafast"] = Value::Null;
            owner.install(facts);
            let model = Model {
                render: json!({"wire_mode":"ultrafast"}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let accounts = run.accounts();
            run.start(&model, &accounts, admission).await;
            assert_eq!(model.sent.lock().unwrap().len(), usize::from(removed));
            assert!(owner.requests().is_empty());
        }
    }

    #[tokio::test]
    async fn spend_limit_dispatch_checks_applied_mode_price_before_asking_owner() {
        for unavailable in [false, true] {
            for priced in [false, true] {
                let owner = Arc::new(Owner {
                    unlimited: true,
                    unavailable,
                    ..Owner::new()
                });
                if !priced {
                    let mut facts = catalog_facts();
                    facts
                        .as_object_mut()
                        .unwrap()
                        .remove("rate.output.mode.fast");
                    facts
                        .as_object_mut()
                        .unwrap()
                        .remove("rate.input.mode.priority");
                    owner.install(facts);
                }
                let model = Model {
                    render: json!({"service_tier": "priority"}),
                    ..Model::default()
                };
                let mut run = Run::new(owner.clone()).await;
                let admission = run.admission(VENDOR, None, "apikey", &model);
                let accounts = run.accounts();
                run.start(&model, &accounts, admission).await;
                if priced {
                    assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                    assert_eq!(owner.requests().len(), 1);
                } else {
                    assert!(model.sent.lock().unwrap().is_empty());
                    assert!(owner.requests().is_empty());
                    let records = run.records().await;
                    assert!(records.iter().any(|(_, record)| matches!(record, Record::RunEnd(end)
                        if end.error.as_ref().is_some_and(|error| {
                            let error = error.parse();
                            error["provider_code"] == "service_tier_unavailable" && error["class"] == "permanent"
                        }))));
                }
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_extensions_use_frozen_mode_not_requested_or_reported_tier() {
        for (provider, render, costs) in [
            (VENDOR, json!({}), [50_000, 30_000]),
            (VENDOR, json!({"service_tier":"flex"}), [50_000, 30_000]),
            (VENDOR, json!({"wire_mode":"flex"}), [50_000, 30_000]),
            (
                VENDOR,
                json!({"service_tier":"priority"}),
                [170_000, 110_000],
            ),
            ("anthropic", json!({"speed":"fast"}), [170_000, 110_000]),
            (VENDOR, json!({"wire_mode":"priority"}), [230_000, 150_000]),
            (VENDOR, json!({"wire_mode":"ultrafast"}), [290_000, 190_000]),
        ] {
            let owner = Arc::new(Owner::new());
            let model = Model {
                render,
                first_usage: Some(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(10),
                    reasoning_tokens: Some(4),
                    ..Usage::default()
                }),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(provider, None, "apikey", &model);
            let accounts = run.accounts();
            run.start(&model, &accounts, admission).await;
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
            let requests = owner.requests();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[0].est_cost_nanos, 0);
            assert_extension(&requests[1], FIRST_EXTENSION, costs[0]);
            assert_extension(&requests[2], EXTENSION, costs[1]);
        }
    }

    #[tokio::test]
    async fn spend_limit_first_quote_and_cold_recheck_use_only_confirmed_caps() {
        for (requested, confirmed, expected) in [
            (Some(100), Some(64), 64),
            (None, Some(64), 64),
            (Some(32), Some(64), 32),
            (Some(100), None, 100),
            (None, None, 4096),
            (Some(9000), Some(8000), 4096),
        ] {
            let owner = Arc::new(Owner::new());
            *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
            let model = Model {
                // A stored limit alone is not proof that the renderer sends it.
                render: json!({"max_output_tokens": confirmed.unwrap_or(64)}),
                confirmed_output: confirmed,
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let mut admission = run.admission(VENDOR, None, "apikey", &model);
            admission.generation.max_output_tokens = requested;
            let first = run.start(&model, &run.accounts(), admission).await;
            assert_eq!(first.paused, Some(PauseReason::SpendLimit));
            run.reload().await;
            let cold = run.resume(&model, &run.accounts()).await;
            assert_eq!(cold.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
            let asks = owner.requests();
            assert_eq!(asks.len(), 4);
            assert_eq!(asks[..2], asks[2..]);
            // The 40-byte request counts as 10 input tokens. A million tokens cost
            // $1 for input or $2 for output.
            assert_extension(&asks[1], FIRST_EXTENSION, (10 + 2 * expected) * 1_000);
        }
    }

    #[tokio::test]
    async fn spend_limit_missing_reasoning_price_does_not_authorize_a_repeat() {
        for cold in [false, true] {
            let owner = Arc::new(Owner::new());
            let mut prices = catalog_facts();
            prices["rate.reasoning"] = json!({"state":"billed_as", "key":"rate.output"});
            owner.install(prices.clone());
            *owner.deny.lock().unwrap() = Some(EXTENSION);
            let model = Model {
                // This run has called the provider before the pause, so it
                // needs a verifiable render configuration to resume.
                render: json!({}),
                first_usage: Some(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(10),
                    reasoning_tokens: Some(4),
                    ..Usage::default()
                }),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let accounts = run.accounts();
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let paused = run.start(&model, &accounts, admission).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            let before = owner.asked();
            assert_eq!(before.last(), Some(&question(EXTENSION, Some(30_000))));
            let accounts = if cold {
                run.reload().await;
                run.accounts()
            } else {
                accounts
            };
            *owner.deny.lock().unwrap() = None;
            owner.install(facts_without(&["rate.reasoning"]));
            let waiting = run.resume(&model, &accounts).await;
            assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
            assert_eq!(owner.asked(), before);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            prices["rate.reasoning"] = rate(7);
            owner.install(prices);
            let finished = run.resume(&model, &accounts).await;
            assert!(finished.paused.is_none());
            assert!(
                matches!(
                    finished.reason,
                    RunFinishReason::Completed | RunFinishReason::MaxSteps
                ),
                "{finished:?}, last record: {:?}",
                run.records().await.last()
            );
            // The four reasoning tokens are included in the ten output tokens.
            assert_eq!(
                owner.asked().last(),
                Some(&question(EXTENSION, Some(50_000)))
            );
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
        }
    }

    #[tokio::test]
    async fn spend_limit_next_quote_preserves_previous_usage_above_current_cap() {
        let owner = Arc::new(Owner::new());
        let model = Model {
            render: json!({"max_output_tokens": 16}),
            confirmed_output: Some(16),
            first_usage: Some(Usage {
                input_tokens: Some(10),
                output_tokens: Some(18),
                ..Usage::default()
            }),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let admission = run.admission(VENDOR, None, "apikey", &model);
        run.start(&model, &run.accounts(), admission).await;
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
        let asks = owner.requests();
        assert_eq!(asks.len(), 3);
        assert_extension(&asks[2], EXTENSION, 46_000);
        assert_extension(&asks[1], FIRST_EXTENSION, 42_000);
    }

    #[tokio::test]
    async fn spend_limit_cold_wake_waits_for_readiness_render_and_a_usable_price() {
        let owner = Arc::new(Owner::new());
        *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
        let model = Model {
            render: json!({"service_tier":"ultrafast"}),
            prompt_sizes: Some(Mutex::default()),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
        let paused = run.start(&model, &accounts, admission).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        let requests = owner.requests();
        assert_eq!(requests.len(), 2);
        let sizes = model.prompt_sizes.as_ref().unwrap();
        let first = sizes.lock().unwrap()[0];
        assert!(
            first > 40,
            "estimate uses the rendered prompt, not a fixed cost fixture"
        );
        assert_extension(
            &requests[1],
            FIRST_EXTENSION,
            (first as u64 / 4) * 9_000 + 200_000,
        );

        run.reload().await;
        // Loading appends a WriterOpened record. Take the baseline now so only the
        // unsuccessful attempts to resume are checked for changes to the log.
        let evidence = run.records().await;
        let accounts = run.accounts();
        *owner.deny.lock().unwrap() = None;
        let ready = Arc::new(Readiness(AtomicBool::new(false)));
        model.fail_render.store(true, SeqCst);
        for failing in ["readiness", "render", "price"] {
            let paused = run.wake(&model, &accounts, Some(ready.clone())).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit), "{failing}");
            assert_eq!(run.records().await, evidence, "{failing}");
            assert_eq!(owner.requests(), requests, "{failing}");
            assert!(model.sent.lock().unwrap().is_empty(), "{failing}");
            match failing {
                "readiness" => {
                    assert_eq!(model.renders.load(SeqCst), 1);
                    ready.0.store(true, SeqCst);
                }
                "render" => {
                    assert_eq!(model.renders.load(SeqCst), 2);
                    let mut facts = catalog_facts();
                    facts["rate.output.mode.ultrafast"] = Value::Null;
                    owner.install(facts);
                }
                "price" => owner.install(catalog_facts()),
                _ => unreachable!(),
            }
        }

        let finished = run.wake(&model, &accounts, Some(ready)).await;
        assert!(finished.paused.is_none());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        let asks = owner.requests();
        assert_eq!(asks.len(), 4);
        assert_eq!(asks[2], asks[0]);
        assert_eq!(asks[3], asks[1]);
        assert_eq!(*sizes.lock().unwrap(), [first, first, first]);
    }

    #[tokio::test]
    async fn spend_limit_cold_and_in_memory_extensions_price_sparse_context_bands() {
        for (cold, input, expected) in [(false, 6, 112_000), (true, 7, 134_000)] {
            let owner = Arc::new(Owner::new());
            let mut facts = catalog_facts();
            for (key, value) in [
                ("rate.cache_write.mode.fast", rate(3)),
                // This case exercises the sparse input and cache bands. Both
                // bands explicitly price the four reasoning tokens.
                ("rate.reasoning.mode.fast", rate(6)),
                ("rate.reasoning.above_context.10.mode.fast", rate(9)),
                ("rate.cache_read.above_context.5", rate(8)),
                ("rate.input.above_context.10", rate(11)),
                ("rate.output.above_context.10", rate(9)),
                ("rate.cache_write.above_context.10", rate(2)),
                ("rate.input.above_context.10.mode.fast", rate(4)),
                ("rate.input.mode.fast.above_context.10", rate(13)),
                (
                    "rate.cache_write.mode.fast.above_context.10",
                    json!({"state":"stated_zero"}),
                ),
            ] {
                facts[key] = value;
            }
            owner.install(facts.clone());
            *owner.deny.lock().unwrap() = Some(EXTENSION);
            let model = Model {
                render: json!({"speed":"fast"}),
                first_usage: Some(Usage {
                    input_tokens: Some(input),
                    cached_input_tokens: Some(2),
                    cache_write_tokens: Some(2),
                    output_tokens: Some(10),
                    reasoning_tokens: Some(4),
                    ..Usage::default()
                }),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let accounts = run.accounts();
            let admission = run.admission("anthropic", None, "apikey", &model);
            let paused = run.start(&model, &accounts, admission).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            assert_extension(&owner.requests()[2], EXTENSION, expected);

            let accounts = if cold {
                run.reload().await;
                run.accounts()
            } else {
                accounts
            };
            *owner.deny.lock().unwrap() = None;
            if cold {
                // Having the first step's usage avoids a render for pricing, but we
                // still can't resume or reserve the next step until its media are ready.
                let before = run.records().await;
                let ready = Arc::new(Readiness(AtomicBool::new(false)));
                let waiting = run.wake(&model, &accounts, Some(ready)).await;
                assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
                assert_eq!(owner.requests().len(), 3);
                assert_eq!(run.records().await, before);
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            }
            // A repeat needs a complete price for the saved mode and context. Take
            // away the reasoning price after the first quote, leaving the other bands.
            let mut missing = facts.clone();
            let rates = missing.as_object_mut().unwrap();
            rates.remove("rate.reasoning.mode.fast");
            rates.remove("rate.reasoning.above_context.10.mode.fast");
            owner.install(missing);
            let before = run.records().await;
            let waiting = run.resume(&model, &accounts).await;
            assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
            assert_eq!(owner.requests().len(), 3);
            assert_eq!(run.records().await, before);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            owner.install(facts);
            let finished = run.resume(&model, &accounts).await;
            assert!(finished.paused.is_none());
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
            let requests = owner.requests();
            assert_eq!(requests.len(), if cold { 5 } else { 4 });
            assert_eq!(requests.last(), Some(&requests[2]));
        }
    }

    #[tokio::test]
    async fn spend_limit_fast_skips_invalid_pairs_but_an_exact_twin_never_borrows() {
        for invalid in [
            Value::Null,
            json!({"state":"priced"}),
            json!({"state":"unpriced"}),
            json!({"state":"priced", "currency":"EUR", "exponent":0, "units":3}),
        ] {
            let owner = Arc::new(Owner::new());
            let mut facts = catalog_facts();
            facts["rate.output.mode.fast"] = invalid;
            facts["rate.input.mode.priority"] = json!({"state":"stated_zero"});
            facts["rate.output.mode.fast.above_context.1"] = rate(1);
            owner.install(facts);
            for (render, metered, sends) in [
                (json!({"service_tier":"priority"}), true, true),
                (json!({"wire_mode":"fast"}), true, false),
                (json!({"wire_mode":"fast"}), false, true),
            ] {
                owner.requests.lock().unwrap().clear();
                let model = Model {
                    render,
                    ..Model::default()
                };
                let mut run = Run::new(owner.clone()).await;
                let accounts = run.accounts();
                let admission = run.admission(
                    VENDOR,
                    None,
                    if metered { "apikey" } else { "oauth" },
                    &model,
                );
                run.start(&model, &accounts, admission).await;
                assert_eq!(model.sent.lock().unwrap().len(), usize::from(sends));
                let requests = owner.requests();
                if metered && sends {
                    assert_eq!(requests.len(), 2);
                    assert_extension(&requests[1], FIRST_EXTENSION, 160_000);
                } else {
                    assert!(requests.is_empty());
                }
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_warm_wake_reprices_a_refused_extension_under_the_same_id() {
        let owner = Arc::new(Owner::new());
        *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
        let model = Model {
            render: json!({"speed":"fast"}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission("anthropic", None, "apikey", &model);
        let paused = run.start(&model, &accounts, admission).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        assert_extension(&owner.requests()[1], FIRST_EXTENSION, 170_000);

        let mut facts = catalog_facts();
        facts["rate.output.mode.fast"] = rate(12);
        owner.install(facts);
        let paused = run.resume(&model, &accounts).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        assert!(model.sent.lock().unwrap().is_empty());
        let requests = owner.requests();
        assert_eq!(requests.len(), 3);
        assert_extension(&requests[2], FIRST_EXTENSION, 290_000);
        assert_eq!(
            model.renders.load(SeqCst),
            1,
            "the paused estimate already has token counts"
        );

        *owner.deny.lock().unwrap() = None;
        let finished = run.resume(&model, &accounts).await;
        assert!(finished.paused.is_none());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        let requests = owner.requests();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[3], requests[2]);
    }

    const FIRST_UNPRICED: &str = "example-budget-run:step-1:unpriced";
    const SECOND_UNPRICED: &str = "example-budget-run:step-2:unpriced";

    /// The catalog's row without the given facts.
    fn facts_without(names: &[&str]) -> Value {
        let mut facts = catalog_facts();
        for name in names {
            facts.as_object_mut().unwrap().remove(*name);
        }
        facts
    }

    fn unpriced_facts() -> Value {
        facts_without(&[
            "rate.input",
            "rate.output",
            "rate.cache_read",
            "rate.cache_write",
        ])
    }

    fn question(id: &str, estimate: Option<u64>) -> (String, Option<u64>) {
        (id.to_owned(), estimate)
    }

    /// Without a known price, a standard step is asked about without an estimate, but only when
    /// the owner takes such a question. A stated price of 0 and a price known in part stay
    /// estimates. A nonstandard level without a price isn't asked about at all: it's refused.
    #[tokio::test]
    async fn spend_limit_an_unknown_price_is_said_only_to_an_owner_that_takes_it() {
        let standard = json!({});
        let free = {
            let mut facts = unpriced_facts();
            facts["rate.input"] = json!({"state": "stated_zero"});
            facts["rate.output"] = json!({"state": "stated_zero"});
            facts
        };
        for (takes, facts, render, step) in [
            (
                true,
                unpriced_facts(),
                &standard,
                Some(question(FIRST_UNPRICED, None)),
            ),
            (
                false,
                unpriced_facts(),
                &standard,
                Some(question(FIRST_EXTENSION, Some(0))),
            ),
            (
                true,
                free,
                &standard,
                Some(question(FIRST_EXTENSION, Some(0))),
            ),
            (
                true,
                facts_without(&["rate.output"]),
                &standard,
                Some(question(FIRST_EXTENSION, Some(10_000))),
            ),
            (
                true,
                catalog_facts(),
                &standard,
                Some(question(FIRST_EXTENSION, Some(50_000))),
            ),
            (
                true,
                facts_without(&["rate.input.mode.priority"]),
                &json!({"wire_mode": "priority"}),
                None,
            ),
            (
                true,
                facts_without(&["rate.output.mode.ultrafast"]),
                &json!({"wire_mode": "ultrafast"}),
                None,
            ),
        ] {
            let owner = Arc::new(Owner::new());
            owner.takes_unpriced.store(takes, SeqCst);
            owner.install(facts);
            let model = Model {
                render: render.clone(),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(VENDOR, None, "apikey", &model);
            run.start(&model, &run.accounts(), admission).await;
            let label = format!("{takes} {render} {step:?}");
            assert_eq!(
                model.sent.lock().unwrap().len(),
                usize::from(step.is_some()),
                "{label}"
            );
            let expected: Vec<_> = step
                .into_iter()
                .flat_map(|step| [question(RUN, Some(0)), step])
                .collect();
            assert_eq!(owner.asked(), expected, "{label}");
        }
    }

    /// Keep the first question's form across a refusal and a restart. A priced question
    /// waits for a complete price, even when the first attempt required a zero estimate.
    #[tokio::test]
    async fn spend_limit_a_repeated_question_keeps_its_form() {
        for cold in [false, true] {
            // Asked without an estimate, and then the catalog learns the price.
            // Asked with a price, or with a zero estimate because the owner rejects unpriced questions.
            for (takes, before, after, first, again) in [
                (
                    true,
                    unpriced_facts(),
                    catalog_facts(),
                    question(FIRST_UNPRICED, None),
                    question(FIRST_UNPRICED, None),
                ),
                (
                    true,
                    catalog_facts(),
                    catalog_facts(),
                    question(FIRST_EXTENSION, Some(50_000)),
                    question(FIRST_EXTENSION, Some(50_000)),
                ),
                (
                    false,
                    unpriced_facts(),
                    catalog_facts(),
                    question(FIRST_EXTENSION, Some(0)),
                    question(FIRST_EXTENSION, Some(50_000)),
                ),
            ] {
                let label = format!("cold {cold}, {first:?}");
                let owner = Arc::new(Owner::new());
                owner.takes_unpriced.store(takes, SeqCst);
                owner.install(before);
                *owner.deny.lock().unwrap() = Some(match first.1 {
                    Some(_) => FIRST_EXTENSION,
                    None => FIRST_UNPRICED,
                });
                let model = Model {
                    render: json!({}),
                    ..Model::default()
                };
                let mut run = Run::new(owner.clone()).await;
                let mut accounts = run.accounts();
                let admission = run.admission(VENDOR, None, "apikey", &model);
                let paused = run.start(&model, &accounts, admission).await;
                assert_eq!(paused.paused, Some(PauseReason::SpendLimit), "{label}");
                let mut expected = vec![question(RUN, Some(0)), first];
                assert_eq!(owner.asked(), expected, "{label}");

                owner.takes_unpriced.store(true, SeqCst);
                if cold {
                    run.reload().await;
                    accounts = run.accounts();
                }
                *owner.deny.lock().unwrap() = None;
                if again.1.is_none() {
                    // An older Spending Tracker may not understand the original
                    // unpriced question. Never change its id to get an answer.
                    // A cold resume sends a zero-cost question to recover the existing hold.
                    if cold {
                        expected.push(question(RUN, Some(0)));
                    }
                    owner.takes_unpriced.store(false, SeqCst);
                    let waiting = run.resume(&model, &accounts).await;
                    assert_eq!(waiting.paused, Some(PauseReason::SpendLimit), "{label}");
                    assert_eq!(owner.asked(), expected, "{label}");
                    assert!(model.sent.lock().unwrap().is_empty());
                    owner.takes_unpriced.store(true, SeqCst);
                } else {
                    let evidence = run.records().await;
                    for missing in [
                        unpriced_facts(),
                        facts_without(&["rate.input"]),
                        facts_without(&["rate.output"]),
                    ] {
                        owner.install(missing);
                        let waiting = run.resume(&model, &accounts).await;
                        assert_eq!(waiting.paused, Some(PauseReason::SpendLimit), "{label}");
                        assert!(model.sent.lock().unwrap().is_empty(), "{label}");
                        assert_eq!(owner.asked(), expected, "{label}");
                        assert_eq!(run.records().await, evidence, "{label}");
                    }
                    if cold {
                        expected.push(question(RUN, Some(0)));
                    }
                }
                owner.install(after);
                let finished = run.resume(&model, &accounts).await;
                assert!(finished.paused.is_none(), "{label}");
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)], "{label}");
                expected.push(again);
                assert_eq!(owner.asked(), expected, "{label}");
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_a_step_with_cache_hits_waits_for_the_cache_price() {
        let owner = Arc::new(Owner::new());
        *owner.deny.lock().unwrap() = Some(EXTENSION);
        let model = Model {
            render: json!({}),
            first_usage: Some(Usage {
                cached_input_tokens: Some(10),
                output_tokens: Some(0),
                ..Usage::default()
            }),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let paused = run.start(&model, &accounts, admission).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        let original = owner.asked();
        assert_eq!(original.last(), Some(&question(EXTENSION, Some(30_000))));
        *owner.deny.lock().unwrap() = None;
        owner.install(facts_without(&["rate.cache_read"]));
        run.reload().await;
        let accounts = run.accounts();
        let waiting = run.resume(&model, &accounts).await;
        assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
        assert_eq!(owner.asked(), original);
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        owner.install(catalog_facts());
        let finished = run.resume(&model, &accounts).await;
        assert!(finished.paused.is_none());
        assert_eq!(owner.asked().last(), original.last());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
    }

    #[tokio::test]
    async fn spend_limit_a_priced_step_waits_for_the_price_and_then_for_approval() {
        for cold in [false, true] {
            for free in [false, true] {
                let owner = Arc::new(Owner::new());
                owner.takes_unpriced.store(true, SeqCst);
                *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
                let model = Model {
                    render: json!({}),
                    ..Model::default()
                };
                let mut run = Run::new(owner.clone()).await;
                let mut accounts = run.accounts();
                let admission = run.admission(VENDOR, None, "apikey", &model);
                let paused = run.start(&model, &accounts, admission).await;
                assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
                let before = owner.asked();
                assert_eq!(
                    before,
                    [
                        question(RUN, Some(0)),
                        question(FIRST_EXTENSION, Some(50_000))
                    ]
                );
                if cold {
                    run.reload().await;
                    accounts = run.accounts();
                }
                let evidence = run.records().await;
                // Even an owner that would now allow the step must not get a zero
                // or partial estimate in place of its original question.
                *owner.deny.lock().unwrap() = None;
                for missing in [
                    unpriced_facts(),
                    facts_without(&["rate.input"]),
                    facts_without(&["rate.output"]),
                ] {
                    owner.install(missing);
                    let waiting = run.resume(&model, &accounts).await;
                    assert_eq!(waiting.paused, Some(PauseReason::SpendLimit), "cold {cold}");
                    assert!(model.sent.lock().unwrap().is_empty());
                    assert_eq!(owner.asked(), before);
                    assert_eq!(run.records().await, evidence);
                }
                let mut rates = catalog_facts();
                if free {
                    for side in ["rate.input", "rate.output"] {
                        rates[side] = json!({"state":"stated_zero"});
                    }
                }
                owner.install(rates);
                *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
                let refused = run.resume(&model, &accounts).await;
                assert_eq!(refused.paused, Some(PauseReason::SpendLimit));
                assert!(model.sent.lock().unwrap().is_empty());
                let step = question(FIRST_EXTENSION, Some(if free { 0 } else { 50_000 }));
                assert_eq!(owner.asked().last(), Some(&step));
                *owner.deny.lock().unwrap() = None;
                let allowed = run.resume(&model, &accounts).await;
                assert!(allowed.paused.is_none());
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                let mut expected = before;
                if cold {
                    expected.push(question(RUN, Some(0)));
                }
                expected.extend([step.clone(), step]);
                assert_eq!(owner.asked(), expected);
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_transition_owner_returns_between_wake_and_dispatch() {
        let owner = Arc::new(Owner::new());
        *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
        let model = Model {
            render: json!({}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let first = run.start(&model, &accounts, admission).await;
        assert_eq!(first.paused, Some(PauseReason::SpendLimit));
        let asked = owner.asked();
        assert_eq!(asked.last(), Some(&question(FIRST_EXTENSION, Some(50_000))));
        owner.install(unpriced_facts());
        *owner.deny.lock().unwrap() = None;
        owner.removed_once.store(true, SeqCst);
        let waiting = run.resume(&model, &accounts).await;
        assert!(!owner.removed_once.load(SeqCst));
        assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
        assert!(model.sent.lock().unwrap().is_empty());
        assert_eq!(owner.asked(), asked);
        owner.install(catalog_facts());
        let finished = run.resume(&model, &accounts).await;
        assert!(finished.paused.is_none());
        assert_eq!(owner.asked().len(), asked.len() + 1);
        assert_eq!(owner.asked().last(), asked.last());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
    }

    #[tokio::test]
    async fn spend_limit_cold_missed_reply_cannot_erase_the_priced_question() {
        for lost in [RUN, FIRST_EXTENSION] {
            let owner = Arc::new(Owner::new());
            owner.takes_unpriced.store(true, SeqCst);
            *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
            let model = Model {
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let first = run.start(&model, &run.accounts(), admission).await;
            assert_eq!(first.paused, Some(PauseReason::SpendLimit));
            let priced = question(FIRST_EXTENSION, Some(50_000));
            assert_eq!(owner.asked().last(), Some(&priced));
            run.reload().await;
            let accounts = run.accounts();
            *owner.deny.lock().unwrap() = None;
            *owner.missed_once.lock().unwrap() = Some(lost);
            let paused = run.resume(&model, &accounts).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert!(owner.missed_once.lock().unwrap().is_none());
            let before = owner.asked();
            owner.install(unpriced_facts());
            owner.removed_once.store(true, SeqCst);
            let waiting = run.resume(&model, &accounts).await;
            assert!(!owner.removed_once.load(SeqCst));
            assert_eq!(
                owner.asked(),
                before,
                "model calls: {:?}",
                model.sent.lock().unwrap()
            );
            assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
            owner.install(catalog_facts());
            assert!(run.resume(&model, &accounts).await.paused.is_none());
            assert_eq!(owner.asked().last(), Some(&priced));
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        }
    }

    #[tokio::test]
    async fn spend_limit_missed_extension_replaces_the_unpriced_lookup_quote() {
        let owner = Arc::new(Owner::new());
        owner.takes_unpriced.store(true, SeqCst);
        owner.install(unpriced_facts());
        *owner.deny.lock().unwrap() = Some(RUN);
        let model = Model {
            render: json!({}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let paused = run.start(&model, &accounts, admission).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        assert_eq!(owner.asked(), [question(RUN, Some(0))]);
        owner.install(catalog_facts());
        *owner.deny.lock().unwrap() = None;
        *owner.missed_once.lock().unwrap() = Some(FIRST_EXTENSION);
        assert_eq!(
            run.resume(&model, &accounts).await.paused,
            Some(PauseReason::SpendLimit)
        );
        let asked = owner.asked();
        assert_eq!(asked.last(), Some(&question(FIRST_EXTENSION, Some(50_000))));
        owner.install(unpriced_facts());
        assert_eq!(
            run.resume(&model, &accounts).await.paused,
            Some(PauseReason::SpendLimit)
        );
        assert_eq!(owner.asked(), asked);
        assert!(model.sent.lock().unwrap().is_empty());
        owner.install(catalog_facts());
        assert!(run.resume(&model, &accounts).await.paused.is_none());
        assert_eq!(owner.asked().last(), asked.last());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
    }

    #[tokio::test]
    async fn spend_limit_cold_new_lookup_card_matches_the_saved_question() {
        for first in [RUN, FIRST_EXTENSION] {
            let owner = Arc::new(Owner::new());
            *owner.deny.lock().unwrap() = Some(first);
            *owner.card.lock().unwrap() = Some("old-card");
            let model = Model {
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let accounts = run.accounts();
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let initial = run.start(&model, &accounts, admission).await;
            assert_eq!(initial.paused, Some(PauseReason::SpendLimit));
            let (_, original) = run.session.newest_pause(RUN).await.unwrap().unwrap();
            assert_eq!(original.spend_limit.as_ref().unwrap().request_id, first);
            let (cut, reached) = oneshot::channel();
            *model.cut_before_first.lock().unwrap() = Some(cut);
            *owner.deny.lock().unwrap() = None;
            tokio::select! {
                result = Box::pin(run.resume(&model, &accounts)) => panic!("ended before cut: {result:?}"),
                reached = reached => reached.unwrap(),
            }
            assert_eq!(
                owner.asked().last(),
                Some(&question(FIRST_EXTENSION, Some(50_000)))
            );
            run.reload().await;
            let accounts = run.accounts();
            run.seal_restart(&model, &accounts).await;
            *owner.deny.lock().unwrap() = Some(RUN);
            *owner.card.lock().unwrap() = Some("new-lookup-card");
            let paused = run.resume(&model, &accounts).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            let attempts = owner.asked();
            assert_eq!(attempts.last(), Some(&question(RUN, Some(0))));
            run.reload().await;
            let (_, latest) = run.session.newest_pause(RUN).await.unwrap().unwrap();
            let saved = latest.spend_limit.as_ref().unwrap();
            assert_eq!(saved.detail.card_id.as_deref(), Some("new-lookup-card"));
            assert_eq!(saved.request_id, RUN);
            assert_eq!(latest.ts_ms, original.ts_ms);
            assert_eq!(accounts.0.latest().as_ref(), Some(&saved.detail));
            owner.install(unpriced_facts());
            *owner.deny.lock().unwrap() = None;
            let accounts = run.accounts();
            assert_eq!(
                run.resume(&model, &accounts).await.paused,
                Some(PauseReason::SpendLimit)
            );
            assert_eq!(owner.asked(), attempts);
            assert!(model.sent.lock().unwrap().is_empty());
            owner.install(catalog_facts());
            assert!(run.resume(&model, &accounts).await.paused.is_none());
            assert_eq!(
                owner.asked().last(),
                Some(&question(FIRST_EXTENSION, Some(50_000)))
            );
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        }
    }

    /// Only the placement was refused. The wake obtained both the hold and
    /// permission for the first step, but the process died before dispatch.
    #[tokio::test]
    async fn spend_limit_transition_cut_after_the_lookup_and_the_first_step_were_allowed() {
        for sealed in [false, true] {
            let owner = Arc::new(Owner::new());
            owner.takes_unpriced.store(true, SeqCst);
            *owner.deny.lock().unwrap() = Some(RUN);
            let model = Model {
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let accounts = run.accounts();
            let admission = run.admission(VENDOR, None, "apikey", &model);
            let first = run.start(&model, &accounts, admission).await;
            assert_eq!(first.paused, Some(PauseReason::SpendLimit));
            assert_eq!(owner.asked(), [question(RUN, Some(0))]);
            if sealed {
                run.session.seal(None, NOW).await.unwrap();
            }
            let (cut, reached) = oneshot::channel();
            *model.cut_before_first.lock().unwrap() = Some(cut);
            *owner.deny.lock().unwrap() = None;
            tokio::select! {
                result = Box::pin(run.resume(&model, &accounts)) => panic!("run ended before the cut: {result:?}"),
                reached = reached => reached.unwrap(),
            }
            let asked = owner.asked();
            assert_eq!(
                asked,
                [
                    question(RUN, Some(0)),
                    question(RUN, Some(0)),
                    question(FIRST_EXTENSION, Some(50_000))
                ]
            );
            owner.install(unpriced_facts());
            run.reload().await;
            let accounts = run.accounts();
            run.seal_restart(&model, &accounts).await;
            for retry in 1..=2 {
                let paused = run.resume(&model, &accounts).await;
                assert_eq!(owner.asked(), asked, "after retry {retry}, sealed {sealed}");
                assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
                assert!(model.sent.lock().unwrap().is_empty());
            }
            owner.install(catalog_facts());
            let finished = run.resume(&model, &accounts).await;
            assert!(finished.paused.is_none());
            assert_eq!(owner.asked()[asked.len()..], asked[1..]);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        }
    }

    async fn lookup_then_step(cold: bool, seal: bool) {
        let owner = Arc::new(Owner::new());
        owner.takes_unpriced.store(true, SeqCst);
        *owner.deny.lock().unwrap() = Some(RUN);
        let model = Model {
            render: json!({}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let mut accounts = run.accounts();
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let first = run.start(&model, &accounts, admission).await;
        assert_eq!(first.paused, Some(PauseReason::SpendLimit));
        assert_eq!(owner.asked(), [question(RUN, Some(0))]);
        let (_, earlier) = run.session.newest_pause(RUN).await.unwrap().unwrap();
        assert_eq!(earlier.spend_limit.as_ref().unwrap().request_id, RUN);

        *owner.deny.lock().unwrap() = Some(FIRST_EXTENSION);
        let mut seams = seams(&model, &run.tools, &accounts, &run.identity);
        seams.now_ms = &|| NOW + 500;
        let paused = Box::pin(broca_session_loop::resume(
            &mut run.session,
            &run.parts,
            &seams,
        ))
        .await
        .unwrap();
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        let asked = owner.asked();
        assert_eq!(
            asked,
            [
                question(RUN, Some(0)),
                question(RUN, Some(0)),
                question(FIRST_EXTENSION, Some(50_000))
            ]
        );
        if seal {
            run.session.seal(None, NOW + 600).await.unwrap();
        }
        if cold {
            run.reload().await;
            accounts = run.accounts();
        }
        *owner.deny.lock().unwrap() = None;
        for missing in [facts_without(&["rate.output"]), unpriced_facts()] {
            owner.install(missing);
            let waiting = run.resume(&model, &accounts).await;
            assert_eq!(
                owner.asked(),
                asked,
                "a priced step was repeated without its price, sent {:?}",
                model.sent.lock().unwrap()
            );
            assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
        }
        let (_, latest) = run.session.newest_pause(RUN).await.unwrap().unwrap();
        assert_eq!(latest.ts_ms, earlier.ts_ms);
        assert_eq!(
            latest.spend_limit.as_ref().unwrap().request_id,
            FIRST_EXTENSION
        );
        owner.install(catalog_facts());
        let done = run.resume(&model, &accounts).await;
        assert!(done.paused.is_none());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        assert_eq!(owner.asked().last(), asked.last());
    }

    #[tokio::test]
    async fn spend_limit_transition_from_lookup_to_step_keeps_the_price() {
        lookup_then_step(false, false).await;
    }

    #[tokio::test]
    async fn spend_limit_transition_survives_reopen() {
        lookup_then_step(true, false).await;
    }

    #[tokio::test]
    async fn spend_limit_transition_survives_a_seal_and_reopen() {
        lookup_then_step(true, true).await;
    }

    #[tokio::test]
    async fn spend_limit_transition_back_to_a_lookup_keeps_the_unpriced_step() {
        let owner = Arc::new(Owner::new());
        owner.takes_unpriced.store(true, SeqCst);
        owner.install(unpriced_facts());
        *owner.deny.lock().unwrap() = Some(FIRST_UNPRICED);
        let model = Model {
            render: json!({}),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let first = run.start(&model, &run.accounts(), admission).await;
        assert_eq!(first.paused, Some(PauseReason::SpendLimit));
        assert_eq!(owner.asked().last(), Some(&question(FIRST_UNPRICED, None)));
        run.reload().await;
        let accounts = run.accounts();
        *owner.deny.lock().unwrap() = Some(RUN);
        let pending = run.resume(&model, &accounts).await;
        assert_eq!(pending.paused, Some(PauseReason::SpendLimit));
        assert_eq!(owner.asked().last(), Some(&question(RUN, Some(0))));
        *owner.deny.lock().unwrap() = None;
        owner.takes_unpriced.store(false, SeqCst);
        let waiting = run.resume(&model, &accounts).await;
        assert_eq!(owner.asked().last(), Some(&question(RUN, Some(0))));
        assert_eq!(waiting.paused, Some(PauseReason::SpendLimit));
        assert!(model.sent.lock().unwrap().is_empty());
        owner.takes_unpriced.store(true, SeqCst);
        let finished = run.resume(&model, &accounts).await;
        assert!(finished.paused.is_none());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        assert_eq!(owner.asked().last(), Some(&question(FIRST_UNPRICED, None)));
    }

    /// The process can die after the owner allowed a step that had paused the run, before the
    /// step is sent. The restart adds a pause of its own, and the step is still asked about in
    /// the form that the spending pause recorded, also when a seal has moved that pause out of the
    /// open log.
    #[tokio::test]
    async fn spend_limit_a_question_keeps_its_form_when_the_allowed_step_is_cut() {
        for sealed in [false, true] {
            for priced in [false, true] {
                cut_after_approval(sealed, priced, false).await;
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_transition_to_a_new_card_on_restart() {
        cut_after_approval(true, true, true).await;
    }

    async fn cut_after_approval(sealed: bool, priced: bool, new_card: bool) {
        let owner = Arc::new(Owner::new());
        owner.takes_unpriced.store(true, SeqCst);
        if !priced {
            owner.install(unpriced_facts());
        }
        let id = if priced { EXTENSION } else { SECOND_UNPRICED };
        *owner.deny.lock().unwrap() = Some(id);
        let model = Model {
            render: json!({}),
            first_usage: Some(Usage {
                input_tokens: Some(10),
                output_tokens: Some(10),
                ..Usage::default()
            }),
            ..Model::default()
        };
        let mut run = Run::new(owner.clone()).await;
        let accounts = run.accounts();
        let admission = run.admission(VENDOR, None, "apikey", &model);
        let paused = run.start(&model, &accounts, admission).await;
        assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
        if sealed {
            run.session.seal(None, NOW).await.unwrap();
        }

        // Armed only now: a step that wrongly didn't pause would otherwise wait here for ever.
        let (cut, reached) = oneshot::channel();
        *model.cut_before_step_two.lock().unwrap() = Some(cut);
        *owner.deny.lock().unwrap() = None;
        {
            let mut resumed = Box::pin(run.resume(&model, &accounts));
            tokio::select! {
                result = &mut resumed => panic!("the run ended before the cut: {result:?}"),
                reached = reached => reached.unwrap(),
            }
        }
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
        let before = owner.asked();
        let step = question(id, priced.then_some(30_000));
        assert_eq!(before.last(), Some(&step));

        owner.install(if priced {
            unpriced_facts()
        } else {
            catalog_facts()
        });
        run.reload().await;
        let accounts = run.accounts();
        run.seal_restart(&model, &accounts).await;
        if new_card {
            owner.install(catalog_facts());
            *owner.deny.lock().unwrap() = Some(id);
            *owner.card.lock().unwrap() = Some("new-card");
            let paused = run.resume(&model, &accounts).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            assert_eq!(
                owner.asked()[before.len()..],
                [question(RUN, Some(0)), step]
            );
            run.reload().await;
            let (_, latest) = run.session.newest_pause(RUN).await.unwrap().unwrap();
            let detail = &latest.spend_limit.as_ref().unwrap().detail;
            assert_eq!(detail.card_id.as_deref(), Some("new-card"));
            assert_eq!(accounts.0.latest().as_ref(), Some(detail));
            return;
        }
        if priced {
            let paused = run.resume(&model, &accounts).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert_eq!(owner.asked(), before);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            let (_, saved) = run.session.newest_pause(RUN).await.unwrap().unwrap();
            assert_eq!(
                accounts.0.latest().as_ref(),
                Some(&saved.spend_limit.as_ref().unwrap().detail)
            );
            owner.install(catalog_facts());
        }
        let finished = run.resume(&model, &accounts).await;
        assert!(finished.paused.is_none());
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
        assert_eq!(
            owner.asked()[before.len()..],
            [question(RUN, Some(0)), step],
            "sealed {sealed}"
        );
    }

    /// Looking for a step's earlier question reads storage at most once in a process, and only
    /// when the run's start is behind a seal. A run whose sign-in needs no check never does.
    #[tokio::test]
    async fn spend_limit_the_search_for_an_earlier_question_reads_storage_at_most_once() {
        for (method, sealed) in [("apikey", true), ("apikey", false), ("oauth", true)] {
            let label = format!("{method}, sealed {sealed}");
            let owner = Arc::new(Owner::new());
            let (cut, reached) = oneshot::channel();
            let model = Model {
                render: json!({}),
                first_usage: Some(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(10),
                    ..Usage::default()
                }),
                tool_steps: 2,
                owner: Some(owner.clone()),
                cut_before_step_two: Mutex::new(Some(cut)),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            *owner.store.lock().unwrap() = Some(*run.session.backend());
            let accounts = run.accounts();
            let mut admission = run.admission(VENDOR, None, method, &model);
            admission.stop_when =
                serde_json::from_value(json!([{"type": "step_count", "n": 3}])).unwrap();
            {
                let mut run = Box::pin(run.start(&model, &accounts, admission));
                tokio::select! {
                    result = &mut run => panic!("the run ended before the cut: {result:?}"),
                    reached = reached => reached.unwrap(),
                }
            }
            let fresh = std::mem::take(&mut *owner.check_reads.lock().unwrap());
            assert_eq!(fresh, [0, 0], "{label}");

            run.reload().await;
            let accounts = run.accounts();
            run.seal_restart(&model, &accounts).await;
            if sealed {
                run.session.seal(None, NOW).await.unwrap();
            }
            let finished = run.resume(&model, &accounts).await;
            assert!(finished.paused.is_none(), "{label}");
            assert_eq!(model.sent.lock().unwrap().len(), 3, "{label}");
            let reads = owner.check_reads.lock().unwrap().clone();
            let [first, second] = reads[..] else {
                panic!("{label}: two steps after the restart: {reads:?}")
            };
            assert_eq!(first > 0, method == "apikey" && sealed, "{label}: {first}");
            assert_eq!(second, 0, "{label}");
        }
    }

    #[tokio::test]
    async fn spend_limit_restored_dispatch_checks_price_again_before_sending() {
        replay_after_dispatch_cut(false).await;
    }

    #[tokio::test]
    async fn spend_limit_checked_dispatch_revalidates_price_without_reauthorizing() {
        replay_after_dispatch_cut(true).await;
    }

    async fn replay_after_dispatch_cut(reuse_budget: bool) {
        for priced in [false, true] {
            let owner = Arc::new(Owner::new());
            let (cut, reached) = oneshot::channel();
            let model = Model {
                render: json!({"wire_mode":"ultrafast"}),
                first_usage: Some(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(10),
                    ..Usage::default()
                }),
                cut_before_step_two: Mutex::new(Some(cut)),
                ..Model::default()
            };
            let mut run = Run::new(owner.clone()).await;
            let accounts = run.accounts();
            let admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
            {
                let mut run = Box::pin(run.start(&model, &accounts, admission));
                tokio::select! {
                    result = &mut run => panic!("the run ended before the cut: {result:?}"),
                    reached = reached => reached.unwrap(),
                }
            }
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            let before = owner.requests();
            assert_eq!(before.len(), 3);
            assert_extension(&before[2], EXTENSION, 190_000);

            if !priced {
                let mut facts = catalog_facts();
                facts["rate.output.mode.ultrafast"] = Value::Null;
                owner.install(facts);
            }
            run.reload().await;
            let accounts = if reuse_budget {
                accounts
            } else {
                run.accounts()
            };
            run.seal_restart(&model, &accounts).await;
            let finished = run.resume(&model, &accounts).await;
            assert!(finished.paused.is_none());
            if priced {
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
                let after = owner.requests();
                if reuse_budget {
                    assert_eq!(after, before);
                } else {
                    assert_eq!(after.len(), 5);
                    assert_eq!(after[3], before[0]);
                    assert_eq!(after[4], before[2]);
                }
            } else {
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                assert_eq!(owner.requests(), before);
                assert!(run.records().await.iter().any(|(_, record)| matches!(record, Record::RunEnd(end)
                    if end.error.as_ref().is_some_and(|error| error.parse()["provider_code"] == "service_tier_unavailable"))));
            }
        }
    }

    #[tokio::test]
    async fn spend_limit_cold_routing_move_revalidates_price_without_reauthorizing() {
        use broca_session_store::record::SpendLimitQuestion;

        for (priced, legacy_id) in [(false, false), (true, false), (true, true)] {
            let owner = Arc::new(Owner::new());
            let mut run = Run::new(owner.clone()).await;
            let model = Model {
                quota_wall: true,
                render: json!({"wire_mode":"ultrafast"}),
                ..Model::default()
            };
            let mut admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
            let admission_id = broca_records::admission_id::second_admission_id(RUN, 1);
            let selection = |account| {
                let mut selection = routed(account);
                selection.account_decision.as_mut().unwrap().admission_id =
                    Some(admission_id.clone());
                selection
            };
            admission.auth_selection = Some(selection("first-account"));
            let accounts = Continuation {
                budget: run.accounts(),
                offer: Mutex::default(),
                adopted: Mutex::default(),
                admission_id: admission_id.clone(),
            };
            let result = run.start(&model, &accounts, admission).await;
            assert_eq!(result.paused, Some(PauseReason::SpendLimit));
            let records = run.records().await;
            let wall_seq = records
                .iter()
                .find_map(|(seq, record)| matches!(record, Record::Attempt(_)).then_some(*seq))
                .unwrap();
            let mut pause = records
                .into_iter()
                .find_map(|(_, record)| match record {
                    Record::Pause(pause) => Some(pause),
                    _ => None,
                })
                .unwrap();
            let evidence = pause.spend_limit.as_mut().unwrap();
            assert_eq!(
                evidence.question,
                SpendLimitQuestion::RoutingContinuation {
                    wall_attempt_seq: wall_seq
                }
            );
            assert_eq!(evidence.request_id, admission_id);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            let requests = owner.requests();
            assert_eq!(requests.len(), 2);
            assert_extension(&requests[1], FIRST_EXTENSION, 290_000);

            if legacy_id {
                evidence.request_id = RUN.into();
                run.session
                    .append(&[Record::Pause(pause)], true)
                    .await
                    .unwrap();
            }
            run.reload().await;
            if !priced {
                let mut facts = catalog_facts();
                facts["rate.output.mode.ultrafast"] = Value::Null;
                owner.install(facts);
            }
            let moved_sent = Arc::new(Mutex::new(Vec::new()));
            let moved = Model {
                render: model.render.clone(),
                sent: moved_sent.clone(),
                fail_render: AtomicBool::new(true),
                ..Model::default()
            };
            let cold = Continuation {
                budget: run.accounts(),
                offer: Mutex::new(Some(moved)),
                adopted: Mutex::default(),
                admission_id: admission_id.clone(),
            };
            let result = run.resume(&model, &cold).await;
            assert!(result.paused.is_none());
            assert_eq!(*cold.adopted.lock().unwrap(), [selection("next-account")]);
            assert_eq!(
                owner.requests(),
                requests,
                "the already authorized extension must not repeat"
            );
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            if priced {
                assert_eq!(*moved_sent.lock().unwrap(), [StepId(1)]);
            } else {
                assert!(moved_sent.lock().unwrap().is_empty());
                assert!(run.records().await.iter().any(|(_, record)| matches!(record, Record::RunEnd(end)
                    if end.error.as_ref().is_some_and(|error| error.parse()["provider_code"] == "service_tier_unavailable"))));
            }
        }
    }

    #[tokio::test]
    async fn a_saved_limit_blocks_the_first_paid_step_while_the_tracker_is_stopped() {
        use broca_protocol::spend_budget::{Kind, LIMITS_KNOWN_CAPABILITY};
        if !super::super::run_catalog_drift_child(
            "budget_request_samples::spending::a_saved_limit_blocks_the_first_paid_step_while_the_tracker_is_stopped",
        ) {
            return;
        }
        let catalog = CatalogCache::empty();
        catalog
            .install_for_test(
                serde_json::from_value(json!({
                    "source": "test", "resolved_at_ms": 0, "catalog_version": 1,
                    "models": {format!("{VENDOR}/{MODEL}"): catalog_facts()}
                }))
                .unwrap(),
                broca_catalog::CatalogSource::Fusiform,
            )
            .unwrap();
        let _catalog = super::super::install_catalog(Arc::new(catalog));
        let mut observations = Vec::new();
        for limited in [false, true] {
            let root = fresh_vault_root("outage-first-model");
            let make_client = |conn| {
                Arc::new(
                    Client::new(
                        conn,
                        BindIdentity::new(&root, "broca", "budget"),
                        Arc::new(DaemonScopes(vec![])),
                        Arc::default(),
                    )
                    .patient()
                    .observe_limits(&root),
                )
            };
            let (socket, exchanges, serving) = super::budget_socket_scripted(
                &root,
                1,
                Some("running"),
                &[LIMITS_KNOWN_CAPABILITY],
                Arc::new(AtomicBool::new(limited)),
                Arc::default(),
            )
            .await;
            let first = make_client(socket);
            let deadline = tokio::time::Instant::now() + first.bound();
            let response = first
                .batch_verdict(
                    VerdictRequest::new("earlier:step-1", Kind::Model, 50_000),
                    deadline,
                )
                .await;
            let BudgetReply::Answer(answer) = response else {
                panic!("expected a real budget reply")
            };
            assert_eq!(matches!(*answer, Verdict::Refuse { .. }), limited);
            assert_eq!(first.must_wait(), limited);
            if !limited {
                assert!(
                    first
                        .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                            "earlier", HOLD
                        ))
                        .await
                );
            }
            first.close_observer();
            drop(first);
            serving.await.unwrap();
            assert_eq!(exchanges.lock().unwrap().len(), if limited { 1 } else { 2 });

            let rosters = Arc::new(AtomicUsize::new(0));
            let (socket, exchanges, serving) = super::budget_socket_scripted(
                &root,
                0,
                Some("stopped"),
                &[LIMITS_KNOWN_CAPABILITY],
                Arc::default(),
                rosters.clone(),
            )
            .await;
            let stopped = make_client(socket);
            let model = Model {
                render: json!({}),
                ..Model::default()
            };
            let mut run = Run::new(Arc::new(Owner::new())).await;
            let admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
            let accounts = Accounts(Arc::new(RunBudget::new(
                stopped.clone(),
                run.identity.clone(),
            )));
            assert_eq!(stopped.must_wait(), limited);
            let finished = run.start(&model, &accounts, admission).await;
            assert_eq!(finished.paused, limited.then_some(PauseReason::SpendCheck));
            if limited {
                run.reload().await;
                let paused = run.session.operations.run.as_ref().unwrap();
                assert_eq!(paused.paused, Some(PauseReason::SpendCheck));
                assert!(paused.finished.is_none());
                let before = run.session.next_seq();
                let waiting = run.resume(&model, &accounts).await;
                assert_eq!(waiting.paused, Some(PauseReason::SpendCheck));
                assert_eq!(
                    run.session.next_seq(),
                    before,
                    "a lost reply renewed the wait"
                );
                assert!(model.sent.lock().unwrap().is_empty());
            }
            assert_eq!(stopped.must_wait(), limited);
            assert!(exchanges.lock().unwrap().is_empty());
            assert!(rosters.load(SeqCst) > 0);
            observations.push((limited, model.sent.lock().unwrap().clone()));
            drop(accounts);
            stopped.close_observer();
            drop(stopped);
            serving.await.unwrap();
            if limited {
                let (socket, replies, serving) = super::budget_socket_scripted(
                    &root,
                    1,
                    Some("running"),
                    &[LIMITS_KNOWN_CAPABILITY],
                    Arc::default(),
                    Arc::default(),
                )
                .await;
                let active = make_client(socket);
                let accounts = Accounts(Arc::new(RunBudget::new(
                    active.clone(),
                    run.identity.clone(),
                )));
                run.reload().await;
                let finished = run.resume(&model, &accounts).await;
                assert_eq!(finished.paused, None);
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                let requests: Vec<Value> = replies
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
                    .collect();
                // Nothing was reserved yet, so the saved question is the placement itself: one
                // request with the step's price decides, without a lookup before it.
                assert_eq!(requests.len(), 1);
                assert_eq!(requests[0]["params"]["request_id"], RUN);
                assert!(requests[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 0);
                assert!(
                    active
                        .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                            RUN, HOLD
                        ))
                        .await
                );
                serving.await.unwrap();
                active.close_observer();
            }
        }
        assert_eq!(observations, [(false, vec![StepId(1)]), (true, vec![])]);
    }

    /// An account move under the vault's own answer for each key, through the real spending
    /// client, its listing and the Tracker socket stand-in. This rig drives the session loop
    /// directly, without the store actor, because only the decision is under test here: the
    /// store actor's side of a move is covered by the `spend_limit_cold_move_*` tests in
    /// `broca-module`. The rig's own `Owner` is never asked anything.
    #[tokio::test]
    async fn spend_limit_move_checks_the_adopted_key_against_the_vault() {
        if !super::super::run_catalog_drift_child(
            "budget_request_samples::spending::spend_limit_move_checks_the_adopted_key_against_the_vault",
        ) {
            return;
        }
        let catalog = broca_catalog::CatalogCache::empty();
        catalog
            .install_for_test(
                serde_json::from_value(json!({
                    "source": "test", "resolved_at_ms": 0, "catalog_version": 1,
                    "models": {format!("{VENDOR}/{MODEL}"): catalog_facts()}
                }))
                .unwrap(),
                broca_catalog::CatalogSource::Fusiform,
            )
            .unwrap();
        let _catalog = super::super::install_catalog(Arc::new(catalog));
        let row = |account: &str, covered: bool| {
            json!({"id": format!("key-{account}"), "type": "apikey", "categories": ["llm-provider"],
                "state": "active", "record_version": 1, "operations": ["read"],
                "auth_method": "apikey", "provider_ids": [ALIAS], "serves": [VENDOR],
                "charge_basis": if covered { "subscription_included" } else { "metered_api" },
                "charge_basis_source": "override"})
        };
        // Covered then metered, and back: only the key that is metered when its step is
        // dispatched is checked, and a prior exemption never counts as an extension.
        for first_covered in [true, false] {
            let root = fresh_vault_root("vault-move");
            let budget = super::AdmissionBudget::start(&root, 1).await;
            let ticket = budget.listing.list_ticket();
            budget.listing.store_listed(
                ticket,
                serde_json::from_value(json!({"credentials": [
                    row("first-account", first_covered), row("next-account", !first_covered),
                ], "grants": 1, "grant_tuples": [], "view": "fixture"}))
                .unwrap(),
            );
            let mut run = Run::new(Arc::new(Owner::new())).await;
            let model = Model {
                quota_wall: true,
                render: json!({}),
                ..Model::default()
            };
            let mut admission = run.admission(ALIAS, Some(VENDOR), "apikey", &model);
            admission.auth_selection = Some(routed("first-account"));
            let moved_sent = Arc::new(Mutex::new(Vec::new()));
            let moved = Model {
                render: json!({}),
                sent: moved_sent.clone(),
                ..Model::default()
            };
            let accounts = Continuation {
                budget: Accounts(Arc::new(RunBudget::new(
                    budget.client.clone(),
                    run.identity.clone(),
                ))),
                offer: Mutex::new(Some(moved)),
                adopted: Mutex::default(),
                admission_id: RUN.into(),
            };
            let finished = run.start(&model, &accounts, admission).await;
            assert!(finished.paused.is_none(), "{first_covered}");
            assert_eq!(*accounts.adopted.lock().unwrap(), [routed("next-account")]);
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)], "{first_covered}");
            assert_eq!(*moved_sent.lock().unwrap(), [StepId(1)], "{first_covered}");
            let metered = if first_covered {
                "key-next-account"
            } else {
                "key-first-account"
            };
            let verdicts = budget.verdicts();
            let [opening, step] = verdicts.as_slice() else {
                panic!("{first_covered}: one opening and one extension: {verdicts:?}");
            };
            assert_eq!(
                (opening.request_id.as_str(), opening.est_cost_nanos),
                (RUN, 0)
            );
            // Ten input tokens for the 40 rendered bytes at $1 and the run's 20 output tokens
            // at $2 per million.
            assert_extension(step, FIRST_EXTENSION, 50_000);
            for request in [opening, step] {
                assert_eq!(
                    request.credential_id.as_deref(),
                    Some(metered),
                    "{first_covered}"
                );
            }
        }
    }
}

struct Exchange {
    request: Vec<u8>,
    reply: Vec<u8>,
}

type Exchanges = Arc<Mutex<Vec<Exchange>>>;

async fn budget_socket(
    root: &Path,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    budget_socket_for_runs(root, 1).await
}

async fn budget_socket_for_runs(
    root: &Path,
    releases: usize,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    budget_socket_with_roster(root, releases, Some("running")).await
}

#[tokio::test]
async fn spend_limit_lookup_after_an_account_change_keeps_the_placement_id() {
    use broca_protocol::spend_budget::{CardPolicy, BUDGET_RUN_ESTIMATE_CAPABILITY};
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

    for declares in [&[BUDGET_RUN_ESTIMATE_CAPABILITY][..], &[]] {
        let root = fresh_vault_root("release-without-key");
        let (connection, exchanges, owner) = budget_socket_scripted(
            &root,
            1,
            Some("running"),
            declares,
            Arc::default(),
            Arc::default(),
        )
        .await;
        let identity = BindIdentity::new(&root, "broca", "budget");
        let client = Client::new(
            connection,
            identity.clone(),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .patient();
        for (question, key) in [
            (Question::Dispatch, CREDENTIAL),
            (Question::Paused, "next-key"),
        ] {
            let request = VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 0)
                .with_credential_id(key);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let answer = client
                .verdict(&identity, None, request, question, deadline)
                .await;
            assert!(matches!(answer, BudgetReply::Answer(_)));
        }
        let current = !declares.is_empty();
        let lost = VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 0)
            .with_credential_id("next-key");
        let lookup = client
            .lookup_for_release(
                &identity,
                None,
                lost,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;
        if current {
            assert!(matches!(lookup, Some(BudgetReply::Answer(_))));
        } else {
            assert!(lookup.is_none(), "no safe lookup on this owner");
        }
        let requests: Vec<VerdictRequest> = exchanges
            .lock()
            .unwrap()
            .iter()
            .map(|exchange| {
                let body: Value = serde_json::from_slice(&exchange.request).unwrap();
                assert_eq!(body["method"], "budget.verdict");
                serde_json::from_value(body["params"].clone()).unwrap()
            })
            .collect();
        assert_eq!(requests.len(), if current { 3 } else { 2 });
        let original = VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 1234)
            .with_credential_id(CREDENTIAL)
            .with_est_covers(broca_protocol::spend_budget::EstCovers::Run);
        for (index, request) in requests.iter().enumerate() {
            let cleanup = index == 2 && current;
            let key = if index == 0 { CREDENTIAL } else { "next-key" };
            assert_eq!(request.request_id, RUN);
            assert_eq!(request.credential_id.as_deref(), (!cleanup).then_some(key));
            assert_eq!(request.card, cleanup.then_some(CardPolicy::Never));
            assert_eq!(request.first_repeat_difference(&original), None);
            assert_eq!(request.est_cost_nanos, 0);
            assert!(request.hold_id.is_none());
        }
        assert!(
            client
                .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                    RUN, HOLD
                ))
                .await
        );
        owner.await.unwrap();
        drop(client);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn spend_limit_only_an_empty_roster_proves_the_owner_was_removed() {
    use broca_session_loop::spend_limit::BudgetOwner;

    for state in [Some("stopped"), None] {
        let root = fresh_vault_root("budget-roster");
        let (connection, exchanges, owner) = budget_socket_with_roster(&root, 0, state).await;
        let client = Client::new(
            connection,
            BindIdentity::new(&root, "broca", "budget"),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        );
        assert_eq!(client.removed().await, state.is_none());
        drop(client);
        broca_test_support::wait_for("roster socket closed", owner, || {
            "the spending client still owns the connection".into()
        })
        .await
        .unwrap();
        assert!(exchanges.lock().unwrap().is_empty());
    }
}

/// A tool completion cannot wait on a spending card. Its session, not the shared
/// connection or the availability of a price, determines the policy on every call.
#[tokio::test]
async fn spend_limit_completion_asks_for_no_card_even_without_a_price() {
    use broca_protocol::spend_budget::Kind;
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

    let root = fresh_vault_root("completion-card");
    let (connection, exchanges, owner) = budget_socket_scripted(
        &root,
        1,
        Some("running"),
        &["budget-unpriced/v1"],
        Arc::default(),
        Arc::default(),
    )
    .await;
    let chat = BindIdentity::new(&root, "broca", "budget");
    let completion = broca_module::completion_session::completion_session("sample", 12, 1);
    let client = Client::new(
        connection,
        chat.clone(),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    )
    .patient();
    let deadline = || tokio::time::Instant::now() + client.bound();
    for (session, id) in [(&completion, "completion"), (&chat, "chat")] {
        let priced = VerdictRequest::new(id, Kind::Model, 42).with_credential_id(CREDENTIAL);
        let reply = client
            .verdict(session, None, priced, Question::Dispatch, deadline())
            .await;
        assert!(matches!(reply, BudgetReply::Answer(_)));
        let unknown = UnpricedVerdictRequest::new(format!("{id}:step-2"), Kind::Model)
            .with_credential_id(CREDENTIAL);
        let reply = client
            .unpriced_verdict(session, None, unknown, Question::Dispatch, deadline())
            .await;
        assert!(matches!(reply, Some(BudgetReply::Answer(_))));
    }
    let requests: Vec<Value> = exchanges
        .lock()
        .unwrap()
        .iter()
        .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
        .collect();
    assert_eq!(requests.len(), 4);
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request["method"], "budget.verdict");
        let params = &request["params"];
        assert_eq!(params["credential_id"], CREDENTIAL);
        assert_eq!(params.get("card"), (index < 2).then_some(&json!("never")));
        assert_eq!(
            params.get("est_cost_nanos"),
            (index % 2 == 0).then_some(&json!(42))
        );
    }
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn spend_check_switched_off_keeps_the_legacy_route_request_and_root() {
    use broca_protocol::spend_budget::{Kind, LIMITS_KNOWN_CAPABILITY};
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

    let root = fresh_vault_root("disabled-spend-check");
    let (conn, exchanges, owner) = budget_socket_with_replies(
        &root,
        1,
        &[LIMITS_KNOWN_CAPABILITY],
        Arc::default(),
        Arc::default(),
        BudgetSocketReplies::default(),
    )
    .await;
    let identity = BindIdentity::new(&root, "broca", "budget");
    let client = Client::new(
        conn,
        identity.clone(),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    )
    .patient();
    assert!(!client.must_wait_for_verdict());
    let answer = client
        .verdict(
            &identity,
            None,
            VerdictRequest::new("unchanged", Kind::Model, 42),
            Question::Dispatch,
            tokio::time::Instant::now() + client.bound(),
        )
        .await;
    assert!(matches!(answer, BudgetReply::Answer(_)));
    assert_eq!(
        exchanges.lock().unwrap()[0].request,
        br#"{"method":"budget.verdict","params":{"est_cost_nanos":42,"kind":"model","request_id":"unchanged"}}"#,
    );
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    drop(client);
    assert!(!root.join("model-spending-v1.json").exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn spend_check_replay_requires_proof_of_removal_without_learned_facts() {
    use broca_protocol::spend_budget::{Kind, LIMITS_KNOWN_CAPABILITY};
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, RecheckGuard, RecheckRequest};

    let root = fresh_vault_root("spend-check-removal-proof");
    let (conn, exchanges, owner) = budget_socket_with_replies(
        &root,
        0,
        &[LIMITS_KNOWN_CAPABILITY],
        Arc::default(),
        Arc::default(),
        BudgetSocketReplies {
            roster_states: [Some("undeclared"), Some("stopped"), None].into(),
            ..BudgetSocketReplies::default()
        },
    )
    .await;
    let identity = BindIdentity::new(&root, "broca", "budget");
    let client = Client::new(
        conn,
        identity.clone(),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    )
    .patient();
    let cancel = tokio_util::sync::CancellationToken::new();
    for (state, removed) in [("undeclared", false), ("stopped", false), ("absent", true)] {
        let answer = client
            .recheck_verdict(
                &identity,
                None,
                RecheckRequest::Priced(VerdictRequest::new("paused", Kind::Model, 0)),
                RecheckGuard {
                    cancel: &cancel,
                    known_hold: None,
                    confirm_removal: true,
                    dispatch: broca_session_loop::spend_limit::ModelDispatch::Unknown,
                },
                tokio::time::Instant::now() + client.bound(),
            )
            .await;
        assert!(
            match answer {
                Some(BudgetReply::Removed) => removed,
                Some(BudgetReply::Unavailable) => !removed,
                _ => false,
            },
            "unexpected answer for {state}"
        );
    }
    assert!(exchanges.lock().unwrap().is_empty());
    drop(client);
    broca_test_support::wait_for("roster socket closed", owner, || "socket still open".into())
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn spend_check_damage_on_bind_or_verdict_only_blocks_the_listed_instance() {
    use broca_protocol::spend_budget::LIMITS_KNOWN_CAPABILITY;
    use broca_session_loop::spend_limit::{BudgetOwner, RecheckGuard, SpendCheckReply};

    for (name, bind) in [("damaged-bind", true), ("damaged-verdict", false)] {
        let root = fresh_vault_root(name);
        let (conn, exchanges, task) = budget_socket_with_replies(
            &root,
            1,
            &[LIMITS_KNOWN_CAPABILITY],
            Arc::default(),
            Arc::default(),
            BudgetSocketReplies {
                expects_limits_consumer: true,
                instances: ["damaged", "damaged", "repaired"].into(),
                damaged_bind: bind,
                damaged_verdict: !bind,
                ..BudgetSocketReplies::default()
            },
        )
        .await;
        let identity = BindIdentity::new(&root, "broca", "budget");
        let client = Client::new(
            conn,
            identity,
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .observe_limits(&root)
        .patient();
        let cancel = tokio_util::sync::CancellationToken::new();
        for try_number in 0..3 {
            let owner = client.spend_check_owner().await.unwrap();
            let answer = client
                .exact_step_verdict(
                    &owner,
                    json!({"request_id":"damage-proof","kind":"model","est_cost_nanos":42}),
                    RecheckGuard {
                        cancel: &cancel,
                        known_hold: None,
                        confirm_removal: true,
                        dispatch: broca_session_loop::spend_limit::ModelDispatch::Unknown,
                    },
                    tokio::time::Instant::now() + client.bound(),
                    None,
                )
                .await;
            if try_number < 2 {
                let SpendCheckReply::Damaged(damage) = answer else {
                    panic!("expected a damaged Tracker")
                };
                let saved = recorded_tracker_damage();
                assert_eq!(damage.message, saved["message"]);
                assert_eq!(damage.causes.as_ref(), saved["detail"].get("causes"));
                assert_eq!(exchanges.lock().unwrap().len(), usize::from(!bind));
                assert!(client.must_wait_for_verdict());
            } else {
                assert!(matches!(answer, SpendCheckReply::Answer(_)));
                assert_eq!(exchanges.lock().unwrap().len(), usize::from(!bind) + 1);
                assert!(!client.must_wait_for_verdict());
            }
        }
        drop(client);
        broca_test_support::wait_for("roster socket closed", task, || "socket still open".into())
            .await
            .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A stopped Tracker stays installed. A chat and a decision batch share its
/// latest statement, and a release is never a statement about current limits.
#[tokio::test]
async fn spend_check_uses_one_roster_and_learns_from_all_model_verdicts() {
    use broca_protocol::spend_budget::{Kind, LIMITS_KNOWN_CAPABILITY};
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let root = fresh_vault_root("learned-model-limits");
    let declares = &[
        LIMITS_KNOWN_CAPABILITY,
        "budget-unpriced/v1",
        "budget-unpriced-extend/v1",
    ];
    let identity = BindIdentity::new(&root, "broca", "budget");
    let client = |conn| {
        Client::new(
            conn,
            identity.clone(),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .patient()
        .observe_limits(&root)
    };
    let rosters = Arc::new(AtomicUsize::new(0));
    let refuse = Arc::new(AtomicBool::new(false));
    let (conn, exchanges, owner) = budget_socket_scripted(
        &root,
        1,
        Some("running"),
        declares,
        refuse.clone(),
        rosters.clone(),
    )
    .await;
    let active = client(conn);
    assert!(active.must_wait());
    let deadline = || tokio::time::Instant::now() + active.bound();
    let priced = |i| VerdictRequest::new(format!("{RUN}:step-{i}"), Kind::Model, 40_000);
    let unpriced = |i| UnpricedVerdictRequest::new(format!("{RUN}:step-{i}"), Kind::Model);
    let got = |answer: BudgetReply| match answer {
        BudgetReply::Answer(answer) => *answer,
        _ => panic!("the Tracker should have answered"),
    };
    assert!(matches!(
        got(active
            .verdict(&identity, None, priced(1), Question::Dispatch, deadline())
            .await),
        Verdict::Allow { .. }
    ));
    assert!(!active.must_wait());
    refuse.store(true, Ordering::SeqCst);
    assert!(matches!(
        got(active
            .batch_unpriced_verdict(unpriced(2), deadline())
            .await
            .unwrap()),
        Verdict::Refuse { .. }
    ));
    assert!(active.must_wait());
    refuse.store(false, Ordering::SeqCst);
    assert!(matches!(
        got(active
            .unpriced_verdict(&identity, None, unpriced(3), Question::Dispatch, deadline())
            .await
            .unwrap()),
        Verdict::Allow { .. }
    ));
    assert!(!active.must_wait());
    refuse.store(true, Ordering::SeqCst);
    assert!(matches!(
        got(active.batch_verdict(priced(4), deadline()).await),
        Verdict::Refuse { .. }
    ));
    assert!(active.must_wait());
    assert!(
        active
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    assert!(active.must_wait());
    owner.await.unwrap();
    assert_eq!(rosters.load(Ordering::SeqCst), 5);
    assert_eq!(exchanges.lock().unwrap().len(), 5);
    active.close_observer();
    drop(active);

    // At the next service start the list can be complete before this
    // installation's declaration is available. That is not removal.
    let (conn, exchanges, owner) = budget_socket_scripted(
        &root,
        0,
        Some("undeclared"),
        declares,
        refuse.clone(),
        rosters.clone(),
    )
    .await;
    let starting = client(conn);
    assert!(starting.must_wait());
    assert!(!starting.removed().await);
    assert!(starting.must_wait());
    assert!(matches!(
        starting
            .batch_verdict(priced(5), tokio::time::Instant::now() + starting.bound())
            .await,
        BudgetReply::Unavailable
    ));
    assert!(starting.must_wait());
    starting.close_observer();
    drop(starting);
    broca_test_support::wait_for("undeclared roster closed", owner, || {
        "the client still owns the connection".into()
    })
    .await
    .unwrap();
    assert_eq!(rosters.load(Ordering::SeqCst), 7);
    assert!(exchanges.lock().unwrap().is_empty());

    let (conn, exchanges, owner) =
        budget_socket_scripted(&root, 0, Some("stopped"), declares, refuse, rosters.clone()).await;
    let stopped = client(conn);
    assert!(stopped.must_wait());
    assert!(matches!(
        stopped
            .batch_verdict(priced(5), tokio::time::Instant::now() + stopped.bound())
            .await,
        BudgetReply::Unavailable
    ));
    assert!(stopped.must_wait());
    assert_eq!(rosters.load(Ordering::SeqCst), 8);
    assert!(exchanges.lock().unwrap().is_empty());
    drop(stopped);
    broca_test_support::wait_for("roster socket closed", owner, || {
        "the client still owns the connection".into()
    })
    .await
    .unwrap();
}

/// The client sends a question without an estimate only to an owner whose listing declares it.
/// Otherwise it sends nothing and says so, and the run asks with an estimate of 0.
#[tokio::test]
async fn spend_limit_an_unpriced_question_goes_only_to_an_owner_that_declares_it() {
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

    let id = "example-budget-run:step-1:unpriced";
    for declares in [
        &["budget-unpriced/v1", "budget-unpriced-extend/v1"][..],
        &["budget-unpriced/v1"],
        &[],
    ] {
        let root = fresh_vault_root("budget-unpriced");
        let (connection, exchanges, owner) = budget_socket_scripted(
            &root,
            1,
            Some("running"),
            declares,
            Arc::default(),
            Arc::default(),
        )
        .await;
        let identity = BindIdentity::new(&root, "broca", "budget");
        let client = Client::new(
            connection,
            identity.clone(),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .patient();
        let reply = client
            .unpriced_verdict(
                &identity,
                None,
                UnpricedVerdictRequest::new(id, broca_protocol::spend_budget::Kind::Model)
                    .with_credential_id(CREDENTIAL)
                    .with_hold_id(HOLD),
                Question::Dispatch,
                tokio::time::Instant::now() + client.bound(),
            )
            .await;
        let sent: Vec<Value> = exchanges
            .lock()
            .unwrap()
            .iter()
            .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
            .collect();
        if declares.len() == 2 {
            assert!(matches!(
                reply,
                Some(BudgetReply::Answer(verdict)) if matches!(*verdict, Verdict::Allow { .. })
            ));
            assert_eq!(
                sent,
                [json!({"method": "budget.verdict", "params": {
                    "request_id": id, "kind": "model",
                    "credential_id": CREDENTIAL, "hold_id": HOLD,
                }})]
            );
        } else {
            assert!(reply.is_none(), "{declares:?}");
            assert!(sent.is_empty(), "{declares:?}");
        }
        assert!(
            client
                .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                    RUN, HOLD
                ))
                .await
        );
        owner.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn ended_card_requires_a_readable_budget_answer() {
    use broca_protocol::spend_budget::BUDGET_CARD_WAIT_CAPABILITY;
    let replies = BudgetSocketReplies {
        roster_states: [None, Some("stopped"), Some("running")].into(),
        capabilities: [&[] as &[&str]; 3].into(),
        withdrawals: [json!("bad"), json!(false), json!(true)].into(),
        ..Default::default()
    };
    let root = fresh_vault_root("withdraw-replies");
    let (connection, exchanges, owner) = budget_socket_with_replies(
        &root,
        3,
        &[BUDGET_CARD_WAIT_CAPABILITY],
        Arc::default(),
        Arc::default(),
        replies,
    )
    .await;
    let client = Client::new(
        connection,
        BindIdentity::new(&root, "broca", "budget"),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    )
    .patient();
    let mut results = vec![];
    for _ in 0..3 {
        results.push(client.withdraw(OWNER_MODULE, FIRST_EXTENSION).await);
    }
    assert!(!client.withdraw("different-owner", FIRST_EXTENSION).await);
    assert!(exchanges.lock().unwrap().is_empty());
    for _ in 0..3 {
        results.push(client.withdraw(OWNER_MODULE, FIRST_EXTENSION).await);
    }
    owner.await.unwrap();
    let sent: Vec<Value> = exchanges
        .lock()
        .unwrap()
        .iter()
        .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
        .collect();
    assert_eq!(
        sent,
        vec![json!({"method":"budget.withdraw","params":{"request_id":FIRST_EXTENSION}}); 3]
    );
    assert_eq!(results, [false, false, false, false, true, true]);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn spending_card_withdraws_only_with_the_owners_capability() {
    use broca_protocol::spend_budget::BUDGET_CARD_WAIT_CAPABILITY;
    use broca_session_loop::spend_limit::BudgetOwner as _;
    use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};

    for declares in [&[BUDGET_CARD_WAIT_CAPABILITY][..], &[]] {
        let root = fresh_vault_root("budget-withdraw");
        let (connection, exchanges, owner) = budget_socket_scripted(
            &root,
            1 + declares.len(),
            Some("running"),
            declares,
            Arc::default(),
            Arc::default(),
        )
        .await;
        let client = Client::new(
            connection,
            BindIdentity::new(&root, "broca", "budget"),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .patient();
        let pause = SpendLimitPause {
            detail: broca_protocol::SpendLimitReached::new(
                broca_protocol::spend_budget::SpendLimit::new(
                    broca_protocol::spend_budget::Scope::Overall,
                    broca_protocol::spend_budget::Period::Day,
                    1,
                    1,
                    NOW,
                ),
            ),
            question: SpendLimitQuestion::BudgetOwner,
            request_id: FIRST_EXTENSION.into(),
        };
        crate::spend_budget::withdraw_pause(Some(&client), None, OWNER_MODULE, &pause).await;
        let sent: Vec<Value> = exchanges
            .lock()
            .unwrap()
            .iter()
            .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
            .collect();
        if declares.is_empty() {
            assert!(sent.is_empty());
        } else {
            assert_eq!(
                sent,
                [json!({"method": "budget.withdraw", "params": {"request_id": FIRST_EXTENSION}})]
            );
        }
        assert!(
            client
                .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                    RUN, HOLD
                ))
                .await
        );
        owner.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

async fn budget_socket_with_roster(
    root: &Path,
    releases: usize,
    state: Option<&'static str>,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    budget_socket_scripted(root, releases, state, &[], Arc::default(), Arc::default()).await
}

/// [`budget_socket_with_roster`] whose owner refuses every step extension while `refuse_steps`
/// is set, as a Spending Tracker does once the limit is already reached. The zero-estimate
/// opening under the run id is still allowed with a hold, so a paused run has a hold to release.
/// The daemon lists the owner with the capabilities in `declares` beside `budget/v1`.
async fn budget_socket_scripted(
    root: &Path,
    releases: usize,
    state: Option<&'static str>,
    declares: &'static [&'static str],
    refuse_steps: Arc<std::sync::atomic::AtomicBool>,
    rosters: Arc<std::sync::atomic::AtomicUsize>,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    budget_socket_with_open_refusal(
        root,
        releases,
        state,
        declares,
        refuse_steps,
        rosters,
        false,
    )
    .await
}

async fn budget_socket_with_open_refusal(
    root: &Path,
    releases: usize,
    state: Option<&'static str>,
    declares: &'static [&'static str],
    refuse_steps: Arc<std::sync::atomic::AtomicBool>,
    rosters: Arc<std::sync::atomic::AtomicUsize>,
    refuse_open: bool,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    budget_socket_with_replies(
        root,
        releases,
        declares,
        refuse_steps,
        rosters,
        BudgetSocketReplies {
            state,
            refuse_open,
            expects_limits_consumer: declares.contains(&"budget-limits-known/v1"),
            ..BudgetSocketReplies::default()
        },
    )
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BudgetSocketStep {
    Discover,
    Open,
    Verdict,
}

struct BudgetSocketGate {
    step: BudgetSocketStep,
    skip: usize,
    arrived: oneshot::Sender<oneshot::Sender<()>>,
}

#[cfg(feature = "test-clock")]
type ExtensionGate = Arc<std::sync::Mutex<Option<oneshot::Sender<oneshot::Sender<()>>>>>;

struct BudgetSocketReplies {
    roster_module: &'static str,
    state: Option<&'static str>,
    refuse_open: bool,
    expects_limits_consumer: bool,
    gate: Option<BudgetSocketGate>,
    verdicts: std::collections::VecDeque<Verdict>,
    withdrawals: std::collections::VecDeque<Value>,
    capabilities: std::collections::VecDeque<&'static [&'static str]>,
    roster_states: std::collections::VecDeque<Option<&'static str>>,
    refuse_open_on_rosters: Vec<usize>,
    release_hold: &'static str,
    instances: std::collections::VecDeque<&'static str>,
    damaged_bind: bool,
    damaged_verdict: bool,
    lose_first_verdict: bool,
    lose_verdicts: Vec<usize>,
    explicit_no_limits: bool,
    running: Option<Arc<std::sync::atomic::AtomicBool>>,
    #[cfg(feature = "test-clock")]
    extension_gate: ExtensionGate,
    /// A refused step was refused by a person, not by a full limit.
    declined: Arc<std::sync::atomic::AtomicBool>,
    own_sign_in_limit: Arc<std::sync::atomic::AtomicBool>,
}

impl Default for BudgetSocketReplies {
    fn default() -> Self {
        Self {
            roster_module: OWNER_MODULE,
            state: Some("running"),
            refuse_open: false,
            expects_limits_consumer: false,
            gate: None,
            verdicts: Default::default(),
            withdrawals: Default::default(),
            capabilities: Default::default(),
            roster_states: Default::default(),
            refuse_open_on_rosters: Default::default(),
            release_hold: HOLD,
            instances: Default::default(),
            damaged_bind: false,
            damaged_verdict: false,
            lose_first_verdict: false,
            lose_verdicts: Vec::new(),
            explicit_no_limits: true,
            running: None,
            #[cfg(feature = "test-clock")]
            extension_gate: Default::default(),
            declined: Default::default(),
            own_sign_in_limit: Default::default(),
        }
    }
}

impl BudgetSocketReplies {
    async fn before_reply(&mut self, step: BudgetSocketStep) {
        let Some(gate) = &mut self.gate else {
            return;
        };
        if gate.step != step {
            return;
        }
        if gate.skip > 0 {
            gate.skip -= 1;
        } else {
            let (release, wait) = oneshot::channel();
            self.gate.take().unwrap().arrived.send(release).unwrap();
            wait.await.unwrap();
        }
    }
}

async fn budget_socket_with_replies(
    root: &Path,
    mut releases: usize,
    declares: &'static [&'static str],
    refuse_steps: Arc<std::sync::atomic::AtomicBool>,
    rosters: Arc<std::sync::atomic::AtomicUsize>,
    mut replies: BudgetSocketReplies,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    let path = root.join("budget-connection.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = vec![0x21; 32];
    let daemon_id = [0x35; 16];
    subc_transport::connection_file::write_atomic(
        &path,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "budget-sample-stand-in".into(),
        },
    )
    .unwrap();
    let exchanges = Exchanges::default();
    let seen = exchanges.clone();
    let task = tokio::spawn(async move {
        use std::io::ErrorKind;
        use subc_transport::{read_frame, write_frame, FrameIoError};
        // On a busy computer the client can give up its first try before this side has answered.
        let mut socket = loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let entered = subc_transport::authenticate_server(
                &mut socket,
                &key,
                &daemon_id,
                "budget-sample-stand-in",
                broca_test_support::STAND_IN_AUTH_DEADLINE,
            )
            .await;
            if entered.is_ok() {
                break socket;
            }
        };
        let mut channel = 10;
        let mut route_open = false;
        let mut refuse_open = replies.refuse_open;
        let mut verdict_number = 0;
        loop {
            let frame = match read_frame(&mut socket).await {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                // Windows reports a connection whose client was dropped as aborted or reset.
                Err(FrameIoError::Io(error))
                    if matches!(
                        error.kind(),
                        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
                    ) =>
                {
                    break
                }
                Err(error) => panic!("the stand-in couldn't read a frame: {error:?}"),
            };
            let (ty, response, done) = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => (FrameType::Pong, Vec::new(), false),
                (0, FrameType::Request) => {
                    let control: ClientControlRequest =
                        serde_json::from_slice(&frame.body).unwrap();
                    let mut ty = FrameType::Response;
                    let response = match control {
                        ClientControlRequest::CatalogList { module_id } => {
                            assert!(module_id.is_none());
                            let read =
                                rosters.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                            refuse_open = replies.refuse_open
                                || replies.refuse_open_on_rosters.contains(&read);
                            if refuse_open && route_open {
                                // The client reuses an open route. Deliver its Goodbye before the
                                // roster answer so this question must attempt a fresh route open.
                                let goodbye = Frame::build(
                                    FrameType::Goodbye,
                                    frame.header.flags,
                                    channel,
                                    1,
                                    0,
                                    Vec::new(),
                                )
                                .unwrap();
                                write_frame(&mut socket, &goodbye).await.unwrap();
                                route_open = false;
                            }
                            replies.before_reply(BudgetSocketStep::Discover).await;
                            let declares = replies.capabilities.pop_front().unwrap_or(declares);
                            let module = CatalogEntry::new(replies.roster_module, vec![], vec![])
                                .with_capabilities(Some(CapabilityDeclarations {
                                    provides: std::iter::once(&"budget/v1")
                                        .chain(declares)
                                        .map(|name| (*name).to_owned())
                                        .collect(),
                                    requires: vec![],
                                    must_never_reach: vec![],
                                }));
                            let mut answer = json!({
                                "op": "catalog.list", "generation": 1,
                                "modules": [module], "subc_ops": [],
                            });
                            if declares.contains(&"budget-limits-known/v1") {
                                answer["catalog_complete"] = json!(true);
                            }
                            let state = if replies.running.as_ref().is_some_and(|running| {
                                !running.load(std::sync::atomic::Ordering::SeqCst)
                            }) {
                                Some("stopped")
                            } else {
                                replies.roster_states.pop_front().unwrap_or(replies.state)
                            };
                            if state == Some("undeclared") {
                                answer["modules"][0]["state"] = json!("starting");
                                answer["modules"][0]
                                    .as_object_mut()
                                    .unwrap()
                                    .remove("capabilities");
                            } else if let Some(state) = state {
                                answer["modules"][0]["state"] = json!(state);
                                if let Some(instance) = replies.instances.pop_front() {
                                    answer["modules"][0]["instance"] = json!(instance);
                                }
                            } else {
                                answer["modules"] = json!([]);
                            }
                            answer
                        }
                        ClientControlRequest::RouteOpen {
                            target,
                            scope,
                            consumer_identity,
                            consumer_capabilities,
                            ..
                        } => {
                            let mut capabilities = vec!["open-spend-limit/v1".into()];
                            if replies.expects_limits_consumer {
                                capabilities.push("limits-known/v1".into());
                            }
                            assert_eq!(consumer_capabilities, Some(capabilities));
                            assert_eq!(
                                target,
                                RouteTarget::ManagementSurface {
                                    module_id: OWNER_MODULE.into()
                                }
                            );
                            assert!(scope.is_none(), "the runner opens its own management route");
                            assert_eq!(consumer_identity, supervised_broca_identity());
                            replies.before_reply(BudgetSocketStep::Open).await;
                            if std::mem::take(&mut replies.damaged_bind) {
                                ty = FrameType::Error;
                                recorded_tracker_damage()
                            } else if refuse_open {
                                ty = FrameType::Error;
                                // Scripted reopen failures apply to one attempt. The route opener
                                // caches a temporary module outage, which would block the next open.
                                let code = if replies.refuse_open {
                                    "target_unavailable"
                                } else {
                                    "permission_denied"
                                };
                                json!({"code": code, "message": "fixture refused route"})
                            } else {
                                channel += 1;
                                route_open = true;
                                serde_json::to_value(ClientControlResponse::RouteOpen {
                                    route_channel: channel,
                                    route_epoch: 1,
                                    request_window: None,
                                    watch_window: None,
                                })
                                .unwrap()
                            }
                        }
                        other => panic!("unexpected daemon operation: {other:?}"),
                    };
                    (ty, serde_json::to_vec(&response).unwrap(), false)
                }
                (_, FrameType::Goodbye) => continue,
                (routed, FrameType::Request) if routed == channel => {
                    if std::mem::take(&mut replies.damaged_verdict) {
                        let reply = serde_json::to_vec(&recorded_tracker_damage()).unwrap();
                        seen.lock().unwrap().push(Exchange {
                            request: frame.body,
                            reply: reply.clone(),
                        });
                        let response = Frame::build(
                            FrameType::Error,
                            frame.header.flags,
                            routed,
                            frame.header.epoch,
                            frame.header.corr,
                            reply,
                        )
                        .unwrap();
                        write_frame(&mut socket, &response).await.unwrap();
                        continue;
                    }
                    let refuse = refuse_steps.load(std::sync::atomic::Ordering::SeqCst);
                    let (mut reply, released) = owner_reply(&frame.body, refuse, &mut replies);
                    if replies.expects_limits_consumer && replies.explicit_no_limits && !released {
                        let answer =
                            broca_protocol::spend_budget::decode_verdict_reply(&reply).unwrap();
                        if matches!(answer, Verdict::Allow { .. }) {
                            reply = broca_protocol::spend_budget::encode_verdict_reply_with_limits(
                                &answer,
                                Some(&broca_protocol::spend_budget::Limits::None),
                            )
                            .unwrap();
                        }
                    }
                    #[cfg(feature = "test-clock")]
                    let extension = !released
                        && serde_json::from_slice::<Value>(&frame.body).unwrap()["params"]
                            ["request_id"]
                            .as_str()
                            .is_some_and(|id| id.starts_with("model-step-"));
                    seen.lock().unwrap().push(Exchange {
                        request: frame.body,
                        reply: reply.clone(),
                    });
                    if !released {
                        verdict_number += 1;
                        if std::mem::take(&mut replies.lose_first_verdict)
                            || replies.lose_verdicts.contains(&verdict_number)
                        {
                            continue;
                        }
                        replies.before_reply(BudgetSocketStep::Verdict).await;
                        #[cfg(feature = "test-clock")]
                        if extension {
                            let gate = replies.extension_gate.lock().unwrap().take();
                            if let Some(gate) = gate {
                                let (go, wait) = oneshot::channel();
                                gate.send(go).unwrap();
                                wait.await.unwrap();
                            }
                        }
                    }
                    releases -= usize::from(released);
                    (FrameType::Response, reply, releases == 0)
                }
                other => panic!("unexpected budget frame: {other:?}"),
            };
            let response = Frame::build(
                ty,
                frame.header.flags,
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                response,
            )
            .unwrap();
            write_frame(&mut socket, &response).await.unwrap();
            if done {
                break;
            }
        }
    });
    let conn = broca_test_support::wait_until("the stand-in takes the connection", || async {
        SubcConnection::connect_with_consumer_identity(&path, supervised_broca_identity())
            .await
            .map_err(|error| error.to_string())
    })
    .await;
    (Arc::new(conn), exchanges, task)
}

fn recorded_tracker_damage() -> Value {
    json!({
        "code": "store_damaged",
        "message": "The spending records can't be opened, because their database is damaged. New spending isn't recorded, and spending limits can't be checked.",
        "detail": {"causes": [{"code": "database_damaged", "group": "disk", "module": "cortexkit-store", "values": {"module": {"id": "astrocyte"}}}]}
    })
}

pub(super) struct AdmissionBudget {
    pub client: Arc<Client>,
    pub listing: Arc<broca_module_serve::account_routing::ListingCache>,
    /// While set, the owner refuses step extensions (see [`budget_socket_scripted`]). Only the
    /// vault spending tests, which need the test clock, read it.
    #[cfg_attr(not(feature = "test-clock"), allow(dead_code))]
    pub refuse_steps: Arc<std::sync::atomic::AtomicBool>,
    /// How many times the spending client read the daemon's module roster to find the owner.
    /// Only the vault spending tests, which need the test clock, read it.
    #[cfg_attr(not(feature = "test-clock"), allow(dead_code))]
    pub rosters: Arc<std::sync::atomic::AtomicUsize>,
    exchanges: Exchanges,
    owner: tokio::task::JoinHandle<()>,
    #[cfg(feature = "test-clock")]
    pub(super) running: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "test-clock")]
    extension_gate: ExtensionGate,
    #[cfg(feature = "test-clock")]
    pub(super) declined: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(all(debug_assertions, feature = "test-clock", feature = "test-hooks"))]
    pub(super) own_sign_in_limit: Arc<std::sync::atomic::AtomicBool>,
}

impl AdmissionBudget {
    pub(super) async fn start_linked(
        root: &Path,
        runs: usize,
        scopes: Arc<dyn broca_subc::ScopeDescriber>,
    ) -> Self {
        Self::start_roster(root, runs, scopes, Some("running"), true, vec![]).await
    }

    #[cfg(feature = "test-clock")]
    pub(super) async fn start_linked_losing(
        root: &Path,
        scopes: Arc<dyn broca_subc::ScopeDescriber>,
        lose_verdicts: Vec<usize>,
    ) -> Self {
        Self::start_roster(root, 1, scopes, Some("running"), true, lose_verdicts).await
    }

    pub async fn start(root: &Path, runs: usize) -> Self {
        Self::start_scoped(root, runs, vec![]).await
    }

    /// [`Self::start`] for runs on scoped sessions: the budget client looks up each run's scope
    /// among `scopes`, which supply the agent a verdict is charged to.
    pub async fn start_scoped(
        root: &Path,
        runs: usize,
        scopes: Vec<subc_protocol::scope::ScopeStamp>,
    ) -> Self {
        Self::start_roster(
            root,
            runs,
            Arc::new(DaemonScopes(scopes)),
            Some("running"),
            false,
            vec![],
        )
        .await
    }

    /// A spending client whose daemon lists no budget provider at all: no Spending Tracker is
    /// installed. Don't [`Self::finish`] it; nothing is ever released to a missing owner.
    #[cfg(feature = "test-clock")]
    pub async fn without_owner(root: &Path) -> Self {
        Self::start_roster(root, 0, Arc::new(DaemonScopes(vec![])), None, false, vec![]).await
    }

    async fn start_roster(
        root: &Path,
        runs: usize,
        scopes: Arc<dyn broca_subc::ScopeDescriber>,
        state: Option<&'static str>,
        billing_fields: bool,
        lose_verdicts: Vec<usize>,
    ) -> Self {
        let refuse_steps = Arc::<std::sync::atomic::AtomicBool>::default();
        let running = Arc::new(std::sync::atomic::AtomicBool::new(true));
        #[cfg(feature = "test-clock")]
        let extension_gate = ExtensionGate::default();
        let declined = Arc::<std::sync::atomic::AtomicBool>::default();
        let own_sign_in_limit = Arc::<std::sync::atomic::AtomicBool>::default();
        let rosters = Arc::<std::sync::atomic::AtomicUsize>::default();
        let (connection, exchanges, owner) = budget_socket_with_replies(
            root,
            runs,
            if billing_fields {
                &["budget-limits-known/v1", "budget-run-approval/v1"]
            } else {
                &[]
            },
            refuse_steps.clone(),
            rosters.clone(),
            BudgetSocketReplies {
                state,
                expects_limits_consumer: billing_fields,
                explicit_no_limits: !billing_fields,
                lose_verdicts,
                running: billing_fields.then(|| running.clone()),
                #[cfg(feature = "test-clock")]
                extension_gate: extension_gate.clone(),
                declined: declined.clone(),
                own_sign_in_limit: own_sign_in_limit.clone(),
                ..BudgetSocketReplies::default()
            },
        )
        .await;
        let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
        let client = Client::new(
            connection,
            BindIdentity::new(root, "broca", "budget"),
            scopes,
            listing.clone(),
        )
        .patient();
        let client = Arc::new(if billing_fields {
            client.with_billing_declarations(true).observe_limits(root)
        } else {
            client
        });
        Self {
            client,
            listing,
            refuse_steps,
            rosters,
            exchanges,
            owner,
            #[cfg(feature = "test-clock")]
            running,
            #[cfg(feature = "test-clock")]
            extension_gate,
            #[cfg(feature = "test-clock")]
            declined,
            #[cfg(all(debug_assertions, feature = "test-clock", feature = "test-hooks"))]
            own_sign_in_limit,
        }
    }

    pub fn verdicts(&self) -> Vec<VerdictRequest> {
        self.exchanges
            .lock()
            .unwrap()
            .iter()
            .filter_map(|exchange| {
                let request: Value = serde_json::from_slice(&exchange.request).unwrap();
                (request["method"] == "budget.verdict")
                    .then(|| serde_json::from_value(request["params"].clone()).unwrap())
            })
            .collect()
    }

    pub(super) fn exchanges(&self) -> Vec<Vec<u8>> {
        self.exchanges
            .lock()
            .unwrap()
            .iter()
            .map(|exchange| exchange.request.clone())
            .collect()
    }

    pub(super) async fn stop_observing(self) {
        self.owner.abort();
        let _ = self.owner.await;
    }

    #[cfg(feature = "test-clock")]
    pub(super) fn releases(&self) -> Vec<broca_protocol::spend_budget::ReleaseRequest> {
        self.exchanges
            .lock()
            .unwrap()
            .iter()
            .filter_map(|exchange| {
                let request: Value = serde_json::from_slice(&exchange.request).unwrap();
                (request["method"] == "budget.release")
                    .then(|| serde_json::from_value(request["params"].clone()).unwrap())
            })
            .collect()
    }

    #[cfg(feature = "test-clock")]
    pub(super) async fn finish_without_known_hold(self) {
        assert!(
            self.releases().is_empty(),
            "the runner cannot return an unknown hold"
        );
        self.owner.abort();
        assert!(self.owner.await.unwrap_err().is_cancelled());
    }

    #[cfg(feature = "test-clock")]
    pub(super) fn hold_next_extension(&self) -> oneshot::Receiver<oneshot::Sender<()>> {
        let (notify, arrived) = oneshot::channel();
        assert!(self
            .extension_gate
            .lock()
            .unwrap()
            .replace(notify)
            .is_none());
        arrived
    }

    pub async fn finish(self) {
        broca_test_support::wait_for("budget owner got the terminal releases", self.owner, || {
            "each paid turn releases its hold".into()
        })
        .await
        .unwrap();
    }
}

fn owner_reply(
    body: &[u8],
    refuse_steps: bool,
    replies: &mut BudgetSocketReplies,
) -> (Vec<u8>, bool) {
    use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
    let request: Value = serde_json::from_slice(body).unwrap();
    let params = request["params"].clone();
    let (answer, done) = match request["method"].as_str().unwrap() {
        "budget.verdict" => {
            let request_id = match decode_verdict_ask(&params).unwrap() {
                VerdictAsk::Priced(request) => request.request_id,
                VerdictAsk::Unpriced(request) => request.request_id,
                other => panic!("unexpected question: {other:?}"),
            };
            let answer = replies.verdicts.pop_front().unwrap_or_else(|| {
                if refuse_steps
                    && (request_id.contains(":step-") || request_id.starts_with("model-step-"))
                {
                    let mut limit = json!(SpendLimit::new(
                        Scope::Overall,
                        Period::Day,
                        10,
                        10,
                        NOW + 600_000
                    ));
                    if replies.declined.load(std::sync::atomic::Ordering::SeqCst) {
                        limit["reason"] = json!("declined");
                    }
                    if replies
                        .own_sign_in_limit
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        limit["scope"] = json!("sign_in");
                        limit["id"] = params["credential_id"].clone();
                    }
                    Verdict::Refuse {
                        limit: serde_json::from_value(limit).unwrap(),
                    }
                } else {
                    Verdict::allow_with_hold(HOLD, NOW + 600_000)
                }
            });
            (json!({"result": answer}), false)
        }
        "budget.release" => {
            let release: ReleaseRequest = serde_json::from_value(params).unwrap();
            assert_eq!(release.hold_id, replies.release_hold);
            (json!({"result": ReleaseReply::new(true)}), true)
        }
        "budget.withdraw" => {
            use broca_protocol::spend_budget::{WithdrawReply, WithdrawRequest};
            let withdraw: WithdrawRequest = serde_json::from_value(params).unwrap();
            assert_eq!(withdraw.request_id, FIRST_EXTENSION);
            let reply = match replies.withdrawals.pop_front() {
                Some(value) => json!({"result": {"withdrawn":value}}),
                None => json!({"result": WithdrawReply::new(false)}),
            };
            (reply, true)
        }
        method => panic!("unexpected budget method: {method}"),
    };
    (serde_json::to_vec(&answer).unwrap(), done)
}

struct Model {
    scripted: StubProvider,
    before_send: Mutex<Option<oneshot::Sender<()>>>,
    sent: Arc<Mutex<Vec<StepId>>>,
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(
        &self,
        step: StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        if step == StepId(2) {
            let cut = self.before_send.lock().unwrap().take();
            if let Some(cut) = cut {
                cut.send(()).unwrap();
                return std::future::pending().await;
            }
        }
        self.sent.lock().unwrap().push(step);
        self.scripted.step(step, opts).await
    }
}

fn step_reply(tool: bool) -> Vec<NormalizedEvent> {
    let (content, finish_reason) = if tool {
        (
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("example-call".into()),
                tool_name: "read".into(),
                input: json!({"path":"example.txt"}).into(),
                thought_signature: None,
                provider_state: None,
            }),
            FinishReason::ToolCalls,
        )
    } else {
        (
            ContentBlock::Text {
                text: "The sample run finished.".into(),
            },
            FinishReason::Stop,
        )
    };
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(
                    if tool {
                        "example-step-1"
                    } else {
                        "example-step-2"
                    }
                    .into(),
                ),
                content: vec![content],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(1_000),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason,
            retries_used: 0,
        }),
    ]
}

struct Accounts(Arc<RunBudget>);

#[async_trait::async_trait]
impl<P: Provider> AccountContinue<P> for Accounts {
    async fn ask(&self, _: &Wall<'_>) -> Answer<P> {
        unreachable!("the test run does not change sign-ins")
    }

    fn adopted(&self, _: &AuthSelection) {}

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }

    fn recheck_spend_limit(&self) -> bool {
        true
    }
}

fn seams<'a, P: Provider>(
    provider: &'a P,
    tools: &'a StubToolPlane,
    accounts: &'a dyn AccountContinue<P>,
    identity: &BindIdentity,
) -> Seams<'a, P, StubToolPlane> {
    Seams {
        ordered: None,
        provider,
        tools,
        bind: identity.clone(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        accepting_drain: None,
        held: None,
        approval: &broca_core::AllowAll,
        hook_plane: None,
        now_ms: &|| NOW,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        shutdown_seal: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        model_call_ready: None,
        pause_for_auth_at_start: None,
        account_continue: Some(accounts),
        steer_yields: None,
    }
}

#[test]
fn budget_requests_replay_exact_wire_samples_after_a_dispatch_cut() {
    let _catalog = install_test_catalog();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(broca_test_support::wait_for(
            "capturing the budget requests across a run restart",
            Box::pin(capture_run()),
            || "the stand-in did not finish its wire exchange".into(),
        ));
}

async fn capture_run() {
    let root = fresh_vault_root("budget-request-samples");
    let (connection, exchanges, owner) = budget_socket(&root).await;
    let mut stamp = scope_stamp(
        "example-scope",
        ScopeKind::Head,
        json!({"agent_id": ALFONSO}),
    );
    stamp.project_id = Some(PROJECT.into());
    let mut session = store_session().await;
    let triple = session.head().triple.clone();
    let address = session.address().clone();
    let backend = *session.backend();
    let identity = BindIdentity::new(&triple.project_root, &triple.harness, &triple.session);
    let sample_client = || {
        Arc::new(Client::new(
            connection.clone(),
            BindIdentity::new(&root, "broca", "budget"),
            Arc::new(DaemonScopes(vec![stamp.clone()])),
            Arc::default(),
        ))
    };
    let mut request = RunRequest::from_submission(
        serde_json::from_value(json!({
            "model": {"provider_module_id": "openai", "model_id": "gpt-4.1"},
            "input": [{"role": "user", "content": [{"type":"text", "text":"Read the example and answer."}]}],
            "tools": [{"name":"read", "description":"Reads a file.", "input_schema": {"type":"object"}}],
            "policy_allowed": ["read"],
            "stop_when": [{"type": "step_count", "n": 2}],
        })).unwrap(),
        RunId(RUN.into()), identity.clone(), SubmissionId("example-submission".into()),
    );
    request.scope = Some(SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    });
    let control = broca_core::RunControl {
        auth_selection: Some(
            serde_json::from_value(json!({
                "credential_id": CREDENTIAL, "auth_method": "apikey",
            }))
            .unwrap(),
        ),
        ..Default::default()
    };
    let tools = StubToolPlane::new().with_canned_text("read", "The example.");
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut parts = MemoryParts::default();
    {
        let (before_send, cut_reached) = oneshot::channel();
        let provider = Model {
            scripted: StubProvider::new(vec![step_reply(true)]),
            before_send: Mutex::new(Some(before_send)),
            sent: sent.clone(),
        };
        let accounts = Accounts(Arc::new(RunBudget::new(sample_client(), identity.clone())));
        let seams = seams(&provider, &tools, &accounts, &identity);
        let admission = broca_session_loop::admit::admission(
            &mut request,
            &control,
            &provider,
            &session.operations,
            Some(NOW),
        )
        .unwrap();
        let mut run = Box::pin(broca_session_loop::run(
            &mut session,
            &mut parts,
            admission,
            &seams,
        ));
        tokio::select! {
            result = &mut run => panic!("the run ended before the cut: {result:?}"),
            reached = cut_reached => reached.unwrap(),
        }
        // Discard the unfinished run and its volatile reservation state without cancellation
        // or a terminal write. The second verdict was answered, but no second model call left.
    }
    assert_eq!(*sent.lock().unwrap(), [StepId(1)]);
    assert_eq!(exchanges.lock().unwrap().len(), 3);
    assert!(session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::BatchEnd(batch) if batch.run_id == RUN)));
    drop(session);

    let mut session = broca_session_store::session::Session::load(
        backend,
        address,
        &triple,
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let provider = Model {
        scripted: StubProvider::new(vec![step_reply(false)]),
        before_send: Mutex::new(None),
        sent: sent.clone(),
    };
    let accounts = Accounts(Arc::new(RunBudget::new(sample_client(), identity.clone())));
    let seams = seams(&provider, &tools, &accounts, &identity);
    let sealed = Box::pin(broca_session_loop::seal(
        &mut session,
        &parts,
        &seams,
        broca_core::seal::SealCause::CrashOrphan,
    ))
    .await
    .unwrap();
    assert_eq!(sealed.paused, Some(PauseReason::Restart));
    let finished = Box::pin(broca_session_loop::resume(&mut session, &parts, &seams))
        .await
        .unwrap();
    assert!(matches!(
        finished.reason,
        RunFinishReason::Completed | RunFinishReason::MaxSteps
    ));
    assert!(finished.paused.is_none());
    assert_eq!(*sent.lock().unwrap(), [StepId(1), StepId(2)]);
    let records = session.open_log_records().await.unwrap();
    let end = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .expect("the resumed run wrote its terminal");
    assert_eq!(end.run_id, RUN);
    // The store actor calls this release helper once its RunEnd is durable.
    accounts.0.release(&end.run_id, || async { Ok(None) }).await;
    owner.await.unwrap();
    validate_and_write(&exchanges.lock().unwrap());
    std::fs::remove_dir_all(root).unwrap();
}

fn validate_and_write(exchanges: &[Exchange]) {
    assert_eq!(exchanges.len(), 6);
    for (index, (id, hold)) in [
        (RUN, None),
        (FIRST_EXTENSION, Some(HOLD)),
        (EXTENSION, Some(HOLD)),
        (RUN, None),
        (EXTENSION, Some(HOLD)),
    ]
    .into_iter()
    .enumerate()
    {
        let body: Value = serde_json::from_slice(&exchanges[index].request).unwrap();
        assert_eq!(body["method"], "budget.verdict");
        let request: VerdictRequest = serde_json::from_value(body["params"].clone()).unwrap();
        assert_eq!(request.request_id, id);
        assert_eq!(request.kind, broca_protocol::spend_budget::Kind::Model);
        assert_eq!(request.hold_id.as_deref(), hold);
        assert_eq!(request.agent_id.as_deref(), Some(ALFONSO));
        assert_eq!(request.project_id.as_deref(), Some(PROJECT));
        assert_eq!(request.credential_id.as_deref(), Some(CREDENTIAL));
        assert!(request.est_covers.is_none());
        if hold.is_none() {
            assert!(request.max_cost_nanos.is_none());
            assert!(request.media.is_none());
            assert_eq!(
                request.est_cost_nanos, 0,
                "opening or recovering a hold doesn't add a reservation"
            );
        } else {
            assert!(
                request.est_cost_nanos > 0,
                "the priced fixture must have a nonzero estimate"
            );
        }
    }
    assert_eq!(exchanges[2].request, exchanges[4].request);
    let release: Value = serde_json::from_slice(&exchanges[5].request).unwrap();
    assert_eq!(
        release,
        json!({"method":"budget.release", "params":{"hold_id":HOLD}})
    );

    let Some(dir) = std::env::var_os("BROCA_BUDGET_REQUEST_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut sums = String::new();
    for (name, exchange) in [
        "01-open-hold",
        "02-step-one-extension",
        "03-step-two-extension",
        "04-recover-hold",
        "05-step-two-retry",
        "06-release",
    ]
    .into_iter()
    .zip(exchanges)
    {
        for (kind, body) in [("reply", &exchange.reply), ("request", &exchange.request)] {
            use std::fmt::Write as _;
            let file = format!("{name}.{kind}.json");
            std::fs::write(dir.join(&file), body).unwrap();
            writeln!(sums, "{:x}  {file}", Sha256::digest(body)).unwrap();
        }
    }
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

struct ScopeAnswer(Result<broca_subc::DescribedScope, String>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for ScopeAnswer {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<broca_subc::DescribedScope, String> {
        self.0.clone()
    }
}

fn scope_answer(stamp: Option<subc_protocol::scope::ScopeStamp>) -> ScopeAnswer {
    ScopeAnswer(Ok(broca_subc::DescribedScope {
        status: subc_protocol::scope::ScopeStatus::Live,
        scope_epoch: stamp.as_ref().map(|stamp| stamp.scope_epoch),
        stamp,
        owner_synced: true,
        owner_configured: true,
    }))
}

async fn audit_attribution(
    label: &str,
    scope_answer: impl broca_subc::ScopeDescriber + 'static,
    expected_project: Option<&str>,
    describe_entered: Option<Arc<tokio::sync::Notify>>,
) {
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
    let root = fresh_vault_root(label);
    let (connection, exchanges, owner) = budget_socket(&root).await;
    let frozen = scope_stamp(
        "scope-audit",
        ScopeKind::Head,
        json!({"agent_id": "original-agent"}),
    );
    let scope = SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: frozen.scope_ref,
        scope_epoch: frozen.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: Some("original-agent".into()),
        run_id: None,
        agent_id_frozen: true,
    };
    let identity = BindIdentity::new(&root, "broca", "scope-audit-session");
    let client = Client::new(
        connection,
        identity.clone(),
        Arc::new(scope_answer),
        Arc::default(),
    );
    let log = broca_test_support::LogCapture::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let verdict = log.scope_future(client.verdict(
        &identity,
        Some(&scope),
        VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 0),
        Question::Dispatch,
        deadline,
    ));
    tokio::pin!(verdict);
    if let Some(entered) = describe_entered {
        tokio::select! {
            () = entered.notified() => {},
            _ = &mut verdict => panic!("the verdict ended before the scope describe"),
        }
        // Expire the scope lookup's allotted time while leaving time for the budget owner.
        tokio::time::pause();
        tokio::time::advance(
            deadline.saturating_duration_since(tokio::time::Instant::now()) * 3 / 4,
        )
        .await;
        tokio::time::resume();
    }
    let answer = verdict.await;
    client
        .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
            RUN, HOLD,
        ))
        .await;
    owner.await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(
        matches!(answer, BudgetReply::Answer(verdict) if matches!(*verdict, Verdict::Allow { .. })),
        "the owner must still check overall/sign-in limits"
    );
    let requests = exchanges.lock().unwrap();
    let request: Value = serde_json::from_slice(&requests[0].request).unwrap();
    assert!(request["params"].get("agent_id").is_none());
    assert_eq!(request["params"]["project_id"].as_str(), expected_project);
    let events = log.events();
    assert!(events
        .iter()
        .any(|entry| entry.level == tracing::Level::WARN
            && entry
                .fields
                .get("session")
                .is_some_and(|session| session == "scope-audit-session")));
    assert!(!events
        .iter()
        .any(|entry| entry.message() == "budget owner unavailable"));
}

#[tokio::test]
async fn spend_limit_audit_failed_scope_describe_still_calls_the_budget_owner() {
    audit_attribution(
        "describe-failed",
        ScopeAnswer(Err("daemon describe failed".into())),
        None,
        None,
    )
    .await;
}

#[tokio::test]
async fn spend_limit_audit_unconfirmed_scope_still_calls_budget_without_attribution() {
    audit_attribution("describe-no-stamp", scope_answer(None), None, None).await;
}

#[tokio::test]
async fn spend_limit_audit_rebound_agent_is_not_charged_for_the_original_session() {
    let mut stamp = scope_stamp(
        "scope-audit",
        ScopeKind::Head,
        json!({"agent_id":"another-agent"}),
    );
    stamp.project_id = Some(PROJECT.into());
    audit_attribution(
        "scope-rebound",
        scope_answer(Some(stamp)),
        Some(PROJECT),
        None,
    )
    .await;
}

struct HungDescribe(Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for HungDescribe {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<broca_subc::DescribedScope, String> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn spend_limit_recheck_audit_hung_describe_logs_attribution_failure_not_owner_outage() {
    let entered = Arc::new(tokio::sync::Notify::new());
    audit_attribution(
        "describe-hung",
        HungDescribe(entered.clone()),
        None,
        Some(entered),
    )
    .await;
}

type ScopeReply = Result<broca_subc::DescribedScope, String>;

/// Gives the prepared answers in order. `None` never answers.
struct ScopeAnswers(std::sync::Mutex<std::collections::VecDeque<Option<ScopeReply>>>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for ScopeAnswers {
    async fn describe(&self, _: &subc_protocol::Principal, _: &str) -> ScopeReply {
        let answer = self.0.lock().unwrap().pop_front().expect("one more answer");
        match answer {
            Some(answer) => answer,
            None => std::future::pending().await,
        }
    }
}

/// While the daemon can't say who a session works for, as after its restart, the limits of its
/// agent and project still count, and so they do when the owner has changed the scope. Once the
/// daemon says that the scope ended, they don't.
#[tokio::test]
async fn spend_limit_a_scope_the_daemon_cannot_confirm_keeps_its_agent_and_project() {
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
    use subc_protocol::scope::ScopeStatus;

    let root = fresh_vault_root("scope-remembered");
    let (connection, exchanges, owner) = budget_socket(&root).await;
    let agent = json!({"agent_id": "original-agent"});
    let mut stamp = scope_stamp("scope-remembered", ScopeKind::Head, agent);
    stamp.project_id = Some(PROJECT.into());
    let scope = SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: Some("original-agent".into()),
        run_id: None,
        agent_id_frozen: true,
    };
    let next_epoch = SessionScope {
        scope_epoch: scope.scope_epoch + 1,
        ..scope.clone()
    };
    let mut moved = stamp.clone();
    moved.scope_epoch += 1;
    let live = |stamp| scope_answer(Some(stamp)).0;
    let unknown = |status, owner_synced| {
        scope_answer(None)
            .0
            .map(|answer| broca_subc::DescribedScope {
                status,
                owner_synced,
                ..answer
            })
    };
    let failed = || Err("broca's module connection is not registered".to_owned());
    let not_synced = || unknown(ScopeStatus::NotLive, false);
    let steps = [
        ("nothing confirmed yet", &scope, Some(not_synced()), false),
        ("confirmed", &scope, Some(live(stamp.clone())), true),
        ("not synced", &scope, Some(not_synced()), true),
        ("no connection", &scope, Some(failed()), true),
        ("no answer in time", &scope, None, true),
        ("another epoch asks", &next_epoch, Some(failed()), false),
        (
            "ended",
            &scope,
            Some(unknown(ScopeStatus::Ended, true)),
            false,
        ),
        ("after the end", &scope, Some(failed()), false),
        ("confirmed again", &scope, Some(live(stamp.clone())), true),
        (
            "gone",
            &scope,
            Some(unknown(ScopeStatus::NotLive, true)),
            false,
        ),
        ("after it was gone", &scope, Some(not_synced()), false),
        (
            "confirmed once more",
            &scope,
            Some(live(stamp.clone())),
            true,
        ),
        // The owner changed the scope, and the session records that only with the owner's next send.
        ("at a later epoch", &scope, Some(live(moved)), true),
        ("after the change", &scope, Some(failed()), true),
        (
            "back at an earlier epoch",
            &next_epoch,
            Some(live(stamp)),
            false,
        ),
    ];
    let answers = steps.iter().map(|step| step.2.clone()).collect();
    let identity = BindIdentity::new(&root, "broca", "scope-remembered-session");
    let client = Client::new(
        connection,
        identity.clone(),
        Arc::new(ScopeAnswers(std::sync::Mutex::new(answers))),
        Arc::default(),
    );
    for (name, scope, _, _) in &steps {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let request = VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 0);
        let answer = client
            .verdict(
                &identity,
                Some(scope),
                request,
                Question::Dispatch,
                deadline,
            )
            .await;
        assert!(matches!(answer, BudgetReply::Answer(_)), "{name}");
    }
    client
        .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
            RUN, HOLD,
        ))
        .await;
    owner.await.unwrap();
    std::fs::remove_dir_all(root).unwrap();

    let exchanges = exchanges.lock().unwrap();
    for ((name, _, _, attributed), exchange) in steps.iter().zip(exchanges.iter()) {
        let request: Value = serde_json::from_slice(&exchange.request).unwrap();
        let expected = |value: &'static str| attributed.then_some(value);
        let params = &request["params"];
        assert_eq!(
            params["agent_id"].as_str(),
            expected("original-agent"),
            "{name}"
        );
        assert_eq!(params["project_id"].as_str(), expected(PROJECT), "{name}");
    }
}
