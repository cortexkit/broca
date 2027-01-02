//! A run that routing refused at a spending limit before it chose any account, rechecked through
//! the production executor from the request its pause saved. The refused admission's pause saves
//! the exact params it sent; tests that need other evidence append a later pause carrying it,
//! made from those params.

use super::*;
use broca_module::executor::{StoreRunEnd, StoreRunJob, StoreRunMode};
use broca_module_serve::account_routing::{
    ListingCache, RoutingClient, RoutingReply, RoutingTransport,
};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, Verdict, VerdictRequest};
use broca_protocol::{BindPrincipal, SessionScope};
use broca_session_loop::shared::Request;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::record::{Pause, Record, RoutingAdmission, SpendLimitQuestion};
use broca_session_store::session::Session;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

const RUN: &str = "saved-admission-run";
const MODEL: &str = "test-ultrafast";
const HOLD: &str = "routing-budget-hold";
const SAVED_KEY: &str = "saved-affinity-key";
/// A key the refused request offered and the vault no longer lists.
const REMOVED_KEY: &str = "apikey:openai:removed";
/// A value only the saved request carries; nothing public may ever show it.
const PRIVATE: &str = "saved-pool-sentinel";
const NOW: u64 = 1_900_000_000_000;

/// Routing that records every `route.account_for` with the scope of the route it came over, and
/// answers from a script.
#[derive(Default)]
struct Routing {
    asked: Mutex<Vec<(Option<SessionScope>, Value)>>,
    requests: Mutex<Vec<Vec<u8>>>,
    replies: Mutex<VecDeque<RoutingReply>>,
    /// Whether a scoped session gets a route of its own.
    scoped: AtomicBool,
    remove_logins_before_reply: Mutex<Option<Arc<ListingCache>>>,
    /// Becomes the process's model list before the next reply, as a refresh that ends while
    /// routing decides would leave it.
    replace_list_before_reply: Mutex<Option<Arc<broca_catalog::CatalogCache>>>,
    prices_first_step: AtomicBool,
    model_admissions: AtomicBool,
    ack_model_release: AtomicBool,
    stop_on_question: Mutex<Option<tokio_util::sync::CancellationToken>>,
}

impl Routing {
    fn answer(&self, reply: RoutingReply) {
        self.replies.lock().unwrap().push_back(reply);
    }

    fn asked(&self) -> Vec<(Option<SessionScope>, Value)> {
        self.asked.lock().unwrap().clone()
    }
}

struct Route {
    routing: Arc<Routing>,
    scope: Option<SessionScope>,
}

#[async_trait::async_trait]
impl RoutingTransport for Route {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        if (name == "account_first_step" && self.routing.prices_first_step.load(SeqCst))
            || (name == "account_for_card" && self.routing.model_admissions.load(SeqCst))
            || (name == "account_release" && self.routing.ack_model_release.load(SeqCst))
        {
            CapabilitySupport::Declared
        } else {
            CapabilitySupport::NotDeclared
        }
    }
    fn for_scope(
        &self,
        _: &Arc<broca_subc::SubcToolPlane>,
        _: &BindIdentity,
        scope: &SessionScope,
        _: bool,
    ) -> Option<Arc<dyn RoutingTransport>> {
        self.routing.scoped.load(SeqCst).then(|| {
            Arc::new(Route {
                routing: self.routing.clone(),
                scope: Some(scope.clone()),
            }) as Arc<dyn RoutingTransport>
        })
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.routing.requests.lock().unwrap().push(body);
        if request["method"] == "route.account_release"
            && self.routing.ack_model_release.load(SeqCst)
        {
            let id = request["params"]["admission_id"].as_str().unwrap();
            return reply(json!(
                cortexkit_role_routing::account_release::AccountReleaseAnswer::new(id)
            ));
        }
        if request["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        self.routing
            .asked
            .lock()
            .unwrap()
            .push((self.scope.clone(), request["params"].clone()));
        if let Some(stop) = self.routing.stop_on_question.lock().unwrap().take() {
            stop.cancel();
        }
        if let Some(next) = self
            .routing
            .replace_list_before_reply
            .lock()
            .unwrap()
            .take()
        {
            broca_catalog::install_global_catalog_cache(next);
        }
        if let Some(cache) = self
            .routing
            .remove_logins_before_reply
            .lock()
            .unwrap()
            .take()
        {
            let mut list = cache.get().unwrap().0.as_ref().clone();
            list.credentials.clear();
            cache.store(list);
        }
        self.routing
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("a scripted routing reply")
    }
}

fn spend_refusal(spent: u64) -> RoutingReply {
    Ok(Err(serde_json::to_vec(&json!({
        "code": "spend_limit_reached", "message": "limit reached",
        "detail": {"limit": {"scope": "overall", "period": "day", "limit_nanos": 20,
            "spent_nanos": spent, "resets_at_ms": 4_102_444_800_000_u64}, "card_id": "example-card"},
    }))
    .unwrap()))
}

/// Routing's approval of the run's admission, in the contract's answer shape.
fn approval(credential: &str, tier: &str, limits: Option<Value>) -> Value {
    let mut result = json!({
        "admission": {"id": RUN, "state": "admitted"},
        "account": {"provider": OPENAI_ALIAS, "account_id": credential,
            "credential_id": credential, "method": "apikey"},
        "pin": {"id": "approved-pin", "generation": 1, "affinity_expires_at_ms": NOW,
            "admission_valid_until_ms": NOW, "lease_valid_until_ms": NOW, "mode": "admit"},
        "reason": {"code": "headroom", "decision_id": "approved-decision",
            "policy_version": "fixture-policy", "quota_age_band": "fresh"},
        "service_tier_chosen": tier,
        "budget_hold": {"hold_id": HOLD, "expires_at_ms": NOW + 600_000},
    });
    if let Some(limits) = limits {
        result["limits"] = limits;
    }
    result
}

fn reply(result: Value) -> RoutingReply {
    Ok(Ok(serde_json::to_vec(&json!({ "result": result })).unwrap()))
}

fn approved(credential: &str, tier: &str, limits: Option<Value>) -> RoutingReply {
    reply(approval(credential, tier, limits))
}

fn limits(output: u64, context: u64) -> Value {
    json!({"output_tokens": output, "context_tokens": context,
        "source": {"output_tokens": {"from": "rule"}, "context_tokens": {"from": "rule"}}})
}

/// A budget owner pricing from the installed catalog, as the production client does.
#[derive(Default)]
struct Owner {
    verdicts: Mutex<Vec<VerdictRequest>>,
    refuse_steps: AtomicBool,
    released: Mutex<Vec<String>>,
    unused_releases: Mutex<Vec<(String, String, String)>>,
    placement_tracker: Mutex<Option<Arc<run_approval::Tracker>>>,
}

#[async_trait::async_trait]
impl BudgetOwner for Owner {
    fn writes_spend_checks(&self) -> bool {
        self.placement_tracker.lock().unwrap().is_some()
    }

    async fn spend_check_owner(&self) -> Option<broca_session_loop::spend_limit::SpendCheckOwner> {
        Some(self.placement_tracker.lock().unwrap().as_ref()?.describe())
    }

    async fn exact_step_verdict(
        &self,
        _: &broca_session_loop::spend_limit::SpendCheckOwner,
        params: Value,
        _: broca_session_loop::spend_limit::RecheckGuard<'_>,
        _: tokio::time::Instant,
        _: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> broca_session_loop::spend_limit::SpendCheckReply {
        self.placement_tracker
            .lock()
            .unwrap()
            .as_ref()
            .expect("exact checks on the placement stand-in")
            .verdict(params)
    }
    fn needs_check(&self, selection: &broca_core::AuthSelection) -> bool {
        matches!(selection.auth_method.as_deref(), Some("apikey" | "gateway"))
    }

    fn rates(&self, provider: &str, model: &str) -> Option<broca_provider::spec::CostSchedule> {
        broca_catalog::catalog()
            .ok()?
            .warm_cost_schedule(provider, model)
    }

    fn accelerated_rates(
        &self,
        provider: &str,
        model: &str,
        render: &Value,
        context: u64,
    ) -> Option<broca_provider::spec::CostSchedule> {
        crate::spend_budget::accelerated_rates(
            &broca_catalog::catalog().ok()?,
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
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        let refuse = self.refuse_steps.load(SeqCst) && request.request_id.contains(":step-");
        self.verdicts.lock().unwrap().push(request);
        BudgetReply::answer(if refuse {
            Verdict::Refuse {
                limit: SpendLimit::new(Scope::Overall, Period::Day, 2, 1, NOW + 60_000),
            }
        } else {
            Verdict::allow_with_hold(HOLD, NOW + 600_000)
        })
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let hold_id = release.hold_id.to_owned();
        self.released.lock().unwrap().push(hold_id);
        true
    }

    async fn release_unused_at(&self, id: &str, hold_id: &str, issuer: &str) -> bool {
        self.unused_releases
            .lock()
            .unwrap()
            .push((id.into(), hold_id.into(), issuer.into()));
        true
    }
}

fn scope(reference: &str, epoch: u64) -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "fixture-owner".into(),
        },
        scope_ref: reference.into(),
        scope_epoch: epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    Never,
    BeforeStart,
    AfterPause,
    AfterGrant,
    WhenRoutingAnswers,
}

// Test a replay reader against history that the current appender would refuse to write.
enum PauseReply {
    Newest(Option<(u64, Pause)>),
    Open(u64, Pause),
}

#[derive(Clone, Copy)]
struct Target {
    provider: &'static str,
    vendor: &'static str,
    model: &'static str,
    level: &'static str,
}

/// One session in the session store, run by the production executor against stand-ins for the
/// vault, routing, the budget owner and the provider's host.
struct Rig {
    target: Target,
    gateway: bool,
    fixed_decision: bool,
    pool: Option<String>,
    run_id: String,
    prompt: Option<String>,
    pause_reply: Option<PauseReply>,
    follows_model: bool,
    clock: Option<broca_core::Clock>,
    root: std::path::PathBuf,
    executor: LiveLoopExecutor,
    vault: CapturingVaultDaemon,
    http: ResumeHttpFixture,
    routing: Arc<Routing>,
    owner: Arc<Owner>,
    budget: Arc<RunBudget>,
    session: Session<&'static MemoryBackend>,
    parts: broca_session_loop::parts::SharedParts,
    /// Everything the runs reported to their callers, as text.
    public: Vec<String>,
}

impl Rig {
    async fn start(label: &str) -> Self {
        Self::start_at(
            label,
            Target {
                provider: OPENAI_ALIAS,
                vendor: "openai",
                model: MODEL,
                level: "ultrafast",
            },
            resume_http_fixture().await,
        )
        .await
    }

    async fn start_at(label: &str, target: Target, http: ResumeHttpFixture) -> Self {
        let root = fresh_vault_root(label);
        let vault = CapturingVaultDaemon::start(&root).await;
        let routing = Arc::new(Routing::default());
        let executor = Self::executor(&root, &vault, &http, &routing, target).await;
        let owner = Arc::new(Owner::default());
        let budget = Arc::new(RunBudget::new(owner.clone(), drift_request(&root).session));
        Self {
            target,
            gateway: false,
            fixed_decision: false,
            pool: None,
            run_id: RUN.into(),
            prompt: None,
            pause_reply: None,
            follows_model: false,
            clock: None,
            root,
            executor,
            vault,
            http,
            routing,
            owner,
            budget,
            session: store_session().await,
            parts: broca_session_loop::parts::SharedParts::new(Box::new(
                broca_session_loop::parts::MemoryParts::default(),
            )),
            public: Vec::new(),
        }
    }

    async fn executor(
        root: &std::path::Path,
        vault: &CapturingVaultDaemon,
        http: &ResumeHttpFixture,
        routing: &Arc<Routing>,
        target: Target,
    ) -> LiveLoopExecutor {
        let listing = Arc::new(ListingCache::default());
        let mut row = openai_alias_row(target.provider, &[target.vendor]);
        row["fusiform_provider_id"] = json!(target.vendor);
        listing.store(broca_subc::vault::ScopedList {
            credentials: vec![serde_json::from_value(row).unwrap()],
            grants: 1,
            grant_tuples: vec![],
            view: "saved-view".into(),
        });
        let transport = Arc::new(Route {
            routing: routing.clone(),
            scope: None,
        });
        executor_with_vault_addressing(
            root,
            vault,
            Duration::from_secs(2),
            listing,
            supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(transport, Default::default())))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {target.vendor: {"base_url": http.url}}}).to_string(),
            )
            .unwrap(),
        )
    }

    /// Replace the executor only. The session, spending reservation and stand-ins stay live.
    async fn restart_executor(&mut self) {
        self.executor = Self::executor(
            &self.root,
            &self.vault,
            &self.http,
            &self.routing,
            self.target,
        )
        .await;
    }

    fn request(&self, scope: Option<SessionScope>) -> broca_core::RunRequest {
        let mut req = drift_request(&self.root);
        req.run_id = broca_protocol::RunId(self.run_id.clone());
        req.model =
            broca_protocol::request::ModelHandle::new(self.target.provider, self.target.model);
        if self.gateway {
            req.model = broca_protocol::request::ModelHandle::new(GATEWAY, "claude-haiku-4-5");
        }
        req.generation.max_output_tokens = Some(100);
        req.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: self.prompt.as_deref().unwrap_or("hello").into(),
            }],
        )];
        req.scope = scope;
        req
    }

    /// Runs one job on the session as its store actor would. `fail_resume` refuses the append
    /// that would make a resume durable.
    async fn run(
        &mut self,
        mode: StoreRunMode,
        scope: Option<SessionScope>,
        stop: Stop,
        fail_resume: bool,
    ) -> StoreRunEnd {
        let mut req = self.request(scope);
        if self.fixed_decision {
            req.route_decision_id = Some("approved-decision".into());
        }
        let queued_service_tier =
            (mode == StoreRunMode::Fresh && !self.gateway).then(|| self.target.level.to_owned());
        let (executor, session, parts) = (&self.executor, &mut self.session, &self.parts);
        let backend: &'static MemoryBackend = session.backend();
        let mut index = broca_module::store_media::SessionIndex::new(&*session, Some(backend));
        index.open(session, parts).await;
        let (media_sent, media) = tokio::sync::oneshot::channel();
        let _ = media_sent.send(index.for_run());
        let (writer, mut link) = broca_session_loop::shared::ActorWriter::new(session, None);
        let writer = writer.with_model_follow(
            self.follows_model
                .then_some(broca_session_store::record::ModelFollow { tier: None }),
        );
        let token = tokio_util::sync::CancellationToken::new();
        if stop == Stop::BeforeStart {
            token.cancel();
        }
        if stop == Stop::WhenRoutingAnswers {
            *self.routing.stop_on_question.lock().unwrap() = Some(token.clone());
        }
        let control = broca_core::run::RunControl {
            cancel: (stop != Stop::Never).then(|| token.clone()),
            clock: self.clock.clone(),
            ..Default::default()
        };
        let job = StoreRunJob {
            spend_budget: Some(self.budget.clone()),
            req,
            // Only the send names its method; the store actor's rechecks carry no auth.
            auth: (mode == StoreRunMode::Fresh).then(|| broca_protocol::AuthRequest {
                method: if self.gateway { "gateway" } else { "apikey" }.into(),
                account: None,
                pool: self.pool.clone(),
                credential_id: None,
            }),
            control,
            writer,
            parts: Box::new(parts.clone()),
            mode,
            media: Some(media),
            queued_service_tier,
            list_wait: None,
            keep_warm: None,
        };
        let (out, mut events) = mpsc::channel(256);
        let public = Arc::new(Mutex::new(Vec::new()));
        let collected = public.clone();
        let collector = tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                collected.lock().unwrap().push(format!("{event:?}"));
            }
        });
        let run = executor.execute_on_store(job, out);
        let mut own_parts = parts.clone();
        let mut fail_next_batch = fail_resume;
        let pause_reply = &self.pause_reply;
        let actor = async {
            while let Some(request) = link.next().await {
                let request = match (pause_reply, request) {
                    (Some(PauseReply::Newest(pause)), Request::NewestPause { run_id, reply })
                        if run_id == self.run_id =>
                    {
                        let _ = reply.send(Ok(pause
                            .as_ref()
                            .map(|(seq, pause)| (*seq, Arc::new(pause.clone())))));
                        continue;
                    }
                    (
                        Some(PauseReply::Open(seq, pause)),
                        Request::OpenLogRecords {
                            include_sealed_calls: false,
                            reply,
                        },
                    ) => {
                        use broca_session_store::session::OpenCallRecords;
                        let records = session.open_log_records().await.map(|mut records| {
                            records.push((*seq, Record::Pause(pause.clone())));
                            OpenCallRecords::open(records)
                        });
                        let _ = reply.send(records);
                        continue;
                    }
                    (_, request) => request,
                };
                // The resume's refreezes and `Resumed` are the run's first held batch: make the
                // storage refuse its write.
                if fail_next_batch && matches!(request, Request::Hold { .. }) {
                    fail_next_batch = false;
                    backend.fail_once(0);
                }
                let mut writer = broca_session_loop::durable::Durable::<
                    _,
                    broca_session_loop::durable::SetupParts<&'static MemoryBackend>,
                > {
                    writer: &mut *session,
                    parts: &mut own_parts,
                    store: None,
                    media: None,
                };
                link.serve(&mut writer, request).await;
                // The batch is durable but the loop has not observed its reply yet.
                if stop == Stop::AfterPause
                    && session.operations.run.as_ref().is_some_and(|run| {
                        run.paused == Some(PauseReason::SpendLimit) && run.finished.is_none()
                    })
                {
                    token.cancel();
                }
                if stop == Stop::AfterGrant
                    && session
                        .operations
                        .run
                        .as_ref()
                        .and_then(broca_session_loop::spend_limit::FirstStepGrant::unused_hold)
                        .is_some()
                {
                    token.cancel();
                }
            }
        };
        let end = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(run, actor).0
        })
        .await
        .expect("the store run ends");
        collector.await.unwrap();
        self.public.extend(public.lock().unwrap().drain(..));
        self.public.push(format!("{:?}", end.result));
        end
    }

    async fn records(&self) -> Vec<(u64, Record)> {
        self.session.records_from(1).await.unwrap()
    }

    async fn latest_pause(&self) -> (u64, Pause) {
        self.records()
            .await
            .into_iter()
            .rev()
            .find_map(|(seq, record)| match record {
                Record::Pause(pause) => Some((seq, pause)),
                _ => None,
            })
            .expect("the run paused")
    }

    /// Admits the run fresh while routing refuses it at the spending limit.
    async fn refused_fresh(&mut self, scope: Option<SessionScope>) {
        self.routing.answer(spend_refusal(20));
        let end = self
            .run(StoreRunMode::Fresh, scope, Stop::Never, false)
            .await;
        assert_eq!(end.result.unwrap().paused, Some(PauseReason::SpendLimit));
        let (_, pause) = self.latest_pause().await;
        assert_eq!(
            pause.spend_limit.as_ref().unwrap().question,
            SpendLimitQuestion::RoutingAdmission
        );
        let saved = pause
            .validated_routing_admission(false)
            .unwrap()
            .expect("the pause saves the refused request");
        assert_eq!(
            saved.params_json(),
            self.routing.asked().last().unwrap().1,
            "exactly the request routing refused"
        );
        assert!(self.http.requests.lock().unwrap().is_empty());
    }

    /// Appends the run's latest pause again without its saved request, as a build that saves
    /// none would have written it.
    async fn legacy_pause(&mut self) {
        let (_, mut pause) = self.latest_pause().await;
        pause.routing_admission = None;
        self.session
            .append(&[Record::Pause(pause)], true)
            .await
            .unwrap();
    }

    /// Appends the pause a later build writes: the refused admission's exact params, with a
    /// saved affinity key and a private marker, and the run's own static method.
    async fn save_admission(
        &mut self,
        wire_mode_present: bool,
        edit: impl FnOnce(&mut Value),
    ) -> Value {
        let (_, refused) = self.routing.asked()[0].clone();
        let mut envelope = json!({"params": refused, "auth_method": "apikey",
            "conversation_key_source": "caller"});
        envelope["params"]["conversation_key"] = json!(SAVED_KEY);
        envelope["params"]["pool"] = json!(PRIVATE);
        edit(&mut envelope);
        let (_, mut pause) = self.latest_pause().await;
        pause.routing_admission = Some(Box::new(
            RoutingAdmission::from_json(envelope.clone(), RUN, wire_mode_present).unwrap(),
        ));
        self.session
            .append(&[Record::Pause(pause)], true)
            .await
            .unwrap();
        envelope["params"].take()
    }

    async fn recheck(&mut self, scope: Option<SessionScope>) -> StoreRunEnd {
        self.run(StoreRunMode::RecheckSpendLimit, scope, Stop::Never, false)
            .await
    }

    /// The run is still waiting on its saved pause: nothing was written or sent after it.
    async fn assert_still_waiting(&mut self, end: StoreRunEnd, label: &str) {
        if let Ok(finished) = &end.result {
            assert_eq!(
                finished.paused,
                Some(PauseReason::SpendLimit),
                "{label}: {:?}",
                finished.reason
            );
        }
        let records = self.records().await;
        let (seq, pause) = self.latest_pause().await;
        assert_eq!(
            records.last().unwrap().0,
            seq,
            "{label}: nothing after the pause"
        );
        assert!(pause.routing_admission.is_some(), "{label}");
        assert!(self.http.requests.lock().unwrap().is_empty(), "{label}");
    }

    async fn close(self) {
        drop(self.executor);
        drop(self.vault);
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn body(request: &CapturedResumeRequest) -> Value {
    serde_json::from_slice(&request.body).unwrap()
}

const GATEWAY: &str = "anthropic-gw-acme";
const GW_KEY: &str = "apikey:anthropic-gw-acme";

#[tokio::test]
async fn first_gateway_approval_keeps_the_selected_destination() {
    if !run_catalog_drift_child(
        "saved_admission::first_gateway_approval_keeps_the_selected_destination",
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    let mut rig = Rig::start("paused-gateway").await;
    rig.gateway = true;
    let gateway = resume_http_fixture().await;
    let endpoint = gateway.url.trim_end_matches("/v1");
    let direct = rig.http.url.trim_end_matches("/v1");
    assert_ne!(direct, endpoint);
    rig.vault.record.lock().unwrap().credential_replies.insert(GW_KEY.into(),VecDeque::from([json!({"result": {
        "payload": "synthetic".as_bytes(),"expires_at_ms":null,"record_version":1,"credential_id":GW_KEY,
        "hosts":["127.0.0.1"],"base_url":endpoint,"auth":{"header":"authorization","scheme":"bearer"},
        "headers":{"x-team":"engineering"},"invalid_key":null
    }})]));
    let listing = Arc::new(ListingCache::default());
    listing.store(broca_subc::vault::ScopedList {
        credentials:vec![serde_json::from_value(json!({"id":GW_KEY,"type":"apikey","categories":["llm-gateway"],"serves":["anthropic"],"state":"active","record_version":1,"operations":["read","list"],"auth_method":"gateway","provider_ids":[GATEWAY]})).unwrap()],
        grants:1,grant_tuples:vec![],view:"gw-view".into()
    });
    let transport = Arc::new(Route {
        routing: rig.routing.clone(),
        scope: None,
    });
    rig.executor = executor_with_vault_addressing(
        &rig.root,
        &rig.vault,
        Duration::from_secs(2),
        listing,
        supervised_broca_identity(),
    )
    .await
    .with_routing(Arc::new(RoutingClient::new(transport, Default::default())))
    .with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &json!({"providers":{"anthropic":{"base_url":direct}}}).to_string(),
        )
        .unwrap(),
    );
    rig.refused_fresh(None).await;
    assert!(gateway.requests.lock().unwrap().is_empty());
    let asked = rig.routing.asked()[0].1.clone();
    assert_eq!(asked["provider"], GATEWAY);
    assert_eq!(asked["candidates"]["accounts"][0]["credential_id"], GW_KEY);
    let (_, mut pause) = rig.latest_pause().await;
    let exact = json!({"params":asked,"auth_method":"gateway","conversation_key_source":"caller"});
    pause.routing_admission = Some(Box::new(
        RoutingAdmission::from_json(exact, RUN, false).unwrap(),
    ));
    rig.session
        .append(&[Record::Pause(pause)], true)
        .await
        .unwrap();
    let mut approved = approval(GW_KEY, "standard", None);
    approved["account"]["provider"] = json!(GATEWAY);
    approved["account"]["method"] = json!("gateway");
    rig.routing.answer(reply(approved));
    let end = rig.recheck(None).await;
    assert_eq!(rig.routing.asked().len(), 2);
    assert_eq!(rig.routing.asked()[1].1, asked);
    let wrong = rig.http.requests.lock().unwrap().len();
    let correct = gateway.requests.lock().unwrap().len();
    assert_eq!((wrong, correct), (0, 1));
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(
        rig.run_config().await.frozen_render_config["base_url"],
        endpoint
    );
    let records = rig.records().await;
    let first = records
        .iter()
        .position(|(_, r)| matches!(r, Record::StepStart(_)))
        .unwrap();
    assert!(records[..first].iter().any(
        |(_, r)| matches!(r,Record::ConfigRefrozen(c) if c.render_config["base_url"]==endpoint)
    ));
    assert!(gateway.requests.lock().unwrap()[0]
        .headers
        .to_ascii_lowercase()
        .contains("x-team: engineering"));
    rig.close().await;
}

fn max_tokens(body: &Value) -> Option<u64> {
    body.get("max_completion_tokens")
        .or_else(|| body.get("max_tokens"))
        .and_then(Value::as_u64)
}

/// The records a resume wrote with its `Resumed`, in order.
fn resumed_batch(records: &[(u64, Record)], after: u64) -> Vec<&'static str> {
    records
        .iter()
        .filter(|(seq, _)| *seq > after)
        .map(|(_, record)| match record {
            Record::ConfigRefrozen(_) => "config_refrozen",
            Record::AuthRefrozen(_) => "auth_refrozen",
            Record::Resumed(_) => "resumed",
            Record::StepStart(_) => "step_start",
            Record::Pause(_) => "pause",
            _ => "other",
        })
        .take_while(|kind| *kind != "step_start" && *kind != "other")
        .collect()
}

/// Routing approves the saved request at a lower level with tighter bounds. The run makes its
/// first account selection, freezes the level, bounds and account durably before anything is
/// sent, and its first request goes out with Standard bytes and the approved output cap, priced
/// at Standard rates under routing's hold.
#[tokio::test]
async fn an_approved_saved_admission_steps_down_with_tighter_bounds_before_its_first_send() {
    if !run_catalog_drift_child(
        "saved_admission::an_approved_saved_admission_steps_down_with_tighter_bounds_before_its_first_send",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-step-down").await;
    rig.refused_fresh(None).await;
    let fresh = rig.run_config().await;
    assert!(
        fresh.auth_selection.is_none(),
        "a refused admission chose no account"
    );
    assert_eq!(fresh.frozen_render_config["service_tier"], "ultrafast");
    assert_eq!(fresh.frozen_render_config["max_output_tokens"], 100);
    let saved = rig.save_admission(false, |_| {}).await;
    let (pause_seq, pause) = rig.latest_pause().await;
    let evidence = Record::Pause(pause).encode_body();

    let mut approval = approval(OPENAI_ALIAS_KEY, "standard", Some(limits(64, 50_000)));
    approval["paid_credits"] = json!(true);
    rig.routing.answer(reply(approval));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);

    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1].1, saved, "the saved request is sent unchanged");
    assert_eq!(asked[1].1["service_tier"], "ultrafast");
    let records = rig.records().await;
    assert_eq!(
        resumed_batch(&records, pause_seq),
        ["config_refrozen", "auth_refrozen", "resumed"],
        "the level, bounds and account are durable before any step"
    );
    let Some((_, Record::Pause(kept))) = records.iter().find(|(seq, _)| *seq == pause_seq) else {
        unreachable!()
    };
    assert_eq!(
        Record::Pause(kept.clone()).encode_body(),
        evidence,
        "the saved pause is unchanged"
    );
    let refrozen = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::ConfigRefrozen(refrozen) => Some(refrozen.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(refrozen.context_limit, Some(50_000));
    let auth = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::AuthRefrozen(auth) => Some(auth.auth_selection.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(auth["resolved_credential_id"], OPENAI_ALIAS_KEY);
    assert_eq!(auth["auth_method"], "apikey");
    let decision = &auth["account_decision"];
    assert_eq!(decision["path"], "routed");
    assert_eq!(decision["admission_id"], RUN);
    assert_eq!(decision["decision_id"], "approved-decision");
    assert_eq!(decision["conversation_key"], SAVED_KEY);
    assert_eq!(decision["conversation_key_source"], "caller");
    assert_eq!(decision["paid_credits"], true);

    // The durable config a reload reads is the one the request used.
    let config = rig.run_config().await;
    let frozen = &config.frozen_render_config;
    assert_eq!(frozen["service_tier"], "default");
    assert!(
        frozen["speed"].is_null() && frozen["wire_mode"].is_null(),
        "{frozen}"
    );
    assert_eq!(frozen["max_output_tokens"], 64);
    assert_eq!(config.context_limit, Some(50_000));
    assert_eq!(
        serde_json::to_value(config.auth_selection.unwrap()).unwrap(),
        auth
    );

    let sent = {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "one model request");
        assert!(requests[0]
            .headers
            .starts_with("POST /v1/chat/completions "));
        let sent = body(&requests[0]);
        assert_eq!(sent["model"], MODEL);
        assert!(sent.get("paid_credits").is_none());
        assert_eq!(sent["service_tier"], "default");
        assert_eq!(max_tokens(&sent), Some(64));
        requests[0].body.len() as u64
    };
    let verdicts = rig.owner.verdicts.lock().unwrap().clone();
    let step = verdicts
        .iter()
        .find(|verdict| verdict.request_id == format!("{RUN}:step-1"))
        .expect("the first step extends routing's hold");
    assert_eq!(step.hold_id.as_deref(), Some(HOLD));
    assert_eq!(step.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    // The first quote uses the same Standard rates and 64-token cap as the actual request. A step
    // that bought credit pays has its own price list, and without one it is asked about unpriced.
    let quote = if broca_session_loop::paid_extras::enabled() {
        0
    } else {
        (sent / 4 + 64 * 2) * 1_000
    };
    assert_eq!(step.est_cost_nanos, quote, "Standard rates");
    assert_eq!(rig.vault.scoped_reads().len(), 1);
    rig.assert_private_stays_private().await;
    rig.close().await;
}

/// Routing approves the level the run froze, with looser bounds: the run keeps its frozen
/// Ultrafast bytes and its own tighter output cap, and records only the account.
#[tokio::test]
async fn an_approved_saved_admission_at_the_frozen_level_keeps_ultrafast_and_its_own_bounds() {
    if !run_catalog_drift_child(
        "saved_admission::an_approved_saved_admission_at_the_frozen_level_keeps_ultrafast_and_its_own_bounds",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-ultrafast").await;
    rig.refused_fresh(None).await;
    let context = rig.run_config().await.context_limit;
    rig.save_admission(false, |_| {}).await;
    let (pause_seq, _) = rig.latest_pause().await;
    rig.routing.answer(approved(
        OPENAI_ALIAS_KEY,
        "ultrafast",
        Some(limits(4_096, context.unwrap_or(1_000_000) + 1)),
    ));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(
        resumed_batch(&rig.records().await, pause_seq),
        ["auth_refrozen", "resumed"]
    );
    let config = rig.run_config().await;
    assert_eq!(config.frozen_render_config["service_tier"], "ultrafast");
    assert_eq!(config.frozen_render_config["max_output_tokens"], 100);
    assert_eq!(config.context_limit, context);
    let sent = {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let sent = body(&requests[0]);
        assert_eq!(sent["service_tier"], "ultrafast");
        assert_eq!(max_tokens(&sent), Some(100));
        requests[0].body.len() as u64
    };
    let verdicts = rig.owner.verdicts.lock().unwrap().clone();
    let step = verdicts
        .iter()
        .find(|verdict| verdict.request_id == format!("{RUN}:step-1"))
        .unwrap();
    assert_eq!(
        step.est_cost_nanos,
        (sent / 4 * 3 + 100 * 4) * 1_000,
        "Ultrafast rates"
    );
    rig.assert_private_stays_private().await;
    rig.close().await;
}

/// The budget owner refuses the first step's extension after routing approved: the account and
/// level are already durable, the run pauses on the owner's question, and nothing is sent.
#[tokio::test]
async fn a_refused_first_extension_pauses_after_the_durable_freeze_without_sending() {
    if !run_catalog_drift_child(
        "saved_admission::a_refused_first_extension_pauses_after_the_durable_freeze_without_sending",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-refused-extension").await;
    rig.refused_fresh(None).await;
    rig.save_admission(false, |_| {}).await;
    let (pause_seq, _) = rig.latest_pause().await;
    rig.owner.refuse_steps.store(true, SeqCst);
    rig.routing.answer(approved(
        OPENAI_ALIAS_KEY,
        "standard",
        Some(limits(64, 50_000)),
    ));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().paused, Some(PauseReason::SpendLimit));
    assert_eq!(
        resumed_batch(&rig.records().await, pause_seq),
        ["config_refrozen", "auth_refrozen", "resumed"]
    );
    let (_, pause) = rig.latest_pause().await;
    assert_eq!(
        pause.spend_limit.unwrap().question,
        SpendLimitQuestion::BudgetOwner
    );
    assert!(pause.routing_admission.is_none());
    assert!(rig.http.requests.lock().unwrap().is_empty());
    let verdicts = rig.owner.verdicts.lock().unwrap().clone();
    let step = verdicts.last().unwrap();
    assert_eq!(step.request_id, format!("{RUN}:step-1"));
    assert_eq!(step.hold_id.as_deref(), Some(HOLD));
    rig.close().await;
}

/// A resume that can't be made durable sends nothing; the run stays on its saved pause and the
/// next recheck goes through.
#[tokio::test]
async fn a_resume_that_cannot_be_made_durable_never_sends() {
    if !run_catalog_drift_child("saved_admission::a_resume_that_cannot_be_made_durable_never_sends")
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-failed-resume").await;
    rig.refused_fresh(None).await;
    rig.save_admission(false, |_| {}).await;
    rig.routing.answer(approved(
        OPENAI_ALIAS_KEY,
        "standard",
        Some(limits(64, 50_000)),
    ));
    let end = rig
        .run(StoreRunMode::RecheckSpendLimit, None, Stop::Never, true)
        .await;
    assert!(end.result.is_err(), "the run stops at the refused write");
    assert!(
        rig.http.requests.lock().unwrap().is_empty(),
        "nothing is sent"
    );
    // A writer whose write failed is poisoned; the store actor loads the session again.
    let backend: &'static MemoryBackend = rig.session.backend();
    rig.session = Session::load(
        backend,
        broca_session_store::backend::SessionAddr("0123456789abcdef".into()),
        &broca_session_store::head::SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "session".into(),
        },
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let (pause_seq, _) = rig.latest_pause().await;
    let after: Vec<String> = rig
        .records()
        .await
        .iter()
        .filter(|(seq, record)| *seq > pause_seq && !matches!(record, Record::WriterOpened(_)))
        .map(|(seq, record)| format!("{seq}: {record:?}"))
        .collect();
    assert!(
        after.is_empty(),
        "only the reload's writer record follows the pause: {after:#?}"
    );
    assert!(rig.latest_pause().await.1.routing_admission.is_some());
    assert_eq!(
        rig.records()
            .await
            .iter()
            .filter(|(_, record)| matches!(record, Record::Resumed(_)))
            .count(),
        0,
        "no resume was recorded"
    );

    rig.routing.answer(approved(
        OPENAI_ALIAS_KEY,
        "standard",
        Some(limits(64, 50_000)),
    ));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    rig.close().await;
}

/// A resumed turn and one that waits for a saved reset end through the same helper. The earlier
/// approval may still pay for a request then, so their reservation isn't given back.
#[tokio::test]
async fn a_changed_placement_disputes_the_reservation_of_a_resumed_turn() {
    let rig = Rig::start("disputed-placement").await;
    assert!(!rig.budget.disputed());
    let ended = crate::executor::settled_run::placement_changed(Some(&rig.budget));
    assert!(rig.budget.disputed());
    assert_eq!(
        ended.cause.as_deref(),
        Some(broca_protocol::error::SPENDING_PLACEMENT_CHANGED)
    );
    rig.close().await;
}

#[tokio::test]
async fn spending_placement_changed_ends_the_saved_pause_after_restart() {
    if !run_catalog_drift_child(
        "saved_admission::spending_placement_changed_ends_the_saved_pause_after_restart",
    ) {
        return;
    }
    use broca_session_store::{backend::SessionAddr, keys::DeploymentKey};
    let _catalog = install_queued_ultrafast_catalog();
    for (encrypted, restart) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut rig = Rig::start("saved-placement").await;
        rig.session.close().await.unwrap();
        rig.session = store_session_with_encryption(encrypted).await;
        rig.refused_fresh(None).await;
        let (pause_seq, _) = rig.latest_pause().await;
        if restart {
            let triple = rig.session.head().triple.clone();
            let backend = *rig.session.backend();
            rig.session.close().await.unwrap();
            rig.session = Session::load(
                backend,
                SessionAddr("0123456789abcdef".into()),
                &triple,
                &DeploymentKey::new(1, &[7; 32]),
            )
            .await
            .unwrap();
            rig.restart_executor().await;
            rig.budget = Arc::new(RunBudget::new(
                rig.owner.clone(),
                drift_request(&rig.root).session,
            ));
        }
        rig.routing.answer(Ok(Err(serde_json::to_vec(&json!({"code":"account_unservable", "detail":{"reason":"spending_placement_changed", "reset_at_ms":NOW + 1000}})).unwrap())));
        let finished = rig.recheck(None).await.result.unwrap();
        assert_eq!(finished.reason, RunFinishReason::Error);
        assert!(finished.paused.is_none());
        let asked = rig.routing.asked();
        assert_eq!(asked.len(), 2);
        assert_eq!(asked[0], asked[1]);
        assert!(rig.budget.disputed());
        assert!(rig.http.requests.lock().unwrap().is_empty());
        assert!(rig.owner.verdicts.lock().unwrap().is_empty());
        assert!(rig.owner.released.lock().unwrap().is_empty());
        let records = rig.records().await;
        let after: Vec<_> = records
            .iter()
            .filter(|(seq, _)| *seq > pause_seq)
            .map(|(_, r)| r)
            .collect();
        let end = match after.as_slice() {
            [Record::RunEnd(end)] if !restart => end,
            [Record::WriterOpened(_), Record::RunEnd(end)] if restart => end,
            _ => panic!("expected only a terminal record after opening the writer, got {after:?}"),
        };
        let error = end.error.as_ref().unwrap().parse();
        assert_eq!(error["provider_code"], "account_selection_final");
        assert_eq!(error["cause"], "spending_placement_changed");
        assert_eq!(error["class"], "permanent");
        assert!(error.get("retry_after_secs").is_none());
        let reader = broca_module::store_status::Reader {
            labels: Default::default(),
            parts: &rig.parts,
            live: false,
            settled: None,
            session_name: "saved-placement",
            live_step: None,
        };
        let id = broca_protocol::RunId(RUN.into());
        let status = json!(reader.run_status_reply(&rig.session, &id).await.unwrap());
        let result = json!(reader.run_result(&rig.session, &id).await.unwrap());
        let head = json!(
            broca_module::store_head::build(&rig.session, &rig.parts, false)
                .await
                .unwrap()
                .reply
        );
        for read in [&status["error"], &result["error"], &head["last_run_error"]] {
            assert_eq!(read["cause"], error["cause"], "{read}");
            assert_eq!(read["provider_code"], error["provider_code"]);
        }
        rig.close().await;
    }
}

/// Other unusable answers keep the run waiting on the same pause: an outage, a malformed reply,
/// a refusal, an account the saved request never offered, one it offered that the vault no
/// longer lists, an unknown level, an approval with invalid limits or hold, one for another
/// admission or provider, a repeated spending refusal (which refreshes the live detail), and a
/// sign-in the vault can't serve. None adds a record or sends a request, and the following
/// approval goes through.
#[tokio::test]
async fn failed_rechecks_keep_waiting_on_the_saved_pause_and_a_later_approval_runs() {
    if !run_catalog_drift_child(
        "saved_admission::failed_rechecks_keep_waiting_on_the_saved_pause_and_a_later_approval_runs",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-failures").await;
    rig.refused_fresh(None).await;
    // The refused request also offered a key the vault has since stopped listing.
    rig.save_admission(false, |envelope| {
        envelope["params"]["candidates"]["accounts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"account_id": REMOVED_KEY, "credential_id": REMOVED_KEY}));
    })
    .await;
    let (_, pause) = rig.latest_pause().await;
    let evidence = Record::Pause(pause).encode_body();
    let malformed: RoutingReply = Ok(Ok(b"not json".to_vec()));
    let refused: RoutingReply = Ok(Err(
        br#"{"code":"no_eligible_account","message":"no eligible account"}"#.to_vec(),
    ));
    let unknown_level = approved(OPENAI_ALIAS_KEY, "turbo", None);
    let mut invalid_limits = approval(OPENAI_ALIAS_KEY, "standard", None);
    invalid_limits["limits"] = json!({"output_tokens": "many"});
    let mut invalid_hold = approval(OPENAI_ALIAS_KEY, "standard", None);
    invalid_hold["budget_hold"] = json!({"hold_id": 5});
    let mut other_admission = approval(OPENAI_ALIAS_KEY, "standard", None);
    other_admission["admission"]["id"] = json!("another-run");
    let mut other_provider = approval(OPENAI_ALIAS_KEY, "standard", None);
    other_provider["account"]["provider"] = json!("openai");
    for (label, reply) in [
        ("outage", Err("routing is down".to_owned())),
        ("malformed", malformed),
        ("refusal", refused),
        (
            "unoffered account",
            approved("apikey:openai:other", "standard", None),
        ),
        ("no longer listed", approved(REMOVED_KEY, "standard", None)),
        ("unknown level", unknown_level),
        ("invalid limits", reply(invalid_limits)),
        ("invalid hold", reply(invalid_hold)),
        ("another admission", reply(other_admission)),
        ("another provider", reply(other_provider)),
        ("spending refusal", spend_refusal(25)),
    ] {
        rig.routing.answer(reply);
        let end = rig.recheck(None).await;
        rig.assert_still_waiting(end, label).await;
    }
    let latest = serde_json::to_value(rig.budget.latest().unwrap()).unwrap();
    assert_eq!(
        latest["limit"]["spent_nanos"], 25,
        "a repeated refusal refreshes live detail"
    );

    rig.vault.record.lock().unwrap().credential_replies.insert(
        OPENAI_ALIAS_KEY.into(),
        [json!({"result": {"error": {"class": "permanent", "code": "needs_reauth"}}})].into(),
    );
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    rig.assert_still_waiting(end, "sign-in failure").await;
    assert!(rig.budget.has_hold(), "routing's hold is kept for release");
    rig.vault.record.lock().unwrap().credential_replies.clear();

    let (_, pause) = rig.latest_pause().await;
    assert_eq!(
        Record::Pause(pause).encode_body(),
        evidence,
        "the first evidence is unchanged"
    );
    assert_eq!(rig.routing.asked().len(), 13);
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    rig.close().await;
}

/// A previous account move can make a later restart ask routing again. On the same
/// account its answer does not create another switch, even if it includes new limits.
#[tokio::test]
async fn reapproval_on_the_same_account_preserves_the_moved_runs_limits() {
    if !run_catalog_drift_child(
        "saved_admission::reapproval_on_the_same_account_preserves_the_moved_runs_limits",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("same-account-limit").await;
    rig.refused_fresh(None).await;
    let config = rig.run_config().await;
    assert_eq!(config.frozen_render_config["max_output_tokens"], 100);
    rig.session.append(&[Record::AuthRefrozen(broca_session_store::record::AuthRefrozen{
        run_id:RUN.into(),ts_ms:Some(NOW),auth_selection:json!({"credential_id":OPENAI_ALIAS_KEY,"resolved_credential_id":OPENAI_ALIAS_KEY,"account_ref":OPENAI_ALIAS_KEY,"auth_method":"apikey"}),
        replaces: None,
    })],true).await.unwrap();
    rig.save_admission(false, |_| {}).await;
    rig.routing.answer(approved(
        OPENAI_ALIAS_KEY,
        "ultrafast",
        Some(limits(64, 50_000)),
    ));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let after = rig.run_config().await;
    assert_eq!(after.frozen_render_config["max_output_tokens"], 100);
    assert_eq!(after.context_limit, config.context_limit);
    {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(max_tokens(&body(&requests[0])), Some(100));
    }
    rig.close().await;
}

#[tokio::test]
async fn an_explicit_saved_speed_must_match_the_frozen_question_before_replay() {
    if !run_catalog_drift_child(
        "saved_admission::an_explicit_saved_speed_must_match_the_frozen_question_before_replay",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for speed in ["standard", "fast"] {
        let mut rig = Rig::start("saved-speed").await;
        rig.refused_fresh(None).await;
        assert_eq!(rig.routing.asked()[0].1["service_tier"], "ultrafast");
        assert_eq!(
            rig.run_config().await.frozen_render_config["service_tier"],
            "ultrafast"
        );
        rig.save_admission(false, |envelope| {
            envelope["params"]["service_tier"] = json!(speed);
        })
        .await;
        rig.restart_executor().await;
        rig.routing
            .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
        let end = rig.recheck(None).await;
        assert!(
            rig.http.requests.lock().unwrap().is_empty(),
            "{speed}: no model request"
        );
        assert_eq!(
            rig.routing.asked().len(),
            1,
            "{speed}: no new approval request"
        );
        assert!(rig.owner.verdicts.lock().unwrap().is_empty());
        assert!(rig.vault.scoped_reads().is_empty());
        rig.assert_still_waiting(end, speed).await;
        rig.close().await;
    }
}

#[tokio::test]
async fn the_saved_admission_cannot_drop_or_replace_the_runs_decision() {
    if !run_catalog_drift_child(
        "saved_admission::the_saved_admission_cannot_drop_or_replace_the_runs_decision",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (fixed, replacement) in [
        (true, None),
        (true, Some("another")),
        (false, Some("added")),
    ] {
        let mut rig = Rig::start("saved-decision").await;
        rig.fixed_decision = fixed;
        rig.refused_fresh(None).await;
        let start = rig
            .session
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap();
        assert_eq!(
            start.route_decision_id.as_deref(),
            fixed.then_some("approved-decision")
        );
        rig.save_admission(false, |envelope| {
            let params = envelope["params"].as_object_mut().unwrap();
            params.remove("decision_id");
            if let Some(id) = replacement {
                params.insert("decision_id".into(), json!(id));
            }
        })
        .await;
        rig.routing
            .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
        let end = rig.recheck(None).await;
        assert_eq!(
            rig.routing.asked().len(),
            1,
            "no replay with a different decision"
        );
        rig.assert_still_waiting(end, "changed decision").await;
        assert!(!rig.budget.has_hold());
        rig.close().await;
    }
}

#[tokio::test]
async fn decision_accounts_only_spend_recheck_waits_for_a_current_matching_grant() {
    if !run_catalog_drift_child(
        "saved_admission::decision_accounts_only_spend_recheck_waits_for_a_current_matching_grant",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("decision-spend-approval").await;
    rig.fixed_decision = true;
    rig.refused_fresh(None).await;
    let asked = rig.routing.asked();
    assert_eq!(asked[0].1["service_tier"], "ultrafast");
    let own = approval(OPENAI_ALIAS_KEY, "ultrafast", None);
    let mut other_run = own.clone();
    other_run["admission"]["id"] = json!("another-run");
    let mut other_decision = own.clone();
    other_decision["reason"]["decision_id"] = json!("another-decision");
    let mut expired = own.clone();
    expired["pin"]["admission_valid_until_ms"] = json!(1);
    for (label, answer) in [
        ("unavailable", Err("routing is down".into())),
        ("unreadable", Ok(Ok(b"not a routing reply".to_vec()))),
        ("other-run", reply(other_run)),
        ("other-decision", reply(other_decision)),
        ("expired", reply(expired)),
    ] {
        rig.routing.answer(answer);
        let end = rig.recheck(None).await;
        rig.assert_still_waiting(end, label).await;
    }
    rig.routing.answer(reply(own));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    assert!(rig
        .routing
        .asked()
        .iter()
        .all(|request| request == &asked[0]));
    rig.close().await;
}

#[tokio::test]
async fn replay_conflict_does_not_forward_or_log_the_saved_request() {
    if !run_catalog_drift_child(
        "saved_admission::replay_conflict_does_not_forward_or_log_the_saved_request",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-conflict").await;
    rig.pool = Some(PRIVATE.into());
    rig.refused_fresh(None).await;
    let sent = rig.routing.asked()[0].1.clone();
    assert_eq!(sent["pool"], PRIVATE);
    let key = sent["conversation_key"].as_str().unwrap();
    assert!(!key.is_empty());
    rig.routing.answer(Ok(Err(serde_json::to_vec(&json!({
        "code":"admission_conflict", "message":PRIVATE, "detail":{"echo":key, "params":sent}
    }))
    .unwrap())));
    let (end, events) = broca_test_support::capture_logs(rig.recheck(None)).await;
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1].1, sent);
    assert!(events.iter().any(|e| e
        .fields
        .get("code")
        .is_some_and(|code| code == "admission_conflict")));
    let observed = format!("{events:?} {:?} {:?}", end.result, rig.public);
    assert!(!observed.contains(PRIVATE) && !observed.contains(key));
    assert_eq!(
        end.result.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    rig.assert_still_waiting(end, "conflicting admission").await;
    rig.close().await;
}

#[tokio::test]
async fn malformed_recheck_detail_cannot_reach_the_actor_error_log() {
    if !run_catalog_drift_child(
        "saved_admission::malformed_recheck_detail_cannot_reach_the_actor_error_log",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-log").await;
    rig.refused_fresh(None).await;
    let saved = rig.save_admission(false, |_| {}).await;
    rig.routing.answer(Ok(Err(serde_json::to_vec(&json!({
        "code": "spend_limit_reached", "message": PRIVATE, "detail": {"params": saved}
    }))
    .unwrap())));
    let (end, events) = broca_test_support::capture_logs(rig.recheck(None)).await;
    let warnings: Vec<_> = events
        .iter()
        .filter(|event| {
            event.level == tracing::Level::WARN
                && event.message() == "routing returned invalid spending limit details"
        })
        .collect();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].fields["admission_id"], RUN);
    assert!(!format!("{events:?}").contains(PRIVATE));
    assert!(
        !format!("{:?}", end.result.as_ref().err()).contains(PRIVATE),
        "the actor would log the private request as part of the admission error"
    );
    assert_eq!(
        end.result.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    rig.assert_still_waiting(end, "malformed detail").await;
    assert_eq!(rig.routing.asked().len(), 2);
    rig.close().await;
}

#[tokio::test]
async fn an_approval_uses_the_listing_at_reply_time() {
    if !run_catalog_drift_child("saved_admission::an_approval_uses_the_listing_at_reply_time") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("changed-listing").await;
    rig.refused_fresh(None).await;
    rig.save_admission(false, |_| {}).await;
    let cache = rig.executor.vault.as_ref().unwrap().listing.clone();
    assert_eq!(cache.get().unwrap().0.credentials.len(), 1);
    *rig.routing.remove_logins_before_reply.lock().unwrap() = Some(cache.clone());
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    assert_eq!(rig.routing.asked().len(), 2);
    assert!(cache.get().unwrap().0.credentials.is_empty());
    rig.assert_still_waiting(end, "login removed while awaiting approval")
        .await;
    assert!(rig.budget.has_hold());
    rig.close().await;
}

#[tokio::test]
async fn cancelling_releases_only_a_hold_for_an_originally_offered_login() {
    if !run_catalog_drift_child(
        "saved_admission::cancelling_releases_only_a_hold_for_an_originally_offered_login",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for offered in [false, true] {
        let mut rig = Rig::start("removed-account-release").await;
        rig.refused_fresh(None).await;
        rig.save_admission(false, |envelope| {
            if offered {
                envelope["params"]["candidates"]["accounts"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"account_id":REMOVED_KEY,"credential_id":REMOVED_KEY}));
            }
        })
        .await;
        rig.routing.answer(approved(REMOVED_KEY, "standard", None));
        let end = rig.recheck(None).await;
        rig.assert_still_waiting(end, "removed login").await;
        let end = rig
            .run(
                StoreRunMode::RecheckSpendLimit,
                None,
                Stop::BeforeStart,
                false,
            )
            .await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Cancelled);
        assert_eq!(rig.routing.asked().len(), 2);
        assert!(rig.http.requests.lock().unwrap().is_empty());
        rig.budget.release(RUN, || async { Ok(None) }).await;
        let expected = if offered { vec![HOLD] } else { vec![] };
        assert_eq!(*rig.owner.released.lock().unwrap(), expected);
        rig.close().await;
    }
}

/// A failed recheck that learned routing's hold, then a cancellation: the run ends cancelled with
/// nothing sent, and the hold it learned is the one released.
#[tokio::test]
async fn a_cancelled_saved_admission_releases_the_hold_its_failed_recheck_learned() {
    if !run_catalog_drift_child(
        "saved_admission::a_cancelled_saved_admission_releases_the_hold_its_failed_recheck_learned",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-cancel").await;
    rig.refused_fresh(None).await;
    rig.save_admission(false, |_| {}).await;
    rig.vault.record.lock().unwrap().credential_replies.insert(
        OPENAI_ALIAS_KEY.into(),
        [json!({"result": {"error": {"class": "permanent", "code": "needs_reauth"}}})].into(),
    );
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    rig.assert_still_waiting(end, "sign-in failure").await;
    let end = rig
        .run(
            StoreRunMode::RecheckSpendLimit,
            None,
            Stop::BeforeStart,
            false,
        )
        .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Cancelled);
    assert!(rig.http.requests.lock().unwrap().is_empty());
    assert_eq!(
        rig.routing.asked().len(),
        2,
        "a cancellation asks routing nothing"
    );
    rig.budget.release(RUN, || async { Ok(None) }).await;
    assert_eq!(*rig.owner.released.lock().unwrap(), [HOLD]);
    rig.close().await;
}

/// Without a saved request the recheck reconstructs its question as before and never runs on
/// it; an earlier pause's saved request is never used once a later pause saved none; and saved
/// evidence that can't be validated is never sent at all.
#[tokio::test]
async fn only_the_latest_pause_decides_and_invalid_evidence_never_reaches_routing() {
    if !run_catalog_drift_child(
        "saved_admission::only_the_latest_pause_decides_and_invalid_evidence_never_reaches_routing",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-legacy").await;
    rig.refused_fresh(None).await;
    rig.legacy_pause().await;
    let records = rig.records().await.len();
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().paused, Some(PauseReason::SpendLimit));
    let asked = rig.routing.asked();
    assert_eq!(
        asked.len(),
        2,
        "a legacy pause still asks its reconstructed question"
    );
    assert_ne!(asked[1].1["conversation_key"], SAVED_KEY);
    assert_eq!(
        rig.records().await.len(),
        records,
        "and is never backfilled or resumed"
    );
    assert!(rig.http.requests.lock().unwrap().is_empty());

    // An earlier saved request, then a later pause with none: the later one decides.
    rig.save_admission(false, |_| {}).await;
    let (_, mut later) = rig.latest_pause().await;
    later.routing_admission = None;
    rig.session
        .append(&[Record::Pause(later)], true)
        .await
        .unwrap();
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().paused, Some(PauseReason::SpendLimit));
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 3);
    assert_ne!(asked[2].1["conversation_key"], SAVED_KEY);
    assert!(rig.http.requests.lock().unwrap().is_empty());

    // Well-formed evidence naming a base wire model for a run that froze no wire mode.
    let reads = rig.vault.scoped_reads().len();
    rig.save_admission(true, |envelope| {
        envelope["base_wire_model_id"] = json!("test-base");
    })
    .await;
    let end = rig.recheck(None).await;
    rig.assert_still_waiting(end, "invalid evidence").await;
    assert_eq!(
        rig.routing.asked().len(),
        3,
        "invalid evidence never reaches routing"
    );
    assert_eq!(rig.vault.scoped_reads().len(), reads);
    rig.close().await;
}

/// Routing approves Fast for a run that froze Ultrafast. The run reads what Fast needs only from
/// the list it was frozen under: it keeps waiting while another list is loaded, although that one
/// prices Fast too, and runs at Fast once its own list is back.
#[tokio::test]
async fn an_approved_lower_level_is_read_only_from_the_runs_own_list() {
    if !run_catalog_drift_child(
        "saved_admission::an_approved_lower_level_is_read_only_from_the_runs_own_list",
    ) {
        return;
    }
    let _own = install_tier_catalog_under(false, Some("list-a"));
    let mut rig = Rig::start("saved-admission-list").await;
    rig.refused_fresh(None).await;
    assert_eq!(rig.run_config().await.trust_id.as_deref(), Some("list-a"));

    let _other = install_tier_catalog_under(false, Some("list-b"));
    rig.routing.answer(approved(OPENAI_ALIAS_KEY, "fast", None));
    let end = rig.recheck(None).await;
    rig.assert_still_waiting(end, "another list").await;
    assert_eq!(rig.routing.asked().len(), 2, "routing approved the level");

    let _own = install_tier_catalog_under(false, Some("list-a"));
    rig.routing.answer(approved(OPENAI_ALIAS_KEY, "fast", None));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let sent = body(&rig.http.requests.lock().unwrap()[0]);
    assert_eq!(sent["service_tier"], "priority");
    assert_eq!(rig.run_config().await.trust_id.as_deref(), Some("list-a"));
    rig.close().await;
}

/// The recheck finds the run's own list, and another one replaces it while routing decides. The
/// lower level is still applied from the run's own list, the one the recheck began with.
#[tokio::test]
async fn a_list_replaced_during_a_recheck_leaves_the_runs_own_list_to_it() {
    if !run_catalog_drift_child(
        "saved_admission::a_list_replaced_during_a_recheck_leaves_the_runs_own_list_to_it",
    ) {
        return;
    }
    let _own = install_tier_catalog_under(false, Some("list-a"));
    let mut rig = Rig::start("saved-admission-replaced").await;
    rig.refused_fresh(None).await;

    let other = tier_catalog_under(false, Some("list-b"), |_| {});
    *rig.routing.replace_list_before_reply.lock().unwrap() = Some(other);
    rig.routing.answer(approved(OPENAI_ALIAS_KEY, "fast", None));
    let end = rig.recheck(None).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let loaded = broca_catalog::catalog().unwrap();
    assert_eq!(loaded.trust_id(), Some("list-b"));
    let sent = body(&rig.http.requests.lock().unwrap()[0]);
    assert_eq!(sent["service_tier"], "priority");
    let config = rig.run_config().await;
    assert_eq!(config.trust_id.as_deref(), Some("list-a"));
    assert_eq!(config.frozen_render_config["service_tier_applied"], "fast");
    rig.close().await;
}

/// A recheck uses the run's own route, including after a restart or an epoch refresh for
/// the same owner and scope reference. A missing, changed or stale scope, or a scope
/// without its own route, never reaches routing.
#[tokio::test]
async fn a_scoped_recheck_asks_only_over_its_own_scope() {
    if !run_catalog_drift_child("saved_admission::a_scoped_recheck_asks_only_over_its_own_scope") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("saved-admission-scoped").await;
    rig.routing.scoped.store(true, SeqCst);
    rig.refused_fresh(Some(scope("head", 7))).await;
    assert_eq!(rig.routing.asked()[0].0, Some(scope("head", 7)));
    rig.save_admission(false, |_| {}).await;
    for (label, current, routed) in [
        ("missing", None, true),
        ("another ref", Some(scope("worker", 7)), true),
        ("an older epoch", Some(scope("head", 6)), true),
        ("no scoped route", Some(scope("head", 7)), false),
    ] {
        rig.routing.scoped.store(routed, SeqCst);
        let end = rig.recheck(current).await;
        rig.assert_still_waiting(end, label).await;
        assert_eq!(rig.routing.asked().len(), 1, "{label}");
    }
    rig.routing.scoped.store(true, SeqCst);

    rig.restart_executor().await;
    rig.routing.answer(spend_refusal(20));
    let end = rig.recheck(Some(scope("head", 8))).await;
    rig.assert_still_waiting(end, "cold, still refused").await;
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "standard", None));
    let end = rig.recheck(Some(scope("head", 8))).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 3);
    for (route, _) in &asked[1..] {
        assert_eq!(
            route.as_ref(),
            Some(&scope("head", 8)),
            "the refreshed epoch's route"
        );
    }
    assert_eq!(asked[1].1, asked[2].1, "the same saved request each time");
    rig.close().await;
}

impl Rig {
    async fn run_config(&self) -> broca_records::record::RunConfig {
        let run = self.session.operations.run.clone().expect("a run");
        broca_session_loop::run::run_config_of_run(&run, &self.parts).unwrap()
    }

    /// Nothing the caller saw, nothing exported, and no other record shows the saved request.
    async fn assert_private_stays_private(&self) {
        for text in &self.public {
            assert!(!text.contains(PRIVATE), "public output: {text}");
        }
        let records = self.records().await;
        assert!(
            !format!("{records:?}").contains(PRIVATE),
            "record debug output"
        );
        let bind = self.request(None).session;
        let (inputs, _) =
            broca_session_loop::billing::run_billing_inputs(&self.session, RUN, &bind, &self.parts)
                .await
                .unwrap();
        let segments = broca_core::billing::compute_segments_for_run(
            &inputs,
            &broca_protocol::RunId(RUN.into()),
            "instance",
        );
        // The paused span before the account was chosen bills nothing; every segment that
        // carries usage is attributed to the selected credential.
        let used: Vec<Value> = segments
            .iter()
            .map(|segment| serde_json::to_value(segment).unwrap())
            .filter(|segment| segment["usage"] != json!({}))
            .collect();
        assert_eq!(
            used.len(),
            1,
            "{}",
            serde_json::to_string(&segments).unwrap()
        );
        let segment = &used[0];
        assert!(segment.get("charge_basis").is_none(), "{segment}");
        assert_eq!(segment["resolved_credential_id"], OPENAI_ALIAS_KEY);
        assert_eq!(segment["provider"], "openai");
        assert_eq!(segment["model"], MODEL);
        let exported = serde_json::to_string(&segments).unwrap();
        assert!(!exported.contains(PRIVATE) && !exported.contains("saved-view"));
    }
}

/// An older broca left the level out of its request to a router that took no tier, so its pause
/// saved a request that names none, yet the run froze Ultrafast. Rechecked against a router that now takes tiers, the saved
/// request is sent unchanged, and the first send's bytes follow what routing approved for it:
/// Standard, whether the answer names Standard or omits its level. A faster answer is refused.
/// With a decision id, the answer must name the level the run froze, and only that runs.
#[tokio::test]
async fn a_tierless_saved_request_runs_at_standard_unless_its_decision_fixed_the_frozen_level() {
    if !run_catalog_drift_child(
        "saved_admission::a_tierless_saved_request_runs_at_standard_unless_its_decision_fixed_the_frozen_level",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    /// The one case whose saved request names its level, as every current one does.
    const NAMED: &str = "decision naming its level";
    let without_level = || {
        let mut approval = approval(OPENAI_ALIAS_KEY, "standard", None);
        approval
            .as_object_mut()
            .unwrap()
            .remove("service_tier_chosen");
        reply(approval)
    };
    for (label, decision, answers, sent_tier) in [
        (
            "explicit standard",
            false,
            vec![approved(OPENAI_ALIAS_KEY, "standard", None)],
            "default",
        ),
        ("omitted level", false, vec![without_level()], "default"),
        (
            "faster answers first",
            false,
            vec![
                approved(OPENAI_ALIAS_KEY, "fast", None),
                approved(OPENAI_ALIAS_KEY, "ultrafast", None),
                approved(OPENAI_ALIAS_KEY, "standard", None),
            ],
            "default",
        ),
        (
            "decision",
            true,
            vec![
                approved(OPENAI_ALIAS_KEY, "standard", None),
                without_level(),
                approved(OPENAI_ALIAS_KEY, "fast", None),
                approved(OPENAI_ALIAS_KEY, "ultrafast", None),
            ],
            "ultrafast",
        ),
        (
            NAMED,
            true,
            vec![
                approved(OPENAI_ALIAS_KEY, "fast", None),
                approved(OPENAI_ALIAS_KEY, "standard", None),
                approved(OPENAI_ALIAS_KEY, "ultrafast", None),
            ],
            "ultrafast",
        ),
    ] {
        let mut rig = Rig::start(&format!(
            "saved-admission-tierless-{}",
            label.replace(' ', "-")
        ))
        .await;
        rig.fixed_decision = decision;
        rig.refused_fresh(None).await;
        let mut refused = rig.routing.asked()[0].1.clone();
        assert_eq!(refused["service_tier"], "ultrafast", "{label}");
        if label != NAMED {
            refused.as_object_mut().unwrap().remove("service_tier");
        }
        assert_eq!(
            rig.run_config().await.frozen_render_config["service_tier"],
            "ultrafast"
        );
        let saved = rig
            .save_admission(false, |envelope| {
                envelope["params"] = refused.clone();
                assert_eq!(
                    refused["decision_id"].as_str(),
                    decision.then_some("approved-decision")
                );
            })
            .await;
        let frozen = rig.run_config().await.frozen_render_config;
        let last = answers.len() - 1;
        for (index, answer) in answers.into_iter().enumerate() {
            rig.routing.answer(answer);
            let end = rig.recheck(None).await;
            if index < last {
                rig.assert_still_waiting(end, label).await;
                assert_eq!(
                    rig.run_config().await.frozen_render_config,
                    frozen,
                    "{label}: a refused answer leaves the frozen render alone"
                );
                continue;
            }
            assert_eq!(
                end.result.unwrap().reason,
                RunFinishReason::Completed,
                "{label}"
            );
        }
        for (_, asked) in &rig.routing.asked()[1..] {
            assert_eq!(
                *asked, saved,
                "{label}: the saved request is sent unchanged"
            );
        }
        {
            let requests = rig.http.requests.lock().unwrap();
            assert_eq!(requests.len(), 1, "{label}: one send");
            assert_eq!(body(&requests[0])["service_tier"], sent_tier, "{label}");
        }
        assert_eq!(
            rig.run_config().await.frozen_render_config["service_tier"],
            sent_tier,
            "{label}"
        );
        rig.close().await;
    }
}

#[path = "saved_admission_recorded_tests.rs"]
mod recorded;

#[path = "saved_admission_marked_tests.rs"]
mod marked;
#[path = "saved_admission_tests/model_asked.rs"]
mod model_asked;
#[cfg(feature = "test-hooks")]
#[path = "saved_admission_tests/model_plan.rs"]
mod model_plan;
#[cfg(feature = "test-clock")]
#[path = "saved_admission_tests/model_return.rs"]
mod model_return;
#[path = "saved_admission_tests/run_approval.rs"]
mod run_approval;
