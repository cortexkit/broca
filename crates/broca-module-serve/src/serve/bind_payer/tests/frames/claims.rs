use std::sync::atomic::{AtomicUsize, Ordering};

use broca_core::{OutputEvent, Provider, StubProvider, StubToolPlane};
use broca_module::actor::{SendKey, SendOutcome};
use broca_module::executor::{RunKind, StoreRunEnd, StoreRunJob, StoreRunMode};
use broca_module::session_cmd::ActorSend;
use broca_protocol::spend_budget::{Kind, Verdict, VerdictRequest};
use broca_protocol::{
    AssistantMessage, CallOptions, ContentBlock, Delivery, FinishReason, MessageId,
    NormalizedEvent, ProviderControl, RunId, SendScope, StepId, SubmissionRequest, Usage,
};
use broca_session_loop::shared::{PayerClaim, PayerHandle, PayerRefusal};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, PayerObservationSource, Question};

use super::*;

#[path = "../../../../../tests/common/store_exec.rs"]
pub(super) mod store_exec;

const RUN: &str = "fixture-live-run";

struct Model {
    provider: StubProvider,
    held: TestPause,
}

impl Model {
    fn new() -> Self {
        Self {
            provider: StubProvider::new(vec![vec![
                NormalizedEvent::Control(ProviderControl::AssistantMessage {
                    message: AssistantMessage {
                        message_id: MessageId("fixture-assistant".into()),
                        content: vec![ContentBlock::Text {
                            text: "synthetic reply".into(),
                        }],
                    },
                }),
                NormalizedEvent::Control(ProviderControl::Finished {
                    usage: Usage::default(),
                    finish_reason: FinishReason::Stop,
                    retries_used: 0,
                }),
            ]]),
            held: TestPause::default(),
        }
    }
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(
        &self,
        step_id: StepId,
        opts: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        let response = self.provider.step(step_id, opts).await;
        self.held.wait().await;
        response
    }
}

#[derive(Default)]
pub(super) struct Spending(pub(super) AtomicUsize, Option<ScopeStamp>, AtomicUsize);

impl Spending {
    pub(super) fn with_stamp(stamp: ScopeStamp) -> Self {
        Self(AtomicUsize::new(0), Some(stamp), AtomicUsize::new(0))
    }

    pub(super) fn payer_observations(&self) -> usize {
        self.2.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Spending {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<broca_core::payer_observation::PayerObservation> {
        self.2.fetch_add(1, Ordering::SeqCst);
        self.1.as_ref().map(|stamp| {
            broca_subc::subc_plane::observe_owner_bind_payer(scope, Some(stamp), true, deadline)
        })
    }

    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &LineageKey,
        _: Option<&SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        request.validate().unwrap();
        self.0.fetch_add(1, Ordering::SeqCst);
        BudgetReply::answer(Verdict::allow())
    }

    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        self.0.fetch_add(1, Ordering::SeqCst);
        true
    }
}

struct Executor {
    model: Model,
    spending: Arc<Spending>,
    payer: tokio::sync::mpsc::UnboundedSender<PayerHandle>,
}

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.spending.clone())
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        assert_eq!(job.mode, StoreRunMode::Fresh);
        job.writer.arm_payer_lane().await.unwrap();
        self.payer
            .send(
                job.writer
                    .payer_handle(
                        triple(&job.req.session),
                        stored_scope(),
                        job.req.run_id.0.clone(),
                    )
                    .unwrap(),
            )
            .unwrap();
        store_exec::run_on_store(job, &out, &self.model, &StubToolPlane::new(), None).await
    }
}

struct Describe(Arc<broca_subc::ModuleScopeDescriber>);

impl PayerObservationSource for Describe {
    async fn observe(
        &self,
        frozen: &SessionScope,
        deadline: Instant,
    ) -> broca_core::payer_observation::PayerObservation {
        broca_subc::subc_plane::describe_payer(self.0.as_ref(), frozen, true, deadline).await
    }
}

impl Peer {
    async fn prepare_claim(&mut self, payer: &PayerHandle) -> PayerClaim {
        let source = Describe(self.describer.clone());
        let deadline = Instant::now() + EVENT_HANG_GUARD + LONG_WINDOW;
        let (claim, ()) = guarded(async {
            tokio::join!(payer.prepare(&source, deadline), async {
                let request = self.recv().await;
                let corr = request.header.corr;
                expect_header(&request, FrameType::Request, 0, 0, corr);
                let incumbent = stamp("incumbent");
                assert_eq!(body(&request)["op"], "scope.describe");
                assert_eq!(body(&request)["ref"], json!(incumbent.scope_ref));
                assert_eq!(body(&request)["owner"], json!(incumbent.owner));
                self.send(frame(
                    FrameType::Response,
                    0,
                    0,
                    corr,
                    serde_json::to_vec(&json!({
                        "op": "scope.describe",
                        "status": "live",
                        "scope_epoch": incumbent.scope_epoch,
                        "daemon_incarnation": "fixture-daemon",
                        "owner_synced": true,
                        "owner_configured": true,
                        "scope": incumbent,
                    }))
                    .unwrap(),
                ))
                .await;
            })
        })
        .await;
        claim.unwrap()
    }
}

async fn start_run(rig: &Rig) -> SendOutcome {
    let presented = super::super::super::super::to_bind_scope(&stamp("incumbent"), Some(&owner()));
    let mut request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "fixture", "model_id": "model"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "synthetic control"}]}],
        "tools": [],
        "stop_when": [{"type": "step_count", "n": 1}],
    }))
    .unwrap();
    request.principal = Some(presented.scope.owner.clone());
    request.scope = SendScope::Stamped(presented);
    guarded(rig.registry.route_submission(
        &rig.key,
        ActorSend {
            opening_agent_id: None,
            run_id: Some(RunId(RUN.into())),
            request: Box::new(request),
            kind: RunKind::FreshOrResume,
            // This local control supplies the empty tool list already frozen on the session.
            key: SendKey::RunId,
            skip_materialization: false,
            delivery: Delivery::Queue,
            title: None,
            conversation_key: None,
            plan: None,
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            order: None,
            list_wait: Default::default(),
        },
    ))
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recorded_bind_lock_revokes_a_separate_live_claim_without_calling_services() {
    let (payer, mut armed) = tokio::sync::mpsc::unbounded_channel();
    let executor = Arc::new(Executor {
        model: Model::new(),
        spending: Arc::default(),
        payer,
    });
    let rig = Rig::with_executor("frame-live-claim", None, executor.clone()).await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut peer = Peer::connect(&rig, long_window()).await;

    // Count one provider call from a separate synthetic run. Ask the executor's spending stub
    // and prepare claims through real scope.describe round trips before sending any route.bind.
    let started = start_run(&rig).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    guarded(executor.model.held.reached.notified()).await;
    let payer = guarded(armed.recv()).await.unwrap();
    assert!(matches!(
        executor.spending.verdict(
            &rig.key,
            Some(&stored_scope()),
            VerdictRequest::new("fixture-budget-control", Kind::Model, 1),
            Question::Dispatch,
            Instant::now() + LONG_WINDOW,
        ).await,
        BudgetReply::Answer(answer) if matches!(*answer, Verdict::Allow { .. })
    ));
    let control = peer.prepare_claim(&payer).await;
    let held = peer.prepare_claim(&payer).await;
    assert_eq!(control.claim(), Ok(()));
    let counts = |peer: &Peer| {
        (
            executor.model.provider.calls().len(),
            executor.spending.0.load(Ordering::SeqCst),
            peer.scope_lookups,
        )
    };
    let before = counts(&peer);
    assert_eq!(before, (1, 1, 2));
    assert_eq!(rig.registry.slot_counts().runs_in_flight, 1);

    let mut cut = WalCut::arm(&rig);
    peer.bind(&rig, BIND, stamp("changed")).await;
    cut.held().await;
    peer.health(20).await;
    cut.release(Ok(()));
    acknowledged(&peer.recv().await, BIND);
    assert_eq!(rig.registry.slot_counts().runs_in_flight, 1);
    assert_eq!(held.claim(), Err(PayerRefusal::LocalFailure));
    assert_eq!(counts(&peer), before);
    peer.route_probe(BIND, true).await;

    executor.model.held.release.notify_one();
    broca_test_support::wait_until("synthetic run to finish", || async {
        let counts = rig.registry.slot_counts();
        (counts.runs_in_flight == 0)
            .then_some(())
            .ok_or("the actor still has an active run".to_owned())
    })
    .await;
    check_lock(&rig, Cipher::XChaCha20Poly1305, original).await;
    peer.finish().await;
}
