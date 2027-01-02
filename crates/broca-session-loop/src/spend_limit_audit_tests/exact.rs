use super::*;

const ISSUER: &str = "tracker";
const START: u64 = 1_000;

struct Tracker {
    priced: bool,
    must_wait: bool,
    accepts_unpriced: bool,
    extends_unpriced: bool,
    asks: Mutex<Vec<Value>>,
    answer_after_shutdown: Option<CancellationToken>,
    /// The person says no to the cost and stops the turn in the same moment.
    no_after_cancel: Option<CancellationToken>,
}

impl Tracker {
    fn unpriced(accepts: bool, extends: bool) -> Arc<Self> {
        Arc::new(Self {
            priced: false,
            must_wait: true,
            accepts_unpriced: accepts,
            extends_unpriced: extends,
            asks: Mutex::default(),
            answer_after_shutdown: None,
            no_after_cancel: None,
        })
    }

    fn asks(&self) -> Vec<Value> {
        self.asks.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn writes_spend_checks(&self) -> bool {
        true
    }

    fn must_wait_for_verdict(&self) -> bool {
        self.must_wait
    }

    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        self.priced.then_some(CostSchedule {
            input: Some(0.0),
            output: Some(1.0),
            ..Default::default()
        })
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: ISSUER.into(),
            instance: None,
            running: true,
            accepts_unpriced: self.accepts_unpriced,
            extends_unpriced: self.extends_unpriced,
            reports_limits: true,
            approves_runs: false,
            releases_unused: false,
            approves_at_placement: false,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        params: Value,
        _: RecheckGuard<'_>,
        _: Instant,
        _: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        self.asks.lock().unwrap().push(params);
        if let Some(cancel) = &self.no_after_cancel {
            cancel.cancel();
            let mut limit = limit();
            limit.reason = Some(broca_protocol::spend_budget::RefuseReason::Declined);
            SpendCheckReply::Answer(Box::new(Verdict::Refuse { limit }))
        } else if let Some(shutdown) = &self.answer_after_shutdown {
            shutdown.cancel();
            SpendCheckReply::Answer(Box::new(Verdict::allow_with_hold(HOLD, 60_000)))
        } else {
            SpendCheckReply::Unanswered
        }
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("the run should use the exact spending check")
    }

    async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
        true
    }
}

struct Chat {
    backend: MemoryBackend,
    addr: SessionAddr,
    triple: SessionTriple,
    key: DeploymentKey,
    parts: MemoryParts,
    provider: StubProvider,
    tools: StubToolPlane,
    refuse_spend_limit: bool,
    cancel: CancellationToken,
}

impl Chat {
    fn new() -> Self {
        Self {
            backend: MemoryBackend::default(),
            addr: SessionAddr("5e55105e55105e55".into()),
            triple: SessionTriple {
                project_root: "/example".into(),
                harness: "budget".into(),
                session: "session".into(),
            },
            key: DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
            parts: MemoryParts::default(),
            provider: StubProvider::new(vec![vec![
                NormalizedEvent::Control(ProviderControl::AssistantMessage {
                    message: AssistantMessage {
                        message_id: MessageId("example-reply".into()),
                        content: vec![ContentBlock::Text {
                            text: "Done".into(),
                        }],
                    },
                }),
                NormalizedEvent::Control(ProviderControl::Finished {
                    usage: Usage::default(),
                    finish_reason: FinishReason::Stop,
                    retries_used: 0,
                }),
            ]]),
            tools: StubToolPlane::new(),
            refuse_spend_limit: false,
            cancel: CancellationToken::new(),
        }
    }

    async fn start(
        &mut self,
        accounts: &WakeAccounts,
        stop: CancellationToken,
        drain: Option<CancellationToken>,
    ) -> (Session<&MemoryBackend>, crate::run::Finished) {
        let mut store = Session::create(
            &self.backend,
            self.addr.clone(),
            self.triple.clone(),
            &self.key,
            false,
        )
        .await
        .unwrap();
        let mut request = RunRequest::from_submission(
            serde_json::from_value(json!({
                "model": {"provider_module_id": "stub", "model_id": "m"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
            }))
            .unwrap(),
            RunId(RUN.into()),
            session(),
            broca_protocol::SubmissionId(format!("sub-{RUN}")),
        );
        request.refuse_spend_limit = self.refuse_spend_limit;
        let control = RunControl {
            auth_selection: Some(selection()),
            ..Default::default()
        };
        let admission = crate::admit::admission(
            &mut request,
            &control,
            &self.provider,
            store.operations(),
            Some(START),
        )
        .unwrap();
        let mut seams = seams(&self.provider, &self.tools, accounts, stop, drain, &|| {
            START
        });
        seams.cancel = self.cancel.clone();
        let finished = crate::run::run(&mut store, &mut self.parts, admission, &seams)
            .await
            .unwrap();
        (store, finished)
    }

    async fn reopen(&self) -> Session<&MemoryBackend> {
        Session::load(&self.backend, self.addr.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }
}

fn seams<'a>(
    provider: &'a StubProvider,
    tools: &'a StubToolPlane,
    accounts: &'a WakeAccounts,
    stop: CancellationToken,
    drain: Option<CancellationToken>,
    now_ms: &'a (dyn Fn() -> u64 + Sync),
) -> Seams<'a, StubProvider, StubToolPlane> {
    Seams {
        provider,
        tools,
        bind: session(),
        out: None,
        ordered: None,
        cancel: Default::default(),
        stop,
        accepting_drain: drain,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        shutdown_seal: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: Some(selection()),
        step_progress: None,
        model_call_ready: None,
        pause_for_auth_at_start: None,
        account_continue: Some(accounts),
        steer_yields: None,
    }
}

fn accounts(owner: Arc<Tracker>) -> WakeAccounts {
    WakeAccounts {
        budget: Arc::new(RunBudget::new(owner, session())),
        continuation_requests: AtomicUsize::new(0),
        routing_refusal: None,
    }
}

#[tokio::test]
async fn exact_spend_yes_during_stop_or_drain_does_not_send_the_model_request() {
    let mut outcomes = Vec::new();
    for kind in ["stop", "drain"] {
        let stop = CancellationToken::new();
        let drain = CancellationToken::new();
        let shutdown = if kind == "stop" {
            stop.clone()
        } else {
            drain.clone()
        };
        let tracker = Arc::new(Tracker {
            priced: true,
            must_wait: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            asks: Mutex::default(),
            answer_after_shutdown: Some(shutdown),
            no_after_cancel: None,
        });
        let mut chat = Chat::new();
        let (_, finished) = chat
            .start(&accounts(tracker.clone()), stop, Some(drain))
            .await;
        assert_eq!(
            tracker.asks().len(),
            1,
            "{kind}: the Tracker answered the check"
        );
        outcomes.push((kind, chat.provider.calls().len(), finished.paused));
    }
    assert_eq!(
        outcomes,
        [
            ("stop", 0, Some(PauseReason::Restart)),
            ("drain", 0, Some(PauseReason::Restart))
        ]
    );
}

/// The stop of a running turn is heard by the run before it is stored. A no to the cost that
/// arrives then doesn't change what the person asked for last.
#[tokio::test]
async fn a_no_to_the_cost_that_arrives_with_a_stop_ends_the_turn_as_stopped() {
    let mut chat = Chat::new();
    let tracker = Arc::new(Tracker {
        priced: true,
        must_wait: true,
        accepts_unpriced: true,
        extends_unpriced: true,
        asks: Mutex::default(),
        answer_after_shutdown: None,
        no_after_cancel: Some(chat.cancel.clone()),
    });
    let (_, finished) = chat
        .start(&accounts(tracker.clone()), CancellationToken::new(), None)
        .await;
    assert_eq!(tracker.asks().len(), 1, "the Tracker answered the check");
    assert!(chat.provider.calls().is_empty());
    assert_eq!(finished.reason, broca_protocol::RunFinishReason::Cancelled);
}

#[tokio::test]
async fn unanswered_optional_spending_check_waits_only_for_a_refusing_run() {
    for refuse_spend_limit in [false, true] {
        let tracker = Arc::new(Tracker {
            priced: true,
            must_wait: false,
            accepts_unpriced: true,
            extends_unpriced: true,
            asks: Mutex::default(),
            answer_after_shutdown: None,
            no_after_cancel: None,
        });
        let mut chat = Chat {
            refuse_spend_limit,
            ..Chat::new()
        };
        let accounts = accounts(tracker.clone());
        let (store, finished) = chat.start(&accounts, CancellationToken::new(), None).await;
        let asks = tracker.asks();
        assert_eq!(
            asks.len(),
            1,
            "the Tracker received the question but didn't answer"
        );
        let run = store.operations().run.as_ref().unwrap();
        if refuse_spend_limit {
            assert_eq!(finished.paused, Some(PauseReason::SpendCheck));
            assert!(run.step_spend_question().is_some());
            assert!(chat.provider.calls().is_empty());
        } else {
            assert_eq!(finished.paused, None);
            assert!(run.step_spend_question().is_none());
            assert_eq!(chat.provider.calls().len(), 1);
        }
    }
}

#[tokio::test]
async fn exact_spend_no_discovery_before_a_first_placement_the_tracker_cannot_price() {
    use broca_session_store::record::StepSpendPhase;
    let tracker = Tracker::unpriced(false, false);
    let accounts = accounts(tracker.clone());
    let placement = broca_records::admission_id::second_admission_id(RUN, 2);
    // A queued placement is looked up before a first dispatch, even if its hold is not yet known.
    accounts
        .budget
        .placement
        .set(HoldPlacement::Marked(placement.clone()))
        .unwrap();
    let mut chat = Chat::new();
    let (store, finished) = chat.start(&accounts, CancellationToken::new(), None).await;

    let asks = tracker.asks();
    assert!(
        asks.is_empty(),
        "unexpected discovery verdict before an unsupported debit: {asks:?}"
    );
    assert_eq!(finished.paused, Some(PauseReason::SpendCheck));
    let run = store.operations().run.as_ref().unwrap();
    assert_eq!(run.completed_steps, 0);
    let question = run.step_spend_question().unwrap();
    assert_eq!(question.phase(), StepSpendPhase::Lookup);
    assert_eq!(question.placement_id(), placement);
    assert_eq!(question.terms().est_cost_nanos(), None);
    drop(store);
    assert!(chat.provider.calls().is_empty());
}

#[tokio::test]
async fn exact_spend_no_discovery_after_reopening_an_unsupported_unpriced_extension() {
    use broca_session_store::record::StepSpendPhase;
    let original = Tracker::unpriced(true, true);
    let original_accounts = accounts(original.clone());
    original_accounts
        .budget
        .learn_routed_hold(HOLD.into(), ISSUER);
    let mut chat = Chat::new();
    let (store, finished) = chat
        .start(&original_accounts, CancellationToken::new(), None)
        .await;
    assert_eq!(finished.paused, Some(PauseReason::SpendCheck));
    let [extension]: [Value; 1] = original.asks().try_into().unwrap();
    assert_eq!(extension["hold_id"], HOLD);
    assert!(extension.get("est_cost_nanos").is_none());
    drop(store);

    let mut reopened = chat.reopen().await;
    let question = reopened
        .operations()
        .run
        .as_ref()
        .unwrap()
        .step_spend_question()
        .unwrap();
    assert_eq!(question.phase(), StepSpendPhase::Extension);
    assert_eq!(question.terms().hold_id(), Some(HOLD));
    let tracker = Tracker::unpriced(true, false);
    let accounts = accounts(tracker.clone());
    let seams = seams(
        &chat.provider,
        &chat.tools,
        &accounts,
        CancellationToken::new(),
        None,
        &|| START + 1_000,
    );
    let finished = crate::run::resume(&mut reopened, &chat.parts, &seams)
        .await
        .unwrap();

    let asks = tracker.asks();
    assert!(
        asks.is_empty(),
        "unexpected discovery verdict before an unsupported extension: {asks:?}"
    );
    assert!(chat.provider.calls().is_empty());
    assert_eq!(finished.paused, Some(PauseReason::SpendCheck));
}
