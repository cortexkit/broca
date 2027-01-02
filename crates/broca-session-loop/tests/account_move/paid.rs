use super::*;
use broca_protocol::PauseReason;
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::paid::Question;
use broca_session_store::keys::Cipher;
use cortexkit_role_llm_runner::step_events::account_ref;
use std::future::pending;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[path = "paid/spend.rs"]
mod spend;

const OLD: &str = "key-A";
const NEW: &str = "key-B";
const RESET: u64 = NOW + 100;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Cut {
    Marker,
    Question,
    Hold,
    Change,
    OfferLost,
}

pub(super) struct FixtureWriter {
    cut: Option<Cut>,
    reached: Arc<Notify>,
    no_card: bool,
}

impl FixtureWriter {
    pub(super) fn before(&self, records: &mut [Record]) {
        if self.no_card {
            for record in records {
                if let Record::RunStart(start) = record {
                    start.refuse_spend_limit = Some(true);
                }
            }
        }
    }

    pub(super) async fn after(&self, records: &[Record], durable: bool) {
        let hit = match self.cut {
            Some(Cut::Marker) => records
                .iter()
                .any(|r| matches!(r, Record::Attempt(a) if a.prepaid_refusal.is_some())),
            Some(Cut::Change) => records.iter().any(|r| matches!(r, Record::AuthRefrozen(_))),
            _ => false,
        };
        if hit {
            assert!(durable);
            self.reached.notify_one();
            pending::<()>().await;
        }
    }
}

fn selection(key: &str) -> AuthSelection {
    let mut selection = routed(key, &format!("admit-{key}"));
    let key_id = &selection.credential_id;
    selection.account_decision.as_mut().unwrap().routed_ref = Some(account_ref(key_id, key_id));
    selection
}

#[derive(Clone, Copy)]
enum Action {
    Offer,
    ForeignOffer,
    Hold(u64),
    Spend(u64),
    Lost,
    Hang,
}

#[derive(Default)]
struct Exchange {
    sent: Arc<Mutex<Vec<Sent>>>,
    log: Log,
    questions: Mutex<Vec<Value>>,
    refusals: Mutex<Vec<String>>,
}

struct PaidRouting<'a> {
    exchange: &'a Exchange,
    actions: Mutex<VecDeque<Action>>,
    reached: Arc<Notify>,
    initial_auth: Option<broca_protocol::AuthRequest>,
    enabled: bool,
    budget: Option<broca_session_loop::spend_limit::RunBudget>,
    refuse_at_limit: bool,
    caller_decided: bool,
}

impl<'a> PaidRouting<'a> {
    fn new(exchange: &'a Exchange, actions: &[Action], reached: Arc<Notify>) -> Self {
        Self {
            exchange,
            actions: Mutex::new(actions.iter().copied().collect()),
            reached,
            initial_auth: None,
            enabled: true,
            budget: None,
            refuse_at_limit: false,
            caller_decided: false,
        }
    }
}

#[async_trait::async_trait]
impl AccountContinue<Box<dyn Provider>> for PaidRouting<'_> {
    fn spend_budget(&self) -> Option<&broca_session_loop::spend_limit::RunBudget> {
        self.budget.as_ref()
    }

    fn paid_key_enabled(&self) -> bool {
        self.enabled
    }

    fn initial_auth(&self) -> Option<Option<&broca_protocol::AuthRequest>> {
        Some(self.initial_auth.as_ref())
    }

    async fn report_prepaid(&self, id: &str, wall: &Wall<'_>) {
        assert_eq!(wall.credential_id, selection(OLD).credential_id);
        assert!(wall.resets_at_ms.is_none());
        assert!(wall.retry_after_s.is_none());
        self.exchange.refusals.lock().unwrap().push(id.into());
    }

    async fn ask_paid(&self, wall: &Wall<'_>, question: Question) -> Answer<Box<dyn Provider>> {
        assert_eq!(wall.limit_window, "billing_exhausted");
        assert_eq!(wall.step_id, 1);
        assert_eq!(wall.account, wall.credential_id);
        self.exchange.questions.lock().unwrap().push(json!({
            "attempt": wall.attempt_seq, "hold": question.hold_seq, "never": question.refuse_at_limit,
            "observed": wall.observed_at_ms, "predecessor": wall.predecessor, "reask": wall.reask,
        }));
        let action = self
            .actions
            .lock()
            .unwrap()
            .pop_front()
            .expect("only the expected questions");
        match action {
            Action::Hang => {
                self.reached.notify_one();
                pending().await
            }
            Action::Lost => Answer::Stay(None),
            Action::Hold(until) | Action::Spend(until) => {
                let spend = matches!(action, Action::Spend(_));
                Answer::Hold(broca_protocol::error::AccountContinueAnswer {
                    routing_code: if spend { "spend_limit_reached" } else { "no_immediate_capacity" }.into(),
                    until_ms: Some(until), reason: None,
                    spend_limit: spend.then(|| Box::new(serde_json::from_value(json!({
                        "limit": {"scope":"overall", "period":"day", "limit_nanos":20, "spent_nanos":21, "resets_at_ms":until},
                    })).unwrap())),
                })
            }
            Action::Offer | Action::ForeignOffer => {
                let mut selection = selection(NEW);
                if matches!(action, Action::ForeignOffer) {
                    selection.account_decision.as_mut().unwrap().admission_id =
                        Some("another-run".into());
                }
                let mut provider = Account::new(
                    NEW,
                    vec![Reply::Answer],
                    &self.exchange.sent,
                    &self.exchange.log,
                );
                provider.render_config = wall.run_config.frozen_render_config.clone();
                Answer::Move(Box::new(Move {
                    account: selection.credential_id.clone(),
                    selection,
                    provider: Box::new(provider),
                    render: None,
                    context_limit: None,
                    valid_until_ms: NOW + OFFER_VALID_MS,
                }))
            }
        }
    }

    async fn ask(&self, _: &Wall<'_>) -> Answer<Box<dyn Provider>> {
        panic!("a prepaid rejection is not a quota wall")
    }

    fn adopted(&self, selection: &AuthSelection) {
        assert_eq!(selection.credential_id, self::selection(NEW).credential_id);
    }
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "account-move".into(),
        session: "s1".into(),
    }
}

fn address() -> SessionAddr {
    SessionAddr(broca_core::session_addr(&bind()))
}

async fn start(
    writer: &mut impl Writer,
    parts: &mut dyn broca_session_loop::parts::Parts,
    routing: &PaidRouting<'_>,
    partial: bool,
    cancel: CancellationToken,
) -> Result<broca_session_loop::Finished, broca_session_loop::LoopError> {
    let provider: Box<dyn Provider> = Box::new(Account::new(
        OLD,
        vec![Reply::Prepaid { partial }],
        &routing.exchange.sent,
        &routing.exchange.log,
    ));
    let selected = selection(OLD);
    let mut request = request();
    request.refuse_spend_limit = routing.refuse_at_limit;
    if routing.caller_decided {
        request.route_decision_id = selected
            .account_decision
            .as_ref()
            .unwrap()
            .decision_id
            .clone();
    }
    let control = broca_core::RunControl {
        auth_selection: Some(selected.clone()),
        ..Default::default()
    };
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        writer.operations(),
        Some(NOW),
    )
    .unwrap();
    let tools = StubToolPlane::new();
    let mut seams = seams(
        &provider,
        &tools,
        &|| NOW,
        None,
        &routing.exchange.log,
        selected,
        Default::default(),
        Default::default(),
    );
    seams.account_continue = Some(routing);
    seams.cancel = cancel;
    broca_session_loop::run::run(writer, parts, admission, &seams).await
}

#[tokio::test]
async fn decision_accounts_only_paid_continuation_does_not_dispatch_without_its_own_offer() {
    for (action, sent) in [
        (Action::Lost, 1),
        (Action::ForeignOffer, 1),
        (Action::Offer, 2),
    ] {
        let backend = MemoryBackend::default();
        let mut store = session(&backend).await;
        let mut parts = MemoryParts::default();
        let exchange = Exchange::default();
        let mut routing = PaidRouting::new(&exchange, &[action], Arc::default());
        routing.caller_decided = true;
        start(
            &mut store,
            &mut parts,
            &routing,
            false,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(exchange.questions.lock().unwrap().len(), 1);
        assert_eq!(exchange.sent.lock().unwrap().len(), sent);
    }
}

async fn resume_paid(
    writer: &mut impl Writer,
    parts: &MemoryParts,
    routing: &PaidRouting<'_>,
    now: u64,
) -> broca_session_loop::Finished {
    let recorded = broca_session_loop::run::run_config_of_run(
        writer.operations().run.as_ref().unwrap(),
        parts,
    )
    .unwrap();
    let selected = recorded.auth_selection.unwrap();
    let (key, replies) = if selected.credential_id == selection(NEW).credential_id {
        (NEW, vec![Reply::Answer])
    } else {
        (OLD, vec![])
    };
    let mut provider = Account::new(key, replies, &routing.exchange.sent, &routing.exchange.log);
    provider.render_config = recorded.frozen_render_config;
    let provider: Box<dyn Provider> = Box::new(provider);
    let tools = StubToolPlane::new();
    let now = || now;
    let mut seams = seams(
        &provider,
        &tools,
        &now,
        None,
        &routing.exchange.log,
        selected,
        Default::default(),
        Default::default(),
    );
    seams.account_continue = Some(routing);
    broca_session_loop::resume(writer, parts, &seams)
        .await
        .unwrap()
}

async fn cut_at(cipher: Cipher, cut: Cut) {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::new(1, &[7; 32]).creating(cipher);
    let mut store = Session::create(&backend, address(), triple(), &key, false)
        .await
        .unwrap();
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let reached = Arc::new(Notify::new());
    let first = match cut {
        Cut::Marker | Cut::Question => Action::Hang,
        Cut::Hold => Action::Hold(RESET),
        Cut::Change | Cut::OfferLost => Action::Offer,
    };
    let routing = PaidRouting::new(&exchange, &[first], Arc::clone(&reached));
    let fixture = FixtureWriter {
        cut: Some(cut),
        reached: Arc::clone(&reached),
        no_card: false,
    };
    {
        let mut writer = Logging {
            session: &mut store,
            log: exchange.log.clone(),
            refuse_moves: cut == Cut::OfferLost,
            stop_after_batches: None,
            paid_fixture: Some(&fixture),
        };
        let run = start(
            &mut writer,
            &mut parts,
            &routing,
            false,
            CancellationToken::new(),
        );
        match cut {
            Cut::Hold => assert_eq!(run.await.unwrap().paused, Some(PauseReason::AccountLimit)),
            Cut::OfferLost => assert!(run.await.is_err()),
            _ => {
                tokio::pin!(run);
                tokio::select! {
                    result = &mut run => panic!("cut {cut:?} was missed: {result:?}"),
                    () = reached.notified() => {},
                }
            }
        }
    }
    let questions_before_cut = exchange.questions.lock().unwrap().clone();
    assert_eq!(questions_before_cut.len(), usize::from(cut != Cut::Marker));
    assert_eq!(exchange.sent.lock().unwrap().len(), 1);
    drop(store);
    let backend = backend.power_loss();
    let mut store = Session::load(&backend, address(), &triple(), &key)
        .await
        .unwrap();
    let before = store.open_log_records().await.unwrap();
    let marker = before
        .iter()
        .find_map(|(seq, record)| match record {
            Record::Attempt(attempt) if attempt.prepaid_refusal.is_some() => Some(*seq),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        store
            .operations
            .run
            .as_ref()
            .unwrap()
            .pending_prepaid_evidence()
            .is_some(),
        cut != Cut::Change
    );
    let actions: &[Action] = if cut == Cut::Change {
        &[]
    } else {
        &[Action::Offer]
    };
    let routing = PaidRouting::new(&exchange, actions, Arc::default());
    let done = resume_paid(&mut store, &parts, &routing, RESET).await;
    assert_eq!(
        done.reason,
        RunFinishReason::Completed,
        "{cut:?} {cipher:?}: {done:?}, error: {:?}",
        store
            .operations
            .run
            .as_ref()
            .and_then(|run| run.end_error.as_ref())
    );
    let sent = exchange.sent.lock().unwrap();
    assert_eq!(
        sent.iter()
            .map(|send| (send.account.as_str(), send.step, send.first_attempt))
            .collect::<Vec<_>>(),
        vec![(OLD, 1, 0), (NEW, 1, 1)]
    );
    drop(sent);
    let questions = exchange.questions.lock().unwrap();
    match cut {
        Cut::Question | Cut::OfferLost => assert_eq!(
            questions.as_slice(),
            &[
                questions_before_cut[0].clone(),
                questions_before_cut[0].clone()
            ]
        ),
        Cut::Hold => {
            assert_eq!(questions.len(), 2);
            let hold_seq = before
                .iter()
                .find_map(|(seq, record)| matches!(record, Record::Pause(_)).then_some(*seq))
                .unwrap();
            assert_eq!(questions[1]["hold"], hold_seq);
        }
        Cut::Change | Cut::Marker => assert_eq!(questions.len(), 1),
    }
    let reports = exchange.refusals.lock().unwrap();
    assert!(!reports.is_empty());
    assert!(reports.iter().all(|id| id
        == &format!(
            "{}:{marker}:credential_refused",
            store.account_report_prefix()
        )));
    let finish = store.operations.run.as_ref().unwrap();
    assert_eq!(finish.completed_steps, 1);
    assert_eq!(finish.usage.input_tokens, Some(1_000));
    assert_eq!(finish.usage.output_tokens, Some(10));
}

#[tokio::test]
async fn paid_key_cut_keeps_the_attempt_and_never_redispatches_the_refused_key() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for cut in [
            Cut::Marker,
            Cut::Question,
            Cut::Hold,
            Cut::Change,
            Cut::OfferLost,
        ] {
            tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, cut_at(cipher, cut))
                .await
                .unwrap_or_else(|_| panic!("missed {cut:?} cut"));
        }
    }
}

#[tokio::test]
async fn paid_key_confirmed_spend_hold_advances_generation_but_lost_answer_does_not() {
    let backend = MemoryBackend::default();
    let mut store = session(&backend).await;
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let routing = PaidRouting::new(
        &exchange,
        &[
            Action::Spend(RESET),
            Action::Spend(RESET + 10),
            Action::Lost,
            Action::Offer,
        ],
        Arc::default(),
    );
    let lane = async {
        assert_eq!(
            start(
                &mut store,
                &mut parts,
                &routing,
                false,
                CancellationToken::new()
            )
            .await
            .unwrap()
            .paused,
            Some(PauseReason::SpendLimit)
        );
        let first = Writer::newest_pause(&store, RUN).await.unwrap().unwrap().0;
        assert_eq!(
            resume_paid(&mut store, &parts, &routing, RESET - 1)
                .await
                .paused,
            Some(PauseReason::SpendLimit)
        );
        assert_eq!(exchange.questions.lock().unwrap().len(), 1);
        assert_eq!(
            resume_paid(&mut store, &parts, &routing, RESET)
                .await
                .paused,
            Some(PauseReason::SpendLimit)
        );
        let second = Writer::newest_pause(&store, RUN).await.unwrap().unwrap().0;
        assert!(second > first);
        assert_eq!(
            resume_paid(&mut store, &parts, &routing, RESET + 10)
                .await
                .paused,
            Some(PauseReason::SpendLimit)
        );
        assert_eq!(
            Writer::newest_pause(&store, RUN).await.unwrap().unwrap().0,
            second
        );
        assert_eq!(exchange.sent.lock().unwrap().len(), 1);
        let done = resume_paid(&mut store, &parts, &routing, RESET + 10).await;
        assert_eq!(
            done.reason,
            RunFinishReason::Completed,
            "{done:?}, error: {:?}",
            store
                .operations
                .run
                .as_ref()
                .and_then(|run| run.end_error.as_ref())
        );
        let questions = exchange.questions.lock().unwrap();
        assert_eq!(questions.len(), 4);
        assert!(questions[0]["hold"].is_null());
        assert_eq!(questions[1]["hold"], first);
        assert_eq!(questions[2]["hold"], second);
        assert_eq!(questions[2], questions[3]);
        assert_eq!(exchange.sent.lock().unwrap().len(), 2);
    };
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, lane)
        .await
        .unwrap();
}

#[tokio::test]
async fn paid_key_switch_off_pin_and_partial_output_write_no_marker_or_question() {
    for (enabled, pin, partial) in [
        (false, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let backend = MemoryBackend::default();
        let mut store = session(&backend).await;
        let mut parts = MemoryParts::default();
        let exchange = Exchange::default();
        let mut routing = PaidRouting::new(&exchange, &[], Arc::default());
        routing.enabled = enabled;
        routing.initial_auth = pin.then(|| broca_protocol::AuthRequest {
            method: "apikey".into(),
            account: None,
            pool: None,
            credential_id: Some("pinned-key".into()),
        });
        let ended = start(
            &mut store,
            &mut parts,
            &routing,
            partial,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(ended.reason, RunFinishReason::Error);
        assert!(exchange.questions.lock().unwrap().is_empty());
        assert!(exchange.refusals.lock().unwrap().is_empty());
        assert_eq!(exchange.sent.lock().unwrap().len(), 1);
        assert!(store.open_log_records().await.unwrap().iter().all(|(_, record)| !matches!(record, Record::Attempt(attempt) if attempt.prepaid_refusal.is_some())));
    }
}

#[tokio::test]
async fn paid_key_stop_during_routing_ends_without_dispatching_a_replacement() {
    let backend = MemoryBackend::default();
    let mut store = session(&backend).await;
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let reached = Arc::new(Notify::new());
    let routing = PaidRouting::new(&exchange, &[Action::Hang], Arc::clone(&reached));
    let cancel = CancellationToken::new();
    let run = start(&mut store, &mut parts, &routing, false, cancel.clone());
    let stop = async {
        reached.notified().await;
        cancel.cancel();
    };
    let (ended, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(run, stop)
    })
    .await
    .unwrap();
    assert_eq!(ended.unwrap().reason, RunFinishReason::Cancelled);
    assert_eq!(exchange.questions.lock().unwrap().len(), 1);
    assert_eq!(exchange.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
#[cfg(all(debug_assertions, feature = "test-hooks"))]
async fn paid_key_recorded_no_card_policy_ends_at_the_limit_without_asking_again() {
    if !spend_switch_child(
        "paid::paid_key_recorded_no_card_policy_ends_at_the_limit_without_asking_again",
        true,
    ) {
        return;
    }
    let backend = MemoryBackend::default();
    let mut store = session(&backend).await;
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let mut routing = PaidRouting::new(&exchange, &[Action::Spend(RESET)], Arc::default());
    routing.refuse_at_limit = true;
    let ended = start(
        &mut store,
        &mut parts,
        &routing,
        false,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(ended.reason, RunFinishReason::Error);
    assert_eq!(ended.paused, None);
    assert_eq!(exchange.questions.lock().unwrap().len(), 1);
    assert_eq!(exchange.questions.lock().unwrap()[0]["never"], true);
    assert_eq!(exchange.sent.lock().unwrap().len(), 1);
    let run = store.operations.run.as_ref().unwrap();
    let error = run.end_error.as_ref().unwrap();
    assert_eq!(error["provider_code"], "spend_limit_reached");
    assert!(error["detail"]["card_id"].is_null());
    assert!(store
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .all(|(_, record)| !matches!(record, Record::Pause(_))));
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
fn spend_switch_child(test: &str, refuse: bool) -> bool {
    const CHILD: &str = "BROCA_PAID_SPEND_POLICY_TEST_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        use broca_session_loop::{account_move::paid, spend_refuse};
        assert!(paid::continues_on_another_paid_key());
        assert_eq!(spend_refuse::ends_at_spend_limit(), refuse);
        return true;
    }
    let outcome = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(CHILD, test)
        .env("BROCA_TEST_HOOKS_PAID_KEY_V1", "1")
        .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1")
        .env(
            "BROCA_TEST_HOOKS_SPEND_REFUSE_V1",
            if refuse { "1" } else { "off" },
        )
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&outcome.stdout);
    assert!(
        outcome.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&outcome.stderr)
    );
    false
}

#[tokio::test]
#[cfg(all(debug_assertions, feature = "test-hooks"))]
async fn paid_key_marked_no_card_run_is_held_without_its_writer() {
    if !spend_switch_child(
        "paid::paid_key_marked_no_card_run_is_held_without_its_writer",
        false,
    ) {
        return;
    }
    let backend = MemoryBackend::default();
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut store = Session::create(&backend, address(), triple(), &key, false)
        .await
        .unwrap();
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let reached = Arc::new(Notify::new());
    let routing = PaidRouting::new(&exchange, &[], Arc::clone(&reached));
    let fixture = FixtureWriter {
        cut: Some(Cut::Marker),
        reached: Arc::clone(&reached),
        no_card: true,
    };
    {
        let mut writer = Logging {
            session: &mut store,
            log: exchange.log.clone(),
            refuse_moves: false,
            stop_after_batches: None,
            paid_fixture: Some(&fixture),
        };
        let running = start(
            &mut writer,
            &mut parts,
            &routing,
            false,
            CancellationToken::new(),
        );
        tokio::pin!(running);
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::select! {
                result = &mut running => panic!("expected a cut at the synced marker: {result:?}"),
                () = reached.notified() => {}
            }
        })
        .await
        .unwrap();
    }
    drop(store);
    let backend = backend.power_loss();
    let mut store = Session::load(&backend, address(), &triple(), &key)
        .await
        .unwrap();
    let run = store.operations.run.as_ref().unwrap();
    assert!(run.pending_prepaid_evidence().is_some());
    assert_eq!(run.start.as_ref().unwrap().refuse_spend_limit, Some(true));
    assert!(!broca_session_loop::account_move::paid::recovery_enabled(
        run
    ));
    assert!(broca_session_loop::inert::held_run(run));
    let provider: Box<dyn Provider> =
        Box::new(Account::new(OLD, vec![], &exchange.sent, &exchange.log));
    let tools = StubToolPlane::new();
    let mut seams = seams(
        &provider,
        &tools,
        &|| RESET,
        None,
        &exchange.log,
        selection(OLD),
        Default::default(),
        Default::default(),
    );
    seams.account_continue = Some(&routing);
    assert!(matches!(
        broca_session_loop::resume(&mut store, &parts, &seams).await,
        Err(broca_session_loop::LoopError::Held)
    ));
    assert_eq!(exchange.sent.lock().unwrap().len(), 1);
    assert!(exchange.questions.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "writes a persistent chat for the older reader; set BROCA_ROLLBACK_OUT"]
async fn paid_key_write_rollback_fixture() {
    use broca_session_loop::parts::{DeploymentParts, Parts};
    use broca_session_store::backend::LocalBackend;
    use broca_session_store::setup::{SetupKey, SetupStore};

    let root = std::path::PathBuf::from(
        std::env::var_os("BROCA_ROLLBACK_OUT").expect("set BROCA_ROLLBACK_OUT"),
    );
    assert!(root.is_absolute());
    std::fs::create_dir(&root).expect("refusing to overwrite an existing rollback fixture");
    let backend = LocalBackend::for_state_root(root.join("session-store-durable"), &root);
    let key = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut store = Session::create(&backend, address(), triple(), &key, false)
        .await
        .unwrap();
    let mut parts = DeploymentParts::default();
    let exchange = Exchange::default();
    let routing = PaidRouting::new(&exchange, &[Action::Hold(RESET)], Arc::default());
    let ended = start(
        &mut store,
        &mut parts,
        &routing,
        false,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(ended.paused, Some(PauseReason::AccountLimit));
    assert!(store
        .operations
        .run
        .as_ref()
        .unwrap()
        .pending_prepaid_evidence()
        .is_some());
    let setup_key = SetupKey::plain();
    let setup = SetupStore::new(&backend, &setup_key);
    for (part, bytes) in parts.unstored() {
        assert_eq!(
            setup.put(part.kind, &bytes).await.unwrap().0.digest,
            part.digest
        );
    }
    println!(
        "Prepaid rollback chat: {} (project /project, harness account-move, session s1)",
        root.display()
    );
}
