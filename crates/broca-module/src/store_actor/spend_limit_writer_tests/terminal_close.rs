use super::*;
use crate::late_results_store::spending::{
    ConfirmedWithdrawal, End, ListedWithdrawal, State, Withdrawal,
};
use crate::late_results_store::LateResultsStore;
use crate::spend_card::delivery::{Controller, ReconcileOutcome, Reconciliation, Transport};
use crate::spend_card::terminal::{self, Class, Origin, Outcome};
use broca_protocol::{ErrorClass, RunFinishReason};
use broca_session_loop::run::LoopError;
use broca_session_store::record::{Pause, Resumed, RunEnd};
use std::num::NonZeroU32;

const QUESTION: &str = "sentinel-actor-spend-question";
const MESSAGE: &str = "sentinel-actor-provider-contents";

#[path = "terminal_close/disputed_tests.rs"]
mod disputed_tests;
#[path = "terminal_close/retry.rs"]
mod retry;
#[path = "terminal_close/rollback_fixture_tests.rs"]
mod rollback_fixture_tests;

pub(super) struct Script {
    mode: StoreRunMode,
    records: Vec<Record>,
}

impl Script {
    pub(super) async fn run(
        self,
        mode: StoreRunMode,
        mut writer: broca_session_loop::shared::ActorWriter,
        parts: Box<dyn broca_session_loop::parts::Parts>,
    ) -> StoreRunEnd {
        assert_eq!(mode, self.mode);
        let error = if self.records.is_empty() {
            LoopError::Parts(MESSAGE.into())
        } else {
            match writer.append(&self.records, true).await {
                Ok(_) => LoopError::Parts(MESSAGE.into()),
                Err(error) => LoopError::Session(error),
            }
        };
        StoreRunEnd {
            parts,
            result: Err(StoreRunError::Loop(error)),
        }
    }
}

struct Services(mpsc::UnboundedSender<Withdrawal>);

#[async_trait::async_trait]
impl Reconciliation for Services {
    async fn reconcile(&self, _: &Withdrawal) -> ReconcileOutcome {
        ReconcileOutcome::Unknown
    }
}

#[async_trait::async_trait]
impl Transport for Services {
    async fn send(
        &self,
        confirmed: &ConfirmedWithdrawal,
    ) -> crate::spend_card::delivery::SendOutcome {
        self.0.send(confirmed.withdrawal().clone()).unwrap();
        // Keep the sent row available for the test to verify through SQLite.
        std::future::pending().await
    }
}

struct Cards {
    controller: Arc<Controller>,
    db: std::path::PathBuf,
    sent: mpsc::UnboundedReceiver<Withdrawal>,
}

impl Cards {
    async fn install(fixture: &Fixture, available: bool) -> Self {
        let db = fixture.root.join("spending.db");
        let store = LateResultsStore::open(&db).unwrap();
        let (send, sent) = mpsc::unbounded_channel();
        let service = Arc::new(Services(send));
        let controller = Arc::new(
            Controller::new(Arc::new(store), service.clone(), service)
                .with_prepare_deadline_for_test(broca_test_support::EVENT_HANG_GUARD),
        );
        if available {
            controller.startup_barrier().await.unwrap();
        }
        *fixture.executor.spending_cards.lock().unwrap() = Some(controller.clone());
        Self {
            controller,
            db,
            sent,
        }
    }

    fn driver(&self) -> (CancellationToken, tokio::task::JoinHandle<()>) {
        let controller = self.controller.clone();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        (
            stop,
            tokio::spawn(async move { controller.run(task_stop).await.unwrap() }),
        )
    }

    async fn rows(&self, state: State) -> Vec<ListedWithdrawal> {
        Arc::new(LateResultsStore::open_with_wal_recovery(&self.db, true).unwrap())
            .list(state, None, NonZeroU32::new(8).unwrap())
            .await
            .unwrap()
            .rows
    }

    async fn check_send(&mut self, fixture: &Fixture, question: &str) {
        let log = fixture.actor.session.records_from(1).await.unwrap();
        let ends: Vec<_> = log
            .iter()
            .filter(|(_, r)| matches!(r, Record::RunEnd(end) if end.run_id == RUN))
            .collect();
        let [(end, _)] = ends.as_slice() else {
            panic!("expected one terminal")
        };
        let sent = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, self.sent.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sent.end(),
            End::Run {
                terminal_sequence: *end
            }
        );
        assert_eq!(sent.request_id(), question);
        let rows = self.rows(State::Ready).await;
        let [ListedWithdrawal::Ready(row)] = rows.as_slice() else {
            panic!("expected one ready row")
        };
        assert_eq!(row.withdrawal(), &sent);
        assert!(self.rows(State::Prepared).await.is_empty());
        assert!(self.sent.try_recv().is_err());
        assert_eq!(hooks(fixture), 0);
    }

    async fn check_empty(&mut self) {
        assert!(self.rows(State::Prepared).await.is_empty());
        assert!(self.rows(State::Ready).await.is_empty());
        assert!(self.sent.try_recv().is_err());
    }
}

fn hooks(fixture: &Fixture) -> usize {
    fixture.executor.budget.withdrawals.lock().unwrap().len()
}

fn pending() -> Vec<BudgetReply> {
    vec![
        BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000)),
        BudgetReply::answer(Verdict::Pending {
            limit: limit(21),
            card_id: "old-card".into(),
        }),
    ]
}

enum EvidenceCase {
    Stop,
    Interrupt,
    Direct(Origin),
    Opening,
    BeforeWrite,
}

async fn saved_end_evidence(name: &str, case: EvidenceCase, expected: ReconcileOutcome) {
    use crate::spend_card::evidence::tests::{check_actor_end, ActorLog};

    let (lane, replies) = match &case {
        EvidenceCase::Opening => (Lane::Admission, vec![]),
        EvidenceCase::BeforeWrite => (
            Lane::AccountLimit,
            vec![BudgetReply::answer(Verdict::allow_with_hold(
                "run-hold",
                RESET + 600_000,
            ))],
        ),
        _ => (Lane::Api, pending()),
    };
    let mut fixture = Fixture::new(name, lane, replies).await;
    let cards = Cards::install(&fixture, true).await;
    if matches!(case, EvidenceCase::Opening) {
        fixture
            .executor
            .cancel_on_entry
            .store(true, Ordering::SeqCst);
    }
    fixture.start().await;
    match case {
        EvidenceCase::Stop => {
            assert_eq!(
                fixture
                    .actor
                    .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
                    .await,
                CancelOutcome::Ack
            );
            fixture.actor.run_current_to_end().await;
        }
        EvidenceCase::Interrupt => {
            let reply = fixture
                .begin("next-interrupt", broca_protocol::Delivery::Interrupt)
                .await;
            fixture.actor.run_current_to_end().await;
            assert!(matches!(
                reply.await.expect("interrupt reply"),
                SendOutcome::Pending { .. }
            ));
        }
        EvidenceCase::Direct(origin) => {
            if matches!(origin, Origin::Restart { .. }) {
                fixture = fixture.reopen().await;
            }
            direct(&mut fixture, origin).await.expect("actor close-out");
        }
        EvidenceCase::Opening => (),
        EvidenceCase::BeforeWrite => {
            let before = fixture.actor.session.open_log();
            // Refuse the first spending pause's head update, after the withdrawal is prepared.
            fixture.backend.fail_once(0);
            account_wake(
                &mut fixture,
                vec![Record::Pause(pause()), Record::RunEnd(end())],
            )
            .await;
            assert_eq!(
                fixture.actor.terminal_spending.outcome(RUN),
                Some(Outcome::NotWritten(Class::Transient))
            );
            let after = fixture.actor.session.open_log();
            assert!(
                before == after,
                "the failed append did not leave bytes in the open log"
            );
        }
    }
    let rows = cards.rows(State::Prepared).await;
    let [ListedWithdrawal::Prepared(identity)] = rows.as_slice() else {
        panic!("the actor did not leave exactly one prepared withdrawal");
    };
    let addr = &identity.session().address;
    let (head, version) = fixture
        .backend
        .read_head(addr)
        .await
        .expect("read the actor's head")
        .expect("head exists");
    let (change, len) = fixture.actor.session.open_log();
    let bytes = fixture
        .backend
        .read_log(addr, &change, 0..len)
        .await
        .expect("read the actor's log bytes");
    let root = fixture.root.join("reopened-evidence");
    drop(fixture);
    check_actor_end(
        &root,
        deployment,
        identity,
        ActorLog {
            head,
            version,
            change,
            bytes,
        },
        expected,
    )
    .await;
}

macro_rules! actor_evidence_test {
    ($name:ident, $case:expr, $answer:ident) => {
        #[tokio::test]
        async fn $name() {
            saved_end_evidence(stringify!($name), $case, ReconcileOutcome::$answer).await;
        }
    };
}

actor_evidence_test!(saved_actor_stop_confirms, EvidenceCase::Stop, Confirmed);
actor_evidence_test!(
    saved_actor_interrupt_confirms,
    EvidenceCase::Interrupt,
    Confirmed
);
actor_evidence_test!(
    saved_actor_account_end_confirms,
    EvidenceCase::Direct(Origin::AccountLimit),
    Confirmed
);
actor_evidence_test!(
    saved_actor_failed_run_confirms,
    EvidenceCase::Direct(Origin::FailedRun),
    Confirmed
);
actor_evidence_test!(
    saved_actor_opening_close_confirms,
    EvidenceCase::Opening,
    Confirmed
);
// The actor marks a resume that ends in its own batch. What an unmarked one means is tested on
// the records themselves, in `unmarked_resume_blocks_old_pause`.
actor_evidence_test!(
    saved_actor_marked_restart_confirms,
    EvidenceCase::Direct(Origin::Restart {
        recorded_resume: false
    }),
    Confirmed
);
actor_evidence_test!(
    saved_actor_refusal_before_any_log_bytes_is_not_committed,
    EvidenceCase::BeforeWrite,
    NotCommitted
);

#[tokio::test]
async fn spending_actor_opening_refusal_answers_the_sender_without_retrying_an_end() {
    let mut f = Fixture::new("opening-no-preparation", Lane::Admission, vec![]).await;
    let mut cards = Cards::install(&f, false).await;
    let before = f.actor.session.next_seq();
    f.executor.cancel_on_entry.store(true, Ordering::SeqCst);
    let reply = f.begin(RUN, broca_protocol::Delivery::Queue).await;
    f.actor.run_current_to_end().await;
    assert!(matches!(reply.await.unwrap(), SendOutcome::Transient(_)));
    assert_eq!(f.actor.session.next_seq(), before);
    assert!(f.actor.terminal_retry_at().is_none());
    assert!(f.actor.terminal_spending.outcome(RUN).is_none());
    assert!(!f.actor.session.poisoned());
    assert_eq!(f.count_sends(), 0);
    assert!(f.executor.budget.requests.lock().unwrap().is_empty());
    cards.check_empty().await;
    // Once the withdrawal store is ready, only a new submission can create
    // the start and its matching end.
    cards.controller.startup_barrier().await.unwrap();
    f.executor.cancel_on_entry.store(true, Ordering::SeqCst);
    let (stop, driver) = cards.driver();
    f.start().await;
    assert_unused_admission(&f, Some(RUN)).await;
    cards.check_send(&f, RUN).await;
    assert_eq!(f.count_sends(), 0);
    assert!(f.executor.budget.requests.lock().unwrap().is_empty());
    stop.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_actor_stop_in_opening_batch_prepares_the_routing_withdrawal() {
    opening_card("opening-stop", Lane::Admission, false, Some(RUN)).await;
}

#[tokio::test]
async fn spending_actor_input_refusal_in_opening_batch_prepares_the_routing_withdrawal() {
    opening_card("opening-refusal", Lane::Admission, true, Some(RUN)).await;
}

#[tokio::test]
async fn spending_actor_opening_without_a_question_never_prepares_a_withdrawal() {
    opening_card("opening-no-card", Lane::Api, true, None).await;
}

async fn opening_card(name: &str, lane: Lane, refused: bool, question: Option<&str>) {
    use crate::late_results_store::spending::Target;

    let mut f = Fixture::new(name, lane, vec![]).await;
    let mut cards = Cards::install(&f, true).await;
    f.executor.input_refused.store(refused, Ordering::SeqCst);
    f.executor.cancel_on_entry.store(!refused, Ordering::SeqCst);
    f.start().await;
    assert_unused_admission(&f, question).await;
    assert_eq!(f.count_sends(), 0);
    let log = f.actor.session.open_log_records().await.unwrap();
    let (seq, end) = retry::saved_end(&log);
    assert_eq!(
        end.reason,
        if refused {
            RunFinishReason::Error
        } else {
            RunFinishReason::Cancelled
        }
    );
    // The driver has never run. A separate open of the database must already
    // see enough evidence to recover the obligation if the process dies now.
    let Some(question) = question else {
        cards.check_empty().await;
        return;
    };
    assert!(f.executor.budget.requests.lock().unwrap().is_empty());
    assert_eq!(hooks(&f), 0);
    assert!(cards.rows(State::Ready).await.is_empty());
    let rows = cards.rows(State::Prepared).await;
    let [ListedWithdrawal::Prepared(row)] = rows.as_slice() else {
        panic!(
            "expected one prepared withdrawal before starting the driver, found {}",
            rows.len()
        );
    };
    assert!(matches!(row.target(), Target::Routing));
    assert_eq!(row.request_id(), question);
    assert_eq!(row.run().0, RUN);
    assert_eq!(
        row.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    let (stop, driver) = cards.driver();
    cards.check_send(&f, question).await;
    stop.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_actor_stop_returns_only_a_known_reservation() {
    check_stop_reservation("stop-known-reservation", false).await;
}

#[tokio::test]
async fn spending_actor_reopened_stop_does_not_ask_for_a_reservation() {
    check_stop_reservation("stop-unknown-reservation", true).await;
}

#[tokio::test]
async fn spending_actor_a_real_resume_keeps_ordinary_reservation_recovery() {
    let mut fixture = Fixture::new("resumed-reservation", Lane::Api, pending()).await;
    let mut cards = Cards::install(&fixture, true).await;
    fixture.start().await;
    let mut fixture = fixture.reopen().await;
    let previous = fixture.actor.session.next_seq() - 1;
    // A resume in its own batch means the turn used the answer, not that Stop
    // abandoned the question. The subsequent failure still owes normal cleanup.
    fixture
        .actor
        .session
        .append(&[resumed(previous)], true)
        .await
        .unwrap();
    let owner = fixture.executor.budget.clone();
    owner
        .release_lookups
        .lock()
        .unwrap()
        .push_back(BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        )));
    let requests = owner.requests.lock().unwrap().len();
    direct(&mut fixture, Origin::FailedRun).await.unwrap();
    assert_eq!(owner.requests.lock().unwrap().len(), requests + 1);
    assert_eq!(
        *owner.released.lock().unwrap(),
        [(RUN.into(), "run-hold".into())]
    );
    cards.check_empty().await;
}

#[tokio::test]
async fn spending_actor_resumes_with_a_nonterminal_mark_when_cards_are_installed() {
    check_saved_spending_resume("spending-resume-with-cards", Some(false)).await;
}

#[tokio::test]
async fn spending_actor_resumes_without_a_mark_when_cards_are_absent() {
    check_saved_spending_resume("spending-resume-without-cards", None).await;
}

#[tokio::test]
async fn spending_actor_quiet_reminder_end_preserves_normal_card_resume_and_release() {
    use broca_records::record::{OpaqueJson, PlanManifest};
    use broca_session_store::record::Placement;

    let mut replies = pending();
    replies.push(BudgetReply::answer(Verdict::allow_with_hold(
        "run-hold",
        RESET + 600_000,
    )));
    replies.push(BudgetReply::answer(Verdict::Refuse { limit: limit(21) }));
    let mut fixture = Fixture::new("quiet-reminder-after-card", Lane::Api, replies).await;
    let mut cards = Cards::install(&fixture, true).await;
    let mut request = request("Continue when the limit clears.");
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "gateway".into(),
    });
    let manifest = Arc::new(PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: OpaqueJson::from_json_text(
            json!({
                "senders": [{"module": "gateway", "person": true}],
                "answer_check": {"tool": "read", "text": "Answer through read."},
            })
            .to_string(),
        )
        .unwrap(),
        plan_identity: "spending-resume-plan".into(),
        composition_digest: "composition".into(),
        tools: Arc::new(request.tools.take().unwrap()),
        system_text: String::new(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: Vec::new(),
        declarations: Vec::new(),
    });
    request.policy_allowed = Default::default();
    let started = fixture
        .begin_request(
            RUN,
            broca_protocol::Delivery::Queue,
            request,
            Some(Box::new(crate::session_cmd::SendPlan {
                identity: manifest.plan_identity.clone(),
                manifest: Some(manifest),
                model_check: None,
            })),
        )
        .await;
    fixture.actor.run_current_to_end().await;
    assert!(matches!(started.await.unwrap(), SendOutcome::Active { .. }));
    assert_eq!(
        fixture.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    assert_eq!(fixture.count_sends(), 0);

    let before = fixture.actor.session.next_seq();
    fixture.tick(RESET).await;
    assert_eq!(
        fixture.count_sends(),
        1,
        "the reminder refusal sent no request"
    );
    let saved = fixture.backend.power_loss();
    let saved = Session::view(&saved, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let records = saved.records_from(before).await.unwrap();
    let resumes: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::Resumed(resumed) => Some((*seq, resumed.terminal_batch)),
            _ => None,
        })
        .collect();
    let [(resume_at, Some(false))] = resumes.as_slice() else {
        panic!("expected one real spending resume: {resumes:?}");
    };
    let (end_at, end) = retry::saved_end(&records);
    assert!(records.iter().any(|(seq, record)| *resume_at < *seq
        && *seq < end_at
        && matches!(record, Record::Input(input) if input.placement == Placement::AnswerCheck)));
    assert_eq!(end.reason, RunFinishReason::Completed);
    assert!(records
        .iter()
        .all(|(_, record)| !matches!(record, Record::Pause(_))));
    cards.check_empty().await;
    broca_test_support::wait_until("release of the completed run's reservation", || async {
        let releases = fixture.executor.budget.released.lock().unwrap();
        if *releases == [(RUN.into(), "run-hold".into())] {
            Ok(())
        } else {
            Err(format!("released reservations: {releases:?}"))
        }
    })
    .await;
}

async fn check_saved_spending_resume(name: &str, mark: Option<bool>) {
    let mut replies = pending();
    replies.push(BudgetReply::answer(Verdict::allow()));
    let mut fixture = Fixture::new(name, Lane::Api, replies).await;
    let _cards = if mark.is_some() {
        Some(Cards::install(&fixture, true).await)
    } else {
        None
    };
    fixture.start().await;
    assert_eq!(fixture.count_sends(), 0);
    assert_eq!(
        fixture.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    let before = fixture.actor.session.next_seq();

    fixture.tick(RESET).await;
    assert_eq!(fixture.count_sends(), 1);
    let durable = fixture.backend.power_loss();
    let saved = Session::view(&durable, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let records = saved.records_from(before).await.unwrap();
    let resumes: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::Resumed(resumed) => {
                assert_eq!(resumed.run_id, RUN);
                Some((*seq, resumed.terminal_batch))
            }
            _ => None,
        })
        .collect();
    let [(resume_at, field)] = resumes.as_slice() else {
        panic!("expected one persisted resume: {resumes:?}");
    };
    assert_eq!(*field, mark, "the decoded field in the durable log");
    let (end_at, end) = retry::saved_end(&records);
    assert!(*resume_at < end_at);
    assert_eq!(end.reason, RunFinishReason::Completed);
}

async fn check_stop_reservation(name: &str, reopen: bool) {
    let mut fixture = Fixture::new(name, Lane::Api, pending()).await;
    let mut cards = Cards::install(&fixture, true).await;
    fixture.start().await;
    if reopen {
        fixture = fixture.reopen().await;
    }
    let id = RunId(RUN.into());
    assert_eq!(
        fixture.actor.paused(),
        Some((id.clone(), PauseReason::SpendLimit))
    );
    let (stop, driver) = cards.driver();
    let owner = &fixture.executor.budget;
    // A lookup after Stop could claim a grant that was never available to this turn.
    owner
        .release_lookups
        .lock()
        .unwrap()
        .push_back(BudgetReply::answer(Verdict::allow_with_hold(
            "later-grant",
            RESET + 600_000,
        )));
    let requests = owner.requests.lock().unwrap().len();
    assert!(requests > 0);
    let models = fixture.count_sends();
    assert_eq!(
        fixture
            .actor
            .cancel(&id, broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    fixture.actor.run_current_to_end().await;
    cards.check_send(&fixture, &format!("{RUN}:step-1")).await;
    fixture.actor.release_finished_budget(&id).await;
    stop.cancel();
    driver.await.unwrap();
    assert_eq!(fixture.count_sends(), models);
    assert_eq!(
        owner.requests.lock().unwrap().len(),
        requests,
        "Stop asked for a spending decision"
    );
    assert_eq!(owner.release_lookups.lock().unwrap().len(), 1);
    if reopen {
        assert!(owner.released.lock().unwrap().is_empty());
    } else {
        broca_test_support::wait_for(
            "release of the known reservation",
            owner.release_answered.notified(),
            String::new,
        )
        .await;
        assert_eq!(
            *owner.released.lock().unwrap(),
            [(RUN.into(), "run-hold".into())]
        );
    }
}

fn pause() -> Pause {
    Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(START + 7),
        error: Some(json!({"message":MESSAGE}).into()),
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: SpendLimitReached::new(limit(21)),
            request_id: QUESTION.into(),
            question: SpendLimitQuestion::BudgetOwner,
        })),
        unsettled: None,
        routing_admission: None,
    }
}

fn end() -> RunEnd {
    RunEnd {
        run_id: RUN.into(),
        reason: RunFinishReason::Interrupted,
        usage: Some(Default::default()),
        ts_ms: Some(START + 8),
        retries_used: 0,
        interrupt_reason: Some("runner_crash".into()),
        error: Some(json!({"class":"permanent", "message":MESSAGE}).into()),
    }
}

fn resumed(previous: u64) -> Record {
    Record::Resumed(Resumed {
        run_id: RUN.into(),
        resumed_from_seq: previous,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

async fn direct(fixture: &mut Fixture, origin: Origin) -> Result<(), String> {
    direct_over(&mut fixture.actor, origin).await
}

async fn direct_over<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    origin: Origin,
) -> Result<(), String> {
    let id = RunId(RUN.into());
    match origin {
        Origin::FailedRun => {
            actor.end_failed_run(&id, MESSAGE.into()).await;
            if !actor.terminal_held() {
                actor.release_finished_budget(&id).await;
                actor.bill_owed().await;
            }
            Ok(())
        }
        Origin::Restart { recorded_resume } => {
            actor
                .end_restart_refused(&id, MESSAGE.into(), recorded_resume)
                .await
        }
        Origin::AccountLimit => {
            actor
                .refuse_account_limit_resume(&id, ErrorClass::Permanent, MESSAGE.into())
                .await
        }
        Origin::Loop => unreachable!(),
    }
}

#[tokio::test]
async fn spending_actor_direct_ends_respect_the_controller_and_the_effective_pause() {
    for (name, origin, controller, earlier_resume, later_pause) in [
        ("failed", Origin::FailedRun, true, false, false),
        (
            "restart",
            Origin::Restart {
                recorded_resume: false,
            },
            true,
            false,
            false,
        ),
        (
            "resume-first",
            Origin::Restart {
                recorded_resume: true,
            },
            true,
            true,
            false,
        ),
        (
            "pause-after-resume",
            Origin::Restart {
                recorded_resume: true,
            },
            true,
            true,
            true,
        ),
        ("legacy-failed", Origin::FailedRun, false, false, false),
        (
            "legacy-restart",
            Origin::Restart {
                recorded_resume: false,
            },
            false,
            false,
            false,
        ),
        ("legacy-account", Origin::AccountLimit, false, false, false),
    ] {
        let mut fixture = Fixture::new(name, Lane::Api, pending()).await;
        fixture.actor.billing = Some(crate::store_billing::StoreBilling {
            index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        });
        fixture.start().await;
        if earlier_resume {
            let previous = fixture.actor.session.next_seq() - 1;
            fixture
                .actor
                .session
                .append(&[resumed(previous)], true)
                .await
                .unwrap();
        }
        if later_pause {
            fixture
                .actor
                .session
                .append(&[Record::Pause(pause())], true)
                .await
                .unwrap();
        }
        let cards = if controller {
            Some(Cards::install(&fixture, true).await)
        } else {
            None
        };
        let driver = cards.as_ref().map(Cards::driver);
        let first = fixture.actor.session.next_seq();
        direct(&mut fixture, origin).await.unwrap();
        let records = fixture.actor.session.records_from(first).await.unwrap();
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::Billed(billed) if billed.run_id == RUN))
                .count(),
            1
        );
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::RunEnd(_)))
                .count(),
            1
        );
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::Resumed(_)))
                .count(),
            usize::from(
                origin
                    == (Origin::Restart {
                        recorded_resume: false
                    })
            )
        );
        for (_, record) in &records {
            if let Record::Resumed(resumed) = record {
                assert_eq!(resumed.terminal_batch, controller.then_some(true), "{name}");
            }
        }
        broca_test_support::wait_until("release of the finished run's reservation", || async {
            let count = fixture.executor.budget.released.lock().unwrap().len();
            (count == 1)
                .then_some(())
                .ok_or_else(|| format!("{count} releases"))
        })
        .await;
        if let Some(mut cards) = cards {
            if earlier_resume && !later_pause {
                cards.check_empty().await;
            } else {
                let question = if later_pause {
                    QUESTION.into()
                } else {
                    format!("{RUN}:step-1")
                };
                cards.check_send(&fixture, &question).await;
            }
            let (stop, driver) = driver.unwrap();
            stop.cancel();
            driver.await.unwrap();
            assert_eq!(hooks(&fixture), 0);
        } else if origin != Origin::AccountLimit {
            broca_test_support::wait_until("legacy hook observes the terminal", || async {
                (hooks(&fixture) == 1)
                    .then_some(())
                    .ok_or_else(|| "waiting for the hook".into())
            })
            .await;
        } else {
            assert_eq!(hooks(&fixture), 0);
        }
    }
}

#[tokio::test]
async fn spending_actor_direct_pause_reads_fail_before_any_close_out_record() {
    use crate::store_media::tests::spending::backend::FaultBackend;
    use broca_session_store::backend::BackendError;

    for (name, origin) in [
        ("failed-cold-pause", Origin::FailedRun),
        (
            "restart-cold-pause",
            Origin::Restart {
                recorded_resume: false,
            },
        ),
        ("account-cold-pause", Origin::AccountLimit),
    ] {
        let mut fixture = Fixture::new(name, Lane::Api, pending()).await;
        fixture.start().await;
        fixture.actor.session.seal(None, START).await.unwrap();
        let mut cards = Cards::install(&fixture, true).await;
        for (error, class) in [
            (
                BackendError::Io(std::io::Error::other(MESSAGE)),
                Class::Transient,
            ),
            (BackendError::Corrupt(MESSAGE), Class::Permanent),
        ] {
            let backend: &'static FaultBackend =
                Box::leak(Box::new(FaultBackend::over(fixture.backend.power_loss())));
            let session =
                Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
                    .await
                    .unwrap();
            let mut actor = StoreActor::new(
                bind(),
                session,
                fixture.executor.clone(),
                Box::new(fixture.parts.clone()),
            );
            let before = actor.session.next_seq();
            backend.fail_object_read(error);
            let result = direct_over(&mut actor, origin).await;
            if origin != Origin::FailedRun {
                assert!(result.unwrap_err().contains(terminal::REFUSAL));
            }
            let d = actor.terminal_spending.disposition.as_ref().unwrap();
            assert_eq!(d.outcome, Outcome::Refused(class));
            assert_eq!(d.attempt.origin, origin);
            assert!(matches!(d.attempt.question, terminal::Question::Unread));
            assert_eq!(
                d.attempt.end.reason,
                if origin == Origin::FailedRun {
                    RunFinishReason::Error
                } else {
                    RunFinishReason::Interrupted
                }
            );
            assert_eq!(
                d.attempt.end.error.as_ref().unwrap().parse()["message"],
                MESSAGE
            );
            assert_eq!(actor.session.next_seq(), before);
            assert!(!actor.session.poisoned());
            assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
            cards.check_empty().await;
        }
    }
}

#[tokio::test]
async fn spending_actor_close_out_helper_read_failure_does_not_invoke_the_writer() {
    use crate::store_media::tests::spending::backend::FaultBackend;
    use broca_session_store::backend::BackendError;

    let mut fixture = Fixture::new("failed-helper-read", Lane::Api, pending()).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let backend: &'static FaultBackend =
        Box::leak(Box::new(FaultBackend::over(fixture.backend.power_loss())));
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let mut actor = StoreActor::new(
        bind(),
        session,
        fixture.executor.clone(),
        Box::new(fixture.parts.clone()),
    );
    let before = actor.session.next_seq();
    backend.fail_log_read(BackendError::Io(std::io::Error::other(MESSAGE)));
    actor
        .end_failed_run(&RunId(RUN.into()), MESSAGE.into())
        .await;
    let d = actor.terminal_spending.disposition.as_ref().unwrap();
    assert_eq!(d.outcome, Outcome::Refused(Class::Transient));
    assert_eq!(d.attempt.origin, Origin::FailedRun);
    assert!(matches!(
        d.attempt.question,
        terminal::Question::Known { retained: None, .. }
    ));
    assert_eq!(actor.session.next_seq(), before);
    assert!(!actor.session.poisoned());
    cards.check_empty().await;
}

async fn account_wake(fixture: &mut Fixture, records: Vec<Record>) {
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    fixture.set_time(timer.resume_not_before_ms + 1);
    *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
        mode: StoreRunMode::Resume,
        records,
    });
    fixture.actor.wake_account_limit(timer).await.unwrap();
    assert!(fixture.actor.run.as_ref().unwrap().account_limit_resume);
    fixture.actor.run_current_to_end().await;
}

#[tokio::test]
async fn spending_placement_changed_leaves_the_previous_card_and_hold_alone() {
    use broca_session_store::keys::Cipher;
    for (name, cipher, restart) in [
        ("plain-live-placement", Cipher::None, false),
        ("plain-restarted-placement", Cipher::None, true),
        ("encrypted-live-placement", Cipher::XChaCha20Poly1305, false),
        (
            "encrypted-restarted-placement",
            Cipher::XChaCha20Poly1305,
            true,
        ),
    ] {
        let mut fixture = Fixture::with_deployment(
            RUN,
            name,
            Lane::Continuation,
            pending(),
            deployment().creating(cipher),
        )
        .await;
        let mut cards = Cards::install(&fixture, true).await;
        fixture.start().await;
        if restart {
            fixture = fixture.reopen().await;
        }
        let sends = fixture.count_sends();
        let questions = fixture.executor.budget.requests.lock().unwrap().len();
        let mut end = end();
        end.reason = RunFinishReason::Error;
        end.interrupt_reason = None;
        end.error = Some(json!({"provider_code":"account_selection_final", "class":"permanent", "message":"The placement changed.", "cause":"spending_placement_changed"}).into());
        *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
            mode: StoreRunMode::RecheckSpendLimit,
            records: vec![Record::RunEnd(end)],
        });
        fixture.tick(RESET).await;
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Error));
        assert_eq!(
            run.end_error.as_ref().unwrap()["cause"],
            "spending_placement_changed"
        );
        assert_eq!(fixture.count_sends(), sends);
        assert_eq!(
            fixture.executor.budget.requests.lock().unwrap().len(),
            questions
        );
        assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
        assert_eq!(hooks(&fixture), 0);
        cards.check_empty().await;
    }
}

/// A no answers the card, so the turn that ends with it leaves no card to close.
#[tokio::test]
async fn a_declined_card_is_answered_and_owes_no_closing() {
    for restart in [false, true] {
        let mut fixture = Fixture::new("declined-card", Lane::Continuation, pending()).await;
        let mut cards = Cards::install(&fixture, true).await;
        fixture.start().await;
        if restart {
            fixture = fixture.reopen().await;
        }
        let mut declined = serde_json::to_value(limit(21)).unwrap();
        declined["reason"] = json!("declined");
        let mut end = end();
        end.reason = RunFinishReason::Error;
        end.interrupt_reason = None;
        end.error = Some(
            json!({
                "provider_code": "spend_limit_reached",
                "class": "permanent",
                "message": "The cost was declined.",
                "detail": {"limit": declined},
            })
            .into(),
        );
        *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
            mode: StoreRunMode::RecheckSpendLimit,
            records: vec![Record::RunEnd(end)],
        });
        fixture.tick(RESET).await;
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Error));
        assert_eq!(hooks(&fixture), 0, "restarted: {restart}");
        cards.check_empty().await;
    }
}

#[tokio::test]
async fn spending_actor_account_limit_fallback_owes_only_the_pause_written_by_the_wake() {
    for writes_spend in [false, true] {
        let mut fixture = Fixture::new(
            if writes_spend {
                "account-spend"
            } else {
                "account-only"
            },
            Lane::AccountLimit,
            vec![BudgetReply::answer(Verdict::allow_with_hold(
                "run-hold",
                RESET + 600_000,
            ))],
        )
        .await;
        fixture.start().await;
        let mut cards = Cards::install(&fixture, true).await;
        let (stop, driver) = cards.driver();
        let first = fixture.actor.session.next_seq();
        account_wake(
            &mut fixture,
            if writes_spend {
                vec![Record::Pause(pause())]
            } else {
                vec![]
            },
        )
        .await;
        let records = fixture.actor.session.records_from(first).await.unwrap();
        let Record::RunEnd(end) = &records.last().unwrap().1 else {
            panic!("the fallback did not close the run")
        };
        assert_eq!(end.reason, RunFinishReason::Interrupted);
        assert_eq!(end.interrupt_reason.as_deref(), Some("runner_crash"));
        if writes_spend {
            cards.check_send(&fixture, QUESTION).await;
        } else {
            cards.check_empty().await;
        }
        assert_eq!(hooks(&fixture), 0);
        stop.cancel();
        driver.await.unwrap();
    }
}

#[tokio::test]
async fn spending_actor_refusal_keeps_the_unsaved_pause_and_suppresses_account_limit_fallback() {
    let mut fixture = Fixture::new(
        "account-retained",
        Lane::AccountLimit,
        vec![BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        ))],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, false).await;
    let first = fixture.actor.session.next_seq();
    let supplied_pause = pause();
    let supplied_end = end();
    account_wake(
        &mut fixture,
        vec![
            Record::Pause(supplied_pause.clone()),
            Record::RunEnd(supplied_end.clone()),
        ],
    )
    .await;
    let d = fixture
        .actor
        .terminal_spending
        .disposition
        .as_ref()
        .unwrap();
    assert_eq!(d.outcome, Outcome::Refused(Class::Transient));
    assert_eq!(d.attempt.origin, Origin::Loop);
    assert_eq!(d.attempt.end.reason, supplied_end.reason);
    assert_eq!(
        d.attempt.end.interrupt_reason,
        supplied_end.interrupt_reason
    );
    assert_eq!(d.attempt.end.error, supplied_end.error);
    assert_retained(d, &supplied_pause);
    assert_eq!(fixture.actor.session.next_seq(), first);
    assert!(!fixture.actor.session.poisoned());
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    // A Stop joins the terminal already waiting, without starting a replacement close-out.
    let id = RunId(RUN.into());
    assert_eq!(
        fixture
            .actor
            .cancel(&id, broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    assert!(fixture.actor.run.is_none());
    let d = fixture
        .actor
        .terminal_spending
        .disposition
        .as_ref()
        .unwrap();
    assert_eq!(d.outcome, Outcome::Refused(Class::Transient));
    assert_eq!(d.attempt.end.reason, supplied_end.reason);
    assert_retained(d, &supplied_pause);
    let records = fixture.actor.session.records_from(first).await.unwrap();
    assert!(matches!(
        records.as_slice(),
        [(_, Record::CancelRequest(_))]
    ));
    cards.check_empty().await;
    assert_eq!(hooks(&fixture), 0);
}

fn assert_retained(d: &terminal::Disposition, pause: &Pause) {
    let terminal::Question::Known {
        evidence,
        retained: Some(saved),
    } = &d.attempt.question
    else {
        panic!("the actor lost the unpublished pause")
    };
    assert_eq!(evidence.request_id, QUESTION);
    assert_eq!(saved.as_ref(), pause);
}

#[tokio::test]
async fn spending_actor_not_written_terminal_keeps_the_pause_and_has_no_fallback() {
    let mut fixture = Fixture::new(
        "account-unwritten",
        Lane::AccountLimit,
        vec![BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        ))],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let at = fixture.actor.session.next_seq();
    let log = fixture.actor.session.open_log();
    let pause = pause();
    let end = end();
    fixture.backend.fail_once(0); // The first spending pause updates the session head before the log.
    account_wake(
        &mut fixture,
        vec![Record::Pause(pause.clone()), Record::RunEnd(end.clone())],
    )
    .await;
    let d = fixture
        .actor
        .terminal_spending
        .disposition
        .as_ref()
        .unwrap();
    assert_eq!(d.outcome, Outcome::NotWritten(Class::Transient));
    assert_eq!(d.attempt.origin, Origin::Loop);
    assert_eq!(d.attempt.end.reason, end.reason);
    assert_eq!(d.attempt.end.interrupt_reason, end.interrupt_reason);
    assert_eq!(d.attempt.end.error, end.error);
    assert_retained(d, &pause);
    assert_eq!(fixture.actor.session.next_seq(), at);
    assert_eq!(fixture.actor.session.open_log(), log);
    assert!(!fixture.actor.session.poisoned());
    assert!(matches!(
        cards.rows(State::Prepared).await.as_slice(),
        [ListedWithdrawal::Prepared(_)]
    ));
    assert!(cards.rows(State::Ready).await.is_empty());
    assert!(cards.sent.try_recv().is_err());
    assert_eq!(hooks(&fixture), 0);
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn spending_actor_failed_log_append_quarantines_through_stop_interrupt_and_wake() {
    let mut fixture = Fixture::new(
        "account-uncertain",
        Lane::AccountLimit,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::allow()),
        ],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    let models = fixture.count_sends();
    let at = fixture.actor.session.next_seq();
    // Let the session-head update sync, then fail the log append with no bytes written.
    fixture.backend.fail_once(1);
    account_wake(
        &mut fixture,
        vec![Record::Pause(pause()), Record::RunEnd(end())],
    )
    .await;
    assert!(fixture.actor.session.poisoned());
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Uncertain)
    );
    assert!(fixture.actor.terminal_retry_at().is_none());
    assert_eq!(
        fixture
            .actor
            .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Error(terminal::REFUSAL.into())
    );
    assert!(
        matches!(fixture.begin("later-interrupt", broca_protocol::Delivery::Interrupt).await.await.unwrap(), SendOutcome::Error(message) if message == terminal::REFUSAL)
    );
    fixture.actor.wake_account_limit(timer).await.unwrap();
    fixture.actor.end_paused().await;
    fixture.tick(RESET + 100_000).await;
    assert!(fixture.actor.run.is_none());
    assert_eq!(fixture.count_sends(), models);
    assert_eq!(fixture.actor.session.next_seq(), at);
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    assert_eq!(hooks(&fixture), 0);
    assert!(matches!(
        cards.rows(State::Prepared).await.as_slice(),
        [ListedWithdrawal::Prepared(_)]
    ));
    assert!(cards.rows(State::Ready).await.is_empty());
    assert!(cards.sent.try_recv().is_err());

    let mut fixture = fixture.reopen().await;
    assert!(fixture.actor.terminal_spending.outcome(RUN).is_none());
    assert_eq!(fixture.actor.paused().unwrap().1, PauseReason::AccountLimit);
    assert_eq!(
        fixture
            .actor
            .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    fixture.actor.run_current_to_end().await;
    let next = fixture
        .begin("new-turn", broca_protocol::Delivery::Queue)
        .await;
    fixture.actor.run_current_to_end().await;
    assert!(matches!(next.await.unwrap(), SendOutcome::Active { .. }));
    assert_eq!(
        fixture
            .actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(RunFinishReason::Completed)
    );
    assert_eq!(fixture.count_sends(), models + 1);
    assert!(cards.sent.try_recv().is_err());
}

#[tokio::test]
async fn spending_actor_uncertain_account_wake_leaves_the_visible_pause_quarantined() {
    let mut fixture = Fixture::new(
        "account-uncertain-visible-pause",
        Lane::AccountLimit,
        vec![BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        ))],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    let original = fixture.actor.session.records_from(1).await.unwrap();
    let original_pause = fixture
        .actor
        .session
        .newest_pause(RUN)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original_pause.1.reason, PauseReason::AccountLimit);
    let at = fixture.actor.session.next_seq();
    let log = fixture.actor.session.open_log();
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    let models = fixture.count_sends();
    let rechecks = fixture.executor.rechecks.load(Ordering::SeqCst);
    let budget_requests = fixture.executor.budget.requests.lock().unwrap().len();
    let released = fixture.actor.spend_release_scheduled.clone();

    // The first spending pause updates the session head before appending to the log.
    fixture.backend.fail_once(0);
    fixture.actor.terminal_spending.after_append_fault =
        Some(terminal::AfterAppendFault::ChangedLogOnError);
    account_wake(
        &mut fixture,
        vec![Record::Pause(pause()), Record::RunEnd(end())],
    )
    .await;
    assert!(fixture.actor.terminal_spending.after_append_fault.is_none());
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Uncertain)
    );
    assert!(!fixture.actor.session.poisoned());
    assert_eq!(
        fixture.actor.paused(),
        Some((RunId(RUN.into()), PauseReason::AccountLimit))
    );
    assert_eq!(
        fixture.actor.session.records_from(1).await.unwrap(),
        original
    );

    fixture.actor.wake_account_limit(timer).await.unwrap();
    assert!(fixture.actor.account_limit_timer.is_none());
    assert!(fixture.actor.run.is_none());
    assert!(matches!(
        fixture.begin("interrupt-visible-pause", broca_protocol::Delivery::Interrupt).await.await.unwrap(),
        SendOutcome::Error(message) if message == terminal::REFUSAL
    ));
    assert!(fixture.actor.run.is_none());
    assert_eq!(
        fixture
            .actor
            .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Error(terminal::REFUSAL.into())
    );
    fixture.actor.end_paused().await;
    fixture.tick(RESET + 100_000).await;
    assert!(fixture.actor.run.is_none());
    // Tool work also requires a run job. Only the original account-limit wake was dispatched.
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs + 1
    );
    assert_eq!(fixture.count_sends(), models);
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), rechecks);
    assert_eq!(
        fixture.executor.budget.requests.lock().unwrap().len(),
        budget_requests
    );
    assert_eq!(hooks(&fixture), 0);
    assert_eq!(fixture.actor.spend_release_scheduled, released);
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());

    assert!(!fixture.actor.session.poisoned());
    assert_eq!(fixture.actor.session.next_seq(), at);
    assert_eq!(fixture.actor.session.open_log(), log);
    assert_eq!(
        fixture.actor.session.newest_pause(RUN).await.unwrap(),
        Some(original_pause)
    );
    let current = fixture.actor.session.records_from(1).await.unwrap();
    assert_eq!(current, original);
    assert!(!current
        .iter()
        .any(|(_, record)| matches!(record, Record::CancelRequest(_) | Record::RunEnd(_))));
    let prepared = cards.rows(State::Prepared).await;
    let [ListedWithdrawal::Prepared(row)] = prepared.as_slice() else {
        panic!("expected one prepared row")
    };
    assert_eq!(
        row.end(),
        End::Run {
            terminal_sequence: at + 1
        }
    );
    assert_eq!(row.request_id(), QUESTION);
    assert!(!cards.controller.has_local_confirmation(row));
    assert!(cards.rows(State::Ready).await.is_empty());
    assert!(cards.sent.try_recv().is_err());
}

#[tokio::test]
async fn spending_actor_direct_refusals_do_not_report_private_fields() {
    let logs = broca_test_support::LogCapture::new();
    for (name, origin) in [
        ("failed-log", Origin::FailedRun),
        (
            "restart-log",
            Origin::Restart {
                recorded_resume: false,
            },
        ),
        ("account-log", Origin::AccountLimit),
    ] {
        let mut fixture = Fixture::new(name, Lane::Api, pending()).await;
        fixture.start().await;
        fixture
            .actor
            .session
            .append(&[Record::Pause(pause())], true)
            .await
            .unwrap();
        let mut cards = Cards::install(&fixture, false).await;
        let first = fixture.actor.session.next_seq();
        let error = logs.scope_future(direct(&mut fixture, origin)).await;
        if origin != Origin::FailedRun {
            let error = error.unwrap_err();
            assert!(error.contains(terminal::REFUSAL));
            for sentinel in [QUESTION, MESSAGE, RUN, &fixture.actor.key.session] {
                assert!(!error.contains(sentinel));
            }
        }
        let d = fixture
            .actor
            .terminal_spending
            .disposition
            .as_ref()
            .unwrap();
        assert_eq!(d.outcome, Outcome::Refused(Class::Transient));
        assert_eq!(d.attempt.origin, origin);
        assert!(matches!(
            d.attempt.question,
            terminal::Question::Known { retained: None, .. }
        ));
        assert_eq!(fixture.actor.session.next_seq(), first);
        assert!(!fixture.actor.session.poisoned());
        assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
        assert_eq!(hooks(&fixture), 0);
        cards.check_empty().await;
    }
    let events = logs.events();
    let checks = events
        .iter()
        .filter(|event| event.message() == "a spending terminal did not pass the writer checks");
    assert_eq!(checks.count(), 3);
    for event in events {
        assert!(!event.fields.contains_key("session"));
        assert!(!event.fields.contains_key("run_id"));
        assert!(event
            .fields
            .values()
            .all(|value| !value.contains(QUESTION) && !value.contains(MESSAGE)));
    }
}

#[tokio::test]
async fn spending_actor_invalid_question_stops_automatic_dispatch_but_not_new_stop_or_interrupt() {
    let mut fixture = Fixture::new(
        "account-permanent",
        Lane::AccountLimit,
        vec![BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        ))],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let mut malformed = pause();
    malformed.spend_limit = None;
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    let at = fixture.actor.session.next_seq();
    account_wake(
        &mut fixture,
        vec![Record::Pause(malformed), Record::RunEnd(end())],
    )
    .await;
    assert_invalid(&fixture, RunFinishReason::Interrupted);
    assert_eq!(fixture.actor.session.next_seq(), at);
    let id = RunId(RUN.into());
    assert_eq!(
        fixture
            .actor
            .cancel(&id, broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    fixture.actor.run_current_to_end().await;
    assert_invalid(&fixture, RunFinishReason::Cancelled);
    let next = fixture
        .begin("next-interrupt", broca_protocol::Delivery::Interrupt)
        .await;
    assert!(matches!(next.await.unwrap(), SendOutcome::Pending { .. }));
    assert!(
        fixture.actor.run.is_some(),
        "a new interrupt did not get an attempt"
    );
    fixture.actor.run_current_to_end().await;
    assert_invalid(&fixture, RunFinishReason::Cancelled);
    assert!(fixture.actor.unfinished_run().unwrap().cancel.is_some());
    assert!(fixture.actor.interrupt_waits_on_pause());
    let at = fixture.actor.session.next_seq();
    let models = fixture.count_sends();
    fixture.actor.wake_account_limit(timer).await.unwrap();
    fixture.actor.end_paused().await;
    fixture.actor.drain().await;
    fixture.tick(RESET + 100_000).await;
    assert!(fixture.actor.run.is_none());
    assert_eq!(fixture.actor.session.next_seq(), at);
    assert_eq!(fixture.count_sends(), models);
    assert_eq!(hooks(&fixture), 0);
    cards.check_empty().await;
}

fn assert_invalid(fixture: &Fixture, reason: RunFinishReason) {
    let d = fixture
        .actor
        .terminal_spending
        .disposition
        .as_ref()
        .unwrap();
    assert_eq!(d.outcome, Outcome::Refused(Class::Permanent));
    assert!(matches!(d.attempt.question, terminal::Question::Invalid));
    assert_eq!(d.attempt.end.reason, reason);
    assert!(fixture.actor.run.is_none());
}

#[tokio::test]
async fn spending_terminal_permanent_refusal_blocks_recovery_and_account_wake() {
    let mut fixture = Fixture::new(
        "no-automatic-terminal-after-refusal",
        Lane::AccountLimit,
        vec![BudgetReply::answer(Verdict::allow_with_hold(
            "run-hold",
            RESET + 600_000,
        ))],
    )
    .await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    let mut malformed = pause();
    malformed.spend_limit = None;
    account_wake(
        &mut fixture,
        vec![Record::Pause(malformed), Record::RunEnd(end())],
    )
    .await;
    assert_eq!(
        fixture
            .actor
            .cancel(&RunId(RUN.into()), broca_records::record::RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    fixture.actor.run_current_to_end().await;
    assert_invalid(&fixture, RunFinishReason::Cancelled);
    assert!(fixture.actor.unfinished_run().unwrap().cancel.is_some());

    let at = fixture.actor.session.next_seq();
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    fixture.actor.recover().await;
    fixture.actor.wake_account_limit(timer).await.unwrap();
    fixture.tick(RESET + 100_000).await;
    assert_invalid(&fixture, RunFinishReason::Cancelled);
    assert_eq!(fixture.actor.session.next_seq(), at);
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs
    );
    cards.check_empty().await;
}

#[tokio::test]
async fn spending_actor_recheck_dispatch_clears_the_hold_only_on_saved_advancement() {
    let mut fixture = Fixture::new("resume-clears-permanent", Lane::Api, pending()).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let mut malformed = pause();
    malformed.spend_limit = None;
    let at = fixture.actor.session.next_seq();
    for batch in [
        vec![Record::Pause(malformed), Record::RunEnd(end())],
        vec![],
        vec![
            resumed(at - 1),
            Record::StepStart(broca_session_store::record::StepStart {
                answer_check: None,
                run_id: RUN.into(),
                step_id: 1,
                mid: None,
                started_at_ms: None,
                account_ref: None,
                steers: Vec::new(),
            }),
        ],
    ] {
        let advancing = matches!(batch.first(), Some(Record::Resumed(_)));
        let run = fixture.actor.unfinished_run().unwrap();
        assert!(run.cancel.is_none());
        let start = fixture.actor.recovery_start(run).unwrap();
        *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
            mode: StoreRunMode::RecheckSpendLimit,
            records: batch,
        });
        fixture
            .actor
            .start_run(start, None, None, StoreRunMode::RecheckSpendLimit)
            .await;
        fixture.actor.run_current_to_end().await;
        if advancing {
            assert!(!fixture.actor.terminal_held());
            let records = fixture.actor.session.records_from(at).await.unwrap();
            assert!(matches!(
                &records[..2],
                [(_, Record::Resumed(_)), (_, Record::StepStart(_))]
            ));
            let Some((_, Record::RunEnd(end))) = records.last() else {
                panic!("the ordinary failed end was suppressed")
            };
            assert_eq!(end.reason, RunFinishReason::Error);
        } else {
            assert_invalid(&fixture, RunFinishReason::Interrupted);
            assert_eq!(fixture.actor.session.next_seq(), at);
        }
    }
    cards.check_empty().await;
    assert_eq!(hooks(&fixture), 0);
}
