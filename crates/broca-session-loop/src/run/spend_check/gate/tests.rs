use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::spend_budget::{Verdict, VerdictRequest};
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_store::backend::MemoryBackend;
use broca_session_store::keys::Cipher;
use broca_session_store::record::{BillingBinding, Record, StepStart};
use broca_session_store::session::Session;
use serde_json::Value;
use tokio::time::{sleep, timeout_at, Instant};
use tokio_util::sync::CancellationToken;

use super::super::{encode, first, repeat, NewQuestion, Phase, Precheck, ResultOfCheck, RunMember};
use super::{Gate, RunBudget, Wait, Writer};
use crate::session_payer::tests::{a, b, create, raw, scope, start, triple};
use crate::shared::ActorWriter;
use crate::spend_limit::{
    BudgetOwner, BudgetReply, ExactPayer, HoldRelease, Question, RecheckGuard, SpendCheckOwner,
    SpendCheckReply, SpendCheckStamp,
};

const RUN: &str = "fixture-run";
const ISSUER: &str = "tracker";
const HOLD: &str = "hold";
const SINCE: u64 = 10_000;
const TRACKER_BOUND: Duration = Duration::from_millis(300);
const PAYER_DELAY: Duration = Duration::from_millis(270);
const DEBIT_DELAY: Duration = Duration::from_millis(80);

mod placement_wake;

#[derive(Default)]
enum NextPayer {
    #[default]
    Same,
    Slow,
    Changed,
    Interrupted(CancellationToken),
}

#[derive(Default)]
struct Tracker {
    after_lookup: NextPayer,
    now: AtomicU64,
    observations: AtomicUsize,
    questions: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<PayerObservation> {
        let n = self.observations.fetch_add(1, Ordering::SeqCst);
        let payer = if n == 1 {
            match &self.after_lookup {
                NextPayer::Same => a(),
                NextPayer::Slow => {
                    sleep(PAYER_DELAY).await;
                    a()
                }
                NextPayer::Changed => {
                    self.now.store(SINCE + 60_000, Ordering::SeqCst);
                    b()
                }
                NextPayer::Interrupted(cancel) => {
                    self.now.store(SINCE + 60_000, Ordering::SeqCst);
                    cancel.cancel();
                    std::future::pending().await
                }
            }
        } else {
            a()
        };
        Some(PayerObservation::from_service(
            scope.clone(),
            deadline,
            PayerObservationKind::Live {
                epoch: scope.scope_epoch,
                payer: ObservedPayer::Linked(payer),
            },
        ))
    }

    fn writes_spend_checks(&self) -> bool {
        true
    }

    fn must_wait_for_verdict(&self) -> bool {
        true
    }

    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    fn bound(&self) -> Duration {
        TRACKER_BOUND
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: ISSUER.into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            reports_limits: true,
            approves_runs: true,
            releases_unused: false,
            approves_at_placement: true,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        params: Value,
        _: RecheckGuard<'_>,
        deadline: Instant,
        payer: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        let payer = payer.expect("the linked question must carry its own payer permit");
        let confirmed = payer
            .confirmation
            .confirm_payer(&payer.permit)
            .await
            .unwrap();
        let debit = params["est_cost_nanos"].as_u64().unwrap() != 0;
        self.questions.lock().unwrap().push(params);
        drop(confirmed);
        if debit
            && matches!(self.after_lookup, NextPayer::Slow)
            && timeout_at(deadline, sleep(DEBIT_DELAY)).await.is_err()
        {
            return SpendCheckReply::Unanswered;
        }
        SpendCheckReply::Answer(Box::new(Verdict::allow_with_hold(HOLD, 100_000)))
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("a linked chat must not send an unchecked question")
    }

    async fn release(&self, _: HoldRelease<'_>) -> bool {
        panic!("these questions do not end the run or replace its hold")
    }
}

enum Check {
    Placement,
    RecoverHold,
    Repeat,
}

async fn linked_session<'a>(
    store: &'a MemoryBackend,
    scope: &SessionScope,
) -> Session<&'a MemoryBackend> {
    let mut session = create(store, Cipher::None).await;
    let linked = BillingBinding::initial(true, Some("a".into()), Some("p".into()), 0).unwrap();
    let mut run = start(RUN, Some(raw(scope)), false);
    let Record::RunStart(start) = &mut run else {
        unreachable!()
    };
    start.auth_selection =
        Some(serde_json::json!({"credential_id": "key", "auth_method": "apikey"}));
    session
        .append(
            &[
                Record::BillingBinding(linked),
                run,
                Record::StepStart(StepStart {
                    run_id: RUN.into(),
                    step_id: 1,
                    started_at_ms: Some(SINCE),
                    answer_check: None,
                    mid: None,
                    account_ref: None,
                    steers: vec![],
                }),
            ],
            true,
        )
        .await
        .unwrap();
    session
}

async fn save_extension(session: &mut Session<&MemoryBackend>) -> super::super::Question {
    let question = encode(
        broca_session_store::record::StepSpendQuestionInput {
            run_id: RUN.into(),
            step_id: 1,
            placement_id: RUN.into(),
            issuer: ISSUER.into(),
            started_at_ms: SINCE,
            credential_id: "key".into(),
            phase: Phase::Extension,
        },
        SpendCheckStamp {
            agent_id: Some("a".into()),
            project_id: Some("p".into()),
            card: Some(broca_protocol::spend_budget::CardPolicy::Never),
        },
        Some(50),
        Some(HOLD),
        RunMember::Linked(RUN),
        false,
    )
    .unwrap();
    session
        .append(
            &[Record::StepSpendQuestion(Box::new(question.clone()))],
            true,
        )
        .await
        .unwrap();
    question
}

async fn run_check(
    tracker: &Arc<Tracker>,
    budget_session: &str,
    check: Check,
    stop: &CancellationToken,
) -> (ResultOfCheck, bool) {
    let store = MemoryBackend::default();
    let scope = scope(1);
    let mut session = linked_session(&store, &scope).await;
    let triple = triple();
    let budget = RunBudget::new(
        tracker.clone(),
        BindIdentity::new(&triple.project_root, triple.harness, budget_session),
    );
    if matches!(check, Check::RecoverHold) {
        budget.exact_hold_answer(ISSUER, Some(HOLD.into()), None);
        budget.exact_extension_without_hold();
    }
    let question = if matches!(check, Check::Repeat) {
        Some(save_extension(&mut session).await)
    } else {
        None
    };
    let now = || tracker.now.load(Ordering::SeqCst);
    let gate = Gate {
        budget: &budget,
        scope: &scope,
        source: budget.payer_source(),
        wait: Wait::new(None, [None, Some(stop), None]),
        next: None,
        checked_address: false,
        now: &now,
    };
    let cancel = CancellationToken::new();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let checking = async {
        let result = if let Some(question) = question {
            repeat(
                &mut writer,
                &budget,
                question,
                &cancel,
                &now,
                Some(gate),
                Precheck::Ordinary,
            )
            .await
        } else {
            first(
                &mut writer,
                &budget,
                NewQuestion {
                    run_id: RUN,
                    step: 1,
                    credential: "key",
                    estimate: Some(50),
                    credits: false,
                    ordinary_model: true,
                    precheck: Precheck::Ordinary,
                    started: SINCE,
                    scope: Some(&scope),
                    cancel: &cancel,
                },
                Some(gate),
            )
            .await
        };
        drop(writer);
        result.unwrap()
    };
    let serving = async {
        while let Some(request) = link.next().await {
            link.serve(&mut session, request).await;
        }
    };
    let (result, ()) = broca_test_support::wait_for(
        "answer the linked spending check with its writer",
        async { tokio::join!(checking, serving) },
        || "the spending check or its writer did not finish".into(),
    )
    .await;
    let saved_question = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .step_spend_question()
        .is_some();
    (result, saved_question)
}

#[tokio::test]
async fn linked_spend_check_refuses_another_chats_writer_before_observing_the_payer() {
    let tracker = Arc::new(Tracker::default());
    let (result, saved) = run_check(
        &tracker,
        "other-chat",
        Check::Placement,
        &CancellationToken::new(),
    )
    .await;
    assert!(matches!(result, ResultOfCheck::PayerRefused(error)
        if error.provider_code.as_deref() == Some("billing_owner_changed")));
    assert_eq!(tracker.observations.load(Ordering::SeqCst), 0);
    assert!(tracker.questions.lock().unwrap().is_empty());
    assert!(!saved);

    let (result, _) = run_check(
        &tracker,
        &triple().session,
        Check::Placement,
        &CancellationToken::new(),
    )
    .await;
    assert!(matches!(result, ResultOfCheck::Ready));
    assert_eq!(tracker.observations.load(Ordering::SeqCst), 1);
    assert_eq!(tracker.questions.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn linked_spend_check_gives_the_tracker_its_own_time_after_the_payer_wait() {
    let tracker = Arc::new(Tracker {
        after_lookup: NextPayer::Slow,
        ..Tracker::default()
    });
    let started = Instant::now();
    let (result, saved) = run_check(
        &tracker,
        &triple().session,
        Check::RecoverHold,
        &CancellationToken::new(),
    )
    .await;
    assert!(matches!(result, ResultOfCheck::Ready));
    assert!(
        started.elapsed() > TRACKER_BOUND,
        "the debit answered after the old transport deadline"
    );
    assert_eq!(tracker.observations.load(Ordering::SeqCst), 2);
    let questions = tracker.questions.lock().unwrap();
    assert_eq!(questions.len(), 2);
    assert_eq!(questions[0]["est_cost_nanos"], 0);
    assert_eq!(questions[1]["est_cost_nanos"], 50);
    assert_eq!(questions[1]["hold_id"], HOLD);
    assert!(
        !saved,
        "a timely Tracker answer must not leave an outage question"
    );
}

#[tokio::test]
async fn linked_spend_check_timeout_does_not_replace_payer_refusal_or_interruption() {
    for interrupted in [false, true] {
        let stop = CancellationToken::new();
        let tracker = Arc::new(Tracker {
            after_lookup: if interrupted {
                NextPayer::Interrupted(stop.clone())
            } else {
                NextPayer::Changed
            },
            now: AtomicU64::new(SINCE + 59_750),
            ..Tracker::default()
        });
        let (result, _) = run_check(&tracker, &triple().session, Check::Repeat, &stop).await;
        assert_eq!(tracker.now.load(Ordering::SeqCst), SINCE + 60_000);
        if interrupted {
            assert!(matches!(result, ResultOfCheck::PayerWaitInterrupted));
        } else {
            assert!(matches!(result, ResultOfCheck::PayerRefused(error)
                if error.provider_code.as_deref() == Some("billing_owner_changed")));
        }
        assert_eq!(tracker.observations.load(Ordering::SeqCst), 2);
        let questions = tracker.questions.lock().unwrap();
        assert_eq!(
            questions.len(),
            1,
            "only the hold lookup may reach the Tracker"
        );
        assert_eq!(questions[0]["est_cost_nanos"], 0);
    }
}
