use super::*;
use crate::actor::WarmOutcome;
use crate::late_results_store::spending::{ConfirmedWithdrawal, Withdrawal};
use crate::late_results_store::LateResultsStore;
use crate::spend_card::delivery::{
    Controller, ReconcileOutcome, Reconciliation, SendOutcome, Transport,
};
use crate::spend_card::terminal::{self, AfterAppendFault, Outcome};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_session_store::record::{Pause, SpendLimitPause, SpendLimitQuestion};

struct Services;

#[async_trait::async_trait]
impl Reconciliation for Services {
    async fn reconcile(&self, _: &Withdrawal) -> ReconcileOutcome {
        ReconcileOutcome::Unknown
    }
}

#[async_trait::async_trait]
impl Transport for Services {
    async fn send(&self, _: &ConfirmedWithdrawal) -> SendOutcome {
        panic!("the card driver is not running")
    }
}

#[tokio::test]
async fn spending_actor_quarantined_finished_run_cannot_warm() {
    for uncertain in [true, false] {
        let cipher = Cipher::None;
        let side = super::super::super::side(cipher).await;
        let now = crate::actor::epoch_ms();
        let clock = Arc::new(AtomicU64::new(now));
        let executor = Arc::new(Warming {
            clock: Some(clock.clone()),
            ..Default::default()
        });
        let mut history = converted_at("finished-head", now);
        assert!(matches!(history.records.pop(), Some(Record::Billed(_))));
        let Record::RunEnd(mut end) = history.records.pop().unwrap() else {
            panic!("expected a finished turn with a recorded model request")
        };
        end.ts_ms = Some(now);
        let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
        let controller = Arc::new(
            Controller::new(
                Arc::new(LateResultsStore::open(&side.dir.join("terminal-warm.db")).unwrap()),
                Arc::new(Services),
                Arc::new(Services),
            )
            .with_prepare_deadline_for_test(broca_test_support::EVENT_HANG_GUARD),
        );
        controller.startup_barrier().await.unwrap();
        actor.terminal_spending.after_append_fault = uncertain.then_some(AfterAppendFault::Missing);
        let storage_class = actor.storage_class();
        let run = end.run_id.clone();
        let reason = end.reason;
        let pause = Pause {
            run_id: run.clone(),
            reason: broca_protocol::PauseReason::SpendLimit,
            ts_ms: Some(now),
            error: None,
            account_limit: None,
            spend_limit: Some(Box::new(SpendLimitPause {
                detail: broca_protocol::SpendLimitReached::new(SpendLimit::new(
                    Scope::Overall,
                    Period::Day,
                    20,
                    21,
                    now + 600_000,
                )),
                question: SpendLimitQuestion::BudgetOwner,
                request_id: "warm-test-question".into(),
            })),
            unsettled: None,
            routing_admission: None,
        };
        let mut appends = crate::store_media::RunAppends {
            session: &mut actor.session,
            tool_media: &broca_session_loop::PendingMedia::default(),
            index: &mut actor.media,
            parts: &actor.parts,
            restart_continued: None,
            ended_spend_pause: None,
            terminal: Some(terminal::Writer {
                controller,
                storage_class,
                state: &mut actor.terminal_spending,
                carried: None,
            }),
            start_by: None,
        };
        appends
            .append(&[Record::Pause(pause), Record::RunEnd(end)], true)
            .await
            .unwrap();
        assert_eq!(
            actor.terminal_spending.outcome(&run),
            uncertain.then_some(Outcome::Uncertain)
        );
        assert!(!actor.session.poisoned());
        assert!(actor.paused().is_none());
        assert_eq!(
            actor.session.operations().run.as_ref().unwrap().finished,
            Some(reason)
        );
        let at_end = actor.session.records_from(1).await.unwrap();

        actor.arm_idle_warm().await;
        let registry = side.registry.handle();
        if uncertain {
            assert!(!registry.has_idle_warm(&bind()));
            assert_eq!(actor.idle_warm_due().await.unwrap_err(), terminal::REFUSAL);
        } else {
            let due = actor.idle_warm_due().await.unwrap();
            assert_eq!(registry.idle_warm_due_ms(&bind()), Some(due));
        }
        for idle_auto in [false, true] {
            if idle_auto && !uncertain {
                clock.store(actor.idle_warm_due().await.unwrap(), Ordering::SeqCst);
            }
            let (reply, result) = tokio::sync::oneshot::channel();
            actor.warm(None, reply, idle_auto).await;
            finish_media(&mut actor).await;
            if let Some(pending) = actor.warm.as_mut() {
                let sent = (&mut pending.task).await;
                actor.finish_warm(sent).await;
            }
            let outcome = result.await.unwrap();
            if uncertain {
                assert!(
                    matches!(outcome, WarmOutcome::Error(message) if message == terminal::REFUSAL)
                );
            } else {
                assert!(matches!(outcome, WarmOutcome::Warmed(_)), "{outcome:?}");
            }
        }
        assert_eq!(
            executor.sent.lock().unwrap().len(),
            if uncertain { 0 } else { 2 }
        );
        assert_eq!(
            executor.warm_configs.lock().unwrap().len(),
            if uncertain { 0 } else { 2 }
        );
        assert_eq!(
            executor.quota_configs.lock().unwrap().len(),
            usize::from(!uncertain)
        );
        let records = actor.session.records_from(1).await.unwrap();
        if uncertain {
            assert_eq!(executor.warm_cost_checks.load(Ordering::SeqCst), 0);
            assert_eq!(records, at_end);
        } else {
            assert!(executor.warm_cost_checks.load(Ordering::SeqCst) > 0);
            assert_eq!(
                records
                    .iter()
                    .filter(|(_, record)| matches!(record, Record::Warmed(_)))
                    .count(),
                2
            );
        }
        side.registry.stop_and_seal().await;
    }
}
