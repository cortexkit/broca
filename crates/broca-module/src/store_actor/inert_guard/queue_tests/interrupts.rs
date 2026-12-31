use super::*;
use crate::store_actor::sign_in_probe_tests::registry_over;
use broca_test_support::EVENT_HANG_GUARD;

pub(super) mod cold;
mod retry;

#[derive(Default)]
struct CloseOutProbe {
    jobs: AtomicUsize,
    spending_calls: AtomicUsize,
}

impl CloseOutProbe {
    fn attach(
        actor: &mut StoreActor<impl SessionBackend + Send + Sync + 'static>,
    ) -> (Arc<Self>, Arc<broca_session_loop::spend_limit::RunBudget>) {
        let probe = Arc::new(Self::default());
        actor.executor = Arc::new(ProbedExecutor(probe.clone()));
        let budget = actor
            .budget_for(&RunId("original".into()), StoreRunMode::Resume)
            .unwrap();
        budget.learn_hold("original-hold".into());
        (probe, budget)
    }

    fn assert_quiet(&self, budget: &broca_session_loop::spend_limit::RunBudget) {
        assert_eq!(
            self.jobs.load(Ordering::SeqCst),
            0,
            "no job to report a terminal observation"
        );
        assert_eq!(self.spending_calls.load(Ordering::SeqCst), 0);
        assert!(budget.has_hold(), "the original hold must not be released");
    }
}

struct ProbedExecutor(Arc<CloseOutProbe>);

#[async_trait::async_trait]
impl RunExecutor for ProbedExecutor {
    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        Some(self.0.clone())
    }

    async fn execute_on_store(
        &self,
        _: StoreRunJob,
        _: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.0.jobs.fetch_add(1, Ordering::SeqCst);
        panic!("a guarded interrupt started a run or close-out job");
    }
}

#[async_trait::async_trait]
impl broca_session_loop::spend_limit::BudgetOwner for CloseOutProbe {
    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_protocol::spend_budget::VerdictRequest,
        _: broca_session_loop::spend_limit::Question,
        _: tokio::time::Instant,
    ) -> broca_session_loop::spend_limit::BudgetReply {
        self.spending_calls.fetch_add(1, Ordering::SeqCst);
        broca_session_loop::spend_limit::BudgetReply::Unavailable
    }

    async fn release(&self, _: &str, _: String) -> bool {
        self.spending_calls.fetch_add(1, Ordering::SeqCst);
        true
    }
}

pub(super) fn interrupt(actor: &mut Actor, id: &str, marked: bool) -> Record {
    let submission_id = format!("sub-{id}");
    let mut send = queue::queued_send(
        &submission_id,
        Some(id),
        &untooled(id),
        &queue::Receipt::default(),
        queue::Queued {
            delivery: Some(Delivery::Interrupt),
            ..queue::Queued::default()
        },
        None,
        &mut actor.parts,
    )
    .unwrap();
    send.refuse_spend_limit = marked.then_some(true);
    Record::QueuedSend(send)
}

async fn retry_marked_interrupt(actor: &mut Actor) {
    let before = actor.session.next_seq();
    let earlier = actor
        .pending_reply(SubmissionId(MARKED.into()), None, None)
        .await;
    assert_pending(earlier.clone(), "marked");
    for _ in 0..2 {
        assert_eq!(
            live(actor, "marked", Delivery::Interrupt, None).await,
            earlier
        );
        assert_eq!(actor.session.next_seq(), before, "a retry writes nothing");
    }
}

async fn finish(
    actor: &mut StoreActor<impl SessionBackend + Send + Sync + 'static>,
    run_id: &str,
    reason: RunFinishReason,
) -> Vec<(u64, Record)> {
    tokio::time::timeout(EVENT_HANG_GUARD, actor.run_to_end())
        .await
        .expect("the run task closes");
    let records = actor.session.open_log_records().await.unwrap();
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == run_id => Some(end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [reason]);
    assert_no_automatic_end(&records, MARKED);
    records
}

#[tokio::test]
async fn marked_interrupt_leaves_an_active_run_and_its_ordered_delivery_alone() {
    for cipher in CIPHERS {
        for ordinary_interrupt in [false, true] {
            let (rig, mut actor) = Rig::new(cipher).await;
            let records = queued(&mut actor, "sub-first", false, None);
            append(&mut actor, &records).await;
            actor.recover().await;
            // Stop driving the writer just after the start, before it processes a delivery boundary.
            tokio::time::timeout(EVENT_HANG_GUARD, async {
                while actor.unfinished_run().is_none() {
                    let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
                    actor.serve_request(request).await;
                }
            })
            .await
            .expect("the first run has a durable start");
            let marked = interrupt(&mut actor, "marked", true);
            append(&mut actor, &[marked]).await;
            retry_marked_interrupt(&mut actor).await;
            assert!(!actor.run.as_ref().unwrap().cancel.is_cancelled());

            if ordinary_interrupt {
                assert_pending(
                    live(&mut actor, "ordinary", Delivery::Interrupt, None).await,
                    "ordinary",
                );
                assert!(actor.run.as_ref().unwrap().cancel.is_cancelled());
                finish(&mut actor, "first", RunFinishReason::Cancelled).await;
                assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
            } else {
                assert_pending(
                    live(
                        &mut actor,
                        "ordered",
                        Delivery::Queue,
                        Some(json!({"modes":["steer"]})),
                    )
                    .await,
                    "ordered",
                );
                let records = finish(&mut actor, "first", RunFinishReason::Completed).await;
                assert_eq!(rig.calls(), 1);
                let delivered: Vec<_> = records
                    .iter()
                    .filter_map(|(_, record)| match record {
                        Record::Delivery(delivery) => {
                            Some((delivery.run_id.as_str(), delivery.submission_id.as_str()))
                        }
                        _ => None,
                    })
                    .collect();
                assert_eq!(delivered, [("first", "sub-ordered")]);
                assert_pending(
                    live(&mut actor, "plain", Delivery::Queue, None).await,
                    "plain",
                );
                assert_eq!(queue_ids(&actor), [MARKED, "sub-plain"]);
                assert!(actor.run.is_none());
            }
            actor.session.close().await.unwrap();
        }
    }
}

async fn paused(cipher: Cipher, reason: PauseReason) -> (Rig, Actor) {
    let (rig, mut actor, start) = ordinary_start(cipher).await;
    let marked = interrupt(&mut actor, "marked", true);
    let now = broca_core::clock::epoch_millis();
    append(
        &mut actor,
        &[
            Record::RunStart(start),
            Record::Pause(Pause {
                run_id: "original".into(),
                reason,
                ts_ms: now,
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            }),
            marked,
        ],
    )
    .await;
    (rig, actor)
}

#[tokio::test]
async fn refusal_order_interrupt_needs_a_current_original_before_ending_a_pause() {
    use broca_session_store::record::Retraction;

    let (rig, mut actor) = paused(Cipher::None, PauseReason::AuthRequired).await;
    let old = interrupt(&mut actor, "absent", false);
    let id = "sub-absent";
    let retract = |submission_id: &str| {
        Record::Retraction(Retraction {
            submission_id: submission_id.into(),
            failure: None,
            ended: None,
        })
    };
    append(
        &mut actor,
        &[
            retract(MARKED),
            Record::DeliveryOrdered(DeliveryOrdered {
                submission_id: id.into(),
                order: json!({"modes":["idle_start"]}),
                sent_by: None,
            }),
            old,
        ],
    )
    .await;
    let pending = actor.session.operations.queue[0].clone();
    assert_eq!(pending.submission_id, id);
    assert!(pending.interrupt);
    append(
        &mut actor,
        &[
            retract(id),
            Record::SendPromoted(SendPromoted {
                request_id: "old-promotion".into(),
                caller: "direct".into(),
                send_id: "absent".into(),
                submission_id: Some(id.into()),
                outcome: PromoteOutcome::NotPromoted,
                reason: Some("not_pending".into()),
                run_id: None,
                at_ms: 1,
            }),
        ],
    )
    .await;
    actor.session.operations.queue.push(pending.clone());
    actor.session.seal(None, 1).await.unwrap();
    let mut actor = rig.reopen(actor).await;
    assert!(actor.reads_refusal_mode() && !actor.reads_selected_turns());
    assert_eq!(actor.session.operations.queue, [pending]);
    assert!(
        actor.interrupt_waits_on_pause(),
        "folded state must send the question to the actor"
    );
    let before = actor.session.position();
    actor.recover().await;
    assert_eq!(actor.queued_send_deadline(), None);
    assert_eq!(actor.session.position(), before);
    assert_eq!(
        actor.paused(),
        Some((RunId("original".into()), PauseReason::AuthRequired))
    );
    assert!(actor.run.is_none());
    assert_eq!(queue_ids(&actor), [id]);
    assert_eq!(rig.calls(), 0);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn marked_interrupt_retry_does_not_cancel_an_ordinary_pause() {
    for cipher in CIPHERS {
        for reason in [PauseReason::Restart, PauseReason::AccountLimit] {
            let (rig, mut actor) = paused(cipher, reason).await;
            assert!(!actor.interrupt_waits_on_pause());
            retry_marked_interrupt(&mut actor).await;
            assert!(actor.run.is_none(), "a marked retry started a task");
            assert_eq!(actor.paused(), Some((RunId("original".into()), reason)));
            assert_eq!(queue_ids(&actor), [MARKED]);

            assert_pending(
                live(&mut actor, "ordinary", Delivery::Interrupt, None).await,
                "ordinary",
            );
            assert!(actor.interrupt_waits_on_pause());
            finish(&mut actor, "original", RunFinishReason::Cancelled).await;
            assert_eq!(rig.calls(), 0);
            assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
            actor.session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn marked_interrupt_does_not_prevent_a_restart_pause_from_resuming() {
    for cipher in CIPHERS {
        let (rig, actor) = paused(cipher, PauseReason::Restart).await;
        let mut actor = rig.reopen(actor).await;
        let registry = registry_over("marked-interrupt-restart", rig.executor.clone());
        registry.enable_restart_resumes();
        actor.registry = Some(registry.handle());
        assert!(!actor.interrupt_waits_on_pause());
        actor.recover().await;
        let records = finish(&mut actor, "original", RunFinishReason::Completed).await;
        assert!(records.iter().any(|(_, record)| matches!(record,
            Record::Resumed(resumed) if resumed.run_id == "original"
        )));
        assert_eq!(rig.calls(), 1);
        assert_eq!(queue_ids(&actor), [MARKED]);
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn marked_interrupt_does_not_change_the_frozen_pause_exception() {
    for cipher in CIPHERS {
        let (rig, mut actor) = paused(cipher, PauseReason::AuthRequired).await;
        let ordinary = interrupt(&mut actor, "ordinary", false);
        append(&mut actor, &[ordinary]).await;
        assert!(actor.interrupt_waits_on_pause());
        actor
            .freeze_for_move(FreezeRequest::new("move-one", "freeze-one"))
            .await
            .unwrap();
        let mut actor = rig.reopen(actor).await;
        assert!(!actor.interrupt_waits_on_pause());
        actor.recover().await;
        assert!(actor.run.is_none());
        assert_eq!(
            actor.paused(),
            Some((RunId("original".into()), PauseReason::AuthRequired))
        );
        assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
        assert_eq!(rig.calls(), 0);
        actor.session.close().await.unwrap();
    }
}
