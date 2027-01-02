use std::sync::atomic::AtomicU64;

use broca_core::OutputEvent;
use broca_protocol::{
    spend_budget::{Period, Scope, SpendLimit, SpendLimitReached},
    PauseReason, RunFinishReason,
};
use broca_session_loop::{run::Finished, shared::Request, LoopError, Writer};
use broca_session_store::record::{
    HarnessFrozen, PartKind, Pause, RoutingAdmission, SessionHold, SpendLimitPause,
    SpendLimitQuestion,
};

use super::*;
use crate::store_media::tests::{account_question, end, image_render_config, start, BlockedCheck};

type FinishedJob = oneshot::Sender<StoreRunEnd>;

/// Gives the test the actor's real writer without involving a model or a tool.
struct WriterJob(Mutex<Option<oneshot::Sender<(StoreRunJob, FinishedJob)>>>);

#[async_trait::async_trait]
impl RunExecutor for WriterJob {
    fn admits_replay_aware_sends(&self) -> bool {
        true
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let (finished, receive) = oneshot::channel();
        let offer = self.0.lock().unwrap().take().expect("only one queued run");
        assert!(offer.send((job, finished)).is_ok());
        receive.await.unwrap()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    None,
    NoCheck,
    InvalidCheck,
    NoAttempt,
    WrongSequence,
    Ambiguous,
    Released,
    Frozen,
    HeldSession,
    WaitsForRun,
    Shutdown,
    Expired,
    BadMarker,
}

#[tokio::test]
async fn blocked_queued_start_requires_a_current_eligible_attempt_on_append_and_hold() {
    for held in [false, true] {
        for paused in [false, true] {
            for change in [
                Change::None,
                Change::NoCheck,
                Change::InvalidCheck,
                Change::NoAttempt,
                Change::WrongSequence,
                Change::Ambiguous,
                Change::Released,
                Change::Frozen,
                Change::HeldSession,
                Change::WaitsForRun,
            ] {
                offer_blocked_start(held, paused, change).await;
            }
        }
    }
}

#[tokio::test]
async fn blocked_queued_start_keeps_shutdown_and_expiry_dispositions_on_append_and_hold() {
    for held in [false, true] {
        for change in [Change::Shutdown, Change::Expired] {
            offer_blocked_start(held, false, change).await;
        }
    }
}

#[tokio::test]
async fn blocked_queued_start_still_runs_store_preflight_on_append_and_hold() {
    for held in [false, true] {
        offer_blocked_start(held, false, Change::BadMarker).await;
    }
}

fn saved_question(paused: bool) -> Record {
    if paused {
        account_question(FIRST)
    } else {
        question(FIRST)
    }
}

async fn enqueue_with_question(actor: &mut Actor, paused: bool) {
    enqueue(
        actor,
        FIRST,
        true,
        Some(json!({"modes":["idle_start"], "expires_at_ms": EXPIRES})),
        false,
    )
    .await;
    actor.append_own(saved_question(paused)).await.unwrap();
}

fn blocked_batch(job: &mut StoreRunJob, paused: bool, change: Change) -> Vec<Record> {
    let run_id = &job.req.run_id.0;
    let render = job
        .parts
        .put(PartKind::RenderConfig, &image_render_config())
        .unwrap();
    let mut start = start(run_id, vec![render]);
    let Record::RunStart(record) = &mut start else {
        unreachable!()
    };
    record.submission_id = Some(FIRST.into());
    record.send_id = Some("key-first".into());
    if change == Change::InvalidCheck {
        record.setup.clear();
    }
    if change == Change::BadMarker {
        record.run_choices = Some(json!({"record":{"queued_placement_id":"wrong"}}));
    }
    let close = if paused {
        let Record::QueuedAdmission(saved) = saved_question(true) else {
            unreachable!()
        };
        let saved = saved.question.validated(FIRST, false).unwrap();
        record.model = broca_protocol::ModelHandle::new(&saved.provider, &saved.model);
        let admission = saved.admission;
        let routing = RoutingAdmission::from_json(
            json!({
                "params": admission.params_json(),
                "auth_method": admission.auth_method.as_token(),
                "conversation_key_source": admission.conversation_key_source,
            }),
            run_id,
            false,
        )
        .unwrap();
        Record::Pause(Pause {
            run_id: run_id.clone(),
            reason: PauseReason::SpendLimit,
            ts_ms: Some(START),
            error: None,
            account_limit: None,
            spend_limit: Some(Box::new(SpendLimitPause {
                detail: SpendLimitReached::new(SpendLimit::new(
                    Scope::Overall,
                    Period::Day,
                    20,
                    21,
                    EXPIRES,
                )),
                request_id: run_id.clone(),
                question: SpendLimitQuestion::RoutingAdmission,
            })),
            unsettled: None,
            routing_admission: Some(Box::new(routing)),
        })
    } else {
        let Record::RunEnd(mut close) = end(run_id) else {
            unreachable!()
        };
        close.reason = RunFinishReason::Cancelled;
        close.usage = Some(Default::default());
        close.ts_ms = Some(START);
        Record::RunEnd(close)
    };
    vec![start, close]
}

async fn offer_blocked_start(held: bool, paused: bool, change: Change) {
    let fixture = Fixture::new("blocked-start");
    let (_, mut actor) = fixture.actor(vec![], &[], None, false).await;
    let clock = Arc::new(AtomicU64::new(EXPIRES - 1));
    actor = actor.with_clock(Arc::new({
        let clock = clock.clone();
        move || clock.load(Ordering::SeqCst)
    }));
    let (send, receive) = oneshot::channel();
    actor.executor = Arc::new(WriterJob(Mutex::new(Some(send))));
    enqueue_with_question(&mut actor, paused).await;
    actor.drain().await;
    let active = actor
        .run
        .as_ref()
        .expect("the queued attempt was dispatched");
    assert!(active.start_by.is_some());
    assert!(active.account_attempt.is_some());
    let (mut job, finished) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, receive)
        .await
        .unwrap()
        .unwrap();

    match change {
        Change::NoAttempt => actor.run.as_mut().unwrap().account_attempt = None,
        Change::WrongSequence => {
            actor
                .run
                .as_mut()
                .unwrap()
                .account_attempt
                .as_mut()
                .unwrap()
                .queued_seq += 1
        }
        Change::Ambiguous => enqueue(&mut actor, FIRST, true, None, false).await,
        // Reflect the release gate without retracting the pending send as release normally does.
        Change::Released => actor.session.operations.released_at_ms = Some(START),
        Change::Frozen => {
            actor
                .append_own(Record::HarnessFrozen(HarnessFrozen {
                    move_id: "synthetic-move".into(),
                    request_key: "synthetic-request".into(),
                }))
                .await
                .unwrap();
        }
        Change::HeldSession => {
            actor
                .append_own(Record::SessionHold(SessionHold {
                    on: true,
                    rev: 1,
                    reason: None,
                    at_ms: START,
                }))
                .await
                .unwrap();
        }
        Change::WaitsForRun => actor.session.operations.queue[0].waits_for_run = Some(true),
        _ => {}
    }
    if change != Change::NoCheck {
        let seal = actor.seal.clone();
        job.writer
            .guard_queued_start(Arc::new(BlockedCheck(move || match change {
                Change::Shutdown => seal.cancel(),
                Change::Expired => clock.store(EXPIRES, Ordering::SeqCst),
                _ => {}
            })))
            .unwrap();
    }
    let mut batch = blocked_batch(&mut job, paused, change);
    let before = actor.session.open_log_records().await.unwrap();
    let before_seq = actor.session.next_seq();
    let occurrences = actor.session.operations().queue.len();
    let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(
            async {
                if held {
                    job.writer
                        .append_with(&mut |_, _, _| std::mem::take(&mut batch), true)
                        .await
                        .map(|_| ())
                } else {
                    job.writer.append(&batch, true).await.map(|_| ())
                }
            },
            async {
                let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
                assert_eq!(matches!(request, Request::Hold { .. }), held);
                actor.serve_request(request).await;
            },
        )
    })
    .await
    .unwrap();

    let case = (held, paused, change);
    let log = actor.session.open_log_records().await.unwrap();
    if change == Change::None {
        assert!(result.is_ok(), "{case:?}: {result:?}");
        assert_eq!(log.len(), before.len() + 2, "{case:?}");
        assert!(matches!(&log[before.len()].1, Record::RunStart(start)
            if start.submission_id.as_deref() == Some(FIRST) && start.queued_placement_id().unwrap().is_none()));
        assert_eq!(matches!(log.last().unwrap().1, Record::Pause(_)), paused);
        assert!(!actor.is_queued(FIRST), "{case:?}");
    } else {
        if change == Change::BadMarker {
            assert!(
                matches!(result, Err(SessionError::QueuedAdmissionRefused(_))),
                "{case:?}: {result:?}"
            );
        } else {
            assert!(
                matches!(result, Err(SessionError::StartedTooLate)),
                "{case:?}: {result:?}"
            );
        }
        assert_eq!(log, before, "{case:?}");
        assert_eq!(actor.session.next_seq(), before_seq, "{case:?}");
        assert!(
            log.iter()
                .all(|(_, record)| !matches!(record, Record::RunStart(_))),
            "{case:?}"
        );
        assert_eq!(
            actor.session.operations().queue.len(),
            occurrences,
            "{case:?}"
        );
        assert!(actor.is_queued(FIRST), "{case:?}");
    }

    let result = result
        .map(|()| Finished {
            reason: if paused {
                RunFinishReason::Interrupted
            } else {
                RunFinishReason::Cancelled
            },
            usage: Some(Default::default()),
            retries_used: 0,
            paused: paused.then_some(PauseReason::SpendLimit),
            sign_in: None,
        })
        .map_err(|error| StoreRunError::Loop(LoopError::Session(error)));
    drop(job.writer);
    assert!(finished
        .send(StoreRunEnd {
            parts: job.parts,
            result
        })
        .is_ok());
    if matches!(change, Change::Shutdown | Change::Expired) {
        assert_eq!(
            actor
                .run
                .as_ref()
                .unwrap()
                .account_attempt
                .unwrap()
                .gate_refused_start,
            change == Change::Shutdown
        );
        actor.run_current_to_end().await;
        let log = actor.session.open_log_records().await.unwrap();
        if change == Change::Shutdown {
            assert_eq!(log, before, "{case:?}");
            assert!(actor.is_queued(FIRST), "{case:?}");
        } else {
            assert_eq!(log.len(), before.len() + 1, "{case:?}");
            assert!(matches!(&log.last().unwrap().1, Record::SendEnded(end)
                if end.submission_id == FIRST && end.reason == Some(json!({"kind":"expired"}))));
            assert!(!actor.is_queued(FIRST), "{case:?}");
        }
    } else {
        actor.run.take().unwrap().done.await.unwrap();
    }
}
