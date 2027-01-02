use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::{
    BindPrincipal, ModelHandle, PauseReason, RunFinishReason, RunId, SessionScope,
};
use broca_session_loop::parts::MemoryParts;
use broca_session_loop::run::Finished;
use broca_session_loop::shared::{ActorWriter, PayerHandle, PayerRefusal};
use broca_session_loop::spend_limit::PayerObservationSource;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{BillingBinding, Pause, Record, RunStart};
use broca_session_store::session::Session;
use broca_test_support::EVENT_HANG_GUARD;
use cortexkit_role_llm_runner::BillingOwner;
use futures::poll;
use tokio::sync::{oneshot, watch, Semaphore};
use tokio::time::Instant;

use crate::executor::StoreRunEnd;
use crate::store_actor::{tests as actor_tests, ActiveRun, StoreActor};

const RUN: &str = "fixture-payer-lane";

#[derive(Clone, Copy)]
enum End {
    Finished,
    Shutdown,
    Panic,
    Cancelled,
}

struct Fixture {
    actor: StoreActor<MemoryBackend>,
    client: Option<ActorWriter>,
    handle: PayerHandle,
    end: oneshot::Sender<()>,
}

impl Fixture {
    async fn new(end: End) -> Self {
        let scope = SessionScope {
            owner: BindPrincipal::Reserved {
                module_id: "synthetic-owner".into(),
            },
            scope_ref: "fixture-scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        };
        let triple = actor_tests::triple();
        let mut session = Session::create(
            MemoryBackend::default(),
            SessionAddr(actor_tests::ADDR.into()),
            triple.clone(),
            &actor_tests::deployment(),
            false,
        )
        .await
        .unwrap();
        session
            .append(
                &[
                    Record::BillingBinding(
                        BillingBinding::initial(true, Some("a".into()), None, 0).unwrap(),
                    ),
                    Record::RunStart(Box::new(RunStart {
                        run_id: RUN.into(),
                        model: ModelHandle::new("fixture", "model"),
                        setup: vec![],
                        renderer_version: 1,
                        submission_id: None,
                        send_id: None,
                        request_identity_digest: None,
                        ts_ms: Some(1),
                        written_at_ms: None,
                        session_class: None,
                        retention_secs: None,
                        title: None,
                        context_limit: None,
                        service_tier: None,
                        route_decision_id: None,
                        compaction_plan_version: None,
                        auth_selection: None,
                        run_choices: None,
                        origin: None,
                        principal: None,
                        scope: Some(serde_json::to_value(&scope).unwrap()),
                        hooks: None,
                        keep_warm: None,
                        on_restart: None,
                        seeded: None,
                        refusal_schedule: None,
                        imported_ids: None,
                        message_marks: None,
                        named_speaker: None,
                        kept_notice: None,
                        render_identity: None,
                        model_follow: None,
                        refuse_spend_limit: None,
                    })),
                ],
                true,
            )
            .await
            .unwrap();
        let (mut client, link) = ActorWriter::new(&session, None);
        let mut actor = StoreActor::new(
            actor_tests::bind(),
            session,
            Arc::new(actor_tests::executor(Vec::new(), None)),
            Box::new(MemoryParts::default()),
        );
        let (finish, wait) = oneshot::channel();
        let done = tokio::spawn(async move {
            wait.await.unwrap();
            assert!(!matches!(end, End::Panic), "fixture runner panicked");
            StoreRunEnd {
                parts: Box::new(MemoryParts::default()),
                result: Ok(Finished {
                    reason: RunFinishReason::Completed,
                    usage: None,
                    retries_used: 0,
                    paused: None,
                    sign_in: None,
                }),
            }
        });
        actor.run = Some(ActiveRun {
            folder_permit: None,
            terminal_retry: None,
            restart_from_seq: None,
            cancelling_pause: None,
            resume_pending: false,
            run_id: RunId(RUN.into()),
            one_shot: false,
            account_limit_resume: false,
            account_attempt: None,
            preserve_auth_pause: false,
            link,
            writer_gone: false,
            cancel: Default::default(),
            admitting: None,
            deferred_spending: None,
            list_wait: None,
            started: true,
            history_reconcile: None,
            submission: None,
            start_by: None,
            selected_start: None,
            done,
            step: Default::default(),
            tool_media: Arc::default(),
            warming: None,
            window: Default::default(),
            steer_yields: watch::channel(Default::default()).0,
            seal: Default::default(),
        });
        let (armed, ()) =
            guarded(async { tokio::join!(client.arm_payer_lane(), serve_one(&mut actor)) }).await;
        armed.unwrap();
        let handle = client.payer_handle(triple, scope, RUN.into()).unwrap();
        Self {
            actor,
            client: Some(client),
            handle,
            end: finish,
        }
    }
}

struct Observation<'a> {
    payer: &'static str,
    lookups: &'a AtomicUsize,
    hold: Option<&'a Semaphore>,
}

impl PayerObservationSource for Observation<'_> {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        if let Some(hold) = self.hold {
            hold.acquire().await.unwrap().forget();
        }
        let payer = BillingOwner::from_stamp(Some(self.payer), None, None, true);
        PayerObservation::from_service(
            scope.clone(),
            deadline,
            PayerObservationKind::Live {
                epoch: scope.scope_epoch,
                payer: ObservedPayer::Linked(payer),
            },
        )
    }
}

async fn guarded<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, work)
        .await
        .expect("actor payer lane did not make progress")
}

async fn serve_one(actor: &mut StoreActor<MemoryBackend>) {
    let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
    actor.serve_request(request).await;
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

async fn close(actor: &mut StoreActor<MemoryBackend>, signal: oneshot::Sender<()>, end: End) {
    if matches!(end, End::Shutdown) {
        actor.stop_for_shutdown().await;
    } else {
        let task = &mut actor.run.as_mut().unwrap().done;
        if matches!(end, End::Cancelled) {
            task.abort();
        } else {
            signal.send(()).unwrap();
        }
        let result = task.await;
        match end {
            End::Finished => assert!(result.is_ok()),
            End::Panic => assert!(result.as_ref().is_err_and(|error| error.is_panic())),
            End::Cancelled => assert!(result.as_ref().is_err_and(|error| error.is_cancelled())),
            End::Shutdown => unreachable!(),
        }
        actor.finish_run(result).await;
    }
    assert!(actor.run.is_none());
}

#[tokio::test]
async fn payer_lane_shutdown_finish_and_panic_drain_accepted_mismatches() {
    for end in [End::Finished, End::Shutdown, End::Panic, End::Cancelled] {
        for drop_writer in [false, true] {
            let Fixture {
                mut actor,
                mut client,
                handle,
                end: signal,
            } = Fixture::new(end).await;
            let lookups = AtomicUsize::new(0);
            let same = Observation {
                payer: "a",
                lookups: &lookups,
                hold: None,
            };
            let (claim, ()) = guarded(async {
                tokio::join!(handle.prepare(&same, deadline()), serve_one(&mut actor))
            })
            .await;
            let claim = claim.unwrap();
            let mismatch = Observation {
                payer: "b",
                lookups: &lookups,
                hold: None,
            };
            let mut queued = Box::pin(handle.prepare(&mismatch, deadline()));
            let mut waiter = Box::pin(handle.prepare(&same, deadline()));
            assert!(poll!(queued.as_mut()).is_pending());
            assert!(poll!(waiter.as_mut()).is_pending());
            assert_eq!(lookups.load(Ordering::SeqCst), 2);

            if matches!(end, End::Shutdown) {
                // A parked run is left parked at shutdown. Only the payer decision can append.
                actor
                    .session
                    .append(
                        &[Record::Pause(Pause {
                            run_id: RUN.into(),
                            reason: PauseReason::ToolHeld,
                            ts_ms: Some(2),
                            error: None,
                            account_limit: None,
                            spend_limit: None,
                            unsettled: None,
                            routing_admission: None,
                        })],
                        true,
                    )
                    .await
                    .unwrap();
            }
            let before = actor.session.next_seq();
            if drop_writer {
                drop(client.take());
            }
            guarded(close(&mut actor, signal, end)).await;

            let cancelled = matches!(end, End::Cancelled);
            let answer = if cancelled {
                PayerRefusal::LocalFailure
            } else {
                PayerRefusal::OwnerChanged
            };
            assert_eq!(guarded(queued).await.unwrap_err(), answer);
            assert_eq!(
                guarded(waiter).await.unwrap_err(),
                PayerRefusal::LocalFailure
            );
            assert_eq!(
                lookups.load(Ordering::SeqCst),
                2,
                "waiting lookup never started"
            );
            assert_eq!(claim.claim(), Err(PayerRefusal::LocalFailure));
            let locks = actor
                .session
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .filter_map(|(seq, record)| {
                    matches!(record, Record::BillingBinding(binding) if binding.changed())
                        .then_some(seq)
                })
                .collect::<Vec<_>>();
            if cancelled {
                assert!(locks.is_empty());
                assert_eq!(actor.session.next_seq(), before);
            } else {
                assert_eq!(locks, [before]);
                assert!(actor
                    .session
                    .operations
                    .owner
                    .billing_binding()
                    .unwrap()
                    .changed());
            }
        }
    }
}

#[tokio::test]
async fn payer_lane_shutdown_and_finish_do_not_wait_for_a_held_lookup() {
    for end in [End::Finished, End::Shutdown] {
        for drop_writer in [false, true] {
            let Fixture {
                mut actor,
                mut client,
                handle,
                end: signal,
            } = Fixture::new(end).await;
            let lookups = AtomicUsize::new(0);
            let release = Semaphore::new(0);
            let mismatch = Observation {
                payer: "b",
                lookups: &lookups,
                hold: Some(&release),
            };
            let mut held = Box::pin(handle.prepare(&mismatch, deadline()));
            assert!(poll!(held.as_mut()).is_pending());
            assert_eq!(lookups.load(Ordering::SeqCst), 1);
            if drop_writer {
                drop(client.take());
            }
            guarded(close(&mut actor, signal, end)).await;
            release.add_permits(1);
            assert_eq!(guarded(held).await.unwrap_err(), PayerRefusal::LocalFailure);
            assert!(!actor
                .session
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .changed());
        }
    }
}
