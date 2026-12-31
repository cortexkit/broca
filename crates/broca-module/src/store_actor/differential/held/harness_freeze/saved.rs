use super::*;
use crate::actor::{CancelOutcome, SendPlan};
use crate::held_slots::{HeldReleaseTransport, HeldReleases, HeldWithdrawal};
use broca_core::tool_plane::{
    HeldRelease, HeldReleaseDelivery, HeldReleaseGuard, LateResultRegistration,
    ProviderHeldLifecycle, SteerYield,
};
use broca_records::record::RunCancelAt;
use broca_session_store::record::{CallOutcome, CancelPoint, CancelRequest, HarnessHeldResult};
use tokio_util::sync::CancellationToken;

use super::super::release;

mod session_hold;

const ANSWER: &str = "saved answer for the held call";

async fn parked() -> Side {
    let source = Side::for_person(vec![crate::store_actor::tests::read_step("m1")]).await;
    source.send().await;
    source.idle().await;
    source
}

async fn view(side: &Side) -> Arc<crate::store_read::StoredView<LocalBackend>> {
    side.registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
}

async fn saved_record(side: &Side, at: usize, result: ToolResult) -> Record {
    let view = view(side).await;
    let run = view.operations.run.as_ref().unwrap();
    let held = run.open_batch.as_ref().unwrap().held_reply(at).unwrap();
    assert_eq!(held.tool_call_id, result.tool_call_id);
    Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
        run_id: run.run_id.clone(),
        batch_id: held.batch_id.clone(),
        tool_call_id: held.tool_call_id.clone(),
        module: held.module.clone(),
        call_key: held.call_key.clone(),
        event_id: format!("synthetic-event-{at}"),
        result,
        hooked: None,
        media: Vec::new(),
    }))
}

fn answer(call: &str) -> ToolResult {
    ToolResult {
        tool_call_id: ToolCallId(call.into()),
        output: ToolOutput::Text {
            text: ANSWER.into(),
        },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    }
}

async fn records(side: &Side) -> Vec<Record> {
    view(side)
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

fn attempts(side: &Side) -> usize {
    side.executor.saved_resume_attempts.load(Ordering::SeqCst)
}

async fn assert_parked(side: &Side) {
    side.idle().await;
    assert_eq!(
        side.status().await["held_calls"].as_array().unwrap().len(),
        1
    );
    assert!(!side.result().await.to_string().contains(ANSWER));
    assert!(records(side)
        .await
        .iter()
        .all(|record| !matches!(record, Record::ToolReply(_) | Record::ToolOutcome(_))));
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
}

/// The actor that was parked is the one that finished the run. It may have closed since, because
/// nothing holds the finished chat open; an actor that a wake had opened would have another
/// generation.
fn assert_not_reopened(side: &Side, gen: u64) {
    if let Some(actor) = side.registry.open_handle(&side.key) {
        assert_eq!(actor.gen, gen);
    }
}

async fn assert_completed(side: &Side) {
    broca_test_support::wait_until("saved result continues without a provider wake", || async {
        let status = side.status().await;
        if status["state"] == "completed" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    side.idle().await;
    let records = records(side).await;
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::HarnessHeldResult(_)))
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::RunEnd(_)))
            .count(),
        1
    );
    let mut outcomes = records.iter().filter_map(|record| match record {
        Record::ToolOutcome(outcome) => Some(outcome),
        _ => None,
    });
    let outcome = outcomes.next().expect("ordinary tool outcome");
    assert!(outcomes.next().is_none());
    assert_eq!(outcome.outcome, CallOutcome::Completed);
    let mut replies = records.iter().filter_map(|record| match record {
        Record::ToolReply(reply) => Some(reply),
        _ => None,
    });
    let reply = replies.next().expect("ordinary tool reply");
    assert!(replies.next().is_none());
    assert_eq!(reply.result, answer("c1"));
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn saved_held_thaw_resumes_the_existing_parked_actor() {
    let source = parked().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[freeze(), saved_record(&source, 0, answer("c1")).await],
    )
    .await;
    side.registry.enable_restart_resumes();
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    assert_parked(&side).await;
    assert_eq!(attempts(&side), 0);
    thaw_parked(&side, &actor).await;
    assert_completed(&side).await;
    assert_not_reopened(&side, actor.gen);
    side.registry.enable_restart_resumes();
    side.idle().await;
    assert_eq!(attempts(&side), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_cold_open_before_readiness_keeps_the_trigger() {
    let source = parked().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[
            freeze(),
            saved_record(&source, 0, answer("c1")).await,
            thaw(),
        ],
    )
    .await;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    assert_parked(&side).await;
    assert_eq!(attempts(&side), 0);
    side.registry.enable_restart_resumes();
    assert_completed(&side).await;
    assert_not_reopened(&side, actor.gen);
    assert_eq!(attempts(&side), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_retryable_and_unclassified_admission_wait_for_another_readiness_signal() {
    let source = parked().await;
    for refusal in [
        RunError::Transient("dependency waiting".into()),
        RunError::Config("unclassified admission failure".into()),
        RunError::CredentialAmbiguous {
            credential: "fixture".into(),
            candidate_ids: vec![],
        },
    ] {
        let side = source.restarted().await;
        seed(
            &side,
            &[
                freeze(),
                saved_record(&source, 0, answer("c1")).await,
                thaw(),
            ],
        )
        .await;
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        assert_parked(&side).await;
        let before = view(&side).await.next_seq();
        *side.executor.saved_resume_refusal.lock().unwrap() = Some(refusal);
        side.registry.enable_restart_resumes();
        assert_parked(&side).await;
        assert_eq!(attempts(&side), 1, "one refused attempt, not a retry loop");
        assert_eq!(view(&side).await.next_seq(), before);
        side.registry.enable_restart_resumes();
        assert_completed(&side).await;
        assert_not_reopened(&side, actor.gen);
        side.registry.enable_restart_resumes();
        side.idle().await;
        assert_eq!(attempts(&side), 2);
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_retries_after_boot_readiness_without_a_second_signal() {
    use std::time::Duration;

    let source = parked().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[
            freeze(),
            saved_record(&source, 0, answer("c1")).await,
            thaw(),
        ],
    )
    .await;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    assert_parked(&side).await;
    *side.executor.saved_resume_refusal.lock().unwrap() =
        Some(RunError::Transient("dependency waiting".into()));

    // Keep paused time from auto-advancing while the actor and disk operations are pending.
    let (release, hold) = std::sync::mpsc::channel::<()>();
    let mut clock_guard = tokio::task::spawn_blocking(move || {
        hold.recv_timeout(broca_test_support::EVENT_HANG_GUARD)
    });
    let stage = std::cell::Cell::new("first admission to be refused");
    tokio::time::pause();
    tokio::select! {
        biased;
        result = &mut clock_guard => panic!("waiting for {} ({} attempts) exceeded the hang guard: {result:?}", stage.get(), attempts(&side)),
        () = async {
            side.registry.enable_restart_resumes();
            while attempts(&side) == 0
                || !matches!(side.registry.route_status(&side.key).await, Ok(LineageStatus::Idle))
            {
                tokio::task::yield_now().await;
            }
            stage.set("the first parked read");
            assert_parked(&side).await;
            assert_eq!(attempts(&side), 1);

            stage.set("the parked read before the deadline");
            tokio::time::advance(Duration::from_secs(29)).await;
            assert_parked(&side).await;
            assert_eq!(attempts(&side), 1, "the retry must not start early");
            tokio::time::advance(Duration::from_secs(1)).await;
        } => {}
    }
    tokio::time::resume();
    release.send(()).unwrap();
    clock_guard.await.unwrap().unwrap();
    // Observe admission without sending a command that might itself wake the actor.
    broca_test_support::wait_until("the actor's automatic retry", || async {
        match attempts(&side) {
            2 => Ok(()),
            actual => Err(format!("{actual} saved admissions")),
        }
    })
    .await;
    assert_completed(&side).await;
    assert_eq!(attempts(&side), 2);
    assert_not_reopened(&side, actor.gen);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_permanent_admission_refusal_uses_normal_failure_end() {
    let source = parked().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[
            freeze(),
            saved_record(&source, 0, answer("c1")).await,
            thaw(),
        ],
    )
    .await;
    *side.executor.saved_resume_refusal.lock().unwrap() = Some(RunError::SystemPromptChanged);
    let withdrawals = Arc::new(WithdrawalProbe(AtomicUsize::new(0)));
    side.executor.slots.with_withdrawals(withdrawals.clone());
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    broca_test_support::wait_until("permanent admission refusal writes the run end", || async {
        let status = side.status().await;
        if status["state"] == "error" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    side.idle().await;
    assert_eq!(
        side.status().await["error"]["provider_code"],
        "runner_error"
    );
    let (end, calls) = super::super::cancel::terminal(&side).await;
    assert_eq!(end, "error");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["outcome"], "interrupted");
    assert!(!side.result().await.to_string().contains(ANSWER));
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert_eq!(withdrawals.0.load(Ordering::SeqCst), 0);
    side.registry.enable_restart_resumes();
    side.idle().await;
    assert_eq!(attempts(&side), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

struct WithdrawalProbe(AtomicUsize);

#[async_trait]
impl HeldWithdrawal for WithdrawalProbe {
    async fn withdraw(&self, _: &ProviderHeldReply) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn withdraw_after_scope_end(&self, _: &ProviderHeldReply) -> Result<(), String> {
        unreachable!("these runs have no scope")
    }
}

#[tokio::test]
async fn saved_held_frozen_cancel_closes_once_on_the_open_actor_or_after_restart() {
    let source = parked().await;
    for point in [
        None,
        Some(CancelPoint::StepBoundary),
        Some(CancelPoint::Now),
    ] {
        let side = source.restarted().await;
        let mut cut = vec![freeze(), saved_record(&source, 0, answer("c1")).await];
        if let Some(at) = point {
            cut.push(Record::CancelRequest(CancelRequest {
                run_id: "r1".into(),
                at,
                reason: None,
            }));
        }
        seed(&side, &cut).await;
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        if point.is_none() {
            assert_parked(&side).await;
            assert_eq!(
                side.registry
                    .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::Now)
                    .await
                    .unwrap(),
                CancelOutcome::Ack
            );
        }
        super::super::cancel::cancelled(&side).await;
        side.registry.enable_restart_resumes();
        thaw_parked(&side, &actor).await;
        side.idle().await;
        let (end, calls) = super::super::cancel::terminal(&side).await;
        assert_eq!(end, "cancelled");
        assert_eq!(
            calls,
            [json!({"outcome": "interrupted", "reason": "provider_held_cancelled"})]
        );
        assert_eq!(
            records(&side)
                .await
                .iter()
                .filter(|record| matches!(record, Record::RunEnd(_)))
                .count(),
            1
        );
        assert!(records(&side)
            .await
            .iter()
            .skip_while(|record| !matches!(record, Record::HarnessFrozen(_)))
            .all(|record| !matches!(record, Record::Resumed(_) | Record::StepStart(_))));
        assert!(!side.result().await.to_string().contains(ANSWER));
        assert!(side.executor.provider.inner.calls().is_empty());
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
        assert_eq!(attempts(&side), 0);
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_cancellation_sweep_withdraws_only_the_unsaved_sibling() {
    use super::super::cancel::Withdrawals;
    use crate::held_withdrawals::HeldWithdrawals;
    use crate::late_results_store::LateResultsStore;

    let source = Side::for_person(vec![release::two_reads("m1")]).await;
    source.send().await;
    source.idle().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[freeze(), saved_record(&source, 1, answer("c2")).await],
    )
    .await;
    let mut session = load_at_crash(&side).await;
    // The intent and saved record are sealed; the cancellation and terminals land in the hot log.
    session.seal(None, 1_000).await.unwrap();
    session.close().await.unwrap();
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    assert_eq!(
        side.registry
            .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::Now)
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    super::super::cancel::cancelled(&side).await;
    assert!(side.registry.stop_and_seal().await);

    let reloaded = side.restarted().await;
    let unsaved_key = release::held_key(&source, "c1");
    let saved_key = release::held_key(&source, "c2");
    let db = Arc::new(LateResultsStore::open(&reloaded.dir.join("withdrawals.db")).unwrap());
    let registrations = [&unsaved_key, &saved_key].map(|key| LateResultRegistration {
        lineage: key.rsplit_once(':').unwrap().0.into(),
        call_key: key.clone(),
        module: "tools".into(),
        bind: reloaded.key.clone(),
        scope: None,
        routed: false,
    });
    db.register_calls(&registrations).unwrap();
    let transport = Arc::new(Withdrawals::default());
    let recovery = HeldWithdrawals::new(db, transport.clone());
    recovery.bind_stopping_signal(CancellationToken::new());
    recovery.with_store_runtime(reloaded.registry.store_runtime().unwrap());
    recovery.recover().await.unwrap();
    assert_eq!(
        transport.0.lock().unwrap().as_slice(),
        [(unsaved_key, false)]
    );
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_startup_sweep_retains_frozen_markers_and_continues_a_sealed_thaw() {
    let source = parked().await;
    let frozen = source.restarted().await;
    let saved = saved_record(&source, 0, answer("c1")).await;
    seed(&frozen, &[freeze(), saved]).await;
    let runtime = frozen.registry.store_runtime().unwrap();
    let class = runtime.class_of(&frozen.key).unwrap().unwrap();
    let addr = SessionAddr(broca_core::session_addr(&frozen.key));
    let marked = |side: &Side| {
        crate::store_open::recovery_index::registered_for_test(&class.store_root(&side.dir), &addr)
    };
    assert!(marked(&frozen));
    let mut session = load_at_crash(&frozen).await;
    let features = session.head().features.clone();
    assert!(
        features
            .iter()
            .any(|feature| feature == "record-fields/v17"),
        "a build that doesn't know freezes must not open the session, sealed or not"
    );
    session.seal(None, 1_000).await.unwrap();
    assert!(session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .all(|(_, record)| !matches!(record, Record::HarnessHeldResult(_))));
    session.close().await.unwrap();

    assert_eq!(
        frozen.status().await["held_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(!frozen.result().await.to_string().contains(ANSWER));
    assert_eq!(
        frozen.registry.slot_state(&frozen.key),
        None,
        "parked reads need no actor"
    );
    frozen.registry.enable_restart_resumes();
    let sweep = frozen.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.recovered, 1);
    assert_parked(&frozen).await;
    assert!(marked(&frozen), "boot must not retire the frozen candidate");
    assert!(frozen.registry.stop_and_seal().await);

    let thawed = frozen.restarted().await;
    seed(&thawed, &[thaw()]).await;
    assert!(marked(&thawed));
    assert_eq!(thawed.registry.slot_state(&thawed.key), None);
    thawed.registry.enable_restart_resumes();
    let sweep = thawed.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.recovered, 1);
    assert_completed(&thawed).await;
    let runtime = thawed.registry.store_runtime().unwrap();
    let (bytes, _) = runtime
        .backend(class)
        .read_stored_head(&addr)
        .unwrap()
        .unwrap();
    let (head, _) = broca_session_store::head::open(&bytes, runtime.deployment()).unwrap();
    assert_eq!(
        head.features, features,
        "reader recovery raises no write floor"
    );
    assert!(thawed.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

struct ReleaseProbe {
    saved_key: String,
    events: mpsc::UnboundedSender<(String, CancellationToken)>,
}

#[async_trait]
impl HeldReleaseTransport for ReleaseProbe {
    async fn release(
        &self,
        release: &HeldRelease,
        guard: &HeldReleaseGuard,
    ) -> HeldReleaseDelivery {
        self.events
            .send((release.call.call_key.clone(), guard.cancel.clone()))
            .unwrap();
        if release.call.call_key == self.saved_key {
            HeldReleaseDelivery::Retryable
        } else {
            HeldReleaseDelivery::Sent
        }
    }
}

#[tokio::test]
async fn saved_held_sibling_settles_without_releasing_it_or_hiding_the_unsaved_sibling() {
    let source = Side::for_person(vec![release::two_reads("m1")]).await;
    assert!(matches!(
        release::send(
            &source,
            "r1",
            release::person("start"),
            Some(release::plan()),
            false
        )
        .await,
        SendOutcome::Active { .. }
    ));
    source.idle().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[freeze(), saved_record(&source, 1, answer("c2")).await],
    )
    .await;

    let saved_key = release::held_key(&side, "c2");
    let unsaved_key = release::held_key(&side, "c1");
    let (events, mut emissions) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(ReleaseProbe {
            saved_key: saved_key.clone(),
            events,
        }),
        |_| panic!("the fixture provider did not accept a release"),
    ));
    side.executor.slots.release_held(HeldRelease {
        run_id: RunId("r1".into()),
        tool_call_id: ToolCallId("c2".into()),
        call: LateResultRegistration {
            lineage: saved_key.rsplit_once(':').unwrap().0.into(),
            call_key: saved_key.clone(),
            bind: side.key.clone(),
            module: "tools".into(),
            scope: None,
            routed: false,
        },
        session_identity: false,
        reason: SteerYield::PersonMessage,
    });
    let (key, retry) =
        broca_test_support::wait_for("initial release attempt", emissions.recv(), || {
            "the mock did not return retryable".into()
        })
        .await
        .unwrap();
    assert_eq!(key, saved_key);
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    assert!(
        retry.is_cancelled(),
        "the queued release of the saved call must be stopped before thaw"
    );
    thaw_parked(&side, &actor).await;
    assert!(matches!(
        release::send(&side, "steer", release::person("while held"), None, false).await,
        SendOutcome::Active { .. }
    ));
    let (key, surviving) = broca_test_support::wait_for(
        "release only the unresolved sibling",
        emissions.recv(),
        || "the unsaved sibling must still be asked".into(),
    )
    .await
    .unwrap();
    assert_eq!(key, unsaved_key);
    assert!(!surviving.is_cancelled());

    side.registry.enable_restart_resumes();
    broca_test_support::wait_until(
        "saved sibling settles while the other stays open",
        || async {
            let held = side.status().await["held_calls"].clone();
            if held
                .as_array()
                .is_some_and(|calls| calls.len() == 1 && calls[0]["call_key"] == unsaved_key)
            {
                Ok(())
            } else {
                Err(held.to_string())
            }
        },
    )
    .await;
    side.idle().await;
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);
    let position = view(&side).await.next_seq();
    side.registry.enable_restart_resumes();
    side.idle().await;
    assert_eq!(position, view(&side).await.next_seq());
    assert_eq!(attempts(&side), 1);
    assert!(
        emissions.try_recv().is_err(),
        "no additional requests for either call"
    );

    let settled = side.executor.slots.deposit(
        &side.key,
        &ToolCallId("c1".into()),
        &unsaved_key,
        answer("c1"),
    );
    side.registry
        .resume_for_late_result(&side.key)
        .await
        .unwrap();
    broca_test_support::wait_for("unsaved sibling delivered normally", settled, || {
        "held sibling still waiting".into()
    })
    .await
    .unwrap();
    side.idle().await;
    let (end, calls) = super::super::cancel::terminal(&side).await;
    assert_eq!(end, "completed");
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call["outcome"] == "completed"));
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

const HOOK: &str = " [post tool hook]";

#[derive(Default)]
struct PostTool {
    calls: AtomicUsize,
    fail_at: Option<usize>,
}

#[async_trait]
impl broca_core::hooks::HookPlane for PostTool {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        call: broca_core::hooks::HookCall,
    ) -> Result<broca_core::hooks::HookAnswer, broca_core::hooks::HookUnavailable> {
        assert!(matches!(
            call.subject,
            cortexkit_role_step_transform_provider::hook::Subject::PostTool { .. }
        ));
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        assert_ne!(
            self.fail_at,
            Some(call),
            "injected saved-result task failure"
        );
        Ok(broca_core::hooks::HookAnswer::Ops {
            ops: vec![
                serde_json::from_value(json!({"op":"append","block":0,"text":HOOK})).unwrap(),
            ],
        })
    }
}

fn hooked_reads_plan() -> SendPlan {
    use broca_records::record::{FrozenDeclaration, OpaqueJson};

    let mut plan = release::plan();
    let manifest = Arc::make_mut(plan.manifest.as_mut().unwrap());
    let mut body: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    let subscriptions = json!([{"hook":"post_tool", "tools":["read"], "ops":["append"], "on_unavailable":"refuse", "budget_ms":500}]);
    body["step_transform_items"] = json!([{"provider":"hook-fixture", "preset":"default", "params":{}, "subscriptions":subscriptions}]);
    manifest.plan = OpaqueJson::from_json_text(body.to_string()).unwrap();
    manifest.declarations.push(FrozenDeclaration {
        provider: "hook-fixture".into(),
        answer: OpaqueJson::from_json_text(json!({"subscriptions": subscriptions}).to_string())
            .unwrap(),
    });
    plan
}

#[tokio::test]
async fn saved_held_partial_progress_retries_the_remaining_answer_on_the_same_actor() {
    let source = Side::for_person(vec![release::two_reads("m1")]).await;
    assert!(source
        .executor
        .hooks
        .set(Arc::new(PostTool::default()))
        .is_ok());
    let started = release::send(
        &source,
        "r1",
        release::person("start"),
        Some(hooked_reads_plan()),
        false,
    )
    .await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    source.idle().await;

    let side = source.restarted().await;
    seed(
        &side,
        &[
            freeze(),
            saved_record(&source, 0, answer("c1")).await,
            saved_record(&source, 1, answer("c2")).await,
            thaw(),
        ],
    )
    .await;
    let hooks = Arc::new(PostTool {
        fail_at: Some(2),
        ..Default::default()
    });
    assert!(side.executor.hooks.set(hooks.clone()).is_ok());
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    assert_eq!(attempts(&side), 0);
    side.registry.enable_restart_resumes();
    broca_test_support::wait_until(
        "remaining saved answer continues without a provider wake",
        || async {
            match side.executor.provider.inner.calls().len() {
                1 => Ok(()),
                calls => Err(format!(
                    "{} resume attempts; {calls} model requests",
                    attempts(&side)
                )),
            }
        },
    )
    .await;
    side.idle().await;
    assert_not_reopened(&side, actor.gen);
    assert_eq!(attempts(&side), 2);
    assert_eq!(hooks.calls.load(Ordering::SeqCst), 3);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);

    let (end, calls) = super::super::cancel::terminal(&side).await;
    assert_eq!(end, "completed");
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call["outcome"] == "completed"));
    let transitions: Vec<_> = records(&side)
        .await
        .iter()
        .filter_map(|record| match record {
            Record::Resumed(_) => Some("resume"),
            Record::ToolOutcome(_) => Some("terminal"),
            _ => None,
        })
        .collect();
    // The first terminal synced before the second hook fault. Only the unfinished call
    // was taken by the replacement task; neither call was dispatched again.
    assert_eq!(transitions, ["resume", "terminal", "resume", "terminal"]);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_fidelity_matches_ordinary_result_cut_media_order_and_hooks() {
    use broca_protocol::content::{ResultCut, ToolOutputPart};

    let source = Side::for_person(vec![release::two_reads("m1")]).await;
    assert!(source
        .executor
        .hooks
        .set(Arc::new(PostTool::default()))
        .is_ok());
    let started = release::send(
        &source,
        "r1",
        release::person("start"),
        Some(hooked_reads_plan()),
        false,
    )
    .await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    source.idle().await;

    let media = broca_protocol::MediaRef {
        kind: broca_protocol::MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 10,
        sha256: "ab".repeat(32),
        width: Some(1),
        height: Some(1),
    };
    let mapped = ToolResult {
        output: ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text {
                    text: ANSWER.into(),
                },
                // A provider can name media this call didn't capture. Both continuations must
                // replace it with the same provenance marker, not expose the unverified media.
                ToolOutputPart::Media {
                    media: media.clone(),
                },
            ],
        },
        cut: Some(ResultCut::new(1, 4)),
        ..answer("c2")
    };
    let mut outcomes = Vec::new();
    for saved in [false, true] {
        let side = source.restarted().await;
        let hooks = Arc::new(PostTool::default());
        assert!(side.executor.hooks.set(hooks.clone()).is_ok());
        let mut deposits = Vec::new();
        if saved {
            seed(
                &side,
                &[freeze(), saved_record(&source, 1, mapped.clone()).await],
            )
            .await;
            let actor = side.registry.actor_for(&side.key).await.unwrap();
            side.idle().await;
            assert!(!side.result().await.to_string().contains(ANSWER));
            assert!(records(&side)
                .await
                .iter()
                .all(|record| !matches!(record, Record::ToolReply(_) | Record::ToolOutcome(_))));
            assert_eq!(hooks.calls.load(Ordering::SeqCst), 0);
            thaw_parked(&side, &actor).await;
        } else {
            deposits.push(side.executor.slots.deposit(
                &side.key,
                &mapped.tool_call_id,
                &release::held_key(&side, "c2"),
                mapped.clone(),
            ));
        }
        let sibling = ToolResult {
            output: ToolOutput::Text {
                text: "ordinary sibling".into(),
            },
            ..answer("c1")
        };
        deposits.push(side.executor.slots.deposit(
            &side.key,
            &sibling.tool_call_id,
            &release::held_key(&side, "c1"),
            sibling.clone(),
        ));
        if saved {
            side.registry.enable_restart_resumes();
        } else {
            side.registry
                .resume_for_late_result(&side.key)
                .await
                .unwrap();
        }
        for synced in deposits {
            broca_test_support::wait_for("ordinary tool terminal synced", synced, || {
                "held result still waiting".into()
            })
            .await
            .unwrap();
        }
        side.idle().await;
        assert_eq!(hooks.calls.load(Ordering::SeqCst), 2);
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);
        let requests = side.executor.provider.inner.calls();
        assert_eq!(requests.len(), 1);
        let prompt = serde_json::to_string(&requests[0].prompt).unwrap();
        assert!(prompt.find("ordinary sibling").unwrap() < prompt.find(ANSWER).unwrap());
        assert_eq!(prompt.matches(HOOK).count(), 2);
        assert!(side.registry.stop_and_seal().await);

        let reloaded = side.restarted().await;
        let (end, calls) = super::super::cancel::terminal(&reloaded).await;
        assert_eq!(end, "completed");
        assert_eq!(calls.len(), 2);
        let replies: Vec<_> = records(&reloaded)
            .await
            .into_iter()
            .filter_map(|record| match record {
                Record::ToolReply(reply) => Some(reply.result),
                _ => None,
            })
            .collect();
        let second = replies
            .iter()
            .find(|reply| reply.tool_call_id.0 == "c2")
            .unwrap();
        assert_eq!(second.cut, mapped.cut);
        let rendered = second.output.model_text();
        assert_eq!(rendered.matches(HOOK).count(), 1);
        assert!(
            rendered.contains(&broca_protocol::content::media_not_shown_marker(
                &media,
                broca_protocol::MediaMarkerReason::Provenance
            ))
        );
        outcomes.push((calls, replies));
        assert!(reloaded.executor.provider.inner.calls().is_empty());
    }
    assert_eq!(outcomes[0], outcomes[1]);
    assert!(source.registry.stop_and_seal().await);
}

/// A saved answer whose resume was refused waits for the next sign that the module is ready. A
/// freeze and its thaw are a new start: the thawed chat tries again at once.
#[tokio::test]
async fn saved_held_thaw_tries_again_after_an_earlier_refusal() {
    let source = parked().await;
    let side = source.restarted().await;
    let saved = saved_record(&source, 0, answer("c1")).await;
    seed(&side, &[freeze(), saved, thaw()]).await;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    *side.executor.saved_resume_refusal.lock().unwrap() =
        Some(RunError::Transient("dependency waiting".into()));
    side.registry.enable_restart_resumes();
    broca_test_support::wait_until("the first attempt is refused", || async {
        match attempts(&side) {
            1 => Ok(()),
            actual => Err(format!("{actual} attempts")),
        }
    })
    .await;
    assert_parked(&side).await;

    freeze_for(&actor, "two").await;
    assert_parked(&side).await;
    assert_eq!(attempts(&side), 1);
    abort(&side, &actor, "two").await;
    assert_completed(&side).await;
    assert_eq!(attempts(&side), 2);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

/// A saved answer keeps a chat open only while it can still resume its run. Under a freeze it
/// can't, so the chat may close when it is idle.
#[tokio::test]
async fn saved_held_answer_keeps_no_frozen_chat_open() {
    let source = parked().await;
    let side = source.restarted().await;
    let saved = saved_record(&source, 0, answer("c1")).await;
    seed(&side, &[freeze(), saved]).await;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    assert_parked(&side).await;
    assert!(side.registry.idle_holds(&side.key).is_empty());

    // The module isn't ready for resumes yet, so the thawed chat waits for that.
    thaw_parked(&side, &actor).await;
    assert_parked(&side).await;
    assert_eq!(side.registry.idle_holds(&side.key), ["saved_held_result"]);
    assert_eq!(attempts(&side), 0);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}
