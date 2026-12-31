//! Cancelling a parked run ends the same episode and closes held obligations on both stores.

use super::*;
use crate::actor::CancelOutcome;
use crate::held_withdrawals::{HeldWithdrawals, WithdrawTransport, Withdrawal};
use crate::late_results_store::LateResultsStore;
use broca_core::tool_plane::LateResultRegistration;
use broca_protocol::PauseReason;
use broca_records::record::RunCancelAt;
use broca_session_store::record::Record;
use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
use std::sync::Mutex;
use tokio_util::sync::CancellationToken;

mod startup_heap;

cipher_tests!(
    a_parked_held_run_cancels_alike,
    other_parked_pauses_cancel_alike,
    a_parked_cancel_request_survives_restart,
    withdrawal_replays_the_stored_reason_after_both_cancel_cuts,
    a_cancel_sealed_between_the_withdrawal_sweeps_reads_is_still_withdrawn,
    a_boundary_cancel_before_a_held_call_closes_it_and_leaves_the_session_usable,
    withdrawal_recovery_reads_an_encrypted_session_once_the_key_loads
);

/// The withdrawals asked for, and the codes that the next of them are refused with, the last one
/// first. Every other one is granted.
#[derive(Default)]
pub(super) struct Withdrawals(
    pub(super) Mutex<Vec<(String, bool)>>,
    pub(super) Mutex<Vec<&'static str>>,
);

#[async_trait]
impl WithdrawTransport for Withdrawals {
    async fn withdraw(&self, call: &LateResultRegistration, identity: bool) -> Withdrawal {
        self.0
            .lock()
            .unwrap()
            .push((call.call_key.clone(), identity));
        if let Some(code) = self.1.lock().unwrap().pop() {
            let error = subc_protocol::ErrorBody::new(code, "refused");
            let raw = serde_json::to_value(&error).unwrap();
            return Ok((WithdrawVerdict::Terminal(error), raw));
        }
        Ok((WithdrawVerdict::NeverRan, json!({"answer": "never_ran"})))
    }
}

pub(super) async fn terminal(side: &Side) -> (Value, Vec<Value>) {
    {
        let view = side
            .registry
            .store_runtime()
            .unwrap()
            .current_view(&side.key)
            .await
            .unwrap()
            .unwrap();
        let records = view.records_from(0).await.unwrap();
        let end = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::RunEnd(end) => Some(json!(end.reason)),
                _ => None,
            })
            .unwrap();
        let calls = records.iter().filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => Some(json!({"outcome": format!("{:?}", outcome.outcome).to_ascii_lowercase(), "reason": outcome.reason})),
            _ => None,
        }).collect();
        (end, calls)
    }
}

pub(super) async fn cancelled(side: &Side) {
    broca_test_support::wait_until("parked run cancellation finishes", || async {
        let status = side.status().await;
        if status["state"] == "cancelled" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    side.idle().await;
}

pub(super) async fn position(side: &Side) -> u64 {
    {
        side.registry
            .store_runtime()
            .unwrap()
            .current_view(&side.key)
            .await
            .unwrap()
            .unwrap()
            .next_seq()
    }
}

async fn a_parked_held_run_cancels_alike(cipher: Cipher) {
    for at in [RunCancelAt::Now, RunCancelAt::StepBoundary] {
        let side = Side::new(
            true,
            cipher,
            vec![super::super::super::tests::read_step("m1")],
        )
        .await;
        side.send().await;
        side.idle().await;
        let status = side.status().await;
        assert_eq!(status["state"], "active");
        let key = status["held_calls"][0]["call_key"]
            .as_str()
            .unwrap()
            .to_owned();
        let db = Arc::new(LateResultsStore::open(&side.dir.join("late-results.db")).unwrap());
        let call = LateResultRegistration {
            lineage: key.rsplit_once(':').unwrap().0.into(),
            call_key: key.clone(),
            module: "tools".into(),
            bind: side.key.clone(),
            scope: None,
            routed: false,
        };
        db.register_calls(std::slice::from_ref(&call)).unwrap();
        let transport = Arc::new(Withdrawals::default());
        let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
        withdrawals.bind_stopping_signal(CancellationToken::new());
        withdrawals.with_store_runtime(side.registry.store_runtime().unwrap());
        if at == RunCancelAt::Now {
            side.executor.slots.with_withdrawals(withdrawals.clone());
        }
        let reply = side
            .registry
            .route_cancel_at(&side.key, RunId("r1".into()), at)
            .await
            .unwrap();
        assert_eq!(reply, CancelOutcome::Ack, "at={at:?}");
        cancelled(&side).await;
        if at == RunCancelAt::StepBoundary {
            // Recover the durable end-to-withdrawal gap without a live withdrawal hook.
            withdrawals.recover().await.unwrap();
        }
        broca_test_support::wait_until("held withdrawal sent", || async {
            if transport.0.lock().unwrap().len() == 1 {
                Ok(())
            } else {
                Err(withdrawals.health().to_string())
            }
        })
        .await;
        assert_eq!(
            transport.0.lock().unwrap().as_slice(),
            [(key.clone(), false)]
        );
        assert_eq!(
            db.withdrawal_state("tools", &key).unwrap(),
            Some(("done".into(), 1))
        );
        // Withdrawal is not delivery: the registration stays after withdrawal.
        assert!(db.registration("tools", &key).unwrap().is_some());
        let before = (
            side.status().await,
            side.result().await,
            terminal(&side).await,
        );
        assert_eq!(before.2 .0, "cancelled");
        assert_eq!(
            before.2 .1,
            [json!({"outcome": "interrupted", "reason": "provider_held_cancelled"})]
        );
        assert!(side.executor.slots.is_empty());
        let before_resume = position(&side).await;
        side.registry
            .resume_for_late_result(&side.key)
            .await
            .unwrap();
        side.idle().await;
        assert_eq!(
            position(&side).await,
            before_resume,
            "late resume must append nothing"
        );
        assert_eq!(
            (
                side.status().await,
                side.result().await,
                terminal(&side).await
            ),
            before
        );
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        assert_eq!(
            side.registry
                .route_cancel(&side.key, RunId("r1".into()))
                .await
                .unwrap(),
            CancelOutcome::NotActive
        );
        let observation = (format!("{reply:?}"), before);
        assert!(side.registry.stop_and_seal().await);
        broca_test_support::pin!("alike", observation);
    }
}

/// Withdrawal recovery runs at each start, often before the deployment key has loaded. A plain
/// session's withdrawal goes out at once; an encrypted one's waits for the key and goes out then,
/// rather than the sweep failing on a session it can't read yet.
async fn withdrawal_recovery_reads_an_encrypted_session_once_the_key_loads(cipher: Cipher) {
    let side = Side::new(
        true,
        cipher,
        vec![super::super::super::tests::read_step("m1")],
    )
    .await;
    side.send().await;
    side.idle().await;
    let status = side.status().await;
    let key = status["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let db = Arc::new(LateResultsStore::open(&side.dir.join("late-results.db")).unwrap());
    let call = LateResultRegistration {
        lineage: key.rsplit_once(':').unwrap().0.into(),
        call_key: key.clone(),
        module: "tools".into(),
        bind: side.key.clone(),
        scope: None,
        routed: false,
    };
    db.register_calls(std::slice::from_ref(&call)).unwrap();
    let reply = side
        .registry
        .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::StepBoundary)
        .await
        .unwrap();
    assert_eq!(reply, CancelOutcome::Ack);
    cancelled(&side).await;
    // The same storage, read by a runtime the deployment key hasn't loaded into yet.
    let unkeyed = Arc::new(
        crate::store_open::StoreRuntime::open_without_key(
            &side.dir,
            1,
            cipher,
            side.executor.clone(),
            IDLE,
        )
        .await
        .unwrap(),
    );
    let transport = Arc::new(Withdrawals::default());
    let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
    withdrawals.bind_stopping_signal(CancellationToken::new());
    withdrawals.with_store_runtime(unkeyed.clone());
    let sweep = tokio::spawn({
        let withdrawals = withdrawals.clone();
        async move { withdrawals.recover().await }
    });
    if cipher == Cipher::XChaCha20Poly1305 {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            transport.0.lock().unwrap().is_empty() && !sweep.is_finished(),
            "the sweep waits for the key: {}",
            withdrawals.health()
        );
        unkeyed
            .load_key_for_test(DeploymentKey::new(1, &[7; 32]))
            .unwrap();
    }
    sweep.await.unwrap().unwrap();
    assert_eq!(
        transport.0.lock().unwrap().as_slice(),
        [(key.clone(), false)]
    );
    assert_eq!(
        db.withdrawal_state("tools", &key).unwrap(),
        Some(("done".into(), 1))
    );
    assert!(side.registry.stop_and_seal().await);
}

async fn other_parked_pauses_cancel_alike(cipher: Cipher) {
    for reason in [
        PauseReason::AuthRequired,
        PauseReason::AccountLimit,
        PauseReason::Restart,
    ] {
        for at in [RunCancelAt::Now, RunCancelAt::StepBoundary] {
            let side = Side::new(true, cipher, vec![auth_failure()]).await;
            *side.executor.pause_as.lock().unwrap() = Some(reason);
            side.send().await;
            side.idle().await;
            let status = side.status().await;
            assert_eq!(status["state"], "paused");
            assert_eq!(status["reason"], json!(reason));
            assert_eq!(
                side.registry
                    .route_cancel_at(&side.key, RunId("other".into()), at)
                    .await
                    .unwrap(),
                CancelOutcome::NotActive
            );
            let reply = side
                .registry
                .route_cancel_at(&side.key, RunId("r1".into()), at)
                .await
                .unwrap();
            assert_eq!(reply, CancelOutcome::Ack, "reason={reason:?}, at={at:?}");
            cancelled(&side).await;
            let end = terminal(&side).await;
            assert_eq!(end.0, "cancelled");
            assert!(end.1.is_empty());
            assert_eq!(side.executor.provider.inner.calls().len(), 1);
            let observation = (
                format!("{reply:?}"),
                side.status().await,
                side.result().await,
                end,
            );
            assert!(side.registry.stop_and_seal().await);
            broca_test_support::pin!(format!("reason={reason:?}, at={at:?}"), observation);
        }
    }
}

/// A crash after the durable request must not strand the paused run before its finalizer starts.
async fn a_parked_cancel_request_survives_restart(cipher: Cipher) {
    use broca_session_store::backend::{LocalBackend, SessionAddr};
    use broca_session_store::record::{CancelPoint, CancelRequest};

    for reason in [
        PauseReason::ToolHeld,
        PauseReason::AuthRequired,
        PauseReason::AccountLimit,
        PauseReason::Restart,
    ] {
        let source = Side::new(
            true,
            cipher,
            vec![if reason == PauseReason::ToolHeld {
                super::super::super::tests::read_step("m1")
            } else {
                auth_failure()
            }],
        )
        .await;
        if reason != PauseReason::ToolHeld {
            *source.executor.pause_as.lock().unwrap() = Some(reason);
        }
        source.send().await;
        source.idle().await;
        let recovered = source.restarted().await;
        let runtime = recovered.registry.store_runtime().unwrap();
        let class = runtime.class_of(&recovered.key).unwrap().unwrap();
        let mut session = Session::load(
            LocalBackend::new(class.store_root(&recovered.dir)),
            SessionAddr(broca_core::session_addr(&recovered.key)),
            &crate::store_open::triple(&recovered.key),
            runtime.deployment(),
        )
        .await
        .unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().paused,
            Some(reason)
        );
        Writer::append(
            &mut session,
            &[Record::CancelRequest(CancelRequest {
                run_id: "r1".into(),
                at: CancelPoint::StepBoundary,
                reason: None,
            })],
            true,
        )
        .await
        .unwrap();
        drop(session);
        recovered.idle().await;
        cancelled(&recovered).await;
        assert_eq!(terminal(&recovered).await.0, "cancelled");
        assert!(recovered.executor.provider.inner.calls().is_empty());
        assert!(source.registry.stop_and_seal().await);
        assert!(recovered.registry.stop_and_seal().await);
    }
}

/// The seal's own withdrawal, held back until the test lets it go, to model it being scheduled
/// after a recovery sweep that reads the same session.
struct LateLiveWithdrawal {
    inner: Arc<HeldWithdrawals>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl crate::held_slots::HeldWithdrawal for LateLiveWithdrawal {
    async fn withdraw(
        &self,
        reply: &broca_core::tool_plane::ProviderHeldReply,
    ) -> Result<(), String> {
        self.entered.notify_one();
        self.release.notified().await;
        crate::held_slots::HeldWithdrawal::withdraw(self.inner.as_ref(), reply).await
    }

    async fn withdraw_after_scope_end(
        &self,
        _: &broca_core::tool_plane::ProviderHeldReply,
    ) -> Result<(), String> {
        unreachable!("these runs have no scope")
    }
}

/// Copy a parked session as if it were killed after recording a cancel but before sealing it.
async fn restart_after_held_cancel(
    cipher: Cipher,
    reason: Option<&str>,
    for_person: bool,
) -> (Side, Side, String, Arc<LateResultsStore>) {
    use broca_session_store::backend::{LocalBackend, SessionAddr};
    use broca_session_store::record::{CancelPoint, CancelRequest};

    let source = Side::new(
        true,
        cipher,
        vec![super::super::super::tests::read_step("m1")],
    )
    .await;
    if for_person {
        *source.executor.tools.6.lock().unwrap() = vec!["c1"];
    }
    source.send().await;
    source.idle().await;
    let key = source.status().await["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let recovered = source.restarted().await;
    let runtime = recovered.registry.store_runtime().unwrap();
    let class = runtime.class_of(&recovered.key).unwrap().unwrap();
    let mut session = Session::load(
        LocalBackend::new(class.store_root(&recovered.dir)),
        SessionAddr(broca_core::session_addr(&recovered.key)),
        &crate::store_open::triple(&recovered.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    Writer::append(
        &mut session,
        &[Record::CancelRequest(CancelRequest {
            run_id: "r1".into(),
            at: CancelPoint::Now,
            reason: reason.map(str::to_owned),
        })],
        true,
    )
    .await
    .unwrap();
    drop(session);
    let db = Arc::new(LateResultsStore::open(&recovered.dir.join("late-results.db")).unwrap());
    db.register_calls(&[LateResultRegistration {
        lineage: key.rsplit_once(':').unwrap().0.into(),
        call_key: key.clone(),
        module: "tools".into(),
        bind: recovered.key.clone(),
        scope: None,
        routed: false,
    }])
    .unwrap();
    (source, recovered, key, db)
}

#[derive(Default)]
struct Reasons(Mutex<Vec<Option<String>>>);

#[async_trait]
impl WithdrawTransport for Reasons {
    async fn withdraw(&self, call: &LateResultRegistration, identity: bool) -> Withdrawal {
        self.withdraw_with_reason(call, identity, None).await
    }

    async fn withdraw_with_reason(
        &self,
        _: &LateResultRegistration,
        _: bool,
        reason: Option<&str>,
    ) -> Withdrawal {
        self.0.lock().unwrap().push(reason.map(str::to_owned));
        Ok((WithdrawVerdict::NeverRan, json!({"answer": "withdrawn"})))
    }
}

async fn withdrawal_replays_the_stored_reason_after_both_cancel_cuts(cipher: Cipher) {
    for (reason, after_end, for_person, forwarded) in [
        (Some("person_stopped"), false, true, Some("person_stopped")),
        (Some("person_stopped"), true, true, Some("person_stopped")),
        (Some("person_stopped"), false, false, Some("person_stopped")),
        (Some("person_stopped"), true, false, Some("person_stopped")),
        (None, false, false, None),
        (None, true, false, None),
        (Some("future_stop"), true, false, Some("future_stop")),
    ] {
        let (source, recovered, key, db) =
            restart_after_held_cancel(cipher, reason, for_person).await;
        let route = Arc::new(Reasons::default());
        let outbox = HeldWithdrawals::new(db.clone(), route.clone());
        outbox.bind_stopping_signal(CancellationToken::new());
        outbox.with_store_runtime(recovered.registry.store_runtime().unwrap());
        if !after_end {
            recovered.executor.slots.with_withdrawals(outbox.clone());
        }
        recovered.idle().await;
        cancelled(&recovered).await;
        if after_end {
            assert!(route.0.lock().unwrap().is_empty());
            outbox.recover().await.unwrap();
        }
        broca_test_support::wait_until("reasoned withdrawal is recorded", || async {
            let state = db.withdrawal_state("tools", &key).unwrap();
            if state.as_ref().is_some_and(|(state, _)| state == "done") {
                Ok(())
            } else {
                Err(format!("{state:?}"))
            }
        })
        .await;
        assert_eq!(
            *route.0.lock().unwrap(),
            [forwarded.map(str::to_owned)],
            "reason {reason:?}, after end {after_end}, waiting for a person {for_person}"
        );
        assert!(source.registry.stop_and_seal().await);
        assert!(recovered.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn cancel_after_durable_recovered_end_is_not_active_during_withdrawal() {
    let (source, recovered, key, db) = restart_after_held_cancel(Cipher::None, None, false).await;
    let transport = Arc::new(Withdrawals::default());
    let withdrawals = HeldWithdrawals::new(db, transport.clone());
    withdrawals.bind_stopping_signal(CancellationToken::new());
    withdrawals.with_store_runtime(recovered.registry.store_runtime().unwrap());
    let live = Arc::new(LateLiveWithdrawal {
        inner: withdrawals,
        entered: Arc::default(),
        release: Arc::default(),
    });
    recovered.executor.slots.with_withdrawals(live.clone());
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        recovered
            .registry
            .route_status(&recovered.key)
            .await
            .unwrap();
        // The run has synced its end before entering withdrawal, but cannot exit until released.
        live.entered.notified().await;
        assert_eq!(terminal(&recovered).await.0, "cancelled");
        let before = position(&recovered).await;
        for at in [RunCancelAt::Now, RunCancelAt::StepBoundary] {
            let reply = recovered
                .registry
                .route_cancel_at(&recovered.key, RunId("r1".into()), at)
                .await
                .unwrap();
            assert_eq!(reply, CancelOutcome::NotActive, "at={at:?}");
            assert_eq!(position(&recovered).await, before, "at={at:?}");
        }
        live.release.notify_one();
    })
    .await
    .expect("the recovered run reaches withdrawal and answers cancel");
    cancelled(&recovered).await;
    assert_eq!(transport.0.lock().unwrap().as_slice(), [(key, false)]);
    assert_eq!(recovered.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(recovered.executor.provider.inner.calls().is_empty());
    assert!(source.registry.stop_and_seal().await);
    assert!(recovered.registry.stop_and_seal().await);
}

/// A kill after a cancel request is durable but before its seal leaves the seal to the next
/// start, where the resumed run writes it while the boot withdrawal sweep may be reading the same
/// session. A seal that lands between the sweep's two reads of the session (whether each call
/// was cancelled, and which watches are settled) must still be withdrawn: the sweep may not
/// retire the watch of a call it read as not cancelled while a later read shows its run ended.
async fn a_cancel_sealed_between_the_withdrawal_sweeps_reads_is_still_withdrawn(cipher: Cipher) {
    let (source, recovered, key, db) = restart_after_held_cancel(cipher, None, false).await;
    let runtime = recovered.registry.store_runtime().unwrap();
    let transport = Arc::new(Withdrawals::default());
    let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
    withdrawals.bind_stopping_signal(CancellationToken::new());
    withdrawals.with_store_runtime(runtime.clone());
    let live = Arc::new(LateLiveWithdrawal {
        inner: withdrawals.clone(),
        entered: Arc::default(),
        release: Arc::default(),
    });
    recovered.executor.slots.with_withdrawals(live.clone());
    let (reached, resume) = withdrawals.pause_sweep_between_reads();
    let sweep = tokio::spawn({
        let withdrawals = withdrawals.clone();
        async move { withdrawals.recover().await }
    });
    // The sweep has read the session once, before anything opened it, so the run isn't sealed.
    reached.notified().await;
    // Opening the session resumes the run to its cancel; its live withdrawal waits behind the
    // seal, which is durable once the withdrawal is asked for.
    recovered
        .registry
        .route_status(&recovered.key)
        .await
        .unwrap();
    live.entered.notified().await;
    resume.notify_one();
    sweep.await.unwrap().unwrap();
    live.release.notify_one();
    cancelled(&recovered).await;
    assert_eq!(
        terminal(&recovered).await.1,
        [json!({"outcome": "interrupted", "reason": "provider_held_cancelled"})]
    );
    assert_eq!(
        transport.0.lock().unwrap().as_slice(),
        [(key.clone(), false)],
        "{}",
        withdrawals.health()
    );
    assert_eq!(
        db.withdrawal_state("tools", &key).unwrap(),
        Some(("done".into(), 1))
    );
    assert!(source.registry.stop_and_seal().await);
    assert!(recovered.registry.stop_and_seal().await);
}

/// A caller's step-boundary cancel that lands while the model step is in flight, whose answer
/// then calls a tool the provider holds: the cancel wins over the pause on that call. The run
/// ends cancelled with the held call closed in the same write, its provider is asked to withdraw
/// it, and the session stays usable: every stored message keeps the record that reads and part
/// numbering use for that message, and the next send runs to its end.
async fn a_boundary_cancel_before_a_held_call_closes_it_and_leaves_the_session_usable(
    cipher: Cipher,
) {
    let gate = Arc::new(Notify::new());
    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "held-comparison", "s1");
    let side = Side::at(
        dir,
        key,
        true,
        cipher,
        vec![
            super::super::super::tests::read_step("m1"),
            super::super::super::tests::text_step("m2", "again"),
        ],
        Arc::default(),
        Some(Arc::clone(&gate)),
    )
    .await;
    side.send().await;
    let reply = side
        .registry
        .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::StepBoundary)
        .await
        .unwrap();
    assert_eq!(reply, CancelOutcome::Ack);
    gate.notify_one();
    cancelled(&side).await;
    let (end, calls) = terminal(&side).await;
    assert_eq!(end, "cancelled");
    assert_eq!(
        calls,
        [json!({"outcome": "interrupted", "reason": "provider_held_cancelled"})]
    );
    // A later send carries no tools: the session's creating send froze them.
    let mut again = request("again");
    again.tools = None;
    let next = side
        .registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r2".into())),
                request: Box::new(again),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(next, SendOutcome::Active { .. }), "{next:?}");
    gate.notify_one();
    side.idle().await;
    let status = serde_json::to_value(
        side.registry
            .run_status(&side.key, RunId("r2".into()))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    let view = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap();
    for (ordinal, entry) in view.conversation().entries.iter().enumerate() {
        assert!(
            entry.facts.is_some(),
            "message {ordinal} has no entry facts"
        );
    }
    assert!(side.registry.stop_and_seal().await);
}
