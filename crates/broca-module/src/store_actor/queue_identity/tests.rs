use std::sync::{atomic::AtomicUsize, atomic::Ordering, Mutex};

use broca_protocol::{AuthMethod, Delivery, SubmissionId};
use broca_records::record::ConversationKeySource;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    keys::DeploymentKey,
    record::{
        AccountQuestion, AccountQuestionInput, AccountWait, AccountWaitReason, DeliveryOrdered,
        QueuedAdmission, SendWaitReason, SendWaiting,
    },
};
use serde_json::{json, Value};

use super::super::{
    ordered::{QueueRunStarts, ORDER_READS, ORDER_READ_ERROR},
    saved_reset_wait_tests::{is_pending, started_and_ended, Fixture, Routed, Serving, START},
    tests::{self as actor_tests, untooled, Commands},
    *,
};
use super::HeldQueuedSend;

type Actor = StoreActor<&'static MemoryBackend>;

mod account_alarm;
mod account_refusals;
mod account_start;
mod handoff;
mod release;

pub(in crate::store_actor) struct ReplayExecutor<E> {
    inner: Arc<E>,
    lists: AtomicUsize,
    submissions: Mutex<Vec<SubmissionId>>,
}

#[async_trait::async_trait]
impl<E: RunExecutor> RunExecutor for ReplayExecutor<E> {
    fn admits_replay_aware_sends(&self) -> bool {
        true
    }

    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.send_list_check()
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        if job.mode == StoreRunMode::Fresh {
            let submission = job.req.submission_id.clone().expect("drained submission");
            self.submissions.lock().unwrap().push(submission);
        }
        self.inner.execute_on_store(job, out).await
    }
}

pub(in crate::store_actor) fn enable_replay<E: RunExecutor>(
    actor: &mut Actor,
    inner: Arc<E>,
) -> Arc<ReplayExecutor<E>> {
    let executor = Arc::new(ReplayExecutor {
        inner,
        lists: AtomicUsize::new(0),
        submissions: Mutex::default(),
    });
    actor.executor = executor.clone();
    executor
}

fn serve(fixture: &Fixture, executor: Arc<Routed>, actor: Actor) -> Serving {
    let (sender, receiver) = mpsc::unbounded_channel();
    Serving {
        executor,
        commands: Commands::over(sender, fixture.backend),
        served: tokio::spawn(actor.serve(receiver)),
    }
}

async fn enqueue(
    actor: &mut Actor,
    id: &str,
    opted_in: bool,
    order: Option<Value>,
    interrupt: bool,
) {
    let mut records = Vec::new();
    if let Some(order) = order {
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: id.into(),
            order,
            sent_by: None,
        }));
    }
    let mut send = queue::queued_send(
        id,
        Some(&format!("key-{}", id.strip_prefix("sub-").unwrap())),
        &untooled(id),
        &Default::default(),
        queue::Queued {
            delivery: interrupt.then_some(Delivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut actor.parts,
    )
    .unwrap();
    send.wait_for_account = opted_in.then_some(true);
    records.push(Record::QueuedSend(send));
    actor.session.append(&records, true).await.unwrap();
}

/// A successful scripted choice must still reach the actor with a saved
/// question and a grant. A scripted refusal supplies neither.
pub(in crate::store_actor) async fn allow_scripted_choice(job: &mut StoreRunJob) {
    use broca_session_loop::Writer as _;
    let Some(submission) = job.req.submission_id.as_ref() else {
        return;
    };
    let Some(pending) = job
        .writer
        .operations()
        .queue
        .iter()
        .find(|p| p.submission_id == submission.0 && p.wait_for_account == Some(true))
    else {
        return;
    };
    if pending.account_question.is_none() {
        job.writer
            .append(&[question(&submission.0)], true)
            .await
            .unwrap();
    }
    // The writer's timing check is not a grant. A start without an account
    // after a second question may only record a refusal or a pause.
    let selected = job
        .writer
        .operations()
        .queue
        .iter()
        .find(|entry| entry.submission_id == submission.0)
        .unwrap()
        .account_question
        .as_ref()
        .unwrap()
        .validated(&submission.0, false)
        .unwrap()
        .admission;
    job.control.auth_selection = Some(
        serde_json::from_value(json!({
            "credential_id": "fixture-id", "auth_method": selected.auth_method.as_token(),
            "account_decision": {
                "path": "routed", "admission_id": selected.params.admission_id,
                "decision_id": selected.params.decision_id,
                "conversation_key": selected.params.conversation_key
            }
        }))
        .unwrap(),
    );
    job.writer
        .guard_queued_start(Arc::new(crate::store_media::tests::Grant(u64::MAX)))
        .unwrap();
}

fn question(id: &str) -> Record {
    let params = serde_json::from_value(json!({
        "admission_id": format!("{}:0123456789abcdef", id.strip_prefix("sub-").unwrap()),
        "affinity_model": "m", "caller": {"runner": "broca"},
        "candidates": {"accounts": [{"account_id": "fixture", "credential_id": "fixture-id"}],
                       "view_digest": "fixture-view"},
        "card": "never", "conversation_key": "fixture", "decision_id": "fixture-decision",
        "head_turn": true, "hold_wait_max_s": 0, "initial_input_bytes": 0,
        "initial_input_estimated": true, "mode": "admit", "model": "m",
        "pool": "fixture-pool", "provider": "stub"
    }))
    .unwrap();
    let question = AccountQuestion::new(
        id,
        AccountQuestionInput {
            params,
            auth_method: AuthMethod::ApiKey,
            conversation_key_source: ConversationKeySource::Caller,
            pinned_credential_id: None,
            base_wire_model_id: None,
            provider: "stub".into(),
            model: "m".into(),
            scope: None,
        },
    )
    .unwrap();
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: id.into(),
        previous_id: None,
        question: Box::new(question),
    })
}

fn account_wait(id: &str) -> Record {
    Record::AccountWait(AccountWait {
        submission_id: id.into(),
        since_ms: START - 10,
        cause_since_ms: START - 10,
        reason: AccountWaitReason::ConcurrencyFull,
        next_ms: Some(START),
        pool_reset: None,
    })
}

fn vault_wait(id: &str, first_refused_ms: u64) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms,
        waiting: true,
        at_ms: first_refused_ms,
    })
}

#[tokio::test]
async fn replay_guard_holds_question_and_wait_fixtures_until_opened_with_capable_executor() {
    for plain in [false, true] {
        for (has_question, has_wait) in [(true, true), (true, false), (false, true)] {
            let fixture = Fixture::new("guard");
            if plain {
                Session::create(
                    fixture.backend,
                    SessionAddr(actor_tests::ADDR.into()),
                    actor_tests::triple(),
                    &DeploymentKey::unloaded(None),
                    false,
                )
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            }
            let (denied, mut actor) = fixture.actor(vec![], &[], None, plain).await;
            enqueue(&mut actor, "sub-first", true, None, false).await;
            let mut records = Vec::new();
            if has_question {
                records.push(question("sub-first"));
            }
            if has_wait {
                records.push(account_wait("sub-first"));
            }
            actor.session.append(&records, true).await.unwrap();
            enqueue(&mut actor, "sub-follower", false, None, false).await;
            let before = actor.session.open_log_records().await.unwrap().len();
            actor.drain().await;
            assert!(
                matches!(actor.held_queued_send.as_ref(), Some(HeldQueuedSend::Guarded(id)) if id == "sub-first")
            );
            assert_no_wait(&mut actor);
            let serving = serve(&fixture, denied, actor);
            fixture.time(START + 600_000);
            serving.stays_asked(0).await;
            let session = serving.close().await;
            assert_eq!(session.open_log_records().await.unwrap().len(), before);
            assert_eq!(session.operations().queue.len(), 2);
            session.close().await.unwrap();

            let (inner, mut actor) = fixture.actor(vec![], &["one", "two"], None, true).await;
            let replay = enable_replay(&mut actor, inner.clone());
            let serving = serve(&fixture, inner, actor);
            serving.until_asked(2).await;
            assert!(replay.lists.load(Ordering::SeqCst) >= 1);
            assert_eq!(
                *replay.submissions.lock().unwrap(),
                [
                    SubmissionId("sub-first".into()),
                    SubmissionId("sub-follower".into())
                ]
            );
            let (started, retractions) = started_and_ended(&serving.close().await).await;
            assert_eq!(started, ["first", "follower"]);
            assert!(retractions.is_empty());
        }
    }
}

fn assert_no_wait(actor: &mut Actor) {
    assert!(actor.queued_send_wait.is_none());
    assert!(actor.queued_send_deadline().is_none());
    assert!(actor.due_turn.is_none());
    assert!(!actor.idle_holds().contains(&"queued_send_wait"));
}

#[tokio::test]
async fn replay_guard_keeps_transient_and_damaged_orders_without_retrying_or_ending() {
    for error in [
        PartReadError::Transient("test storage unavailable".into()),
        PartReadError::Damaged("test order damaged".into()),
    ] {
        let fixture = Fixture::new("guard-unreadable");
        let (executor, mut actor) = fixture.actor(vec![], &[], None, false).await;
        enqueue(
            &mut actor,
            "sub-first",
            true,
            Some(json!({"modes":["idle_start"]})),
            false,
        )
        .await;
        enqueue(&mut actor, "sub-follower", false, None, false).await;
        ORDER_READ_ERROR
            .with(|fault| *fault.borrow_mut() = Some(("sub-first".into(), error.clone())));
        let Err((id, actual)) = actor.first_to_drain().await else {
            panic!("the first order must be unreadable");
        };
        assert_eq!(id, "sub-first");
        assert_eq!(
            std::mem::discriminant(&actual),
            std::mem::discriminant(&error)
        );
        let before = actor.session.open_log_records().await.unwrap().len();
        actor.drain().await;
        assert!(
            matches!(actor.held_queued_send.as_ref(), Some(HeldQueuedSend::Guarded(id)) if id == "sub-first")
        );
        assert_no_wait(&mut actor);
        let serving = serve(&fixture, executor, actor);
        fixture.time(START + 60_000);
        serving.stays_asked(0).await;
        let session = serving.close().await;
        ORDER_READ_ERROR.with(|fault| fault.borrow_mut().take());
        assert_eq!(session.open_log_records().await.unwrap().len(), before);
        assert_eq!(session.operations().queue.len(), 2);
    }
}

#[tokio::test]
async fn replay_guard_retraction_starts_follower_once_without_another_command() {
    let fixture = Fixture::new("guard-retract");
    let (executor, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    enqueue(&mut actor, "sub-first", true, None, false).await;
    enqueue(&mut actor, "sub-follower", false, None, false).await;
    let serving = serve(&fixture, executor, actor);
    serving.stays_asked(0).await;
    assert_eq!(serving.retract("first").await, RetractOutcome::Retracted);
    follower_was_asked_without_a_command(&serving).await;
    let (started, retractions) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, ["follower"]);
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, "sub-first");
}

async fn follower_was_asked_without_a_command(serving: &Serving) {
    broca_test_support::wait_until("the follower starts without another command", || async {
        let asked = serving.asked_runs();
        (asked == ["follower"])
            .then_some(())
            .ok_or_else(|| format!("{asked:?}"))
    })
    .await;
}

#[tokio::test]
async fn queue_identity_checks_ordered_duplicates_before_the_order_cache() {
    let fixture = Fixture::new("duplicate-order");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    enqueue(
        &mut actor,
        "sub-first",
        false,
        Some(json!({"modes":["steer"]})),
        false,
    )
    .await;
    assert!(matches!(
        actor.first_to_drain().await,
        Ok(crate::store_actor::FirstToDrain::Empty)
    ));
    enqueue(
        &mut actor,
        "sub-first",
        true,
        Some(json!({"modes":["idle_start"]})),
        false,
    )
    .await;
    enqueue(&mut actor, "sub-follower", false, None, false).await;
    assert_eq!(
        actor.session.operations().queue[0].waits_for_run,
        Some(true)
    );
    assert_eq!(actor.session.operations().queue[1].waits_for_run, None);
    let reads_before = ORDER_READS.get();
    assert!(
        matches!(actor.first_to_drain().await, Ok(crate::store_actor::FirstToDrain::Ready(first, None)) if first == "sub-first")
    );
    assert!(matches!(
        actor
            .queued_run_starts(Some(&RunId("follower".into())))
            .await
            .unwrap(),
        QueueRunStarts::AnotherSend
    ));
    assert!(matches!(
        actor.queued_run_starts(None).await.unwrap(),
        QueueRunStarts::None
    ));
    assert_eq!(ORDER_READS.get(), reads_before);
    actor.drain().await;
    assert_no_wait(&mut actor);
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;
    assert_eq!(serving.retract("first").await, RetractOutcome::Retracted);
    follower_was_asked_without_a_command(&serving).await;
    let session = serving.close().await;
    let (started, retractions) = started_and_ended(&session).await;
    assert_eq!(started, ["follower"]);
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, "sub-first");
    assert!(session.operations().queue.is_empty());
}

#[tokio::test]
async fn replay_guard_preserves_a_current_vault_deadline_and_idle_hold() {
    let fixture = Fixture::new("guard-vault");
    let (executor, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    enqueue(&mut actor, "sub-first", true, None, false).await;
    enqueue(&mut actor, "sub-follower", false, None, false).await;
    actor
        .session
        .append(&[vault_wait("sub-first", START)], true)
        .await
        .unwrap();
    actor.drain().await;
    assert!(actor.queued_send_deadline().is_none());
    let deadline = START + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
    assert_eq!(actor.vault_wait_deadline(), Some(deadline));
    assert!(actor.idle_holds().contains(&"queued_send_wait"));

    let serving = serve(&fixture, executor, actor);
    fixture.time(deadline - 1);
    serving.stays_asked(0).await;
    fixture.time(deadline);
    follower_was_asked_without_a_command(&serving).await;
    let session = serving.close().await;
    let (started, retractions) = started_and_ended(&session).await;
    assert_eq!(started, ["follower"]);
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, "sub-first");
    assert_eq!(
        retractions[0].ended.as_ref().unwrap().reason,
        json!({"kind": "credential_vault_unavailable"})
    );
}

#[tokio::test]
async fn queue_identity_skips_ambiguous_expiry_and_vault_but_ends_unique_sends() {
    let fixture = Fixture::new("duplicate-deadlines");
    let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    enqueue(
        &mut actor,
        "sub-first",
        true,
        Some(json!({"modes":["idle_start"]})),
        false,
    )
    .await;
    actor
        .session
        .append(&[vault_wait("sub-first", START)], true)
        .await
        .unwrap();
    // Interrupt delivery puts the new entry first, so only the later duplicate has a vault wait.
    let expired = json!({"modes":["steer"], "expires_at_ms": 0});
    enqueue(&mut actor, "sub-first", false, Some(expired.clone()), true).await;
    enqueue(&mut actor, "sub-expired", false, Some(expired), false).await;
    enqueue(&mut actor, "sub-vault", false, None, false).await;
    actor
        .session
        .append(&[vault_wait("sub-vault", START + 10)], true)
        .await
        .unwrap();
    assert_eq!(actor.session.operations().queue[0].expires_at_ms, Some(0));
    assert_eq!(actor.session.operations().queue[0].vault_wait(), None);
    assert_eq!(
        actor.session.operations().queue[1].vault_wait(),
        Some(START)
    );
    let ambiguous_deadline = START + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
    let deadline = ambiguous_deadline + 10;
    assert_eq!(actor.vault_wait_deadline(), Some(deadline));
    fixture.time(ambiguous_deadline);
    actor.drain().await;
    assert!(!actor.is_queued("sub-expired"));
    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;
    fixture.time(deadline);
    broca_test_support::wait_until("the unique vault deadline ends its send", || async {
        // Read a fresh view of the log, without sending the actor a command that might drain it.
        let view = Session::view(
            fixture.backend,
            SessionAddr(actor_tests::ADDR.into()),
            &actor_tests::triple(),
            &actor_tests::deployment(),
        )
        .await
        .unwrap();
        let records = view.open_log_records().await.unwrap();
        records
            .iter()
            .any(|(_, record)| {
                matches!(record, Record::Retraction(end)
                if end.submission_id == "sub-vault" && end.ended.is_some())
            })
            .then_some(())
            .ok_or_else(|| "sub-vault has no durable end".into())
    })
    .await;
    let session = serving.close().await;
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    assert_eq!(session.operations().queue.len(), 2);
    assert!(session
        .operations()
        .queue
        .iter()
        .all(|pending| pending.submission_id == "sub-first"));
    let (started, retractions) = started_and_ended(&session).await;
    assert!(started.is_empty());
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, "sub-vault");
    let expired: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::SendEnded(end) => Some((end.submission_id, end.reason)),
            _ => None,
        })
        .collect();
    assert_eq!(
        expired,
        [("sub-expired".into(), Some(json!({"kind": "expired"})))]
    );
}

#[tokio::test]
async fn queue_identity_dedupe_ignores_ambiguous_ids_but_supersedes_a_unique_match() {
    for duplicate in [false, true] {
        let fixture = Fixture::new("duplicate-dedupe");
        let (executor, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let order = json!({"modes":["steer"], "dedupe_key":"fixture"});
        enqueue(&mut actor, "sub-first", false, Some(order.clone()), false).await;
        if duplicate {
            enqueue(&mut actor, "sub-first", true, Some(order.clone()), false).await;
        }
        let serving = serve(&fixture, executor, actor);
        is_pending(&serving.order("new", "replacement", order).await, "new");
        let session = serving.close().await;
        let ids: Vec<_> = session
            .operations()
            .queue
            .iter()
            .map(|pending| pending.submission_id.as_str())
            .collect();
        assert_eq!(
            ids,
            if duplicate {
                vec!["sub-first", "sub-first", "sub-new"]
            } else {
                vec!["sub-new"]
            }
        );
        let superseded: Vec<_> = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::SendEnded(end) => Some((end.submission_id, end.reason)),
                _ => None,
            })
            .collect();
        assert_eq!(
            superseded,
            if duplicate {
                Vec::new()
            } else {
                vec![(
                    "sub-first".into(),
                    Some(json!({"kind": "superseded", "by": "sub-new"})),
                )]
            }
        );
    }
}
