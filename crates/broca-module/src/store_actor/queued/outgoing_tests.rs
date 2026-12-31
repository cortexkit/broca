use std::sync::Arc;

use broca_protocol::request::{InheritedParam, StopCondition};
use broca_protocol::{
    Delivery, DeliveryOrder, NormalizedEvent, PauseReason, RunFinishReason, RunId, SendScope,
    SubmissionId,
};
use broca_session_loop::parts::MemoryParts;
use broca_session_loop::writer::Writer;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::session::Session;
use serde_json::{json, Value};
use tokio::sync::{oneshot, Notify};

use super::{
    can_be_filled_in, guard_fresh_send, BindPrincipal, Repeat, SendKey, SendOutcome, SendPlan,
    SenderList,
};
use crate::executor::RunKind;
use crate::session_cmd::{LineageCmd, RetractOutcome};
use crate::store_actor::tests::{
    auth_failure, bind, deployment, executor, plan_manifest, text_step, triple, untooled, Hold,
    LoopExecutor, ADDR,
};
use crate::store_actor::{Event, StoreActor};
use crate::store_status::outgoing::{tests::verified_batch, Snapshot};

type Actor = StoreActor<MemoryBackend>;

const OWNER: &str = "owner";
const PEER: &str = "peer";
const DISPLACED: &str = "displaced";
const UNCERTAIN: SendOutcome = SendOutcome::ReplacedChatOutcomeUnknown;

fn module(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

async fn actor(script: Vec<Vec<NormalizedEvent>>) -> (Actor, Arc<LoopExecutor>) {
    actor_over(executor(script, None)).await
}

async fn actor_over(executor: LoopExecutor) -> (Actor, Arc<LoopExecutor>) {
    let session = Session::create(
        MemoryBackend::default(),
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let executor = Arc::new(executor);
    let actor = StoreActor::new(
        bind(),
        session,
        executor.clone(),
        Box::<MemoryParts>::default(),
    );
    (actor, executor)
}

async fn guard(actor: Actor, entries: &[(&str, &str)]) -> (Actor, Arc<Snapshot>) {
    let snapshot = Arc::new(Snapshot::new([verified_batch(&triple(), entries).await]));
    (
        actor.with_outgoing_receipts(Some(snapshot.clone())),
        snapshot,
    )
}

fn plan(declaration: Value) -> SendPlan {
    SendPlan {
        identity: "plan".into(),
        manifest: Some(Arc::new(plan_manifest("plan", declaration))),
        model_check: None,
    }
}

struct Send {
    run: RunId,
    key: SendKey,
    request: broca_protocol::SubmissionRequest,
    delivery: Delivery,
    order: Option<Box<DeliveryOrder>>,
    plan: Option<Box<SendPlan>>,
}

impl Send {
    fn new(id: &str, sender: &str) -> Self {
        let mut request = untooled(id);
        request.principal = Some(module(sender));
        request.scope = SendScope::DaemonWithoutScopes;
        Self {
            run: RunId(format!("r-{id}")),
            key: SendKey::SendId(id.into()),
            request,
            delivery: Delivery::Queue,
            order: None,
            plan: None,
        }
    }

    fn with_plan(mut self, plan: SendPlan) -> Self {
        self.plan = Some(Box::new(plan));
        self
    }

    fn order(mut self, modes: &[&str]) -> Self {
        self.order = Some(Box::new(
            serde_json::from_value(json!({"modes": modes})).unwrap(),
        ));
        self
    }

    fn delivery(mut self, delivery: Delivery) -> Self {
        self.delivery = delivery;
        self
    }

    async fn submit(self, actor: &mut Actor) -> SendOutcome {
        let (reply, answer) = oneshot::channel();
        assert!(
            !actor
                .handle(LineageCmd::Send {
                    send: crate::session_cmd::ActorSend {
                        opening_agent_id: None,
                        list_wait: Default::default(),
                        session_class: None,
                        retention: None,
                        stop_sequences_named: false,
                        conversation_key: None,
                        title: None,
                        run_id: Some(self.run),
                        request: Box::new(self.request),
                        kind: RunKind::FreshOrResume,
                        key: self.key,
                        skip_materialization: false,
                        delivery: self.delivery,
                        plan: self.plan,
                        order: self.order,
                    },
                    reply,
                })
                .await,
            "the session still belongs to this actor"
        );
        // A fresh run replies from its first durable write. Drive the writer through the
        // acknowledgement, then leave the run in flight so the next command can act on it.
        drive_until(actor, "the send reply", answer).await.unwrap()
    }
}

async fn drive_until<T>(
    actor: &mut Actor,
    label: &str,
    observed: impl std::future::Future<Output = T>,
) -> T {
    tokio::pin!(observed);
    broca_test_support::wait_for(
        label,
        async {
            loop {
                let Some(run) = actor.run.as_mut() else {
                    return observed.await;
                };
                let event = tokio::select! {
                    biased;
                    value = &mut observed => return value,
                    request = run.link.next(), if !run.writer_gone => Event::Request(request),
                    end = &mut run.done => Event::Done(end),
                };
                match event {
                    Event::Request(Some(request)) => actor.serve_request(request).await,
                    Event::Request(None) => actor.run.as_mut().unwrap().writer_gone = true,
                    Event::Done(end) => actor.finish_run(end).await,
                    _ => unreachable!("only writer requests and the run's completion are polled"),
                }
            }
        },
        || "actor's run writer".into(),
    )
    .await
}

async fn end(actor: &mut Actor) {
    broca_test_support::wait_for("the run's end", actor.run_current_to_end(), || {
        "held actor".into()
    })
    .await;
}

async fn finish(actor: &mut Actor) {
    end(actor).await;
    let run = actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
}

#[tokio::test]
async fn displaced_send_checks_the_first_plan_before_any_run() {
    let (actor, executor) = actor(vec![text_step("a1", "new work")]).await;
    let (mut actor, counts) = guard(actor, &[(DISPLACED, PEER)]).await;
    let declaration = json!({"senders": [{"module": PEER}, {"module": OWNER, "succeeds": PEER}]});
    let before = actor.session.open_log_records().await.unwrap();

    assert_eq!(
        Send::new(DISPLACED, OWNER)
            .with_plan(plan(declaration.clone()))
            .submit(&mut actor)
            .await,
        UNCERTAIN
    );
    assert_eq!(counts.counts(), (1, 2), "actual sender and its predecessor");
    assert_eq!(actor.session.open_log_records().await.unwrap(), before);
    assert!(actor.run.is_none());
    assert!(executor.provider.inner.calls().is_empty());

    let fresh = Send::new("fresh", OWNER)
        .with_plan(plan(declaration))
        .submit(&mut actor)
        .await;
    assert!(matches!(fresh, SendOutcome::Active { .. }), "{fresh:?}");
    finish(&mut actor).await;
    assert_eq!(executor.provider.inner.calls().len(), 1);
    assert_eq!(counts.counts(), (1, 4), "no selection once attached");
}

#[tokio::test]
async fn displaced_send_uses_the_authorized_ordered_sender_and_not_the_live_owner() {
    let (mut actor, executor) =
        actor(vec![text_step("a1", "owner"), text_step("a2", "peer")]).await;
    let declaration = json!({"senders": [{"module": PEER, "idle_start": true}]});
    let first = Send::new(DISPLACED, OWNER)
        .with_plan(plan(declaration))
        .submit(&mut actor)
        .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    finish(&mut actor).await;

    // The live receipt models a send already present in the chat when the snapshot is attached.
    let (mut actor, counts) = guard(
        actor,
        &[(DISPLACED, OWNER), (DISPLACED, PEER), ("peer-only", PEER)],
    )
    .await;
    let before = actor.session.open_log_records().await.unwrap();
    let owner = Send::new(DISPLACED, OWNER).submit(&mut actor).await;
    assert!(matches!(owner, SendOutcome::Finished { .. }), "{owner:?}");
    assert_eq!(counts.counts(), (1, 0), "live receipt wins without hashing");
    let mut conflicting = Send::new(DISPLACED, OWNER);
    conflicting.request.input = untooled("changed words").input;
    assert_eq!(
        conflicting.submit(&mut actor).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    let denied = Send::new(DISPLACED, "outsider")
        .order(&["idle_start"])
        .submit(&mut actor)
        .await;
    assert!(
        matches!(denied, SendOutcome::DeliveryRefused { .. }),
        "{denied:?}"
    );
    assert_eq!(counts.counts(), (1, 0), "the guard cannot grant access");

    assert_eq!(
        Send::new(DISPLACED, PEER)
            .order(&["idle_start"])
            .submit(&mut actor)
            .await,
        UNCERTAIN
    );
    assert_eq!(actor.session.open_log_records().await.unwrap(), before);
    assert_eq!(counts.counts(), (1, 1));
    assert_eq!(executor.provider.inner.calls().len(), 1);

    assert_eq!(
        Send::new("peer-only", PEER)
            .order(&["idle_start"])
            .submit(&mut actor)
            .await,
        UNCERTAIN
    );
    let fresh = Send::new("peer-only", OWNER).submit(&mut actor).await;
    assert!(matches!(fresh, SendOutcome::Active { .. }), "{fresh:?}");
    finish(&mut actor).await;
    assert_eq!(executor.provider.inner.calls().len(), 2);
}

#[tokio::test]
async fn displaced_send_prefers_the_live_receipt_to_a_reopened_checkpoint() {
    let (mut actor, executor) = actor(vec![
        text_step("a1", "live answer"),
        text_step("a2", "internal"),
    ])
    .await;
    let live = Send::new("live-id", OWNER);
    assert!(matches!(
        live.submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    finish(&mut actor).await;

    let collected =
        Snapshot::new([verified_batch(&triple(), &[("live-id", OWNER), (DISPLACED, OWNER)]).await]);
    let mut bytes = Vec::new();
    collected.write_checkpoint(&mut bytes).unwrap();
    drop(collected);
    let reopened =
        Arc::new(Snapshot::read_checkpoint(bytes.as_slice(), bytes.len() as u64).unwrap());
    let mut actor = actor.with_outgoing_receipts(Some(reopened.clone()));
    let before = actor.session.open_log_records().await.unwrap();

    let repeat = Send::new("live-id", OWNER).submit(&mut actor).await;
    assert!(matches!(repeat, SendOutcome::Finished { .. }));
    let mut conflict = Send::new("live-id", OWNER);
    conflict.request.input = untooled("different input").input;
    assert_eq!(
        conflict.submit(&mut actor).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    assert_eq!(reopened.counts(), (1, 0));
    assert_eq!(reopened.group_key_hashes(), 1);

    assert_eq!(
        Send::new(DISPLACED, OWNER).submit(&mut actor).await,
        UNCERTAIN
    );
    assert_eq!(reopened.counts(), (1, 1));
    assert_eq!(reopened.group_key_hashes(), 1);
    assert_eq!(actor.session.open_log_records().await.unwrap(), before);

    let mut internal = Send::new(DISPLACED, OWNER);
    internal.request.scope = SendScope::Internal;
    internal.request.principal = None;
    internal.key = SendKey::RunId;
    assert!(matches!(
        internal.submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    finish(&mut actor).await;
    assert_eq!(executor.provider.inner.calls().len(), 2);
    assert_eq!(reopened.counts(), (1, 1));
    assert_eq!(reopened.group_key_hashes(), 1);
}

async fn withdraw(actor: &mut Actor, id: &str) {
    let (reply, answer) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::Retract {
                submission_id: SubmissionId(format!("sub-r-{id}")),
                reply,
            })
            .await
    );
    assert_eq!(answer.await.unwrap(), RetractOutcome::Retracted);
}

#[tokio::test]
async fn displaced_send_preserves_pending_retracted_and_steered_live_receipts() {
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let mut script = executor(
        vec![
            text_step("a1", "first reply"),
            text_step("a2", "steered reply"),
        ],
        Some(Arc::clone(&gate)),
    );
    script.provider.hold = Some(Arc::clone(&hold));
    let (mut actor, executor) = actor_over(script).await;
    assert!(matches!(
        Send::new("first", OWNER).submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    drive_until(
        &mut actor,
        "the first live model step",
        hold.reached.notified(),
    )
    .await;
    let frozen_stop = actor.latest_run_config().unwrap().unwrap().stop_when;
    let waiting = || {
        let mut send = Send::new("waiting", OWNER);
        send.request.stop_when.clone_from(&frozen_stop);
        send
    };
    let inherits = || {
        let mut send = waiting();
        send.request.stop_when = if frozen_stop.is_empty() {
            vec![StopCondition::StepCount { n: 3 }]
        } else {
            Vec::new()
        };
        send.request.inherit_frozen.insert(InheritedParam::StopWhen);
        send
    };
    let pending = waiting().submit(&mut actor).await;
    assert!(
        matches!(pending, SendOutcome::Pending { .. }),
        "{pending:?}"
    );
    assert!(matches!(
        Send::new("removed", OWNER).submit(&mut actor).await,
        SendOutcome::Pending { .. }
    ));
    withdraw(&mut actor, "removed").await;
    let steer = || Send::new("steer", OWNER).delivery(Delivery::Steer);
    assert!(matches!(
        steer().submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    let mismatch = SendOutcome::SendIdReuse {
        differing: "stop_when",
    };
    assert_eq!(inherits().submit(&mut actor).await, mismatch);

    let (mut actor, counts) = guard(
        actor,
        &[
            ("waiting", OWNER),
            ("removed", OWNER),
            ("steer", OWNER),
            (DISPLACED, OWNER),
        ],
    )
    .await;
    let before = actor.session.open_log_records().await.unwrap();
    let model_calls = executor.provider.inner.calls().len();
    assert_eq!(waiting().submit(&mut actor).await, pending);
    let retry = inherits();
    let identity = broca_core::send_identity_digest_with_conversation_key(
        &retry.request,
        retry.delivery,
        None,
    );
    let first_answer = actor
        .retry_before_new_send(
            Repeat {
                run_id: &retry.run,
                request: &retry.request,
                message_marks: None,
                identity: Some(&identity),
                conversation_key: None,
                delivery: retry.delivery,
                order: None,
            },
            &retry.key,
            retry.request.principal.as_ref(),
            Some(&[]),
            None,
            None,
        )
        .await
        .unwrap()
        .expect("the queue lookup found a live entry");
    assert_eq!(first_answer, mismatch);
    assert!(can_be_filled_in(&first_answer));
    assert_eq!(
        counts.counts(),
        (1, 0),
        "a fillable live answer also skips the guard"
    );
    assert_eq!(
        retry.submit(&mut actor).await,
        mismatch,
        "ordinary mismatch is unchanged"
    );
    assert_eq!(
        Send::new("removed", OWNER).submit(&mut actor).await,
        SendOutcome::Retracted {
            submission_id: SubmissionId("sub-r-removed".into()),
        }
    );
    assert_eq!(
        counts.counts(),
        (1, 0),
        "live queue entries and retractions skip matching"
    );
    for delivery in [Delivery::Queue, Delivery::Steer, Delivery::Interrupt] {
        assert_eq!(
            Send::new(DISPLACED, OWNER)
                .delivery(delivery)
                .submit(&mut actor)
                .await,
            UNCERTAIN,
            "{delivery:?}"
        );
    }
    assert_eq!(
        Send::new(DISPLACED, OWNER)
            .order(&["idle_start"])
            .submit(&mut actor)
            .await,
        UNCERTAIN
    );
    assert_eq!(actor.session.open_log_records().await.unwrap(), before);
    assert_eq!(actor.session.operations().queue.len(), 1);
    assert!(!actor.run.as_ref().unwrap().cancel.is_cancelled());
    assert_eq!(counts.counts(), (1, 4));
    assert_eq!(executor.provider.inner.calls().len(), model_calls);

    withdraw(&mut actor, "waiting").await;
    gate.notify_one();
    drive_until(
        &mut actor,
        "the step responding to the live steer",
        hold.reached.notified(),
    )
    .await;
    gate.notify_one();
    finish(&mut actor).await;
    assert!(
        matches!(steer().submit(&mut actor).await, SendOutcome::Finished {
        run_id, delivered: Some(_), ..
    } if run_id.0 == "r-first")
    );
    assert_eq!(
        counts.counts(),
        (1, 4),
        "delivered steer still has a live receipt"
    );
    assert_eq!(executor.provider.inner.calls().len(), 2);
}

#[tokio::test]
async fn displaced_send_does_not_hide_a_live_interrupt_still_waiting_to_end_a_pause() {
    use broca_session_loop::queue::{queued_send, Queued, Receipt};
    use broca_session_store::record::Record;

    let (mut actor, _) = actor(vec![auth_failure(), text_step("a1", "interrupt's answer")]).await;
    assert!(matches!(
        Send::new("first", OWNER).submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    end(&mut actor).await;
    let interrupt = Send::new(DISPLACED, OWNER).delivery(Delivery::Interrupt);
    let receipt = Receipt {
        principal: interrupt.request.principal.clone(),
        request_identity_digest: Some(broca_core::send_identity_digest_with_conversation_key(
            &interrupt.request,
            Delivery::Interrupt,
            None,
        )),
        ..Default::default()
    };
    // Both chats hold the interrupt, but the live chat has only written its queue entry.
    // Retrying that entry must still be able to end the live pause.
    let record = queued_send(
        "sub-r-displaced",
        interrupt.key.send_id(),
        &interrupt.request,
        &receipt,
        Queued {
            delivery: Some(Delivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut actor.parts,
    )
    .unwrap();
    Writer::append(&mut actor.session, &[Record::QueuedSend(record)], true)
        .await
        .unwrap();
    let (mut actor, counts) = guard(actor, &[(DISPLACED, OWNER)]).await;
    assert_eq!(
        actor.session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::AuthRequired)
    );
    let reply = interrupt.submit(&mut actor).await;
    assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
    assert_eq!(counts.counts(), (1, 0), "live interrupt never hashes");
    end(&mut actor).await;
    finish(&mut actor).await;
    let records = actor.session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(record, Record::RunEnd(end) if end.run_id == "r-first" && end.reason == RunFinishReason::Cancelled)));
}

#[tokio::test]
async fn displaced_send_never_ends_a_pause_and_live_sign_in_retry_still_resumes() {
    let (mut actor, executor) = actor(vec![auth_failure(), text_step("a1", "resumed")]).await;
    let first = || Send::new("sign-in", OWNER);
    assert!(matches!(
        first().submit(&mut actor).await,
        SendOutcome::Active { .. }
    ));
    end(&mut actor).await;
    assert_eq!(
        actor.session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::AuthRequired)
    );

    let (mut actor, counts) = guard(actor, &[("sign-in", OWNER), (DISPLACED, OWNER)]).await;
    let before = actor.session.open_log_records().await.unwrap();
    let model_calls = executor.provider.inner.calls().len();
    for delivery in [Delivery::Queue, Delivery::Steer, Delivery::Interrupt] {
        assert_eq!(
            Send::new(DISPLACED, OWNER)
                .delivery(delivery)
                .submit(&mut actor)
                .await,
            UNCERTAIN,
            "{delivery:?}"
        );
    }
    assert_eq!(
        Send::new(DISPLACED, OWNER)
            .order(&["idle_start"])
            .submit(&mut actor)
            .await,
        UNCERTAIN
    );
    assert_eq!(actor.session.open_log_records().await.unwrap(), before);
    assert!(actor.run.is_none());
    assert_eq!(executor.provider.inner.calls().len(), model_calls);
    assert_eq!(
        Send::new("new-key", OWNER).submit(&mut actor).await,
        SendOutcome::RunPaused {
            run_id: RunId("r-sign-in".into()),
            reason: PauseReason::AuthRequired,
        }
    );
    assert_eq!(counts.counts(), (1, 5));

    let retried = first().submit(&mut actor).await;
    assert!(matches!(retried, SendOutcome::Active { run_id, .. } if run_id.0 == "r-sign-in"));
    assert_eq!(
        counts.counts(),
        (1, 5),
        "resume is a live receipt, not a miss"
    );
    finish(&mut actor).await;
    assert_eq!(executor.provider.inner.calls().len(), model_calls + 1);
}

#[tokio::test]
async fn displaced_send_keeps_prior_refusals_and_fails_closed_only_for_send_ids() {
    let mut unguarded_admission_refusals = None;
    for guarded in [false, true] {
        let (actor, _) = actor(vec![text_step("a1", "owner"), text_step("a2", "internal")]).await;
        let entries = if guarded {
            &[(DISPLACED, OWNER)][..]
        } else {
            &[][..]
        };
        let (mut actor, counts) = guard(actor, entries).await;
        let mut unfetched = plan(json!({}));
        unfetched.manifest = None;
        let earlier = Send::new(DISPLACED, OWNER)
            .with_plan(unfetched)
            .submit(&mut actor)
            .await;
        assert!(
            matches!(earlier, SendOutcome::Transient(refusal) if refusal.contains("history changed"))
        );
        assert_eq!(counts.counts().1, 0);

        let first = Send::new("first", OWNER).submit(&mut actor).await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        finish(&mut actor).await;
        let before = actor.session.open_log_records().await.unwrap();
        let count_before = counts.counts();
        let unknown = BindPrincipal::Unknown(json!({"kind": "future"}));
        let mut refusals = Vec::new();
        for sender in [None, Some(unknown.clone())] {
            let mut denied = Send::new(DISPLACED, OWNER);
            denied.request.principal.clone_from(&sender);
            let refused = denied.submit(&mut actor).await;
            assert!(
                matches!(refused, SendOutcome::ScopeRefused(_)),
                "{refused:?}"
            );
            refusals.push(refused);
            if let Some((_, batch)) = actor.outgoing_receipts.as_ref() {
                assert_eq!(
                    guard_fresh_send(
                        batch,
                        &SendKey::SendId(DISPLACED.into()),
                        sender.as_ref(),
                        SenderList::Accepted(&[])
                    ),
                    Err(UNCERTAIN)
                );
                assert_eq!(
                    guard_fresh_send(
                        batch,
                        &SendKey::RunId,
                        sender.as_ref(),
                        SenderList::Unavailable
                    ),
                    Ok(())
                );
            }
        }
        assert_eq!(
            counts.counts(),
            count_before,
            "scope refusals and unknown senders never hash"
        );
        if guarded {
            assert_eq!(Some(refusals), unguarded_admission_refusals);
            let (_, batch) = actor.outgoing_receipts.as_ref().unwrap();
            assert_eq!(
                guard_fresh_send(
                    batch,
                    &SendKey::SendId(DISPLACED.into()),
                    Some(&module(OWNER)),
                    SenderList::Unavailable
                ),
                Err(UNCERTAIN)
            );
        } else {
            unguarded_admission_refusals = Some(refusals);
        }
        assert_eq!(actor.session.open_log_records().await.unwrap(), before);
        let after_own_check = (count_before.0, count_before.1 + usize::from(guarded));
        assert_eq!(
            counts.counts(),
            after_own_check,
            "a known sender's own hit needs no predecessor"
        );

        let mut internal = Send::new(DISPLACED, OWNER);
        internal.request.scope = SendScope::Internal;
        internal.request.principal = None;
        internal.key = SendKey::RunId;
        let outcome = internal.submit(&mut actor).await;
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        finish(&mut actor).await;
        assert_eq!(counts.counts(), after_own_check);
    }
}

#[tokio::test]
async fn displaced_send_distinguishes_a_malformed_admitted_list_from_an_empty_list() {
    for (malformed, guarded) in [(true, true), (true, false), (false, true)] {
        let (mut actor, _) = actor(vec![text_step("a1", "first"), text_step("a2", "later")]).await;
        let declaration = if malformed {
            json!({"senders": false})
        } else {
            json!({"senders": []})
        };
        // Record the declaration before attaching the snapshot to model a readable live
        // manifest whose sender field no longer decodes.
        let first = Send::new("first", OWNER)
            .with_plan(plan(declaration))
            .submit(&mut actor)
            .await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        finish(&mut actor).await;
        let entries = if guarded {
            &[("first", OWNER)][..]
        } else {
            &[][..]
        };
        let (mut actor, counts) = guard(actor, entries).await;
        let initial_counts = counts.counts();
        let before = actor.session.open_log_records().await.unwrap();
        let repeat = Send::new("first", OWNER).submit(&mut actor).await;
        assert!(matches!(repeat, SendOutcome::Finished { .. }), "{repeat:?}");
        assert_eq!(
            counts.counts(),
            initial_counts,
            "an ordinary receipt still wins"
        );

        let later = Send::new("later", OWNER).submit(&mut actor).await;
        if malformed && guarded {
            assert_eq!(later, UNCERTAIN, "the predecessor cannot be determined");
            assert_eq!(counts.counts(), (initial_counts.0, initial_counts.1 + 1));
            assert_eq!(actor.session.open_log_records().await.unwrap(), before);
        } else {
            assert!(matches!(later, SendOutcome::Active { .. }), "{later:?}");
            finish(&mut actor).await;
            assert_eq!(counts.counts().1, usize::from(guarded));
        }
    }
}

#[tokio::test]
async fn displaced_send_wins_over_the_later_missing_model_refusal() {
    for guarded in [false, true] {
        let (actor, executor) = actor(Vec::new()).await;
        let entries = if guarded {
            &[(DISPLACED, OWNER)][..]
        } else {
            &[][..]
        };
        let (mut actor, counts) = guard(actor, entries).await;
        let before = actor.session.open_log_records().await.unwrap();
        let mut absent_model = Send::new(DISPLACED, OWNER);
        absent_model
            .request
            .inherit_frozen
            .insert(InheritedParam::Model);
        let outcome = absent_model.submit(&mut actor).await;
        if guarded {
            assert_eq!(outcome, UNCERTAIN);
            assert_eq!(counts.counts(), (1, 1));
        } else {
            assert!(
                matches!(outcome, SendOutcome::DeliveryRefused { field: "model", .. }),
                "{outcome:?}"
            );
            assert_eq!(counts.counts(), (0, 0));
        }
        assert_eq!(actor.session.open_log_records().await.unwrap(), before);
        assert!(executor.provider.inner.calls().is_empty());
    }
}
