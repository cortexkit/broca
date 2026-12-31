//! Queued sends that were moved into the running turn (`session.promote`), through the store actor.

use super::*;
use crate::promote::{Answer, Ask, PromoteError};
use crate::serve::ServeError;
use broca_session_store::record::{HarnessFrozen, PromoteOutcome, SendPromoted};
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::promote::{PromoteReply, PromoteRequest};

/// The session's first send, `request` under `plan`, which starts the run `r1`.
async fn started(pair: &Pair, request: SubmissionRequest, plan: Arc<PlanManifest>) {
    let reply = pair.send("r1", request, None, Some(plan), None).await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
}

/// The record of an answer that promoted `sub-<run>` into `r1`.
fn promoted(run: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: format!("ask-{run}"),
        caller: "reserved:aft".into(),
        send_id: run.into(),
        submission_id: Some(format!("sub-{run}")),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("r1".into()),
        at_ms: 1,
    })
}

/// Stops the process while it runs, writes `records` to its session, and starts it again with
/// `script`. The run it cut waits for the restart.
async fn restarted_with(pair: Pair, records: &[Record], script: Vec<Vec<NormalizedEvent>>) -> Pair {
    drop(pair.commands);
    let mut session = pair.served.await.unwrap();
    session.append(records, true).await.unwrap();
    drop(session);
    let executor = Arc::new(store::executor(script, None));
    let (commands, served) = store::reopen(pair.backend, executor.clone(), &pair.parts).await;
    Pair {
        commands,
        served,
        store: executor,
        parts: pair.parts,
        backend: pair.backend,
        gate: None,
    }
}

async fn cancel(pair: &Pair, run_id: &str) {
    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Cancel {
            run_id: RunId(run_id.into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), crate::actor::CancelOutcome::Ack);
}

/// The records of the session as a power loss would leave them now, and the submissions still
/// queued. Reading them opens the copy as a writer, whose own record is left out.
async fn stored(pair: &Pair) -> (Vec<Record>, Vec<String>) {
    let backend = pair.backend.power_loss();
    let session = Session::load(
        &backend,
        SessionAddr(store::ADDR.into()),
        &store::triple(),
        &store::deployment(),
    )
    .await
    .unwrap();
    let records = session.open_log_records().await.unwrap();
    let queue = session.operations.queue.iter();
    (
        records
            .into_iter()
            .map(|(_, record)| record)
            .filter(|record| !matches!(record, Record::WriterOpened(_)))
            .collect(),
        queue.map(|send| send.submission_id.clone()).collect(),
    )
}

fn runs(records: &[Record]) -> Vec<&str> {
    let starts = records.iter().filter_map(|record| match record {
        Record::RunStart(start) => Some(start.run_id.as_str()),
        _ => None,
    });
    starts.collect()
}

/// `run_id` sent again under the key it was sent with, with the list `order`.
async fn aft_send(pair: &Pair, run_id: &str, text: &str, order: &Value) -> SendOutcome {
    let request = from(module(AFT), text);
    pair.send(run_id, request, Some(order.clone()), None, Some(run_id))
        .await
}

fn is_pending(outcome: SendOutcome) {
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
}

/// A promoted send whose run ends after a restart, before another step, starts a turn of its own,
/// from the place it had in the queue: the turn of the send ahead of it doesn't take it. Its own
/// list would have kept it waiting, and its time has passed. Until then a retry with the list it
/// was sent with is still answered `pending`.
#[tokio::test]
async fn a_promoted_send_starts_the_next_turn_from_its_place() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    let expires = broca_core::clock::epoch_millis().unwrap() + EXPIRY_MS;
    let order = json!({"modes": ["tool_result"], "expires_at_ms": expires});
    is_pending(
        pair.send("ahead", from(core(), "but first"), None, None, None)
            .await,
    );
    is_pending(aft_send(&pair, "early", "read this", &order).await);
    is_pending(aft_send(&pair, "stale", "or this", &order).await);
    is_pending(
        pair.send("late", from(core(), "and later"), None, None, None)
            .await,
    );
    let answers = ["a1", "a2", "a3"].map(|mid| store::text_step(mid, "done"));
    let pair = restarted_with(pair, &[promoted("early")], answers.into()).await;
    past(expires).await;
    is_pending(aft_send(&pair, "early", "read this", &order).await);
    let other = json!({"modes": ["steer", "idle_start"]});
    let changed = aft_send(&pair, "early", "read this", &other).await;
    assert!(
        matches!(
            changed,
            SendOutcome::DeliveryRefused { .. } | SendOutcome::SendIdReuse { .. }
        ),
        "{changed:?}"
    );
    cancel(&pair, "r1").await;
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1", "ahead", "early", "late"]);
    assert!(queue.is_empty(), "{queue:?}");
    let ended = records.iter().filter_map(|record| match record {
        Record::SendEnded(end) => Some(end.submission_id.as_str()),
        _ => None,
    });
    assert_eq!(ended.collect::<Vec<_>>(), ["sub-stale"]);
    assert!(matches!(
        aft_send(&pair, "early", "read this", &order).await,
        SendOutcome::Finished { .. }
    ));
}

/// A promoted send still belongs to its sender: a newer send with its dedupe key replaces it, and
/// its sender can withdraw it.
#[tokio::test]
async fn a_promoted_send_can_be_replaced_and_withdrawn() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    let order = json!({"modes": ["tool_result"], "dedupe_key": "status"});
    let other = json!({"modes": ["tool_result"]});
    is_pending(aft_send(&pair, "old", "3 files", &order).await);
    is_pending(aft_send(&pair, "gone", "never mind", &other).await);
    let answers = [promoted("old"), promoted("gone")];
    let pair = restarted_with(pair, &answers, hello()).await;
    is_pending(aft_send(&pair, "new", "4 files", &order).await);
    assert_eq!(stored(&pair).await.1, ["sub-gone", "sub-new"]);
    assert_eq!(
        store::retract(&pair.commands, "sub-gone").await,
        crate::actor::RetractOutcome::Retracted
    );
    let replaced = aft_send(&pair, "old", "3 files", &order).await;
    assert!(
        matches!(
            &replaced,
            SendOutcome::SendEnded {
                reason: broca_records::record::SendEndReason::Superseded { by },
                ..
            } if by.0 == "sub-new"
        ),
        "{replaced:?}"
    );
    cancel(&pair, "r1").await;
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1"]);
    assert_eq!(
        queue,
        ["sub-new"],
        "it wasn't promoted, so it waits for a run"
    );
}

/// The answer to `who` asking to promote its send `send_id`, as the request `request_id`.
async fn ask(pair: &Pair, who: BindPrincipal, send_id: &str, request_id: &str) -> Answer {
    let (reply, answer) = oneshot::channel();
    let ask = Ask {
        principal: Some(who),
        scope: broca_protocol::SendScope::Unstamped,
        request: PromoteRequest::new(send_id, request_id),
    };
    pair.commands
        .send(LineageCmd::Promote {
            ask: Box::new(ask),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// Queues `text` from `who` behind the running run, under the send id `run_id`.
async fn queue(pair: &Pair, run_id: &str, who: BindPrincipal, text: &str) {
    is_pending(
        pair.send(run_id, from(who, text), None, None, Some(run_id))
            .await,
    );
}

fn code_of(answer: Answer) -> &'static str {
    let error = answer.unwrap_err();
    match error.refusal() {
        Ok((code, _, _)) => code,
        Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(_))) => {
            errors::SCOPE_OWNER_MISMATCH
        }
        Err(ServeError::HarnessFrozen) => "session_moving",
        Err(other) => panic!("{other:?}"),
    }
}

/// How often the words of each send stand in the conversation, and in the last model request.
async fn times(pair: &Pair, words: &str) -> (usize, usize) {
    let backend = pair.backend.snapshot();
    let session = Session::load(
        &backend,
        SessionAddr(store::ADDR.into()),
        &store::triple(),
        &store::deployment(),
    )
    .await
    .unwrap();
    let placed = session
        .conversation
        .held_messages_of(broca_protocol::Role::User)
        .unwrap()
        .iter()
        .filter(|message| format!("{message:?}").contains(words))
        .count();
    let asked = prompts(pair.store.provider.inner.calls());
    let shown = asked.last().map_or(0, |prompt| {
        prompt.iter().filter(|text| text.contains(words)).count()
    });
    (placed, shown)
}

/// Every first answer is recorded and repeated, also after a restart; request ids are kept apart by
/// caller; and a request id stays with its send. Each promoted send joins the running run once.
#[tokio::test]
async fn each_first_answer_is_kept_and_repeated() {
    let (planes, reached, release) = tool_gated();
    let pair = Pair::with_planes(reading(), false, planes, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    reached.notified().await;
    queue(&pair, "mine", core(), "words of the owner").await;
    queue(&pair, "theirs", module(MC), "words of the module").await;

    let promoted = PromoteReply::Promoted;
    let mut written = 0;
    for (who, send, request) in [
        (core(), "mine", "a"),
        (core(), "mine", "b"),
        (module(MC), "theirs", "a"),
    ] {
        assert_eq!(ask(&pair, who, send, request).await.unwrap(), promoted);
        written += 1;
        assert_eq!(answers(&pair).await, written, "durable before it is given");
    }
    let missing = PromoteReply::NotQueued;
    for (who, send, request) in [
        (core(), "nothing", "c"),
        (core(), "theirs", "d"),
        (module(MC), "mine", "e"),
    ] {
        assert_eq!(ask(&pair, who, send, request).await.unwrap(), missing);
        written += 1;
        assert_eq!(answers(&pair).await, written, "durable before it is given");
    }
    let reused = ask(&pair, core(), "nothing", "a").await.unwrap_err();
    assert!(matches!(reused, PromoteError::RequestIdReuse), "{reused:?}");
    assert_eq!(
        reused.refusal().unwrap().2,
        Some(json!({"field": "send_id"}))
    );

    release.notify_one();
    pair.idle().await;
    assert_eq!(times(&pair, "words of the owner").await, (1, 1));
    assert_eq!(times(&pair, "words of the module").await, (1, 1));
    let delivered = PromoteReply::Delivered;
    assert_eq!(ask(&pair, core(), "mine", "f").await.unwrap(), delivered);
    written += 1;
    assert_eq!(answers(&pair).await, written, "durable before it is given");
    assert_eq!(ask(&pair, core(), "r1", "g").await.unwrap(), missing);

    written += 1;
    assert_eq!(answers(&pair).await, written, "one for every first answer");
    let pair = pair.restarted(Vec::new()).await;
    for (who, send, request, first) in [
        (core(), "mine", "a", &promoted),
        (core(), "nothing", "c", &missing),
        (module(MC), "mine", "e", &missing),
        (core(), "mine", "f", &delivered),
    ] {
        assert_eq!(&ask(&pair, who, send, request).await.unwrap(), first);
    }
    let reused = ask(&pair, core(), "nothing", "a").await;
    assert_eq!(code_of(reused), errors::REQUEST_ID_REUSE);
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1"]);
    assert!(queue.is_empty());
    assert_eq!(answers(&pair).await, written, "a repeat writes nothing");
}

async fn answers(pair: &Pair) -> usize {
    let records = stored(pair).await.0;
    let answers = records
        .iter()
        .filter(|record| matches!(record, Record::SendPromoted(_)));
    answers.count()
}

/// Only a caller that may steer under the plan in force is answered: not a named sender without the
/// grant a steer needs, not a stranger. It is checked again for a repeat, after a refresh took the
/// grant back. Nothing is written for a refusal.
#[tokio::test]
async fn the_grant_is_checked_every_time_and_a_refusal_writes_nothing() {
    let (planes, reached, release) = tool_gated();
    let pair = Pair::with_planes(reading(), false, planes, Cipher::None).await;
    started(&pair, scoped("first"), plan()).await;
    reached.notified().await;
    queue(&pair, "theirs", module(MC), "words of the module").await;
    let before = stored(&pair).await;
    for who in [module(AFT), module(OCCI), module("stranger")] {
        let refused = ask(&pair, who, "theirs", "a").await;
        assert_eq!(code_of(refused), errors::SCOPE_OWNER_MISMATCH);
    }
    assert_eq!(stored(&pair).await, before);
    assert_eq!(
        ask(&pair, module(MC), "theirs", "a").await.unwrap(),
        PromoteReply::Promoted
    );

    let mut without = (*plan()).clone();
    without.plan = OpaqueJson::from_json_text(json!({"senders": []}).to_string()).unwrap();
    without.plan_identity = "plan-2".into();
    let (reply, accepted) = oneshot::channel();
    pair.commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: broca_protocol::session_change::ON_NEXT_VIEW.into(),
            manifest: Box::new(without),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .unwrap();
    let accepted = accepted.await.unwrap();
    assert!(
        matches!(
            accepted,
            crate::actor::SessionRefreshOutcome::Accepted { .. }
        ),
        "{accepted:?}"
    );
    let before = stored(&pair).await;
    let repeat = ask(&pair, module(MC), "theirs", "a").await;
    assert_eq!(code_of(repeat), errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(stored(&pair).await, before);
    release.notify_one();
    pair.idle().await;
    assert_eq!(
        times(&pair, "words of the module").await.0,
        1,
        "a promoted send is never dropped"
    );
}

/// When the run is stopped before another step, its promoted sends start turns of their own, each
/// from the place it had: the turn of a send that waited longer doesn't take them, and one whose own
/// list names no way to start a run starts one too. A run that is being stopped still counts as
/// active.
#[tokio::test]
async fn a_run_stopped_before_its_next_step_leaves_a_promoted_send_its_place() {
    let (planes, reached, release) = tool_gated();
    let script = vec![
        store::read_step("a1"),
        store::text_step("a2", "one"),
        store::text_step("a3", "two"),
        store::text_step("a4", "three"),
    ];
    let pair = Pair::with_planes(script, false, planes, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    reached.notified().await;
    queue(&pair, "first", core(), "asked first").await;
    let ride = Some(json!({"modes": ["tool_result"]}));
    is_pending(
        pair.send(
            "ride",
            from(core(), "beside a result"),
            ride,
            None,
            Some("ride"),
        )
        .await,
    );
    queue(&pair, "last", core(), "asked last").await;
    let promoted = PromoteReply::Promoted;
    assert_eq!(ask(&pair, core(), "ride", "a").await.unwrap(), promoted);
    cancel(&pair, "r1").await;
    assert_eq!(ask(&pair, core(), "last", "b").await.unwrap(), promoted);
    release.notify_one();
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1", "first", "ride", "last"]);
    assert!(queue.is_empty());
    for words in ["asked first", "beside a result", "asked last"] {
        assert_eq!(times(&pair, words).await.0, 1, "{words}");
    }
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::Delivery(_))));
}

/// An interrupting send that waits for the run it stopped can be promoted, and still runs once, as
/// the next turn.
#[tokio::test]
async fn a_promoted_interrupt_runs_once() {
    let (planes, reached, release) = tool_gated();
    let pair = Pair::with_planes(reading_then_done(), false, planes, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    reached.notified().await;
    let stop = from(core(), "stop and do this");
    is_pending(
        pair.send_as("i1", stop, Delivery::Interrupt, None, None, Some("i1"))
            .await,
    );
    assert_eq!(
        ask(&pair, core(), "i1", "a").await.unwrap(),
        PromoteReply::Promoted
    );
    release.notify_one();
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1", "i1"]);
    assert!(queue.is_empty());
    assert_eq!(times(&pair, "stop and do this").await.0, 1);
}

/// Promoting the person's message asks the waiting tool calls to hand back, once, as the person's
/// steer does. A notice from the same sender asks nothing.
#[tokio::test]
async fn a_promoted_message_of_the_person_hands_waiting_calls_back_once() {
    let (planes, reached, release) = tool_gated();
    let pair = Pair::with_planes(reading(), false, planes, Cipher::None).await;
    let mut plan = (*plan()).clone();
    plan.plan = OpaqueJson::from_json_text(
        json!({"senders": [{"module": "gateway", "person": true, "idle_start": true}]}).to_string(),
    )
    .unwrap();
    started(&pair, from(core(), "first"), Arc::new(plan)).await;
    reached.notified().await;
    let gateway = || module("gateway");
    let notice = marked(from(gateway(), "relayed"), json!({"notice": true}));
    is_pending(pair.send("n1", notice, None, None, Some("n1")).await);
    queue(&pair, "p1", gateway(), "look at this now").await;
    let promoted = PromoteReply::Promoted;
    assert_eq!(ask(&pair, gateway(), "n1", "a").await.unwrap(), promoted);
    assert_eq!(steer_yields(&pair), 0);
    for request in ["b", "b", "c"] {
        let answer = ask(&pair, gateway(), "p1", request).await;
        assert_eq!(answer.unwrap(), promoted);
        assert_eq!(steer_yields(&pair), 1);
    }
    release.notify_one();
    pair.idle().await;
    assert_eq!(times(&pair, "look at this now").await, (1, 1));
}

/// A chat that is frozen for a move to another harness decides nothing and writes nothing, also for
/// a request it answered before. Who may ask is still checked first.
#[tokio::test]
async fn a_frozen_chat_promotes_nothing() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    queue(&pair, "mine", core(), "words of the owner").await;
    assert_eq!(
        ask(&pair, core(), "mine", "a").await.unwrap(),
        PromoteReply::Promoted
    );
    let freeze = Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    });
    let pair = restarted_with(pair, &[freeze], Vec::new()).await;
    let before = stored(&pair).await;
    for request in ["a", "b"] {
        let refused = ask(&pair, core(), "mine", request).await;
        assert_eq!(code_of(refused), "session_moving");
    }
    let refused = ask(&pair, module(AFT), "mine", "c").await;
    assert_eq!(code_of(refused), errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(stored(&pair).await, before);
}

/// Once the run it was promoted into has ended, a send is an ordinary waiting one again. It can be
/// promoted into the later run, which then takes it once. All that time its own receipt says the
/// same: that it waits.
#[tokio::test]
async fn a_send_can_be_promoted_again_in_a_later_run() {
    let (planes, reached, release) = tool_gated();
    let script = vec![
        store::read_step("a1"),
        store::read_step("a2"),
        store::text_step("a3", "one"),
    ];
    let pair = Pair::with_planes(script, false, planes, Cipher::None).await;
    started(&pair, from(core(), "first"), plan()).await;
    reached.notified().await;
    queue(&pair, "ahead", core(), "asked first").await;
    queue(&pair, "mine", core(), "words of the owner").await;
    let receipt = || async {
        let sent = from(core(), "words of the owner");
        pair.send("mine", sent, None, None, Some("mine")).await
    };
    let waiting = receipt().await;
    let promoted = PromoteReply::Promoted;
    assert_eq!(ask(&pair, core(), "mine", "a").await.unwrap(), promoted);
    assert_eq!(receipt().await, waiting);

    cancel(&pair, "r1").await;
    release.notify_one();
    reached.notified().await;
    assert_eq!(runs(&stored(&pair).await.0), ["r1", "ahead"]);
    assert_eq!(receipt().await, waiting, "the later turn left it waiting");
    // The first request keeps its answer, and moves nothing any more.
    assert_eq!(ask(&pair, core(), "mine", "a").await.unwrap(), promoted);
    let moved_into = |records: &[Record]| -> Vec<Option<String>> {
        let answers = records.iter().filter_map(|record| match record {
            Record::SendPromoted(answer) => Some(answer.run_id.clone()),
            _ => None,
        });
        answers.collect()
    };
    assert_eq!(moved_into(&stored(&pair).await.0), [Some("r1".into())]);
    assert_eq!(ask(&pair, core(), "mine", "b").await.unwrap(), promoted);
    assert_eq!(
        moved_into(&stored(&pair).await.0),
        [Some("r1".into()), Some("ahead".into())]
    );
    release.notify_one();
    pair.idle().await;
    let (records, queue) = stored(&pair).await;
    assert_eq!(runs(&records), ["r1", "ahead"]);
    assert!(queue.is_empty());
    let joined: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::Delivery(delivery) => Some(delivery.run_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(joined, ["ahead"]);
    assert_eq!(times(&pair, "words of the owner").await, (1, 1));
}

/// The owner under a later epoch of its scope can't move a send into a run that started under an
/// earlier one, whose tool routes belong to that epoch: it is refused as its steer is, and nothing
/// is written. The run's own epoch can, and once the run has ended the later one is answered too.
#[tokio::test]
async fn a_later_epoch_moves_nothing_into_an_earlier_epochs_run() {
    let (planes, reached, release) = tool_gated();
    let pair = Pair::with_planes(reading(), false, planes, Cipher::None).await;
    started(&pair, scoped("first"), plan()).await;
    reached.notified().await;
    let waits = scoped("words of the owner");
    is_pending(pair.send("mine", waits, None, None, Some("mine")).await);
    let ask_under = |later: u64, request_id: &'static str| {
        let mut scope = scoped("").scope;
        let broca_protocol::SendScope::Stamped(stamp) = &mut scope else {
            unreachable!()
        };
        stamp.scope.scope_epoch += later;
        let ask = Ask {
            principal: Some(core()),
            scope,
            request: PromoteRequest::new("mine", request_id),
        };
        let (reply, answer) = oneshot::channel();
        let ask = Box::new(ask);
        pair.commands
            .send(LineageCmd::Promote { ask, reply })
            .unwrap();
        async move { answer.await.unwrap() }
    };
    let before = stored(&pair).await;
    assert_eq!(
        code_of(ask_under(1, "a").await),
        errors::SCOPE_OWNER_MISMATCH
    );
    assert_eq!(stored(&pair).await, before);
    assert_eq!(ask_under(0, "b").await.unwrap(), PromoteReply::Promoted);
    release.notify_one();
    pair.idle().await;
    assert_eq!(ask_under(1, "c").await.unwrap(), PromoteReply::Delivered);
    assert_eq!(times(&pair, "words of the owner").await, (1, 1));
}
