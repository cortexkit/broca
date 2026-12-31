use super::super::tests;
use super::*;
use crate::promote::{Answer, Ask, PromoteError};
use crate::serve::ServeError;
use broca_session_store::idindex::promote_request_key;
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::promote::{PromoteReason, PromoteReply, PromoteRequest};
use tokio::sync::Notify;

fn ask(request_id: &str) -> Ask {
    Ask {
        principal: None,
        scope: Default::default(),
        request: PromoteRequest::new(format!("key-{FRONT}"), request_id),
    }
}

fn assert_selected_turn(answer: Answer) -> PromoteReply {
    let reply = answer.unwrap();
    assert_eq!(
        serde_json::to_value(&reply).unwrap(),
        json!({"outcome": "not_promoted", "reason": "selected_turn"})
    );
    reply
}

async fn assert_durable_refusal(session: &Stored, request_id: &str, run_id: Option<&str>) {
    let key = promote_request_key("unattested", request_id);
    let records = session
        .find_id(IdKind::PromoteRequestId, &key)
        .await
        .unwrap();
    let [(_, Record::SendPromoted(record))] = records.as_slice() else {
        panic!("expected one recorded promotion answer, got {records:?}");
    };
    assert_eq!(record.submission_id.as_deref(), Some(FRONT));
    assert_eq!(record.run_id.as_deref(), run_id);
    assert_eq!(record.outcome, PromoteOutcome::NotPromoted);
    assert_eq!(record.reason.as_deref(), Some("selected_turn"));
}

async fn record_started_use(session: &mut Stored) {
    let mut runs = Runs::new(&Shape::production(2), 0);
    let mut opening = runs.start("front");
    let Record::RunStart(start) = &mut opening[0][0] else {
        unreachable!("the first opening record is a run start");
    };
    start.submission_id = Some(FRONT.into());
    start.send_id = Some(format!("key-{FRONT}"));
    for batch in opening.into_iter().chain(runs.finish("front", 1)) {
        session.append(&batch, true).await.unwrap();
    }
}

#[tokio::test]
async fn selected_turn_promotion_refuses_idle_spending_retry_and_reused_submissions() {
    for request_id in ["idle", "spending-retry", "earlier-start", "earlier-retract"] {
        let (mut session, _, mut parts) = fresh().await;
        match request_id {
            "earlier-start" => record_started_use(&mut session).await,
            "earlier-retract" => {
                session
                    .append(
                        &[
                            send_record(&mut parts, FRONT, "previous send", false),
                            retract_record(FRONT),
                        ],
                        true,
                    )
                    .await
                    .unwrap();
            }
            _ => {}
        }
        session
            .append(&[send_record(&mut parts, FRONT, "selected", true)], true)
            .await
            .unwrap();
        if request_id == "spending-retry" {
            session.operations.queue[0].spend_retry = Some(spend_retry(FRONT));
            session.seal(None, 1).await.unwrap();
        }
        let runner = Arc::new(executor(vec![], None));
        let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
        let queue = actor.session.operations().queue.clone();
        let before = actor.session.next_seq();
        assert_selected_turn(actor.promote(ask(request_id)).await);
        assert_eq!(actor.session.next_seq(), before + 1);
        assert_eq!(actor.session.operations().queue, queue);
        assert!(actor.held_release_pending.is_none());
        assert!(runner.provider.inner.calls().is_empty());
        assert_durable_refusal(&actor.session, request_id, None).await;
    }
}

#[tokio::test]
async fn selected_turn_promotion_replays_after_restart_and_retraction() {
    let (mut session, backend, mut parts) = fresh().await;
    session
        .append(&[send_record(&mut parts, FRONT, "selected", true)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
    let runner = Arc::new(executor(vec![], None));
    let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
    let answer = promote(&commands, "before-restart").await;
    let expected = assert_selected_turn(answer);
    let mut session = {
        drop(commands);
        actor.await.unwrap()
    };
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();

    let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
    assert_eq!(
        tests::retract(&commands, FRONT).await,
        RetractOutcome::Retracted
    );
    assert_eq!(
        promote(&commands, "before-restart").await.unwrap(),
        expected
    );
    drop(commands);
    let session = actor.await.unwrap();
    assert!(session.operations().queue.is_empty());
    assert_durable_refusal(&session, "before-restart", None).await;
    assert!(runner.provider.inner.calls().is_empty());
    assert!(runner.steer_yields.lock().unwrap().is_none());
}

async fn promote(commands: &mpsc::UnboundedSender<LineageCmd>, request_id: &str) -> Answer {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Promote {
            ask: Box::new(ask(request_id)),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

#[tokio::test]
async fn selected_turn_promotion_refuses_mismatches_without_writing() {
    for (name, marked, guarded, absent) in [
        ("unmarked guard", false, true, false),
        ("marked ordinary", true, false, false),
        ("different send ID", true, true, false),
        ("marked absent", true, false, true),
        ("unmarked absent", false, false, true),
    ] {
        let (mut session, backend, mut parts) = fresh().await;
        select_reader(&mut session, &mut parts).await;
        let mut records = vec![send_record(&mut parts, FRONT, "front", guarded)];
        if absent {
            records.extend([
                retract_record(FRONT),
                refusal(FRONT),
                send_record(&mut parts, NEXT, "placeholder", false),
            ]);
        }
        session.append(&records, true).await.unwrap();
        let pending = &mut session.operations.queue[0];
        pending.submission_id = FRONT.into();
        pending.selected_turn = marked.then_some(true);
        pending.send_id = Some(if name == "different send ID" {
            "another-key".into()
        } else {
            format!("key-{FRONT}")
        });
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();

        let session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let runner = Arc::new(executor(vec![], None));
        let mut actor = StoreActor::new(bind(), session, runner, Box::new(parts));
        let before = actor.session.next_seq();
        let queue = actor.session.operations().queue.clone();
        assert_promotion_error(actor.promote(ask(name)).await);
        assert_eq!(actor.session.next_seq(), before, "{name}");
        assert_eq!(actor.session.operations().queue, queue, "{name}");
        assert_eq!(
            actor
                .retract(broca_protocol::SubmissionId(FRONT.into()))
                .await,
            RetractOutcome::Retracted,
            "{name}"
        );
        assert!(actor.session.operations().queue.is_empty(), "{name}");
    }
}

#[tokio::test]
async fn selected_turn_promotion_refuses_an_index_read_failure_without_writing() {
    let (mut session, backend, mut parts) = fresh().await;
    session
        .append(&[send_record(&mut parts, FRONT, "selected", true)], true)
        .await
        .unwrap();
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    backend.set_object(
        &addr(),
        session.head().id_index.as_ref().unwrap(),
        b"damaged index".to_vec(),
    );
    let mut actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(vec![], None)),
        Box::new(parts),
    );
    let before = actor.session.next_seq();
    let queue = actor.session.operations().queue.clone();
    assert_promotion_error(actor.promote(ask("damaged-index")).await);
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(actor.session.operations().queue, queue);
}

fn assert_promotion_error(answer: Answer) {
    assert!(
        matches!(
            answer,
            Err(PromoteError::Serve(ServeError::Transient(ref message)))
                if message == "broca could not move your message. Try again."
        ),
        "{answer:?}"
    );
}

#[derive(Clone, Copy, Debug)]
enum ReaderFloor {
    Legacy,
    UnrelatedRefusalMode,
    SelectedTurn,
}

impl ReaderFloor {
    async fn seed(self, session: &mut Stored, parts: &mut SharedParts) {
        match self {
            Self::Legacy => {}
            Self::UnrelatedRefusalMode => {
                let id = "sub-unrelated-mode";
                let Record::QueuedSend(mut send) = send_record(parts, id, "unrelated send", false)
                else {
                    unreachable!("the fixture is a queued send");
                };
                send.refuse_spend_limit = Some(true);
                session
                    .append(&[Record::QueuedSend(send), retract_record(id)], true)
                    .await
                    .unwrap();
            }
            Self::SelectedTurn => select_reader(session, parts).await,
        }
        self.assert_named(session);
    }

    fn assert_named(self, session: &Stored) {
        use broca_records::floor::{PREPAID_REFUSAL_FEATURE, SELECTED_TURN_FEATURE};

        let names = |feature| session.head().features.iter().any(|name| name == feature);
        assert_eq!(
            names(PREPAID_REFUSAL_FEATURE),
            matches!(self, Self::UnrelatedRefusalMode)
        );
        assert_eq!(
            names(SELECTED_TURN_FEATURE),
            matches!(self, Self::SelectedTurn)
        );
    }
}

async fn promote_and_replay(
    actor: &mut StoreActor<&'static MemoryBackend>,
    principal: Option<&broca_protocol::BindPrincipal>,
    request_id: &str,
    expected: PromoteReply,
) -> broca_session_store::record::SendPromoted {
    let request = || {
        let mut ask = ask(request_id);
        ask.principal = principal.cloned();
        ask
    };
    let queue = actor.session.operations().queue.clone();
    let before = actor.session.next_seq();
    assert_eq!(
        actor.promote(request()).await.unwrap(),
        expected,
        "{request_id}"
    );
    assert_eq!(actor.session.next_seq(), before + 1);
    assert_eq!(
        actor.promote(request()).await.unwrap(),
        expected,
        "{request_id} replay"
    );
    assert_eq!(actor.session.next_seq(), before + 1);
    assert_eq!(actor.session.operations().queue, queue);
    assert!(actor.held_release_pending.is_none());

    let caller = principal.map_or_else(|| "unattested".to_owned(), |p| p.canonical_owner_string());
    let key = promote_request_key(&caller, request_id);
    let records = actor
        .session
        .find_id(IdKind::PromoteRequestId, &key)
        .await
        .unwrap();
    let [(_, Record::SendPromoted(record))] = records.as_slice() else {
        panic!("expected one recorded promotion answer, got {records:?}");
    };
    assert_eq!(record.caller, caller);
    assert_eq!(record.request_id, request_id);
    assert_eq!(record.send_id, format!("key-{FRONT}"));
    record.clone()
}

async fn reused_idle_send(floor: ReaderFloor) -> (Stored, SharedParts) {
    let (mut session, _, mut parts) = fresh().await;
    floor.seed(&mut session, &mut parts).await;
    session
        .append(
            &[
                send_record(&mut parts, FRONT, "previous send", false),
                retract_record(FRONT),
                send_record(&mut parts, FRONT, "current send", false),
            ],
            true,
        )
        .await
        .unwrap();
    (session, parts)
}

#[tokio::test]
async fn promotion_keeps_the_old_answer_for_unscoped_ordinary_reuse() {
    for floor in [ReaderFloor::Legacy, ReaderFloor::UnrelatedRefusalMode] {
        let (session, parts) = reused_idle_send(floor).await;
        let runner = Arc::new(executor(vec![], None));
        let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
        let record = promote_and_replay(
            &mut actor,
            None,
            "ordinary-current",
            PromoteReply::NotQueued,
        )
        .await;
        assert_eq!(record.outcome, PromoteOutcome::NotQueued, "{floor:?}");
        assert_eq!(record.reason, None);
        assert_eq!(actor.session.operations().queue.len(), 1);
        assert!(actor.run.is_none());
        assert!(runner.provider.inner.calls().is_empty());
    }
}

#[tokio::test]
async fn selected_turn_reader_refuses_current_ordinary_use_without_an_active_run() {
    let (session, parts) = reused_idle_send(ReaderFloor::SelectedTurn).await;
    let runner = Arc::new(executor(vec![], None));
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
    let record = promote_and_replay(
        &mut actor,
        None,
        "ordinary-current",
        PromoteReply::NotPromoted {
            reason: PromoteReason::NoActiveRun,
        },
    )
    .await;
    assert_eq!(record.outcome, PromoteOutcome::NotPromoted);
    assert_eq!(record.reason.as_deref(), Some("no_active_run"));
    assert_eq!(record.submission_id.as_deref(), Some(FRONT));
    assert_eq!(record.run_id, None);
    assert_eq!(actor.session.operations().queue.len(), 1);
    assert!(actor.run.is_none());
    assert!(runner.provider.inner.calls().is_empty());
}

#[tokio::test]
async fn promotion_keeps_the_old_answer_for_unscoped_module_reuse() {
    for floor in [ReaderFloor::Legacy, ReaderFloor::UnrelatedRefusalMode] {
        check_module_promotion(floor, Some("magic-context")).await;
    }
}

#[tokio::test]
async fn selected_turn_promotion_resolves_the_modules_current_occurrence() {
    check_module_promotion(ReaderFloor::SelectedTurn, None).await;
    check_module_promotion(ReaderFloor::SelectedTurn, Some("magic-context")).await;
}

#[tokio::test]
async fn selected_turn_promotion_does_not_disclose_a_different_modules_current_send() {
    check_module_promotion(ReaderFloor::SelectedTurn, Some("previous-context")).await;
}

async fn check_module_promotion(floor: ReaderFloor, previous_module: Option<&str>) {
    let sender = broca_protocol::BindPrincipal::Reserved {
        module_id: "magic-context".into(),
    };
    let previous_sender = previous_module.map(|module| broca_protocol::BindPrincipal::Reserved {
        module_id: module.into(),
    });
    let (mut session, backend, mut parts) = fresh().await;
    let selected = matches!(floor, ReaderFloor::SelectedTurn);
    if !selected {
        floor.seed(&mut session, &mut parts).await;
    }
    let gate = Arc::new(Notify::new());
    let runner = Arc::new(executor(vec![text_step("a1", "one")], Some(gate.clone())));
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
    let (channel, mut receiver) = mpsc::unbounded_channel();
    let commands = tests::Commands::over(channel, backend);
    let mut request = untooled("running");
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    });
    let plan = tests::plan_manifest(
        "sender-plan",
        json!({"senders": [
            {"module": "magic-context", "idle_start": true, "person": true},
            {"module": "previous-context", "idle_start": true, "person": true},
        ]}),
    );
    start_live(
        &mut actor,
        &mut receiver,
        tests::send_planned(&commands, "live", request, "sender-plan", Some(plan)),
    )
    .await;
    let mut module_record = |principal: &broca_protocol::BindPrincipal, guarded| {
        let Record::QueuedSend(mut send) = send_record(&mut parts, FRONT, "sender", guarded) else {
            unreachable!("the fixture is a queued send");
        };
        send.receipt = Some(json!({"sent_by": principal}).into());
        Record::QueuedSend(send)
    };
    if let Some(previous) = &previous_sender {
        actor
            .append_own(module_record(previous, false))
            .await
            .unwrap();
        actor.append_own(retract_record(FRONT)).await.unwrap();
    }
    actor
        .append_own(module_record(&sender, selected))
        .await
        .unwrap();
    floor.assert_named(&actor.session);
    let queue = actor.session.operations().queue.clone();
    assert_eq!(queue[0].sender.as_deref(), Some("magic-context"));
    if let Some(previous) = previous_sender
        .as_ref()
        .filter(|previous| *previous != &sender)
    {
        let record = promote_and_replay(
            &mut actor,
            Some(previous),
            "previous-sender",
            PromoteReply::NotQueued,
        )
        .await;
        assert_eq!(record.outcome, PromoteOutcome::NotQueued);
        assert_eq!(record.submission_id, None);
        assert_eq!(record.reason, None);
        assert_eq!(record.run_id.as_deref(), Some("live"));
    }
    let request_id = if previous_sender.is_some() {
        "module-reused"
    } else {
        "module-first"
    };
    let expected = if selected {
        PromoteReply::NotPromoted {
            reason: PromoteReason::from("selected_turn".to_owned()),
        }
    } else {
        PromoteReply::NotQueued
    };
    let record = promote_and_replay(&mut actor, Some(&sender), request_id, expected).await;
    assert_eq!(record.run_id.as_deref(), Some("live"));
    if selected {
        assert_eq!(record.outcome, PromoteOutcome::NotPromoted);
        assert_eq!(record.submission_id.as_deref(), Some(FRONT));
        assert_eq!(record.reason.as_deref(), Some("selected_turn"));
    } else {
        assert_eq!(record.outcome, PromoteOutcome::NotQueued, "{floor:?}");
        assert_eq!(record.reason, None);
    }
    assert_eq!(actor.session.operations().queue, queue);
    assert_eq!(actor.run.as_ref().unwrap().steer_yields.borrow().count(), 0);
    assert!(actor.held_release_pending.is_none());
    // On a head without selected-turn support the queued send is ordinary and would start once
    // the live run finishes. Remove it only after checking that neither promotion request touched it.
    let remaining = if selected {
        queue
    } else {
        actor.append_own(retract_record(FRONT)).await.unwrap();
        Vec::new()
    };
    gate.notify_one();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, actor.run_to_end())
        .await
        .unwrap();
    assert_eq!(actor.session.operations().queue, remaining);
    assert_eq!(run_starts_after(&actor.session, 0).await, [None]);
    assert_eq!(runner.provider.inner.calls().len(), 1);
}

#[tokio::test]
async fn selected_turn_retraction_releases_two_idle_sends_in_order_after_an_earlier_start() {
    const LAST: &str = "sub-last";
    let (mut session, backend, mut parts) = fresh().await;
    record_started_use(&mut session).await;
    session
        .append(
            &[
                send_record(&mut parts, FRONT, "selected", true),
                send_record(&mut parts, NEXT, "A", false),
                send_record(&mut parts, LAST, "B", false),
            ],
            true,
        )
        .await
        .unwrap();
    let before = session.next_seq();
    session.close().await.unwrap();
    let runner = Arc::new(executor(
        vec![text_step("a1", "one"), text_step("a2", "two")],
        None,
    ));
    let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
    idle(&commands).await;
    assert!(runner.provider.inner.calls().is_empty());
    assert_eq!(
        tests::retract(&commands, FRONT).await,
        RetractOutcome::Retracted
    );

    broca_test_support::wait_until(
        "both followers reach the provider without another command",
        || async {
            let count = runner.provider.inner.calls().len();
            (count == 2)
                .then_some(())
                .ok_or_else(|| format!("{count} model calls"))
        },
    )
    .await;
    idle(&commands).await;
    drop(commands);
    let session = actor.await.unwrap();
    assert!(session.operations().queue.is_empty());
    assert_eq!(runner.provider.inner.calls().len(), 2);
    assert_eq!(
        run_starts_after(&session, before).await,
        [Some(NEXT.into()), Some(LAST.into())]
    );
}

#[tokio::test]
async fn selected_turn_promotion_and_retraction_do_not_steer_or_start_during_a_run() {
    let (session, backend, mut parts) = fresh().await;
    let gate = Arc::new(Notify::new());
    let runner = Arc::new(executor(
        vec![text_step("a1", "one"), text_step("a2", "two")],
        Some(gate.clone()),
    ));
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts.clone()));
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let commands = tests::Commands::over(sender, backend);
    start_live(
        &mut actor,
        &mut receiver,
        send(&commands, "live", "running"),
    )
    .await;
    actor
        .append_own(send_record(&mut parts, FRONT, "selected", true))
        .await
        .unwrap();
    actor
        .append_own(send_record(&mut parts, NEXT, "follower", false))
        .await
        .unwrap();
    let before = actor.session.next_seq();
    assert_selected_turn(actor.promote(ask("running")).await);
    assert_eq!(actor.session.next_seq(), before + 1);
    assert_durable_refusal(&actor.session, "running", Some("live")).await;
    assert_eq!(actor.run.as_ref().unwrap().steer_yields.borrow().count(), 0);
    assert!(actor.held_release_pending.is_none());
    assert_eq!(
        actor
            .retract(broca_protocol::SubmissionId(FRONT.into()))
            .await,
        RetractOutcome::Retracted
    );
    assert_eq!(actor.session.next_seq(), before + 2);
    assert_eq!(actor.run.as_ref().unwrap().run_id.0, "live");
    assert_eq!(actor.session.operations().queue.len(), 1);
    assert_eq!(actor.session.operations().queue[0].submission_id, NEXT);

    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        gate.notify_one();
        actor.run_current_to_end().await;
        gate.notify_one();
        actor.run_to_end().await;
    })
    .await
    .unwrap();
    let session = actor.into_session();
    assert_eq!(
        run_starts_after(&session, 0).await,
        [None, Some(NEXT.into())]
    );
    assert_eq!(texts(&session).await, ["running", "one", "follower", "two"]);
}

async fn start_live(
    actor: &mut StoreActor<&'static MemoryBackend>,
    receiver: &mut mpsc::UnboundedReceiver<LineageCmd>,
    send: impl std::future::Future<Output = SendOutcome>,
) {
    let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (answer, ()) = tokio::join!(send, async {
            assert!(!actor.handle(receiver.recv().await.unwrap()).await);
            while actor.run.as_ref().is_some_and(|run| !run.started) {
                let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
                actor.serve_request(request).await;
            }
        });
        answer
    })
    .await
    .unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    assert!(actor.run.is_some());
}

async fn run_starts_after(session: &Stored, first_seq: u64) -> Vec<Option<String>> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::RunStart(start) if seq >= first_seq => Some(start.submission_id),
            _ => None,
        })
        .collect()
}
