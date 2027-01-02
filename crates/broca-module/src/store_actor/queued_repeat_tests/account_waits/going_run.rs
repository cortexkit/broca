use super::{agreement, *};
use broca_session_store::record::{
    DeliveryOrdered, PromoteOutcome, Resumed, Retraction, RunEnd, SendPromoted,
};

const RUN: &str = "run-earlier";

struct Candidate {
    name: &'static str,
    modes: &'static [&'static str],
    promoted: bool,
    joins: bool,
    can_start: bool,
}

const SENDS: [Candidate; 5] = [
    Candidate {
        name: "promoted-plain",
        modes: &[],
        promoted: true,
        joins: true,
        can_start: true,
    },
    Candidate {
        name: "promoted-steer",
        modes: &["steer"],
        promoted: true,
        joins: true,
        can_start: true,
    },
    Candidate {
        name: "steer-or-start",
        modes: &["steer", "idle_start"],
        promoted: false,
        joins: true,
        can_start: true,
    },
    Candidate {
        name: "starts-only",
        modes: &["idle_start"],
        promoted: false,
        joins: false,
        can_start: true,
    },
    Candidate {
        name: "steers-only",
        modes: &["steer"],
        promoted: false,
        joins: true,
        can_start: false,
    },
];

#[tokio::test]
async fn pending_send_status_uses_stored_order_and_promotion_across_run_transitions() {
    let session = Session::create(
        MemoryBackend::default(),
        SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let entered = Arc::new(tests::Hold::default());
    let mut provider = executor(vec![auth_failure()], Some(Arc::new(Notify::new())));
    provider.provider.hold = Some(entered.clone());
    let provider = Arc::new(provider);
    let mut actor = StoreActor::new(tests::bind(), session, provider.clone(), Box::new(parts));
    start_held_run(&mut actor, &entered).await;

    let mut batch = Vec::new();
    for candidate in &SENDS {
        let id = agreement::submission_id(candidate.name);
        if !candidate.modes.is_empty() {
            batch.push(Record::DeliveryOrdered(DeliveryOrdered {
                submission_id: id.clone(),
                order: json!({"modes":candidate.modes}),
                sent_by: None,
            }));
        }
        batch.push(Record::QueuedSend(agreement::queued(
            &mut actor,
            candidate.name,
            true,
            None,
        )));
        batch.push(Record::AccountWait(AccountWait {
            submission_id: id.clone(),
            since_ms: 20,
            cause_since_ms: 25,
            reason: AccountWaitReason::AccountLimit,
            next_ms: None,
            pool_reset: None,
        }));
        if candidate.promoted {
            batch.push(Record::SendPromoted(SendPromoted {
                request_id: format!("move-{}", candidate.name),
                caller: "fixture-owner".into(),
                send_id: agreement::send_id(candidate.name),
                submission_id: Some(id),
                outcome: PromoteOutcome::Promoted,
                reason: None,
                run_id: Some(RUN.into()),
                at_ms: 50,
            }));
        }
    }
    actor.session.append(&batch, true).await.unwrap();

    // Keep the model call blocked while replaying the run's durable boundaries in order. Letting
    // the executor resume would let it deliver these sends instead of leaving them pending to read.
    for (phase, going) in [
        ("going", true),
        ("paused", false),
        ("resumed", true),
        ("ended", false),
    ] {
        if let Some(record) = boundary(phase, actor.session.next_seq()) {
            actor.session.append(&[record], true).await.unwrap();
        }
        let operations = &actor.session.operations;
        assert_eq!(operations.run_going, going, "{phase}");
        assert_eq!(operations.queue.len(), SENDS.len(), "{phase}");
        for held in [false, true] {
            let rev = actor.session.next_seq();
            actor
                .session
                .append(&[hold(held, rev, 100)], true)
                .await
                .unwrap();
            let at = actor.session.position();
            for candidate in &SENDS {
                let bytes = agreement::status(&mut actor, candidate.name).await;
                let got = agreement::contract(&bytes);
                let mut want = json!({"state":"pending", "submission_id":agreement::submission_id(candidate.name)});
                if !(going && candidate.joins) {
                    want["send_awaits"] = if held && candidate.can_start {
                        json!({"party":"person", "reason":"auth_required", "since_ms":100})
                    } else {
                        json!({"party":"runner", "reason":"account_limit", "since_ms":25})
                    };
                }
                assert_eq!(got, want, "{phase}, held={held}, {}", candidate.name);
                assert_eq!(
                    agreement::builder(&actor, candidate.name, None).await,
                    bytes
                );
            }
            assert_eq!(actor.session.position(), at, "status appended a record");
            check_head(&mut actor, phase, going, held).await;
        }
    }

    let active = actor.run.take().unwrap();
    active.done.abort();
    assert!(matches!(active.done.await, Err(error) if error.is_cancelled()));
    assert!(
        provider.provider.inner.calls().is_empty(),
        "the model was released"
    );
    assert_eq!(started_in(&actor.session).await, [RUN]);

    let name = "promoted-plain";
    let submission_id = agreement::submission_id(name);
    actor
        .session
        .append(
            &[Record::Retraction(Retraction {
                submission_id: submission_id.clone(),
                failure: None,
                ended: None,
            })],
            true,
        )
        .await
        .unwrap();
    let pos = actor.session.position();
    assert!(matches!(agreement::status_result(&mut actor, name).await,
        Err(crate::serve::ServeError::SendRetracted { submission_id: id }) if id == submission_id));
    assert!(matches!(agreement::repeat(&mut actor, name, None).await,
        SendOutcome::Retracted { submission_id: id } if id.0 == submission_id));
    let late = agreement::builder(&actor, name, None).await;
    assert_eq!(
        agreement::contract(&late),
        json!({"state":"pending", "submission_id":submission_id})
    );
    assert!(!actor
        .session
        .operations
        .queue
        .iter()
        .any(|entry| entry.submission_id == submission_id));
    assert_eq!(actor.session.position(), pos);
    actor.session.close().await.unwrap();
}

async fn check_head(actor: &mut StoreActor<MemoryBackend>, phase: &str, going: bool, held: bool) {
    use broca_session_store::record::{SendWaitReason, SendWaiting};

    async fn waiting(actor: &StoreActor<MemoryBackend>) -> Value {
        let head = crate::store_head::build(&actor.session, &actor.parts, true)
            .await
            .unwrap();
        serde_json::to_value(head.reply.waiting_send).unwrap()
    }

    // Mask each visible entry in turn so none of the other entries can hide a wrong choice.
    let mut masked = Vec::new();
    for candidate in SENDS.iter().filter(|send| !held && !(going && send.joins)) {
        let status = agreement::contract(&agreement::status(actor, candidate.name).await);
        assert_eq!(
            waiting(actor).await,
            json!({"send_id": agreement::send_id(candidate.name), "since_ms": 20,
                   "awaits": status["send_awaits"]}),
            "{phase}, held={held}, {}",
            candidate.name,
        );
        let wait = SendWaiting {
            submission_id: agreement::submission_id(candidate.name),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms: 60,
            waiting: true,
            at_ms: 60,
        };
        actor
            .session
            .append(&[Record::SendWaiting(wait.clone())], true)
            .await
            .unwrap();
        masked.push(Record::SendWaiting(SendWaiting {
            waiting: false,
            at_ms: 70,
            ..wait
        }));
    }
    assert_eq!(waiting(actor).await, Value::Null, "{phase}, held={held}");
    if !masked.is_empty() {
        actor.session.append(&masked, true).await.unwrap();
    }
}

async fn start_held_run(actor: &mut StoreActor<MemoryBackend>, entered: &tests::Hold) {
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
                    run_id: Some(RunId(RUN.into())),
                    request: Box::new(request("earlier")),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId("earlier".into()),
                    skip_materialization: false,
                    delivery: Delivery::Queue,
                    plan: None,
                    order: None,
                },
                reply,
            })
            .await
    );
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            tokio::select! {
                _ = entered.reached.notified() => break,
                request = actor.run.as_mut().unwrap().link.next() => {
                    actor.serve_request(request.unwrap()).await;
                }
            }
        }
        assert!(matches!(answer.await.unwrap(), SendOutcome::Active { .. }));
    })
    .await
    .expect("the first provider call did not reach its gate");
}

fn boundary(phase: &str, next_seq: u64) -> Option<Record> {
    Some(match phase {
        "going" => return None,
        "paused" => Record::Pause(Pause {
            run_id: RUN.into(),
            reason: PauseReason::AuthRequired,
            ts_ms: broca_core::clock::epoch_millis(),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        }),
        "resumed" => Record::Resumed(Resumed {
            run_id: RUN.into(),
            resumed_from_seq: next_seq - 1,
            messages: 1,
            model_steps: 0,
            tool_results: 0,
            redone: Vec::new(),
            indeterminate: Vec::new(),
            terminal_batch: None,
        }),
        "ended" => Record::RunEnd(RunEnd {
            run_id: RUN.into(),
            reason: broca_protocol::RunFinishReason::Cancelled,
            usage: None,
            ts_ms: broca_core::clock::epoch_millis(),
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
        _ => unreachable!("unknown run phase"),
    })
}

async fn started_in(session: &Session<MemoryBackend>) -> Vec<String> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start.run_id),
            _ => None,
        })
        .collect()
}
