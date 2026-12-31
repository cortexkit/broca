//! What a frozen chat still runs, and which waiting messages keep it from being idle.

use super::*;
use crate::actor::{RetractOutcome, SendKey, SendOutcome};
use broca_protocol::{BindPrincipal, Delivery, DeliveryOrder, RunId, SubmissionId};

fn module_named(name: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: name.into(),
    }
}

pub(super) async fn send(
    commands: &Sender,
    run: &str,
    delivery: Delivery,
    order: Option<(BindPrincipal, serde_json::Value)>,
) -> SendOutcome {
    let mut next = request(run);
    next.model = model();
    next.context_limit = Some(200_000);
    next.tools = None;
    next.policy_allowed = Default::default();
    let (sender, order) = order.map_or((core(), None), |(sender, order)| {
        let order: DeliveryOrder = serde_json::from_value(order).unwrap();
        (sender, Some(Box::new(order)))
    });
    next.principal = Some(sender);
    next.scope = broca_protocol::SendScope::Unstamped;
    let (reply, outcome) = oneshot::channel();
    let command = LineageCmd::Send {
        send: crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(RunId(run.into())),
            request: Box::new(next),
            kind: crate::RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery,
            plan: None,
            order,
        },
        reply,
    };
    assert!(commands.send(command).await.is_ok());
    guarded(outcome).await.unwrap()
}

/// The texts the person sent, in the order the chat holds them.
async fn asked(session: &LocalSession) -> Vec<String> {
    let entries = session.entries(1, 1_000).await.unwrap();
    entries
        .iter()
        .filter(|entry| entry.message.role == Role::User)
        .flat_map(|entry| &entry.message.content)
        .filter_map(|block| match block {
            broca_protocol::ContentBlock::Text { text } => Some(text.to_string()),
            _ => None,
        })
        .collect()
}

/// A turn with a tool call in flight, a steer into it and two queued messages: everything was
/// accepted before the freeze, so everything runs, in the order it would have run without one.
#[tokio::test]
async fn accepted_messages_run_in_their_order_before_the_chat_is_idle() {
    let mut order = Vec::new();
    for frozen in [false, true] {
        let (module, _) = seeded_session().await;
        let tool = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut executor = claude(vec![
            confirmed(read_step("a3")),
            confirmed(text_step("a4", "done")),
            confirmed(text_step("a5", "second")),
            confirmed(text_step("a6", "third")),
        ]);
        executor.planes.tool_gate = Some(tool.clone());
        let chat = Serving::on(&module, executor).await;
        let commands = &chat.commands;
        send(commands, "running", Delivery::Queue, None).await;
        guarded(tool.0.notified()).await;
        send(commands, "steered", Delivery::Steer, None).await;
        for run in ["queued-1", "queued-2"] {
            let queued = send(commands, run, Delivery::Queue, None).await;
            assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
        }
        if frozen {
            let answer = try_freeze(commands, plain("one")).await.unwrap();
            assert_eq!(answer, FreezeAnswer::new(false, 3));
            let refused = send(commands, "late", Delivery::Queue, None).await;
            assert_eq!(refused, SendOutcome::HarnessFrozen);
        }
        tool.1.notify_one();
        if frozen {
            let answer = freeze(commands, plain("one")).await;
            assert_eq!(answer.queued, 0);
        } else {
            broca_test_support::wait_until("the queue ran", || async {
                match chat.executor.provider.inner.calls().len() {
                    4 => Ok(()),
                    calls => Err(format!("{calls} calls")),
                }
            })
            .await;
        }
        order.push(asked(&chat.close().await).await);
    }
    assert!(order[1].iter().any(|text| text.ends_with("queued-2")));
    assert_eq!(order[0], order[1]);
}

/// Queues the ordered note `run` from `sender`, for a tool result of a turn that then ends
/// without one.
async fn note(commands: &Sender, run: &str, sender: &str, more: serde_json::Value) {
    let mut order = serde_json::json!({"modes": ["tool_result"]});
    for (key, value) in more.as_object().unwrap() {
        order[key] = value.clone();
    }
    let sender = module_named(sender);
    let outcome = send(commands, run, Delivery::Queue, Some((sender, order))).await;
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
}

async fn retract(commands: &Sender, run: &str) -> RetractOutcome {
    let (reply, outcome) = oneshot::channel();
    let command = LineageCmd::Retract {
        submission_id: SubmissionId(format!("sub-{run}")),
        reply,
    };
    assert!(commands.send(command).await.is_ok());
    guarded(outcome).await.unwrap()
}

/// A note that only rides on somebody else's turn waits for one that never comes in a frozen
/// chat. It doesn't hold the chat, but the answer counts it, so the coordinator sees what stays
/// behind. The compaction provider's own notes aren't counted: it sends them again wherever the
/// chat goes on.
#[tokio::test]
async fn a_note_that_starts_no_turn_is_counted_and_holds_nothing() {
    let mut plan = in_place::compacted("before", &["read"], "plan-1");
    let mut value: serde_json::Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
    value["senders"] = serde_json::json!([{"module": "z-compactor"}]);
    plan.plan = broca_records::record::OpaqueJson::from_json_text(value.to_string()).unwrap();
    let (module, _) = seed_with_plan(text_step("a1", "first reply"), plan).await;
    let chat = Serving::open(&module, Vec::new()).await;
    let commands = &chat.commands;
    note(commands, "clock", "z-compactor", serde_json::json!({})).await;
    let answer = freeze(commands, plain("one")).await;
    assert_eq!(
        answer.queued, 0,
        "the compaction provider's note isn't counted"
    );
    try_abort(commands, "one").await.unwrap();

    note(commands, "own", "prefrontal-core", serde_json::json!({})).await;
    let answer = freeze(commands, plain("two")).await;
    assert_eq!(answer.queued, 1);
    assert!(matches!(
        retract(commands, "own").await,
        RetractOutcome::Retracted
    ));
    assert!(matches!(
        retract(commands, "clock").await,
        RetractOutcome::Retracted
    ));
    assert_eq!(freeze(commands, plain("two")).await.queued, 0);
    let session = chat.close().await;
    assert!(session.operations.queue.is_empty());
}

/// A note whose time has passed ends when the coordinator asks, as it would when a turn ends.
#[tokio::test]
async fn an_expired_note_ends_while_the_chat_is_frozen() {
    let (module, _) = seeded_session().await;
    let chat = Serving::open(&module, Vec::new()).await;
    let expires = broca_core::clock::epoch_millis().unwrap() + 1_500;
    let order = serde_json::json!({ "expires_at_ms": expires });
    note(&chat.commands, "stale", "prefrontal-core", order).await;
    assert_eq!(freeze(&chat.commands, plain("one")).await.queued, 1);
    broca_test_support::wait_until("the note's time passes", || async {
        match try_freeze(&chat.commands, plain("one"))
            .await
            .unwrap()
            .queued
        {
            0 => Ok(()),
            queued => Err(format!("{queued} wait")),
        }
    })
    .await;
    drop(chat.close().await);
    let records = all_records(&module).await;
    assert_eq!(
        count(&records, |record| matches!(record, Record::SendEnded(_))),
        1
    );
}

/// A note that waited through a freeze still rides on the next turn after the abort.
#[tokio::test]
async fn a_note_waits_on_after_an_abort() {
    let (module, _) = seeded_session().await;
    let steps = vec![
        confirmed(read_step("a3")),
        confirmed(text_step("a4", "done")),
    ];
    let chat = Serving::open(&module, steps).await;
    note(
        &chat.commands,
        "own",
        "prefrontal-core",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(freeze(&chat.commands, plain("one")).await.queued, 1);
    try_abort(&chat.commands, "one").await.unwrap();
    let outcome = send(&chat.commands, "next", Delivery::Queue, None).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    let session = chat.close().await;
    assert!(
        session.operations.queue.is_empty(),
        "the note was delivered"
    );
}

/// A process that finishes its work and leaves starts no waiting message. The chat isn't idle
/// then: the message was accepted before the freeze, and the next process runs it.
#[tokio::test]
async fn a_message_that_waits_for_the_next_process_holds_the_chat() {
    let (mut module, _) = seeded_session().await;
    module.registry.begin_accepting_drain(u64::MAX);
    let chat = Serving::open(&module, Vec::new()).await;
    let queued = send(&chat.commands, "queued", Delivery::Queue, None).await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    let answer = try_freeze(&chat.commands, plain("one")).await.unwrap();
    assert_eq!(answer, FreezeAnswer::new(false, 1));
    drop(chat.close().await);

    next_process(&mut module, claude(Vec::new())).await;
    let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
    let answer = freeze(&chat.commands, plain("one")).await;
    assert_eq!(
        (answer.queued, answer.through.unwrap().source_entry),
        (0, 6)
    );
    drop(chat.close().await);
}

/// The compaction provider handed over a view and has no answer yet. The chat isn't idle until it
/// has one: left before that, it would lose the view.
#[tokio::test]
async fn a_view_that_still_waits_for_its_answer_holds_the_chat() {
    use crate::store_import::{ApplyViewCommand, StoreOutcome};
    let (module, view) = two_turns().await;
    let session = module.load().await;
    let state = broca_session_loop::compaction::restore_live(&session, &module.key)
        .await
        .unwrap();
    let mut actor = with_executor(&module, session, Arc::new(claude(Vec::new())));
    let compaction = Arc::clone(&actor.compaction_session);
    compaction.restore(state).await;
    // What a run does while it writes its own view.
    let held = compaction.state.lock().await;
    let (reply, mut answer) = oneshot::channel();
    let command = ApplyViewCommand {
        view: serde_json::value::to_raw_value(&view).unwrap(),
        caller: Some("z-compactor".into()),
    };
    actor.apply_view_or_wait(command, reply).await;
    assert!(answer.try_recv().is_err(), "the view waits");
    assert!(actor.summary_build.is_none(), "for nothing but the state");
    let waits = actor.freeze_for_move(plain("one")).await.unwrap();
    assert_eq!(waits, FreezeAnswer::new(false, 0));

    drop(held);
    let (_, mailbox) = mpsc::unbounded_channel();
    actor.retry_views(&mailbox.into()).await;
    let answer = guarded(answer).await.unwrap();
    assert!(
        matches!(&answer, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
        "{answer:?}"
    );
    assert!(actor.freeze_for_move(plain("one")).await.unwrap().idle);
}
