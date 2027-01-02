//! What a chat still does while a slow input hook looks at a message: it answers reads and is
//! stopped at once. Every message after the one the hook looks at waits for its turn.

use super::list_recheck::{send, stored, SlowNoter};
use super::*;
use crate::actor::{CancelOutcome, LineageStatus};
use broca_protocol::{PauseReason, RunFinishReason};
use broca_session_loop::Writer as _;
use broca_session_store::record::Pause;
use broca_test_support::{wait_for, wait_until};

fn planes(noter: &Arc<SlowNoter>) -> Planes {
    Planes {
        hooks: Some(noter.clone()),
        ..Planes::default()
    }
}

/// Stops the run `r1`, which must not wait for the hook.
async fn stop(pair: &Pair) {
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::Cancel {
        run_id: RunId("r1".into()),
        at: broca_records::record::RunCancelAt::Now,
        reply,
    };
    assert!(pair.commands.send(command).is_ok());
    let answer = wait_for("the stop while the hook is asked", answer, String::new).await;
    assert_eq!(answer.unwrap(), CancelOutcome::Ack);
    wait_until("the stopped run ends", || async {
        let records = stored(pair).await;
        let ended = records.iter().any(|(_, record)| {
            matches!(record, Record::RunEnd(end)
                if end.run_id == "r1" && end.reason == RunFinishReason::Cancelled)
        });
        ended.then_some(()).ok_or(format!("{records:?}"))
    })
    .await;
}

/// Lets every model call through until the chat has nothing more to do, and ends it.
async fn run_out(pair: Pair) -> Vec<String> {
    wait_until("the messages that waited have run", || async {
        pair.release();
        let status = store::status(&pair.commands).await;
        let idle = status == LineageStatus::Idle;
        idle.then_some(()).ok_or(format!("{status:?}"))
    })
    .await;
    drop(pair.commands);
    let session = pair.served.await.unwrap();
    assert!(session.operations().queue.is_empty());
    store::texts(&session).await
}

/// The person writes into a running chat, writes again and then presses stop, while a hook takes
/// its time over the first message. The turn is stopped at once, before the hook answers. Both
/// messages run afterwards, in the order in which they were written.
#[tokio::test]
async fn a_stop_and_a_read_do_not_wait_for_the_hook_of_a_message() {
    for delivery in [Delivery::Steer, Delivery::Queue, Delivery::Interrupt] {
        let noter = Arc::new(SlowNoter::default());
        let steps = ["one", "two", "three"].map(|text| store::text_step(text, text));
        let pair = Pair::new(steps.into(), true, planes(&noter)).await;
        let plan = noting_plan("pass");
        let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
        assert!(matches!(first.await, SendOutcome::Active { .. }));

        noter.slow.store(true, Ordering::SeqCst);
        let answer = send(&pair, &Default::default(), delivery, None);
        noter.asked.notified().await;
        let mut later =
            Box::pin(pair.send("later", untooled("later words"), None, Delivery::Queue));
        assert!(futures::poll!(later.as_mut()).is_pending());

        let status = wait_for(
            "the status while the hook is asked",
            store::status(&pair.commands),
            String::new,
        )
        .await;
        assert!(
            matches!(&status, LineageStatus::Active { run_id, .. } if run_id.0 == "r1"),
            "{delivery:?}: {status:?}"
        );
        stop(&pair).await;

        noter.slow.store(false, Ordering::SeqCst);
        noter.answer.notify_one();
        let answer = answer.await.unwrap();
        assert!(
            matches!(answer, SendOutcome::Pending { .. }),
            "{delivery:?}: the turn it was to join is over: {answer:?}"
        );
        let later = later.await;
        assert!(matches!(later, SendOutcome::Pending { .. }), "{later:?}");

        let texts = run_out(pair).await;
        let at = |words: &str| texts.iter().position(|text| text == words);
        let (new, later) = (at("[noted] new words"), at("[noted] later words"));
        assert!(new.is_some() && new < later, "{delivery:?}: {texts:?}");
    }
}

/// The same while the turn waits for a restart. The message was to join that turn. After the stop
/// there is none to join, so it runs in a turn of its own and isn't lost with the stopped one.
#[tokio::test]
async fn a_message_to_a_paused_turn_runs_on_its_own_when_the_turn_is_stopped_meanwhile() {
    let noter = Arc::new(SlowNoter::default());
    let pair = Pair::new(super::super::hello(), false, planes(&noter)).await;
    let plan = noting_plan("pass");
    let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
    assert!(matches!(first.await, SendOutcome::Active { .. }));
    pair.idle().await;
    drop(pair.commands);
    let mut session = pair.served.await.unwrap();
    let paused = Record::Pause(Pause {
        run_id: "r1".into(),
        reason: PauseReason::Restart,
        ts_ms: broca_core::clock::epoch_millis(),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    });
    session.append(&[paused], true).await.unwrap();
    drop(session);
    let (commands, served) = store::reopen(pair.backend, pair.store.clone(), &pair.parts).await;
    let pair = Pair {
        backend: pair.backend,
        commands: (*commands).clone(),
        served,
        store: pair.store,
        parts: pair.parts,
        gate: pair.gate,
    };
    drop(commands);

    noter.slow.store(true, Ordering::SeqCst);
    let answer = send(&pair, &Default::default(), Delivery::Steer, None);
    noter.asked.notified().await;
    stop(&pair).await;
    noter.slow.store(false, Ordering::SeqCst);
    noter.answer.notify_one();
    let answer = answer.await.unwrap();
    assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");

    let texts = run_out(pair).await;
    assert!(
        texts.ends_with(&["[noted] new words".into(), "again".into()]),
        "{texts:?}"
    );
}

/// Stopping everything doesn't wait for the hook either: the modules can be asked as soon as the end of
/// the turn is stored.
#[tokio::test]
async fn stopping_everything_does_not_wait_for_the_hook_of_a_message() {
    use crate::stop_all::{Ask, Ended};
    let noter = Arc::new(SlowNoter::default());
    let steps = ["one", "two"].map(|text| store::text_step(text, text));
    let pair = Pair::new(steps.into(), true, planes(&noter)).await;
    let plan = noting_plan("pass");
    let first = pair.send("r1", untooled("first"), Some(&plan), Delivery::Queue);
    assert!(matches!(first.await, SendOutcome::Active { .. }));
    noter.slow.store(true, Ordering::SeqCst);
    let mut message = send(&pair, &Default::default(), Delivery::Queue, None);
    noter.asked.notified().await;

    let (held, hold) = oneshot::channel();
    let (reply, answer) = oneshot::channel();
    let ask = Ask {
        request_id: "stop".into(),
        requests: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        recorded: Arc::default(),
        run_id: None,
        sender: None,
        hold,
        reply,
    };
    assert!(pair
        .commands
        .send(LineageCmd::StopAll(Box::new(ask)))
        .is_ok());
    let ended = wait_for(
        "the turn's end while the hook is asked",
        answer,
        String::new,
    )
    .await;
    assert!(matches!(ended.unwrap(), Ended::Stopped(_)));
    let unanswered = Err(oneshot::error::TryRecvError::Empty);
    assert_eq!(message.try_recv(), unanswered, "the hook still looks at it");

    noter.slow.store(false, Ordering::SeqCst);
    noter.answer.notify_one();
    let message = message.await.unwrap();
    assert!(
        matches!(message, SendOutcome::Pending { .. }),
        "{message:?}"
    );
    drop(held);
    let texts = run_out(pair).await;
    assert!(texts.contains(&"[noted] new words".into()), "{texts:?}");
}
