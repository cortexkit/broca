//! A subscriber that comes back with a cursor from before a call ended is told that end once,
//! exactly as the live stream told it, however long ago that was and whatever happened since.

use super::super::super::super::tests::text_step;
use super::*;
use broca_core::Cursor;
use broca_session_store::record::CallOutcome;

/// Checks that a subscriber from `from`, and one more from there in a session opened again from
/// what `side` stored, and one more once that is sealed, are each told `ends` and nothing else
/// about a call by the end of the run.
async fn retold_after_the_run(side: &Side, from: FromCursor, ends: &[(Value, Value)]) {
    let mut again = Live::from(side, from).await;
    again.run_end().await;
    assert_eq!(again.told_at(), ends, "after the run");
    drop(again);
    side.closed().await;
    let cold = side.restarted_with_steps(Vec::new()).await;
    let mut again = Live::from(&cold, from).await;
    again.run_end().await;
    assert_eq!(again.told_at(), ends, "reopened");
    drop(again);
    cold.closed().await;
    let mut session = cold.stored().await;
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let mut again = Live::from(&cold, from).await;
    again.run_end().await;
    assert_eq!(again.told_at(), ends, "sealed");
    assert!(cold.registry.stop_and_seal().await);
}

/// The members of each end that say what happened to which call.
fn facts(live: &Live) -> Vec<Value> {
    let facts = |end: &ToolFinished| {
        json!([
            end.tool_call_id,
            end.call_key,
            end.schema_pin,
            end.finished_at,
            end.outcome,
            end.output_bytes
        ])
    };
    live.ends.iter().map(facts).collect()
}

/// A subscriber leaves before a fast call ends and comes back while a slower call of the same
/// step still runs.
#[tokio::test]
async fn an_end_is_retold_while_its_step_goes_on() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("slow", Answer::Text("done slowly")),
                ("fast", Answer::Text("quick")),
            ],
            &["slow", "fast"],
        ),
        vec![
            calls_step(&[("slow", "read"), ("fast", "say")]),
            text_step("last", "done"),
        ],
    )
    .await;
    let script = side.script();
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    script.all_sent(&["slow", "fast"]).await;
    let before = side.read_head().await;
    script.at(20);
    script.let_answer("fast");
    live.ends(1).await;
    let mut back = Live::from(&side, before).await;
    back.ends(1).await;
    assert_eq!(back.told_at(), live.told_at(), "the step still runs");

    script.at(40);
    script.let_answer("slow");
    live.run_end().await;
    back.run_end().await;
    let (slow, fast) = (script.sent_key("slow"), script.sent_key("fast"));
    assert_eq!(
        facts(&live),
        [
            json!(["fast", fast, served_pin("say"), T + 20, "ok", 5]),
            json!(["slow", slow, served_pin("read"), T + 40, "ok", 11]),
        ]
    );
    let ends = live.told_at();
    assert_eq!(back.told_at(), ends);
    drop((live, back));
    retold_after_the_run(&side, before, &ends).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A call its run gave up on, because the run had to wait for a sign-in, is `interrupted`. The
/// run is cancelled later. Worked out again from what the session then says, the same call would
/// be `cancelled`, as its reason for having no answer becomes; its end is still told as it was.
#[tokio::test]
async fn an_interrupted_end_is_retold_unchanged_after_a_cancel() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[("held", Answer::Held), ("queued", Answer::Text("unused"))],
            &[],
        ),
        vec![calls_step(&[("held", "read"), ("queued", "say")])],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(true).await;
    side.idle().await;
    let before = side.read_head().await;

    side.script().at(50);
    side.executor.sign_in_fixture.store(true, Ordering::SeqCst);
    side.executor.signed_out.store(true, Ordering::SeqCst);
    let held_key = side.script().sent_key("held");
    side.answers_held("held", &held_key).await;
    side.idle().await;
    live.ends(2).await;
    let ends = live.told_at();
    let mut back = Live::from(&side, before).await;
    back.ends(2).await;
    assert_eq!(back.told_at(), ends, "the run waits for a sign-in");

    side.cancel().await;
    live.run_end().await;
    back.run_end().await;
    assert_eq!(live.told_at(), ends, "a cancel tells no end again");
    assert_eq!(back.told_at(), ends);

    let outcomes = side.outcomes().await;
    let [_, queued] = outcomes.as_slice() else {
        panic!("two calls ended: {outcomes:?}");
    };
    assert_eq!(queued.outcome, CallOutcome::Interrupted);
    // The call was about to be sent when the run had to wait, so its key is its intent's.
    let queued_key = (side.records().await.iter())
        .find_map(|record| match record {
            Record::ToolIntent(intent) if intent.tool_call_id.0 == "queued" => {
                intent.call_key.clone()
            }
            _ => None,
        })
        .expect("the call was about to be sent");
    let shown = side.shown().await;
    assert_eq!(shown.calls[1].unanswered.as_deref(), Some("cancelled"));
    assert_eq!(
        facts(&live),
        [
            json!(["held", held_key, served_pin("read"), T + 50, "ok", 4]),
            json!([
                "queued",
                queued_key,
                served_pin("say"),
                T + 50,
                "interrupted",
                69
            ]),
        ]
    );
    drop((live, back));
    retold_after_the_run(&side, before, &ends).await;
    assert!(side.registry.stop_and_seal().await);
}

/// The session's log is sealed while its run waits for held calls, so the new log starts from a
/// checkpoint in the middle of the step: the calls were sent before it and end after it. A
/// stream that starts there tells their ends with the keys and pins they were sent with, and
/// every other unit, as a stream that saw them being sent. A checkpoint an earlier build wrote
/// has no pins; the ends then go without, and nothing makes one up.
#[tokio::test]
async fn ends_after_a_checkpoint_of_an_open_step_are_told_as_dispatched() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("same", Answer::Text("quick")),
                ("one", Answer::Held),
                ("two", Answer::Held),
            ],
            &[],
        ),
        vec![calls_step(&[
            ("same", "read"),
            ("same", "say"),
            ("one", "read"),
            ("two", "say"),
        ])],
    )
    .await;
    side.send_planned(false).await;
    side.script().all_sent(&["same", "one", "two"]).await;
    side.idle().await;
    let (one, two) = (side.script().sent_key("one"), side.script().sent_key("two"));

    for pinned in [true, false] {
        let next = side
            .restarted_with_steps(vec![text_step("last", "done")])
            .await;
        let mut session = next.stored().await;
        if !pinned {
            let run = session.operations.run.as_mut().unwrap();
            for call in &mut run.open_batch.as_mut().unwrap().calls {
                call.schema_pin = None;
            }
        }
        session.seal(None, 1).await.unwrap();
        let from_checkpoint = FromCursor::After(Cursor::new(session.next_seq(), 0));
        session.close().await.unwrap();
        let session = next.stored().await;
        let run = session.operations.run.as_ref().unwrap();
        let batch = run.open_batch.as_ref().expect("the step is still open");
        for at in [0, 2, 3] {
            assert_eq!(batch.calls[at].schema_pin.is_some(), pinned, "call {at}");
        }
        drop(session);

        let mut live = Live::of(&next).await;
        live.ends(2).await;
        next.idle().await;
        next.script().at(60);
        next.answers_held("one", &one).await;
        live.ends(3).await;
        next.idle().await;
        next.script().at(80);
        next.answers_held("two", &two).await;
        live.run_end().await;
        let pin = |tool: &str| pinned.then(|| served_pin(tool));
        let expected = [
            json!(["one", one, pin("read"), T + 60, "ok", 4]),
            json!(["two", two, pin("say"), T + 80, "ok", 4]),
        ];
        assert_eq!(facts(&live)[2..], expected, "told live, pinned {pinned}");

        // From between the two ends, and from the checkpoint itself.
        let mut second = Live::from(&next, resume(live.cursors[2])).await;
        second.run_end().await;
        assert_eq!(second.told_at(), live.told_at()[3..], "pinned {pinned}");
        let mut both = Live::from(&next, from_checkpoint).await;
        both.run_end().await;
        assert_eq!(both.told_at(), live.told_at()[2..], "pinned {pinned}");

        // From the session's start, the stream sees the calls being sent, pins included.
        let mut whole = Live::of(&next).await;
        whole.run_end().await;
        if pinned {
            assert_eq!(whole.told_at(), live.told_at());
            let units = |live: &Live| -> Vec<Value> {
                live.units
                    .iter()
                    .map(|unit| json!([broca_wire::CursorWire::from(unit.0), unit.1, unit.2]))
                    .collect()
            };
            let (from_there, whole) = (units(&both), units(&whole));
            assert_eq!(from_there, whole[whole.len() - from_there.len()..]);
            assert_eq!(
                whole.len() - from_there.len(),
                live.units
                    .iter()
                    .filter(|unit| unit.0.wal_seq < both.units[0].0.wal_seq)
                    .count(),
                "neither stream has a unit the other lacks"
            );
        }
        drop((live, second, both, whole));
        next.closed().await;
        let cold = next.restarted_with_steps(Vec::new()).await;
        let mut again = Live::from(&cold, from_checkpoint).await;
        again.run_end().await;
        assert_eq!(facts(&again), expected, "reopened, pinned {pinned}");
        assert!(cold.registry.stop_and_seal().await);
        assert!(next.registry.stop_and_seal().await);
    }
    assert!(side.registry.stop_and_seal().await);
}
