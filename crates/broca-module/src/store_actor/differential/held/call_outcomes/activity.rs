//! When `session.head` says a session last changed: at a call's end, when that is later than
//! what it showed before, and never earlier again. It never runs ahead of the clock, because a
//! session's expiry is counted from the time it shows.
//!
//! The head shows the later of two stored times. The real one is the newest time any record
//! carries. The other is a mark each call's end records: the later of its finish time and
//! whatever the head showed before it.

use super::super::super::super::tests::{idle, text_step};
use super::one_barrier::{step_count, Direct};
use super::*;

impl Side {
    /// Checks how far past `T` the head says the session last changed, as the open session tells
    /// it and as another module finds it in storage without opening the session, and the two
    /// stored times it comes from.
    async fn head_shows(&self, when: &str, updated: u64, real: u64, marked: Option<u64>) {
        assert_eq!(self.updated().await, updated, "{when}");
        let cold = self.restarted_with_steps(Vec::new()).await;
        let runtime = cold.registry.store_runtime().unwrap();
        let view = runtime.current_view(&cold.key).await.unwrap().unwrap();
        let class = runtime.class_of(&cold.key).unwrap().unwrap();
        let parts = runtime.parts_for(class, cold.cipher).clone();
        let head = crate::store_head::build(&view, &parts, true).await.unwrap();
        assert_eq!(
            (
                head.reply.updated_at.unwrap() - T,
                view.open_log_activity_ms().unwrap() - T,
                view.operations.activity_watermark_ms.map(|at| at - T),
            ),
            (updated, real, marked),
            "{when}, read from storage"
        );
    }

    /// Checks that the head shows the same once the session is closed, once its records are
    /// sealed, and once another module opens it.
    async fn head_stays(&self, updated: u64, real: u64) {
        self.closed().await;
        self.head_shows("closed", updated, real, Some(updated))
            .await;
        let mut session = self.stored().await;
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        self.head_shows("sealed", updated, real, Some(updated))
            .await;
        let cold = self.restarted_with_steps(Vec::new()).await;
        assert_eq!(cold.updated().await, updated, "reopened");
        assert!(cold.registry.stop_and_seal().await);
    }
}

cipher_tests!(
    ends_in_one_millisecond_share_its_time,
    the_head_never_goes_back_between_ends,
);

/// The session last changed at 200, and two calls end at 200. The head shows 200 before, between
/// and after them, whether an earlier end had left its mark at 99 or none had.
async fn ends_in_one_millisecond_share_its_time(cipher: Cipher) {
    for marked in [None, Some(99)] {
        let mut script = Script::new(
            &[
                ("early", Answer::Text("first")),
                ("a", Answer::Text("one")),
                ("b", Answer::Text("two")),
            ],
            &["early", "a", "b"],
        );
        script.close = Some(Default::default());
        let mut steps = vec![
            calls_step(&[("a", "read"), ("b", "say")]),
            text_step("last", "done"),
        ];
        if marked.is_some() {
            steps.insert(0, calls_step(&[("early", "read")]));
        }
        let side = Side::scripted(cipher, script, steps).await;
        let script = side.script();
        let mut live = Live::of(&side).await;
        if marked.is_some() {
            script.at(99);
            side.send_planned(false).await;
            script.all_sent(&["early"]).await;
            script.let_answer("early");
            live.ends(1).await;
            script.batch_full().await;
            side.head_shows("the early call ended", 99, 99, marked)
                .await;
            script.at(200);
            script.close_batch();
        } else {
            script.at(200);
            side.send_planned(false).await;
        }
        let earlier = live.ends.len();

        script.all_sent(&["a", "b"]).await;
        side.head_shows("both calls run", 200, 200, marked).await;
        script.let_answer("a");
        live.ends(earlier + 1).await;
        side.head_shows("one call ended", 200, 200, Some(200)).await;
        script.let_answer("b");
        live.ends(earlier + 2).await;
        side.head_shows("both calls ended", 200, 200, Some(200))
            .await;

        script.batch_full().await;
        script.close_batch();
        live.run_end().await;
        side.head_shows("the run ended", 200, 200, Some(200)).await;
        let told: Vec<_> = live.ends[earlier..]
            .iter()
            .map(|end| end.finished_at)
            .collect();
        assert_eq!(told, [Some(T + 200); 2]);
        let stored: Vec<_> = side.outcomes().await[earlier..]
            .iter()
            .map(|outcome| {
                let fact = outcome.display_fact.as_ref().unwrap();
                (outcome.finished_at_ms, fact.finished_at_ms)
            })
            .collect();
        assert_eq!(stored, [(Some(T + 200), Some(T + 200)); 2]);
        drop(live);
        side.head_stays(200, 200).await;
        assert!(side.registry.stop_and_seal().await);
    }
}

/// The computer's clock is set back while a run goes on. Neither a step's message nor a call's
/// end from before the head's time pulls it back, and once the clock has passed it again, each
/// later end moves it, also in a later run after the records were sealed.
async fn the_head_never_goes_back_between_ends(cipher: Cipher) {
    let ids = ["a", "b", "c", "d", "e", "f", "g"];
    let answers: Vec<_> = ids.iter().map(|id| (*id, Answer::Text("done"))).collect();
    let mut script = Script::new(&answers, &ids);
    script.close = Some(Default::default());
    let side = Side::scripted(
        cipher,
        script,
        vec![
            calls_step(&[("a", "read"), ("b", "read"), ("c", "read"), ("d", "read")]),
            calls_step(&[("e", "read")]),
            calls_step(&[("f", "read")]),
            text_step("last", "done"),
            calls_step(&[("g", "read")]),
            text_step("again", "done"),
        ],
    )
    .await;
    let script = side.script();
    let mut live = Live::of(&side).await;
    script.at(200);
    side.send_planned(false).await;
    script.all_sent(&["a", "b", "c", "d"]).await;
    side.head_shows("the calls run", 200, 200, None).await;
    for (index, id) in ["a", "b", "c"].into_iter().enumerate() {
        script.let_answer(id);
        live.ends(index + 1).await;
        side.head_shows(id, 200, 200, Some(200)).await;
    }
    script.at(202);
    script.let_answer("d");
    live.ends(4).await;
    side.head_shows("a later end", 202, 202, Some(202)).await;

    script.batch_full().await;
    script.at(190);
    script.close_batch();
    script.all_sent(&["e"]).await;
    side.head_shows("a step's message from before", 202, 202, Some(202))
        .await;
    script.at(195);
    script.let_answer("e");
    live.ends(5).await;
    side.head_shows("an end from before", 202, 202, Some(202))
        .await;

    script.batch_full().await;
    script.at(220);
    script.close_batch();
    script.all_sent(&["f"]).await;
    side.head_shows("the clock is ahead again", 220, 220, Some(202))
        .await;
    script.at(221);
    script.let_answer("f");
    live.ends(6).await;
    side.head_shows("an end moves it again", 221, 221, Some(221))
        .await;
    script.batch_full().await;
    script.close_batch();
    live.run_end().await;
    drop(live);
    side.head_stays(221, 221).await;

    side.runs_again().await;
    script.all_sent(&["g"]).await;
    side.head_shows("the next run's call runs", 221, 221, Some(221))
        .await;
    script.at(230);
    script.let_answer("g");
    let mut live = Live::of(&side).await;
    live.ends(7).await;
    side.head_shows("the next run's call ended", 230, 230, Some(230))
        .await;
    script.batch_full().await;
    script.close_batch();
    side.idle().await;
    drop(live);
    side.head_stays(230, 230).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A cancel ends two held calls in the write that ends their batch and the run. Both ends leave
/// that write's time as their mark, and the head shows it: once the write is stored, from the
/// open session, and after the session is opened again and sealed.
#[tokio::test]
async fn ends_in_one_write_leave_its_time_in_the_head() {
    let mut run = Direct::run(
        Script::new(
            &[
                ("fast", Answer::Text("quick")),
                ("one", Answer::Held),
                ("two", Answer::Held),
            ],
            &[],
        ),
        &[("fast", "read"), ("one", "read"), ("two", "read")],
        step_count(9),
        None,
    )
    .await;
    run.script().all_sent(&["fast", "one", "two"]).await;
    idle(&run.commands).await;
    let updated = |head: broca_wire::HeadResponse| head.updated_at.unwrap() - T;
    assert_eq!(updated(run.head().await), 0);
    run.script().at(10);
    run.cancel().await;
    idle(&run.commands).await;

    let (ended, landed) = run.landed.lock().unwrap().pop().unwrap();
    assert_eq!(ended, ["one", "two"], "one write ended both");
    assert_eq!(run.stored_in(&landed).await.1, 10, "the write is stored");
    assert_eq!(updated(run.head().await), 10);

    drop(run.stops().await);
    run.open_again(FromCursor::Start).await;
    assert_eq!(updated(run.head().await), 10, "opened again");
    let mut session = run.stops().await;
    let marks: Vec<_> = session
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => Some((
                outcome.tool_call_id.0,
                outcome.finished_at_ms.unwrap() - T,
                outcome.activity_watermark_ms.unwrap() - T,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        marks,
        [
            ("fast".to_owned(), 0, 0),
            ("one".to_owned(), 10, 10),
            ("two".to_owned(), 10, 10),
        ]
    );
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    assert_eq!(run.stored_in(run.backend).await.1, 10, "sealed");
}
