//! What a call's end leaves alone in the session it happens in: the reads before and after it
//! differ in the ends they tell and in nothing else.

use super::super::super::super::tests::idle;
use super::unchanged::{step, Told, NOTE};
use super::*;

/// Each end changes only what the display facts tell of its call, the head's `updated_at` and
/// where the live stream stands. The message that made the calls keeps its id, place, digests
/// and history version, a page asked for no display facts keeps every byte and never mentions an
/// end, and the head keeps everything else. When the batch then closes, the message is still the
/// same, and the message grouping the results follows it. The note delivered on one of the
/// results changes no size.
#[tokio::test]
async fn an_end_changes_only_its_own_display_facts() {
    let mut run = step(true).await;
    let mut live = run.live();
    live.ends(1).await;
    let end = |at: u64, outcome: &str, bytes: u64| Some((at, outcome.to_owned(), bytes));
    let refused = end(0, "denied", 11);
    let mut ends = vec![None, None, refused, None, None, None];
    let mut before = Told::by(&run).await;
    assert_eq!(before.ends(), ends);
    assert_eq!(before.updated(), 1);
    for (count, (id, position, ended)) in [
        // The size of what the intake kept, not of what the tool answered.
        ("clipped", 1, end(10, "ok", 4)),
        ("noted", 5, end(20, "ok", 5)),
        ("failed", 3, end(30, "error", 8)),
        ("lost", 4, end(40, "interrupted", 135)),
        ("slow", 0, end(50, "ok", 11)),
    ]
    .into_iter()
    .enumerate()
    {
        let at = 10 * (count as u64 + 1);
        run.script().at(at);
        run.script().let_answer(id);
        live.ends(count + 2).await;
        ends[position] = ended;
        let after = Told::by(&run).await;
        assert_eq!(after.ends(), ends, "{id}");
        assert_eq!(after.besides_ends(), before.besides_ends(), "{id}");
        assert_eq!(after.updated(), at + 1, "{id}");
        assert!(after.cursor() > before.cursor(), "{id}");
        before = after;
    }
    let plain = before.plain.to_string();
    for member in ["tool_times", "finished_at", "outcome", "output_bytes"] {
        assert!(!plain.contains(member), "{member}: {plain}");
    }

    run.script().batch_full().await;
    run.script().at(60);
    run.script().close_batch();
    live.run_end().await;
    idle(&run.commands).await;
    let closed = Told::by(&run).await;
    assert_eq!(closed.ends(), ends);
    for member in ["history_version", "incarnation"] {
        assert_eq!(closed.plain[member], before.plain[member]);
        assert_eq!(closed.head[member], before.head[member]);
    }
    let rows = |page: &Value| page["messages"].as_array().unwrap().clone();
    let held = rows(&before.plain).len();
    let last = held - 1;
    assert_eq!(rows(&before.plain)[last]["message"]["role"], "assistant");
    assert_eq!(rows(&closed.plain)[..held], rows(&before.plain));
    // A message has its own completion time once its step is closed.
    let mut calls = rows(&closed.opted)[last].clone();
    assert_eq!(
        calls.as_object_mut().unwrap().remove("completed_at"),
        Some(json!(T))
    );
    assert_eq!(calls, rows(&before.opted)[last]);
    assert_eq!(closed.digests[..held], before.digests);
    let grouped = rows(&closed.opted)[held].clone();
    assert_eq!(grouped["message"]["role"], "tool");
    assert!(grouped.to_string().contains(NOTE), "{grouped}");
    let sizes: Vec<_> = run
        .stops()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => outcome.display_fact.unwrap().output_bytes,
            _ => None,
        })
        .collect();
    assert_eq!(sizes, [11, 4, 5, 8, 135, 11]);
}
