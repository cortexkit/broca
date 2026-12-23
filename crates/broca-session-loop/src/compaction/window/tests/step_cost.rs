//! What preparing a run's first request costs, and each more step's, on windows of a thousand to
//! thirty thousand messages under a view that drops a third of them. The first request takes in
//! the whole window, whose dropped content the run before released from memory. Of a later one
//! only what the step before added is new.
//!
//! The times are measured on a release build:
//!
//! ```text
//! cargo test --release -p broca-session-loop --lib step_cost -- --ignored --nocapture
//! ```
//!
//! `BROCA_STEP_WINDOWS` (default `1000,3000,10000,30000`) lists the window lengths.

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_store::record::Record;
use broca_session_store::synthetic::{write_long, Long, Shape};

use super::*;

/// A session on the compaction contract with `messages` messages in its window, and an accepted
/// view that cuts the first few and drops every third of the rest but the newest ones.
pub(super) async fn edited_window<'b>(
    backend: &'b MemoryBackend,
    parts: &mut MemoryParts,
    messages: usize,
    shape: Shape,
) -> Session<&'b MemoryBackend> {
    let mut session = Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "window".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    compacted_run(&mut session, parts, "first", vec![answer_step("a0")]).await;
    let frozen = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.clone())
        .unwrap();
    let long = Long {
        // No seal: the whole chat is the window.
        window: messages * 2,
        shape,
        ..Long::new(messages)
    };
    write_long(&mut session, &long, |batch| {
        for record in batch {
            if let Record::RunStart(start) = record {
                let run_id = std::mem::take(&mut start.run_id);
                **start = frozen.clone();
                start.run_id = run_id;
            }
        }
    })
    .await
    .unwrap();
    let entries = session.entries(1, usize::MAX).await.unwrap();
    let mid = |at: usize| entries[at].state.facts.as_ref().unwrap().mid.clone();
    let mut edits = vec![Edit::new(1, EditOp::Cut { through: mid(1) })];
    for (at, entry) in entries.iter().enumerate().take(messages * 9 / 10).skip(3) {
        if at % 3 == 0 && entry.next.is_some() {
            edits.push(Edit::new(
                1,
                EditOp::Drop {
                    mid: mid(at),
                    part: None,
                },
            ));
        }
    }
    let view = ReceivedView::from(View::seal(1, edits));
    session
        .append(
            &[crate::compaction::view_record(None, &view, None).unwrap()],
            true,
        )
        .await
        .unwrap();
    session
}

/// A run behind content its view hides, which the run before released from memory, takes the whole
/// window into its stored prompt once, at its first step. Each later step takes in the messages it
/// added, whatever the window's length, and sends the request a prompt derived whole at every step
/// gives.
#[tokio::test]
async fn a_step_behind_released_content_takes_in_only_the_messages_it_added() {
    use crate::compaction::prompt::DERIVED_AT_EVERY_STEP;

    for messages in [120, 480] {
        let mut sent = Vec::new();
        for derived in [false, true] {
            DERIVED_AT_EVERY_STEP.with(|each| each.set(derived));
            let backend = MemoryBackend::default();
            let mut parts = MemoryParts::default();
            let mut session =
                edited_window(&backend, &mut parts, messages, Long::new(messages).shape).await;
            let mut requests = Vec::new();
            for (run, tool_steps) in [("seals", 0), ("releases", 1), ("later", 6)] {
                let mut steps: Vec<_> = (0..tool_steps)
                    .map(|n| tool_step(&format!("{run}{n}")))
                    .collect();
                steps.push(answer_step(&format!("{run}-last")));
                let released = session.conversation.released_ordinals().len();
                let taken = TAKEN.with(std::cell::Cell::get);
                requests.extend(compacted_run(&mut session, &mut parts, run, steps).await);
                if run == "later" && !derived {
                    assert!(
                        released > messages / 10,
                        "{released} messages were released"
                    );
                    let taken = TAKEN.with(std::cell::Cell::get) - taken;
                    let window = session.conversation.messages.len();
                    assert!(
                        taken <= window,
                        "7 requests took {taken} messages of a window of {window} into the prompt"
                    );
                }
            }
            DERIVED_AT_EVERY_STEP.with(|each| each.set(false));
            sent.push(requests);
        }
        let (kept, whole) = (&sent[0], &sent[1]);
        assert_eq!(kept.len(), whole.len());
        for (step, (kept, whole)) in kept.iter().zip(whole).enumerate() {
            assert!(
                kept.prompt == whole.prompt && kept.render_episodes == whole.render_episodes,
                "request {step} of {messages} messages differs from the one derived whole"
            );
        }
    }
}

/// The time spent so far preparing requests, by the store's own phase counter.
fn prepared_us() -> u64 {
    broca_session_store::metrics::snapshot()["request_prepare"].total_us
}

#[tokio::test]
#[ignore = "writes windows of up to thirty thousand messages to time each step's preparation"]
async fn what_preparing_each_more_step_costs() {
    let windows =
        std::env::var("BROCA_STEP_WINDOWS").unwrap_or_else(|_| "1000,3000,10000,30000".into());
    for messages in windows.split(',').map(|size| size.trim().parse().unwrap()) {
        let backend = MemoryBackend::default();
        let mut parts = MemoryParts::default();
        let mut session =
            edited_window(&backend, &mut parts, messages, Shape::production(messages)).await;
        let mut costs = Vec::new();
        let compaction = Arc::new(v2::session::Session::default());
        // The first run applies the view and seals its cut, and the second releases what the view
        // drops: the last two then start from the same state.
        for (run, tool_steps) in [("seals", 0), ("releases", 1), ("short", 1), ("long", 9)] {
            let mut steps: Vec<_> = (0..tool_steps)
                .map(|n| tool_step(&format!("{run}{n}")))
                .collect();
            steps.push(answer_step(&format!("{run}-last")));
            let (before, started) = (prepared_us(), std::time::Instant::now());
            compacted_run_in(
                Some(&compaction),
                &mut session,
                &mut parts,
                run,
                steps,
                None,
            )
            .await;
            costs.push((prepared_us() - before, started.elapsed().as_micros() as u64));
        }
        let (short, long) = (costs[2], costs[3]);
        let kept = compaction.window.bytes();
        let per_step = |short: u64, long: u64| long.saturating_sub(short) as f64 / 8e3;
        let step = per_step(short.0, long.0);
        eprintln!(
            "{messages} messages: {:.2} ms to prepare a run's first request, {step:.2} ms each \
             later one, {:.2} ms a step in all, {:.2} ms a run of two steps in all, {kept} bytes \
             kept between runs",
            short.0 as f64 / 1e3 - step,
            per_step(short.1, long.1),
            short.1 as f64 / 1e3,
        );
    }
}

/// What a starting run asks its session for, on windows of messages of the sizes real chats have.
#[tokio::test]
#[ignore = "writes windows of up to ten thousand large messages to time what a run's start reads"]
async fn what_a_runs_start_reads_of_its_window() {
    for messages in [1_000, 3_000, 10_000] {
        let backend = MemoryBackend::default();
        let mut parts = MemoryParts::default();
        let mut session = edited_window(&backend, &mut parts, 10, Long::new(10).shape).await;
        let long = Long {
            window: messages * 2,
            shape: Shape::production(messages),
            ..Long::new(messages)
        };
        write_long(&mut session, &long, |_| {}).await.unwrap();
        let mut start = session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.clone())
            .unwrap();
        start.run_id = "next".into();
        session
            .append(&[Record::RunStart(Box::new(start))], true)
            .await
            .unwrap();
        let log = backend.log_bytes_read();
        let started = std::time::Instant::now();
        let walked = session
            .ledger_tail_until(broca_session_store::session::is_floor_anchor)
            .await
            .unwrap();
        let (walk, read) = (started.elapsed(), backend.log_bytes_read() - log);
        let started = std::time::Instant::now();
        let held = Writer::cut_records(&session).await.unwrap();
        eprintln!(
            "{messages} messages: a walk to the newest attempt {:.2} ms and {read} log bytes for \
             {} records, the cut records {:.3} ms for {}",
            walk.as_secs_f64() * 1e3,
            walked.len(),
            started.elapsed().as_secs_f64() * 1e3,
            held.len(),
        );
    }
}
