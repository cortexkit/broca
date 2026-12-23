//! The request that made a call is found close before the call, however long its run is.

use std::time::Instant;

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::synthetic::{Runs, Shape};

use super::*;

/// The part numbers and message id as they were found before: from every record of the call's run
/// up to the call.
async fn request_from_the_run<B: SessionBackend>(
    session: &Session<B>,
    intent_seq: u64,
    intent: &ToolIntent,
) -> (Vec<TagRange>, String) {
    let records = session.records_between(1, intent_seq).await.unwrap();
    let start = records.iter().rposition(
        |(_, record)| matches!(record, Record::RunStart(start) if start.run_id == intent.run_id),
    );
    request_in(records[start.unwrap()..].to_vec(), intent).unwrap()
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// A session whose one run took `steps` steps, sealed up to the last of them, and then one more;
/// every tenth step's batch has `large` calls. The second value holds every call's intent with its seq.
async fn one_long_run(
    steps: u64,
    large: usize,
) -> (
    Session<&'static MemoryBackend>,
    &'static MemoryBackend,
    Vec<(u64, ToolIntent)>,
) {
    let shape = Shape {
        tool_result_bytes: 40,
        assistant_text_bytes: 20,
        input_text_bytes: 20,
        ..Shape::production(0)
    };
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "tag-requests".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let mut session = Session::create(backend, addr, triple, &deployment(), false)
        .await
        .unwrap();
    let mut runs = Runs::new(&shape, 0);
    let mut intents = Vec::new();
    let mut batches = runs.start("run");
    let mut newest = 1;
    for step in 1..=steps + 1 {
        batches.extend(runs.tool_step("run", step, if step % 10 == 0 { large } else { 1 }));
        for batch in batches.drain(..) {
            for (offset, record) in batch.iter().enumerate() {
                let seq = session.next_seq() + offset as u64;
                match record {
                    Record::ToolIntent(intent) => intents.push((seq, intent.clone())),
                    Record::Assistant(_) => newest = seq,
                    _ => {}
                }
            }
            session.append(&batch, false).await.unwrap();
        }
        if step == steps {
            session.sync().await.unwrap();
            session.seal(Some(newest), 1_700_000_000_000).await.unwrap();
        }
    }
    session.sync().await.unwrap();
    (session, backend, intents)
}

/// In sealed and open history, for calls answered alone and for ones dispatched in so large a batch
/// that the first records read don't reach its start: the request is the one the whole run gives,
/// and finding it reads no more of a run that is longer.
#[tokio::test]
async fn the_request_of_a_call_is_found_without_reading_its_whole_run() {
    let mut most = Vec::new();
    for steps in [20, 400] {
        let (session, backend, intents) = one_long_run(steps, 90).await;
        let mut reads = 0;
        // The same calls of both runs, those of the last steps: two large batches are among them.
        for (seq, intent) in intents.iter().rev().take(198).step_by(7) {
            let before = backend.object_reads();
            let found = request_of(&session, *seq, intent, &unread).await.unwrap();
            reads = reads.max(backend.object_reads() - before);
            if steps == 20 {
                assert_eq!(found, request_from_the_run(&session, *seq, intent).await);
            }
        }
        most.push(reads);
    }
    assert!(most[1] <= most[0] + 8, "{most:?}");
}

/// What finding the request of a run's newest call costs as the run grows. Run it built optimized.
/// The test-only features of the dependencies refuse a build without debug assertions:
///
/// ```text
/// CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo nextest run --cargo-profile release \
///     -p broca-module --lib --run-ignored only \
///     -E 'test(tag_request_cost)' --no-capture
/// ```
#[tokio::test]
#[ignore = "a measurement: run it built optimized, see its docs"]
async fn tag_request_cost() {
    println!("messages in the run | whole run: objects, time | back from the call: objects, time");
    for messages in [1_000, 10_000, 100_000, 500_000] {
        let (session, backend, intents) = one_long_run(messages / 2, 1).await;
        let (seq, intent) = intents.last().unwrap();
        let (before, began) = (backend.object_reads(), Instant::now());
        let expected = request_from_the_run(&session, *seq, intent).await;
        let whole = (backend.object_reads() - before, began.elapsed());
        let (before, began) = (backend.object_reads(), Instant::now());
        assert_eq!(
            request_of(&session, *seq, intent, &unread).await.unwrap(),
            expected
        );
        let back = (backend.object_reads() - before, began.elapsed());
        println!(
            "{messages} | {}, {:?} | {}, {:?}",
            whole.0, whole.1, back.0, back.1
        );
    }
}
