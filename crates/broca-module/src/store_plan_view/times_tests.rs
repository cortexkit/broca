//! The times a plan view names are found without reading back what the session wrote since its
//! plan was applied.

use std::time::Instant;

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::RefreshApplied;
use broca_session_store::session::SessionView;
use broca_session_store::synthetic::{Runs, Shape};

use super::*;

const NOW: u64 = 1_700_000_000_000;

type Chat = Session<&'static MemoryBackend>;

/// When the plan was applied, and the newest dated request's send time with its reply's id.
type Times = (Option<u64>, Option<(u64, Option<String>)>);

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "plan-times".into(),
    }
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

async fn chat() -> (Chat, &'static MemoryBackend) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(backend, addr(), triple(), &key(), false).await;
    (session.unwrap(), backend)
}

/// The session as stored, read-only: opening a second writer would stop the first from writing.
async fn stored(backend: &'static MemoryBackend) -> SessionView<&'static MemoryBackend> {
    Session::view(backend, addr(), &triple(), &key())
        .await
        .unwrap()
}

/// The session as its writer opens it.
async fn opened(backend: &'static MemoryBackend) -> Chat {
    Session::load(backend, addr(), &triple(), &key())
        .await
        .unwrap()
}

fn runs() -> Runs {
    let small = Shape {
        tool_result_bytes: 40,
        assistant_text_bytes: 20,
        input_text_bytes: 20,
        ..Shape::production(0)
    };
    Runs::new(&small, 0)
}

fn applied(generation: u64, at_step: Option<u64>) -> Record {
    Record::RefreshApplied(RefreshApplied {
        generation,
        applied_by: "append".into(),
        manifest_digest: "digest".into(),
        composition_digest: None,
        absent_items: Vec::new(),
        reason: None,
        at_step,
        removals: Vec::new(),
    })
}

/// The times as they were found before: read back from the newest record to the start of the run
/// that applied the plan, whatever was written since.
async fn times_by_ledger(session: &Chat, generation: u64) -> Times {
    let mut application = false;
    let mut chosen = None;
    let records = session
        .ledger_tail_until(|record| {
            match record {
                Record::RefreshApplied(applied) if applied.generation == generation => {
                    application = true;
                }
                Record::Attempt(attempt) if chosen.is_none() && dated(attempt) => {
                    chosen = Some((attempt.run_id.clone(), attempt.step_id));
                }
                Record::RunStart(_) if application => return true,
                Record::StepStart(start)
                    if generation == 0
                        && chosen.as_ref().is_some_and(|(run, step)| {
                            run == &start.run_id && *step == start.step_id
                        }) =>
                {
                    return true;
                }
                _ => {}
            }
            false
        })
        .await
        .unwrap();
    let applied_at_ms = if generation == 0 {
        let first = session.operations.owner.first_start.as_ref();
        first.and_then(|start| start.ts_ms)
    } else {
        let start = records.iter().rev().find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start.ts_ms),
            _ => None,
        });
        start.unwrap()
    };
    let attempt = records.iter().find_map(|(_, record)| match record {
        Record::Attempt(attempt) if dated(attempt) => Some(attempt),
        _ => None,
    });
    let Some(attempt) = attempt else {
        return (applied_at_ms, None);
    };
    let start = records.iter().find_map(|(_, record)| match record {
        Record::StepStart(start)
            if start.run_id == attempt.run_id && start.step_id == attempt.step_id =>
        {
            Some(start)
        }
        _ => None,
    });
    let mut reply_mid = start.and_then(|start| start.mid.clone());
    if let Some(mid) = &reply_mid {
        if session.entry_by_mid(mid).await.unwrap().is_none() {
            reply_mid = None;
        }
    }
    (
        applied_at_ms,
        Some((attempt.sent_at_ms.unwrap(), reply_mid)),
    )
}

async fn found(session: &Chat, generation: u64) -> Times {
    let (applied_at_ms, step) = times(session, generation).await.unwrap();
    (applied_at_ms, step.map(|step| (step.at_ms, step.reply_mid)))
}

/// Takes the send times out of the requests among `batches`, as of requests still in flight.
fn undated(batches: &mut [Vec<Record>]) {
    for record in batches.iter_mut().flatten() {
        if let Record::Attempt(attempt) = record {
            attempt.sent_at_ms = None;
        }
    }
}

/// Over generated chats, whose plans changed at a run's start or at one of its steps, with sealed
/// and open history and requests whose time is unknown: the times found through the index are the
/// ones the ledger gives, for the open session and for the session as stored.
#[tokio::test]
async fn the_times_found_by_index_are_the_ledgers() {
    let mut state = 7u64;
    let mut below = |end: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % end
    };
    let (mut compared, mut without_step) = (0, 0);
    for _ in 0..60 {
        let (mut session, backend) = chat().await;
        let mut runs = runs();
        let mut generation = 0;
        for run in 0..2 + below(10) {
            // Some chats have runs with the same id, as ones converted from an old log can.
            let run_id = format!("run-{}", if below(8) == 0 { 0 } else { run });
            let mut batches = runs.start(&run_id);
            if let Record::RunStart(start) = &mut batches[0][0] {
                start.ts_ms = (below(5) > 0).then_some(NOW + run);
            }
            if below(4) == 0 {
                generation += 1;
                batches[1].push(applied(generation, None));
            }
            for step in 1..=below(4) {
                if below(6) == 0 {
                    generation += 1;
                    batches.push(vec![applied(generation, Some(step))]);
                }
                batches.extend(runs.tool_step(&run_id, step, 1 + below(2) as usize));
            }
            batches.extend(runs.finish(&run_id, 9));
            if below(3) == 0 {
                undated(&mut batches);
            }
            for batch in batches {
                session.append(&batch, true).await.unwrap();
            }
            if below(3) == 0 {
                session.seal(None, NOW).await.unwrap();
            }
            let again = stored(backend).await;
            // A steer's status finds the run it joined by the same lookup.
            let records = session.records_from(0).await.unwrap();
            for _ in 0..8 {
                let seq = 1 + below(session.next_seq() + 1);
                let expected = records
                    .iter()
                    .rev()
                    .filter(|(at, _)| *at < seq)
                    .find(|(_, record)| matches!(record, Record::RunStart(_)))
                    .map(|(at, _)| *at);
                for session in [&session, &*again] {
                    let start = session.run_start_before(seq).await.unwrap();
                    assert_eq!(start.map(|(at, _)| at), expected, "before {seq}");
                }
            }
            for generation in 0..=generation {
                let expected = times_by_ledger(&session, generation).await;
                assert_eq!(found(&session, generation).await, expected);
                assert_eq!(found(&again, generation).await, expected);
                compared += 1;
                without_step += usize::from(expected.1.is_none());
            }
        }
    }
    assert!(
        compared > 500 && without_step > 20,
        "{compared} {without_step}"
    );
}

/// A chat whose plan changed in its second run, then went on for about `messages` messages, sealed
/// every `span` of them up to the newest run, with a run just started now. Its runs get longer with
/// it: the session keeps at most 64 sealed runs whose render settings it can't tell to be the same,
/// and these runs name none.
async fn long_since_change(messages: u64, span: u64) -> &'static MemoryBackend {
    let (mut session, backend) = chat().await;
    let mut runs = runs();
    let (mut written, mut run, mut sealed) = (0, 0, 0);
    let mut newest = 1;
    let steps = messages / 80;
    while written < messages {
        let run_id = format!("run-{run}");
        let mut batches = runs.start(&run_id);
        let input = |record: &Record| matches!(record, Record::Input(_));
        newest = session.next_seq() + batches.iter().flatten().position(input).unwrap() as u64;
        if run == 1 {
            batches[1].push(applied(1, None));
        }
        for step in 1..=steps {
            batches.extend(runs.tool_step(&run_id, step, 1));
        }
        batches.extend(runs.finish(&run_id, steps + 1));
        for batch in batches {
            session.append(&batch, false).await.unwrap();
        }
        written += 2 * steps + 2;
        run += 1;
        if written - sealed >= span {
            session.seal(Some(newest), NOW).await.unwrap();
            sealed = written;
        }
    }
    session.seal(Some(newest), NOW).await.unwrap();
    for batch in runs.start("just-started") {
        session.append(&batch, false).await.unwrap();
    }
    session.sync().await.unwrap();
    backend
}

/// The search reads the same few objects however long ago the plan changed. Each chat is sealed
/// equally often: the id index reads one page for each of its runs, and a seal adds one (see
/// `idindex` for what bounds them).
#[tokio::test]
async fn an_old_plan_change_is_found_without_reading_what_followed_it() {
    let mut reads = Vec::new();
    for messages in [1_000, 10_000, 30_000] {
        let backend = long_since_change(messages, messages / 3).await;
        let session = opened(backend).await;
        let before = backend.object_reads();
        times(&session, 1).await.unwrap();
        reads.push(backend.object_reads() - before);
    }
    assert!(reads.iter().all(|reads| *reads <= 24), "{reads:?}");
    assert!(reads[2] <= reads[0] + 2, "{reads:?}");
}

/// What finding the times costs as a chat goes on after its plan changed. Run it built optimized.
/// The test-only features of the dependencies refuse a build without debug assertions:
///
/// ```text
/// CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo nextest run --cargo-profile release \
///     -p broca-module --lib --run-ignored only \
///     -E 'test(plan_times_cost)' --no-capture
/// ```
#[tokio::test]
#[ignore = "a measurement: run it built optimized, see its docs"]
async fn plan_times_cost() {
    println!("messages since the change | ledger: objects, time | index: objects, time");
    for messages in [1_000, 10_000, 100_000, 500_000] {
        let backend = long_since_change(messages, 5_000).await;
        let session = opened(backend).await;
        let (before, began) = (backend.object_reads(), Instant::now());
        let expected = times_by_ledger(&session, 1).await;
        let ledger = (backend.object_reads() - before, began.elapsed());
        let session = opened(backend).await;
        let (before, began) = (backend.object_reads(), Instant::now());
        let by_index = found(&session, 1).await;
        let index = (backend.object_reads() - before, began.elapsed());
        assert_eq!(by_index, expected);
        println!(
            "{messages} | {}, {:?} | {}, {:?}",
            ledger.0, ledger.1, index.0, index.1
        );
    }
}
