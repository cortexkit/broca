//! A read of an unfinished run's status goes on from where the last one got to, and answers what
//! a walk of the whole run answers.

use std::time::{Duration, Instant};

use broca_protocol::PauseReason;
use broca_session_loop::parts::{MemoryParts, Parts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{AuthRefrozen, Pause, Steer, ToolHeld};
use broca_session_store::synthetic::{Runs, Shape};
use serde_json::json;

use super::walks::WALKED;
use super::*;

const ADDR: &str = "status-walks";

type Chat = Session<&'static MemoryBackend>;

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "status-walks".into(),
    }
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

async fn chat() -> (Chat, &'static MemoryBackend) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    (session, backend)
}

/// Texts of a few words: what a run's status costs doesn't depend on them.
fn small() -> Shape {
    Shape {
        tool_result_bytes: 40,
        assistant_text_bytes: 20,
        input_text_bytes: 20,
        ..Shape::production(0)
    }
}

async fn append(session: &mut Chat, batches: impl IntoIterator<Item = Vec<Record>>) {
    for batch in batches {
        session.append(&batch, true).await.unwrap();
    }
}

/// The run's facts and the session's head, as they are answered from `walks`, or from a walk of
/// the whole run without.
async fn answers(
    session: &Chat,
    parts: &dyn Parts,
    run: &str,
    live: bool,
    settled: Option<&SettledRuns>,
) -> (String, String) {
    let facts = run_facts(session, parts, run, live, settled.map(|kept| (kept, ADDR))).await;
    let head = crate::store_head::build_with_retry(
        session,
        parts,
        live,
        Default::default(),
        None,
        crate::store_head::Kept {
            walks: settled.map(|kept| (&kept.walks, ADDR)),
            ..Default::default()
        },
    )
    .await
    .map(|head| head.reply);
    (format!("{facts:?}"), format!("{head:?}"))
}

/// A sequence of small numbers that only `seed` decides.
struct Picks(u64);

impl Picks {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % end
    }
}

/// The held calls a run's status named before they were gathered record by record: worked out from
/// all of the run's records at once.
fn held_calls_of_all(run: Option<&Run>, records: &[(u64, Record)]) -> Vec<String> {
    use broca_protocol::content::ContentBlock;
    let Some(batch) = run.and_then(|run| run.open_batch.as_ref()) else {
        return Vec::new();
    };
    let mut names = std::collections::HashMap::new();
    let mut order: Vec<ToolCallId> = Vec::new();
    for (_, record) in records {
        match record {
            Record::Assistant(assistant) => {
                names.clear();
                for block in &assistant.message.content {
                    if let ContentBlock::ToolCall(call) = block {
                        names.insert(call.tool_call_id.clone(), call.tool_name.clone());
                    }
                }
            }
            Record::ToolIntent(intent) if intent.batch_id == batch.batch_id => {
                if let Some(name) = &intent.tool_name {
                    names
                        .entry(intent.tool_call_id.clone())
                        .or_insert_with(|| name.clone());
                }
            }
            Record::ToolHeld(held)
                if held.batch_id == batch.batch_id && !order.contains(&held.tool_call_id) =>
            {
                order.push(held.tool_call_id.clone());
            }
            _ => {}
        }
    }
    order
        .into_iter()
        .filter_map(|id| {
            let position = (0..batch.calls.len()).find(|position| batch.id(*position) == &id)?;
            if batch.state(position) != CallState::ProviderHeld {
                return None;
            }
            let held = batch.held_reply(position)?;
            let name = names.remove(&id).unwrap_or_default();
            Some(format!("{} {name} {}", held.call_key, held.held_at_ms))
        })
        .collect()
}

/// Over generated chats, with calls held and answered, steers, pauses, account changes, seals and
/// one run after another, polled at some points and not at others: every answer that goes on from
/// a kept walk is the one a walk of the whole run gives, for the open session, for the session as
/// stored, and for a view of it from before the kept walk's end.
#[tokio::test]
async fn an_answer_from_a_kept_walk_is_the_whole_walks_answer() {
    let parts = MemoryParts::default();
    let (mut from_walk, mut held_seen, mut sealed_seen) = (0, 0, 0);
    for seed in 0..20 {
        let mut picks = Picks(seed);
        let (mut session, backend) = chat().await;
        let mut runs = Runs::new(&small(), 0);
        let kept = SettledRuns::default();
        let (mut run, mut step) = (0, 0);
        let mut steers = Vec::new();
        let mut earlier = None;
        append(&mut session, runs.start("run-0")).await;
        for _ in 0..40 {
            let run_id = format!("run-{run}");
            // The parts of this event, with a chance to be polled after each.
            let mut events: Vec<Vec<Record>> = Vec::new();
            match picks.below(12) {
                0..=4 => {
                    step += 1;
                    let calls = 1 + picks.below(3) as usize;
                    let mut batches = runs.tool_step(&run_id, step, calls).into_iter();
                    events.extend(batches.by_ref().take(2));
                    let dispatched = events[1].clone();
                    for record in &dispatched {
                        let Record::ToolIntent(intent) = record else {
                            continue;
                        };
                        if picks.below(2) == 0 {
                            events.push(vec![Record::ToolHeld(ToolHeld {
                                batch_id: intent.batch_id.clone(),
                                tool_call_id: intent.tool_call_id.clone(),
                                call_key: intent.call_key.clone().unwrap(),
                                module: "synthetic.tools".into(),
                                reason: "waiting".into(),
                                detail_digest: None,
                                held_at_ms: 1_700_000_000_000 + step,
                                sequential: false,
                            })]);
                        }
                    }
                    events.extend(batches);
                }
                5 | 6 => {
                    steers.push(session.next_seq());
                    events.push(vec![Record::Steer(Steer {
                        input: Vec::new(),
                        written_at_ms: None,
                        tags_v1: None,
                        receipt: Some(json!({"send_id": format!("steer-{step}")}).into()),
                        media: Vec::new(),
                        message_marks: None,
                        named_speaker: None,
                        kept_notice: None,
                    })]);
                }
                7 if !steers.is_empty() => {
                    let receipt = steers.remove(0);
                    events.push(runs.steered(&run_id, "steered", Some(receipt)));
                }
                8 => events.push(vec![Record::Pause(Pause {
                    run_id: run_id.clone(),
                    reason: PauseReason::AccountLimit,
                    ts_ms: Some(1_700_000_000_000 + step),
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                })]),
                9 => events.push(vec![Record::AuthRefrozen(AuthRefrozen {
                    run_id: run_id.clone(),
                    ts_ms: None,
                    auth_selection: json!({"credential_id": format!("account-{step}")}),
                    replaces: None,
                })]),
                10 => {
                    if session.seal(None, 1_700_000_000_000).await.is_ok() {
                        sealed_seen += 1;
                    }
                }
                11 => {
                    step += 1;
                    events.extend(runs.finish(&run_id, step));
                    run += 1;
                    events.extend(runs.start(&format!("run-{run}")));
                    steers.clear();
                    step = 0;
                }
                _ => {}
            }
            events.push(Vec::new());
            for event in events {
                if !event.is_empty() {
                    append(&mut session, [event]).await;
                }
                if picks.below(3) == 0 {
                    continue;
                }
                let latest = session.operations.run.as_ref().unwrap().run_id.clone();
                let ids = [latest.clone(), format!("run-{}", picks.below(run + 1))];
                for (id, live) in ids.iter().flat_map(|id| [(id, true), (id, false)]) {
                    WALKED.set(0);
                    let whole = answers(&session, &parts, id, live, None).await;
                    let walked_whole = WALKED.replace(0);
                    let kept_answer = answers(&session, &parts, id, live, Some(&kept)).await;
                    assert_eq!(kept_answer, whole, "seed {seed}, {id}, live {live}");
                    from_walk += usize::from(WALKED.get() < walked_whole);
                }
                let stored =
                    Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
                        .await
                        .unwrap();
                // Once the run has ended, what its end says answers a read of any view.
                let ended = session.operations.run.as_ref().unwrap().finished.is_some();
                let earlier_view = earlier.as_ref().filter(|_| !ended);
                for view in [Some(&stored), earlier_view].into_iter().flatten() {
                    assert_eq!(
                        answers(view, &parts, &latest, false, Some(&kept)).await,
                        answers(view, &parts, &latest, false, None).await,
                        "seed {seed}, a stored view"
                    );
                }
                if picks.below(4) == 0 {
                    earlier = Some(stored);
                }
                let facts = run_facts(&session, &parts, &latest, true, Some((&kept, ADDR)));
                let named: Vec<_> = facts.await.unwrap().unwrap().state.held_calls;
                let named: Vec<_> = named
                    .iter()
                    .map(|call| format!("{} {} {}", call.call_key, call.tool, call.held_at_ms))
                    .collect();
                let records = session.records_from(0).await.unwrap();
                let start = records.iter().position(|(_, record)| {
                    matches!(record, Record::RunStart(start) if start.run_id == latest)
                });
                let expected =
                    held_calls_of_all(session.operations.run.as_ref(), &records[start.unwrap()..]);
                assert_eq!(named, expected, "seed {seed}");
                held_seen += named.len();
            }
        }
    }
    assert!(
        from_walk > 1_000,
        "kept walks were gone on from: {from_walk}"
    );
    assert!(
        held_seen > 50 && sealed_seen > 30,
        "{held_seen} {sealed_seen}"
    );
}

/// A run of `steps` steps still going on, with its next step id.
async fn long_run(steps: u64) -> (Chat, &'static MemoryBackend, Runs) {
    let (mut session, backend) = chat().await;
    let mut runs = Runs::new(&small(), 0);
    let mut batches = runs.start("run");
    for step in 1..=steps {
        batches.extend(runs.tool_step("run", step, 1));
    }
    for batch in batches {
        session.append(&batch, false).await.unwrap();
    }
    session.sync().await.unwrap();
    (session, backend, runs)
}

/// How many records a poll of the run's status and head walks, and where it needed storage, if it
/// did.
async fn walked(session: &Chat, kept: Option<&SettledRuns>) -> (usize, Option<String>) {
    let parts = MemoryParts::default();
    let memory = session.in_memory();
    WALKED.set(0);
    answers(session, &parts, "run", true, kept).await;
    (WALKED.get(), memory.refused_at().map(ToString::to_string))
}

/// A poll walks only what was written since the last one, however long the run is. A seal moves the
/// run's start out of memory: the next poll is answered from the session as stored, once, and the
/// polls after it from memory again.
#[tokio::test]
async fn a_poll_walks_only_the_records_written_since_the_last_one() {
    for steps in [10, 100, 1_000] {
        let (mut session, backend, mut runs) = long_run(steps).await;
        let kept = SettledRuns::default();
        let (first, _) = walked(&session, Some(&kept)).await;
        assert!(first as u64 > 8 * steps, "the first poll walks the run");
        assert_eq!(walked(&session, Some(&kept)).await, (0, None));
        let step = runs.tool_step("run", steps + 1, 1);
        let written: usize = step.iter().map(Vec::len).sum();
        append(&mut session, step).await;
        assert_eq!(walked(&session, Some(&kept)).await, (written, None));

        session.seal(None, 1_700_000_000_000).await.unwrap();
        assert!(
            session.kept_run_start("run").is_none(),
            "the start is sealed"
        );
        assert!(walked(&session, Some(&kept)).await.1.is_some());
        let stored = Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
            .await
            .unwrap();
        WALKED.set(0);
        answers(&stored, &MemoryParts::default(), "run", true, Some(&kept)).await;
        assert!(WALKED.get() < 32, "{} records", WALKED.get());
        assert_eq!(walked(&session, Some(&kept)).await, (0, None));
        assert!(
            walked(&session, None).await.1.is_some(),
            "a walk of the whole run would read it back from storage"
        );
        let step = runs.tool_step("run", steps + 2, 1);
        append(&mut session, step).await;
        assert_eq!(walked(&session, Some(&kept)).await, (written, None));
    }
}

/// What a kept walk holds doesn't grow with the run, even when each of its calls was held.
#[tokio::test]
async fn a_kept_walk_holds_no_more_for_a_longer_run() {
    let mut sizes = Vec::new();
    for steps in [10, 1_000] {
        let (mut session, _) = chat().await;
        let mut runs = Runs::new(&small(), 0);
        append(&mut session, runs.start("run")).await;
        for step in 1_000..1_000 + steps {
            let mut batches = runs.tool_step("run", step, 1);
            let Some(Record::ToolIntent(intent)) = batches[1].get(1).cloned() else {
                panic!("the dispatch records the intent");
            };
            batches[1].push(Record::ToolHeld(ToolHeld {
                batch_id: intent.batch_id,
                tool_call_id: intent.tool_call_id,
                call_key: intent.call_key.unwrap(),
                module: "synthetic.tools".into(),
                reason: "waiting".into(),
                detail_digest: None,
                held_at_ms: 1_700_000_000_000,
                sequential: false,
            }));
            append(&mut session, batches).await;
        }
        let kept = SettledRuns::default();
        walked(&session, Some(&kept)).await;
        assert_eq!(kept.walks.len(), 1);
        sizes.push(kept.walks.bytes());
    }
    assert!(sizes[1] < sizes[0] + 1_024, "{sizes:?}");
}

/// What a poll of a run still going on costs as the run grows, before and after walks were kept.
/// Run it built optimized. The test-only features of the dependencies refuse a build without
/// debug assertions:
///
/// ```text
/// CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo nextest run --cargo-profile release \
///     -p broca-module --lib --run-ignored only \
///     -E 'test(status_poll_cost)' --no-capture
/// ```
#[tokio::test]
#[ignore = "a measurement: run it built optimized, see its docs"]
async fn status_poll_cost() {
    const POLLS: u32 = 5;
    async fn timed<F: std::future::Future>(mut poll: impl FnMut() -> F) -> Duration {
        let began = Instant::now();
        for _ in 0..POLLS {
            poll().await;
        }
        began.elapsed() / POLLS
    }
    let parts = MemoryParts::default();
    println!("messages | sealed | whole walk: records, time | kept walk: records, time");
    for messages in [1_000, 10_000, 100_000, 500_000u64] {
        let (mut session, backend, mut runs) = long_run(messages / 2).await;
        let kept = SettledRuns::default();
        walked(&session, Some(&kept)).await;
        for sealed in [false, true] {
            if sealed {
                session.seal(None, 1_700_000_000_000).await.unwrap();
                let (triple, deployment) = (triple(), deployment());
                let addr = SessionAddr(ADDR.into());
                let view = Session::view(backend, addr, &triple, &deployment).await;
                answers(&view.unwrap(), &parts, "run", true, Some(&kept)).await;
            }
            let step = messages / 2 + 1 + u64::from(sealed);
            append(&mut session, runs.tool_step("run", step, 1)).await;
            let kept_began = Instant::now();
            WALKED.set(0);
            answers(&session, &parts, "run", true, Some(&kept)).await;
            let (kept_time, kept_records) = (kept_began.elapsed(), WALKED.replace(0));
            // With the run's start sealed, the actor sent the poll to a view loaded for it.
            let whole_time = timed(|| async {
                if sealed {
                    let (triple, deployment) = (triple(), deployment());
                    let addr = SessionAddr(ADDR.into());
                    let view = Session::view(backend, addr, &triple, &deployment).await;
                    answers(&view.unwrap(), &parts, "run", true, None).await;
                } else {
                    let _memory = session.in_memory();
                    answers(&session, &parts, "run", true, None).await;
                }
            })
            .await;
            let whole_records = WALKED.get() / POLLS as usize;
            println!(
                "{messages} | {sealed} | {whole_records}, {whole_time:?} | \
                 {kept_records}, {kept_time:?}"
            );
        }
    }
}
