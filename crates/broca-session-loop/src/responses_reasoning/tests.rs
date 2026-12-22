//! A run reads the reports of its window alone, and sends what a read of every report the session
//! ever recorded gives.

use broca_provider::families::{openai_responses_frozen_config, OpenAiResponses};
use broca_provider::wire::WireFamily;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use broca_session_store::synthetic::{reasoning_id, with_reasoning, write_long, Long};
use serde_json::json;

use super::*;

/// A linear congruential sequence.
struct Picks(u64);

impl Picks {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % bound.max(1)
    }
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "removals".into(),
        session: "s1".into(),
    }
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// Every report the session ever recorded, as run `run_id` sees them.
async fn walked(
    session: &Session<&MemoryBackend>,
    run_id: &str,
    before: Option<u64>,
) -> ResponsesReasoningRemovals {
    let mut removals = ResponsesReasoningRemovals::default();
    for (seq, record) in session.ledger_tail_until(|_| false).await.unwrap() {
        if before.is_none_or(|before| seq < before) {
            removals.observe_record(run_id, &record);
        }
    }
    removals
}

/// A request showing the messages with the ordinals `shown`, each stamped with its position.
async fn request(session: &Session<&MemoryBackend>, shown: &[u64]) -> CallOptions {
    let mut prompt = Vec::new();
    for &ordinal in shown {
        for entry in session.entries(ordinal, 1).await.unwrap() {
            let mut message = Message::clone(&entry.message);
            message.ordinal = Some(ordinal - 1);
            prompt.push(message);
        }
    }
    CallOptions::new(prompt)
}

fn body(opts: &CallOptions) -> String {
    let config = openai_responses_frozen_config("gpt-5");
    String::from_utf8(OpenAiResponses.render(&config, opts)).unwrap()
}

/// How many reasoning items the compared requests left out.
#[derive(Default)]
struct Hidden {
    window: usize,
    older: usize,
}

impl std::ops::AddAssign for Hidden {
    fn add_assign(&mut self, other: Self) {
        self.window += other.window;
        self.older += other.older;
    }
}

/// Compares the requests a run started now would send with those all the reports give: for its
/// window alone, and with older messages in front, as a view with no cut shows them.
async fn compare(session: &Session<&MemoryBackend>, picks: &mut Picks, at: &str) -> Hidden {
    let mut hidden = Hidden::default();
    let run = session.operations.run.as_ref().unwrap().run_id.clone();
    let (start, placed) = (
        session.conversation.window_start(),
        session.conversation.placed,
    );
    let window: Vec<u64> = (start..=placed).collect();
    let mut older: Vec<u64> = (0..16)
        .map(|_| 1 + picks.below(start as usize) as u64)
        .filter(|ordinal| *ordinal < start)
        .collect();
    older.sort_unstable();
    older.dedup();
    let step = [1, 5, 15, 1_000][picks.below(4)];
    let before = (picks.below(3) == 0)
        .then(|| session.next_seq() - picks.below(session.next_seq() as usize / 2) as u64);
    let all: Vec<u64> = older.iter().chain(&window).copied().collect();
    for shown in [&window, &all] {
        let plain = request(session, shown).await;
        let mut expected = plain.clone();
        walked(session, &run, before)
            .await
            .apply(&mut expected, step);
        let mut actual = plain.clone();
        let mut removals = Writer::responses_reasoning_removals(session, &run, start, before)
            .await
            .unwrap();
        removals.apply(&mut actual, step);
        if before.is_none() {
            removals
                .cover(session, &run, &mut actual, step)
                .await
                .unwrap();
        } else if shown.len() > window.len() {
            continue;
        }
        let (expected, actual) = (body(&expected), body(&actual));
        assert!(expected == actual, "{at}: the request differs");
        let count = |body: &str| body.matches("\"type\":\"reasoning\"").count();
        let all = count(&body(&plain)) - count(&actual);
        if shown.len() == window.len() {
            hidden.window += all;
        } else {
            hidden.older += all - hidden.window.min(all);
        }
    }
    hidden
}

#[test]
fn a_windows_reports_give_the_requests_all_reports_give() {
    futures::executor::block_on(async {
        let mut hidden = Hidden::default();
        for seed in 0..40u64 {
            let mut picks = Picks(seed);
            let backend = MemoryBackend::default();
            let mut session = Session::create(&backend, addr(), triple(), &deployment(), false)
                .await
                .unwrap();
            // In half of the chats runs are longer than the window, so cuts fall inside them.
            let seal_in_run = seed % 2 == 0;
            let long = Long {
                run_messages: if seal_in_run { 150 } else { 6 } + picks.below(30),
                window: 20 + picks.below(if seal_in_run { 40 } else { 120 }),
                seal_in_run,
                ..Long::new(100 + picks.below(500))
            };
            // Each attempt may report any item of an earlier step, near or far back.
            let mut items: Vec<String> = Vec::new();
            let mut resend = Vec::new();
            write_long(&mut session, &long, |batch| {
                for record in batch.iter() {
                    let starts = matches!(
                        record,
                        Record::RunStart(_) | Record::Input(_) | Record::EntryFacts(_)
                    );
                    if starts && resend.len() < 3 {
                        resend.push(record.clone());
                    }
                }
                with_reasoning(batch);
                for record in batch {
                    let Record::Attempt(attempt) = record else {
                        continue;
                    };
                    let mut reports = Vec::new();
                    if !items.is_empty() {
                        for _ in 0..picks.below(3) {
                            let reach = 1 << (1 + picks.below(9));
                            let back = 1 + picks.below(reach);
                            let item = &items[items.len().saturating_sub(back)];
                            reports.push(json!({
                                "type": "reasoning", "kind": "reasoning", "id": item,
                                "action": "removed", "reason": "prefix_mismatch",
                            }));
                        }
                    }
                    attempt.telemetry = Some(json!({"input_transformations": reports}).into());
                    items.push(reasoning_id(&attempt.run_id, attempt.step_id));
                }
            })
            .await
            .unwrap();
            hidden += compare(&session, &mut picks, &format!("seed {seed}, as written")).await;
            session.seal(None, 1).await.unwrap();
            hidden += compare(&session, &mut picks, &format!("seed {seed}, ledger sealed")).await;
            session.close().await.unwrap();
            let mut session = Session::load(&backend, addr(), &triple(), &deployment())
                .await
                .unwrap();
            hidden += compare(&session, &mut picks, &format!("seed {seed}, loaded")).await;

            // An undo drops messages, in the window or in sealed history, and keeps the reports.
            let inputs: Vec<_> = session
                .entries(1, usize::MAX)
                .await
                .unwrap()
                .into_iter()
                .filter(|entry| {
                    entry.message.role == broca_protocol::content::Role::User && entry.ordinal > 1
                })
                .collect();
            let Some(undone) = inputs.get(picks.below(inputs.len())) else {
                continue;
            };
            for record in &mut resend {
                match record {
                    Record::RunStart(start) => {
                        start.run_id = "again".into();
                        start.send_id = Some("again".into());
                    }
                    Record::Input(input) => input.run_id = "again".into(),
                    _ => {}
                }
            }
            let mid = undone.state.facts.as_ref().unwrap().mid.clone();
            session.revert(&mid, resend, None, 2).await.unwrap();
            let at = format!("seed {seed}, undone at {}", undone.ordinal);
            hidden += compare(&session, &mut picks, &at).await;
            session.close().await.unwrap();
            let session = Session::load(&backend, addr(), &triple(), &deployment())
                .await
                .unwrap();
            hidden += compare(&session, &mut picks, &format!("{at}, loaded")).await;
        }
        assert!(
            hidden.window > 1_000 && hidden.older > 50,
            "only {} window items and {} older ones were hidden",
            hidden.window,
            hidden.older
        );
    });
}
