//! Records that change messages a reader of the window has already taken in: facts stated again,
//! and text delivered with the result of an earlier call. What the reader keeps is then what the
//! whole window gives.

use broca_protocol::content::Message;
use broca_protocol::request::RenderHistory;
use broca_session_store::record::{Notice, Record, ResultAppend};

use super::super::WindowTranscript;
use super::between_runs::{addr, ride, triple, Picks};
use super::*;
use crate::compaction::prompt::KeptPrompt;
use crate::compaction::Transcript;

/// Brings `window` and `prompt` up to `session`'s window, and gives what they hold then.
async fn read(
    session: &Session<&MemoryBackend>,
    window: &WindowTranscript,
    prompt: &mut KeptPrompt,
) -> (Transcript, Vec<Message>) {
    let enrollment = Writer::enrollment(session).await.unwrap();
    window
        .update(&session.conversation, enrollment.as_ref(), |_| None)
        .unwrap();
    let transcript = window.transcript();
    let runs = Arc::new(RenderHistory::default());
    prompt
        .update(session, &runs, enrollment.as_ref(), false)
        .await
        .unwrap();
    assert!(transcript.sealed.messages.is_empty(), "nothing is sealed");
    let stored = prompt.stored().to_vec();
    (transcript, stored)
}

/// The kinds of change [`change`] makes.
const KINDS: [&str; 3] = [
    "text without an envelope",
    "text under an envelope",
    "entry facts",
];

/// A record that changes a message of `session`'s window: the newest result for text without an
/// envelope, which only that one can take, or any message for the other kinds.
fn change(
    session: &Session<&MemoryBackend>,
    kind: usize,
    stamp: u64,
    picks: &mut Picks,
) -> Option<Record> {
    let conversation = &session.conversation;
    let calls: Vec<String> = conversation
        .messages
        .iter()
        .flat_map(|message| &message.held().unwrap().content)
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(call.tool_call_id.0.clone()),
            _ => None,
        })
        .collect();
    let entries = &conversation.entries;
    match kind {
        0 => Some(Record::ResultAppend(ResultAppend {
            run_id: "run".into(),
            tool_call_id: ToolCallId(calls.last()?.clone()),
            text: format!(" and {stamp}"),
            notice: Some(Notice {
                sender: "reminders".into(),
                template: None,
                answer_check: None,
            }),
            written_at_ms: None,
            send_id: None,
            ride: None,
        })),
        1 => Some(ride("run", calls.get(picks.below(calls.len()))?)),
        _ => {
            let mut facts = entries[picks.below(entries.len())].facts.clone()?;
            Arc::make_mut(&mut facts).written_at_ms = Some(stamp);
            Some(Record::EntryFacts(facts))
        }
    }
}

/// On a session that keeps delivered text beside its results, and on one that joined it into them
/// before it enrolled in the compaction contract. That one still joins text without an envelope
/// into its newest result, until a run on the contract places a newer result.
#[tokio::test]
async fn what_a_reader_keeps_takes_in_every_change_to_a_placed_message() {
    for joins in [false, true] {
        let mut changed = [0; KINDS.len()];
        for seed in 0..12 {
            let mut picks = Picks(seed);
            let backend = MemoryBackend::default();
            let mut parts = MemoryParts::default();
            let mut session = Session::create(
                &backend,
                addr(),
                triple(),
                &DeploymentKey::new(1, &[7; 32]),
                joins,
            )
            .await
            .unwrap();
            let window = WindowTranscript::default();
            let mut prompt = KeptPrompt::default();
            for round in 0..14 {
                let contract = !joins || round > 0;
                if round < 2 || picks.below(4) == 0 {
                    let run = format!("run{round}");
                    let tool_steps = match joins && contract {
                        true => 0,
                        false => 1 + picks.below(3),
                    };
                    let steps = (0..tool_steps)
                        .map(|step| tool_step(&format!("{run}-{step}")))
                        .chain([answer_step(&format!("{run}-last"))])
                        .collect();
                    let task = json!({"role": "user", "content": [{"type": "text", "text": run}]});
                    let starts = Starts {
                        input: vec![task],
                        contract,
                        render_config: None,
                        after_input: false,
                    };
                    run_in(None, &mut session, &mut parts, &run, steps, starts).await;
                }
                if !contract {
                    continue;
                }
                let (before, stored_before) = read(
                    &session,
                    &WindowTranscript::default(),
                    &mut Default::default(),
                )
                .await;
                let kind = picks.below(KINDS.len());
                if let Some(record) = change(&session, kind, 2_000 + round, &mut picks) {
                    session.append(&[record], true).await.unwrap();
                }
                let (whole, stored_whole) = read(
                    &session,
                    &WindowTranscript::default(),
                    &mut Default::default(),
                )
                .await;
                let entries_changed =
                    before.entries != whole.entries || before.rides != whole.rides;
                assert_eq!(
                    stored_before != stored_whole,
                    joins && kind == 0,
                    "only joined text changes a stored message"
                );
                changed[kind] += usize::from(entries_changed);
                let (kept, stored) = read(&session, &window, &mut prompt).await;
                let at = format!("joins {joins}, seed {seed}, round {round}: {}", KINDS[kind]);
                assert!(kept.entries == whole.entries, "entries differ, {at}");
                assert!(kept.rides == whole.rides, "ride envelopes differ, {at}");
                assert!(stored == stored_whole, "the stored prompt differs, {at}");
            }
        }
        for (kind, times) in KINDS.iter().zip(changed) {
            assert!(
                times > 5,
                "joins {joins}: {kind} changed only {times} reads"
            );
        }
    }
}
