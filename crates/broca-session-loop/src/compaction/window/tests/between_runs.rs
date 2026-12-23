//! A run takes over the transcript the session's last run left. It then projects only what is
//! new, and sends the requests a run that derives everything itself sends.

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_core::compaction_v2::received::ReceivedView;
use broca_protocol::content::ToolOutput;
use broca_session_store::fold::conversation::BlockRef;
use broca_session_store::record::{Placement, Record};
use broca_session_store::synthetic::Long;

use cortexkit_role_compaction::part::PartBody;

use super::super::WindowTranscript;
use super::step_cost::edited_window;
use super::*;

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

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "window".into(),
        session: "s1".into(),
    }
}

/// What happened between the runs of the compared chats.
#[derive(Debug, Default)]
struct Happened {
    seals: usize,
    undone: usize,
    reloads: usize,
    /// Runs that started with released content in their window.
    released: usize,
    /// Projections the runs made.
    projected: usize,
}

/// A view of the window that cuts before one of its runs and drops some of the tool turns after.
async fn view(session: &Session<&MemoryBackend>, version: u64, picks: &mut Picks) -> View {
    let starts: Vec<u64> = session
        .conversation
        .episodes
        .iter()
        .map(|episode| episode.start)
        .filter(|start| *start > session.conversation.window_start())
        .collect();
    let mut edits = Vec::new();
    // Often no cut, so that a view's drops release content of a window that stays.
    let mut from = session.conversation.window_start();
    if let Some(start) = starts.get(picks.below(starts.len() * 2)) {
        let through = session.entries(start - 1, 1).await.unwrap().remove(0);
        let through = through.state.facts.as_ref().unwrap().mid.clone();
        edits.push(Edit::new(version, EditOp::Cut { through }));
        from = *start;
    }
    let entries = session.entries(from, usize::MAX).await.unwrap();
    let droppable = entries.len().saturating_sub(4);
    for entry in &entries[..droppable] {
        if entry.next.is_some() && picks.below(3) == 0 {
            let mid = entry.state.facts.as_ref().unwrap().mid.clone();
            edits.push(Edit::new(version, EditOp::Drop { mid, part: None }));
        }
    }
    View::seal(version, edits)
}

/// Undoes the window from one of its latest runs' inputs on, and ends the run the undo starts.
/// Whether it could.
async fn undo(session: &mut Session<&MemoryBackend>, name: &str, picks: &mut Picks) -> bool {
    let records = session.open_log_records().await.unwrap();
    let mut resend = Vec::new();
    let mut end = None;
    for (_, record) in &records {
        match record {
            Record::RunStart(_) => resend = vec![record.clone()],
            Record::Input(input) if input.placement == Placement::RunInput && resend.len() == 1 => {
                resend.push(record.clone())
            }
            Record::EntryFacts(_) if resend.len() == 2 => resend.push(record.clone()),
            Record::RunEnd(_) => end = Some(record.clone()),
            _ => {}
        }
    }
    let starts: Vec<u64> = session
        .conversation
        .episodes
        .iter()
        .map(|episode| episode.start)
        .filter(|start| *start > session.conversation.window_start())
        .collect();
    let (Some(Record::RunEnd(mut end)), [_, .., _], 3) = (end, &starts[..], resend.len()) else {
        return false;
    };
    let start = starts[starts.len() - 1 - picks.below(3.min(starts.len()))];
    let target = session.entries(start, 1).await.unwrap().remove(0);
    for record in &mut resend {
        match record {
            Record::RunStart(start) => {
                start.run_id = name.into();
                start.send_id = Some(name.into());
            }
            Record::Input(input) => input.run_id = name.into(),
            _ => {}
        }
    }
    let target = target.state.facts.as_ref().unwrap().mid.clone();
    session
        .revert(&target, resend, Some(10_000), 1)
        .await
        .unwrap();
    end.run_id = name.into();
    session.append(&[Record::RunEnd(end)], true).await.unwrap();
    true
}

/// `text` with the ids drawn at random for each session masked, and the checksums over them: every
/// `Id128`, and every run of 16 or more hexadecimal digits.
fn masked(text: &str) -> String {
    let mut parts = text.split("Id128([");
    let mut text = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        text.push_str("Id128");
        text.push_str(part.split_once("])").expect("an id's end").1);
    }
    let mut out = String::new();
    let mut digits = String::new();
    for next in text.chars().chain(['\n']) {
        if next.is_ascii_digit() || ('a'..='f').contains(&next) {
            digits.push(next);
            continue;
        }
        out.push_str(if digits.len() < 16 { &digits } else { "#" });
        digits.clear();
        out.push(next);
    }
    out
}

/// The requests and the stored records of a chat of a dozen runs, with reloads and either views
/// or undos between them, as `seed` picks. `hands_over` says whether its runs share one open session's
/// compaction state, or each starts with an empty one.
async fn chat(seed: u64, hands_over: bool, happened: &mut Happened) -> (Vec<String>, Vec<String>) {
    let mut picks = Picks(seed);
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let backend = MemoryBackend::default();
    let mut parts = MemoryParts::default();
    let mut session = Session::create(&backend, addr(), triple(), &deployment, false)
        .await
        .unwrap();
    let compaction = Arc::new(v2::session::Session::default());
    let mut requests = Vec::new();
    let mut version = 0;
    for at in 0..12 {
        let run = format!("run{at}");
        let steps = (0..picks.below(6))
            .map(|step| tool_step(&format!("{run}-{step}")))
            .chain([answer_step(&format!("{run}-last"))])
            .collect();
        let window_start = session.conversation.window_start();
        happened.released += usize::from(!session.conversation.released_ordinals().is_empty());
        let projected = PROJECTED.with(std::cell::Cell::get);
        let sent = compacted_run_in(
            hands_over.then_some(&compaction),
            &mut session,
            &mut parts,
            &run,
            steps,
            None,
        )
        .await;
        happened.projected += PROJECTED.with(std::cell::Cell::get) - projected;
        happened.seals += usize::from(session.conversation.window_start() > window_start);
        requests.extend(sent.iter().map(|opts| {
            format!(
                "{:?} {:?} {:?} {:?}",
                opts.prompt, opts.render_episodes, opts.applied_view_version, opts.tools
            )
        }));
        match picks.below(6) {
            0..=2 if !seed.is_multiple_of(3) => {
                version += 1;
                let view = ReceivedView::from(view(&session, version, &mut picks).await);
                let record = crate::compaction::view_record(None, &view, None).unwrap();
                session.append(&[record], true).await.unwrap();
            }
            0..=2 => {
                let undone = undo(&mut session, &format!("undo{at}"), &mut picks).await;
                happened.undone += usize::from(undone);
            }
            4 => {
                session.close().await.unwrap();
                session = Session::load(&backend, addr(), &triple(), &deployment)
                    .await
                    .unwrap();
                happened.reloads += 1;
            }
            _ => {}
        }
        // The session's owner keeps the views' state current; here it is read back.
        let state = crate::compaction::restore_live(&session, &bind())
            .await
            .unwrap_or_else(|error| panic!("seed {seed} after {run}: {error:?}"));
        compaction.restore(state).await;
    }
    let stored = session
        .stored_records(&backend)
        .records_between(1, session.next_seq() - 1)
        .await
        .unwrap()
        .into_iter()
        .map(|(seq, record)| {
            // An attempt is given an id of its own each time.
            let body = match &record {
                Record::Attempt(_) => String::new(),
                _ => format!("{record:?}"),
            };
            format!("{seq} {} {}", record.kind(), masked(&body))
        })
        .collect();
    (requests, stored)
}

#[tokio::test]
async fn runs_that_take_over_the_last_ones_window_send_and_store_the_same() {
    let (mut taking, mut deriving) = (Happened::default(), Happened::default());
    for seed in 0..25 {
        let (kept, kept_stored) = chat(seed, true, &mut taking).await;
        let (whole, whole_stored) = chat(seed, false, &mut deriving).await;
        assert_eq!(kept.len(), whole.len(), "seed {seed}");
        for (at, (kept, whole)) in kept.iter().zip(&whole).enumerate() {
            assert!(kept == whole, "seed {seed}: request {at} differs");
        }
        assert_eq!(kept_stored.len(), whole_stored.len(), "seed {seed}");
        for (kept, whole) in kept_stored.iter().zip(&whole_stored) {
            assert!(kept == whole, "seed {seed}: stored {kept}\nagainst {whole}");
        }
    }
    assert!(
        taking.seals > 15 && taking.undone > 15 && taking.reloads > 15 && taking.released > 15,
        "{taking:?}"
    );
    assert!(
        taking.projected * 2 < deriving.projected,
        "{taking:?} against {deriving:?}"
    );
}

/// How many tool outputs of the window the kept entries share with its messages, and how many
/// they hold a second copy of.
fn outputs(session: &Session<&MemoryBackend>, compaction: &v2::session::Session) -> (usize, usize) {
    let kept = compaction
        .window
        .take()
        .and_then(WindowTranscript::left)
        .unwrap();
    let transcript = kept.transcript();
    let start = session.conversation.window_start();
    let (mut shared, mut copied) = (0, 0);
    for entry in transcript
        .entries
        .iter()
        .filter(|entry| entry.ordinal >= start)
    {
        let Some(results) = session.conversation.window_message(entry.ordinal + 1) else {
            continue;
        };
        for block in results.blocks() {
            let BlockRef::Held(ContentBlock::ToolResult(result)) = block else {
                continue;
            };
            let ToolOutput::Text { text } = &result.output else {
                continue;
            };
            for part in &entry.parts {
                let PartBody::Tool(tool) = &part.body else {
                    continue;
                };
                match tool.output.as_deref() {
                    Some(output) if output.as_ptr() == text.as_ptr() => shared += 1,
                    Some(output) if *output == **text => copied += 1,
                    _ => {}
                }
            }
        }
    }
    (shared, copied)
}

/// What a run projects and reads from sealed storage at its start doesn't grow with the window
/// it takes over.
#[tokio::test]
async fn a_run_that_takes_over_a_window_derives_only_what_is_new() {
    for messages in [120, 480] {
        let backend = MemoryBackend::default();
        let mut parts = MemoryParts::default();
        let shape = Long::new(messages).shape;
        let mut session = edited_window(&backend, &mut parts, messages, shape).await;
        let compaction = Arc::new(v2::session::Session::default());
        // The first applies the view and seals its cut, the second releases what it drops.
        for (run, tool_steps) in [("seals", 0), ("releases", 1), ("next", 1)] {
            let steps = (0..tool_steps)
                .map(|step| tool_step(&format!("{run}{step}")))
                .chain([answer_step(&format!("{run}-last"))])
                .collect();
            let projected = PROJECTED.with(std::cell::Cell::get);
            let taken = TAKEN.with(std::cell::Cell::get);
            let (sealed, log) = (backend.object_reads(), backend.log_reads());
            compacted_run_in(
                Some(&compaction),
                &mut session,
                &mut parts,
                run,
                steps,
                None,
            )
            .await;
            let projected = PROJECTED.with(std::cell::Cell::get) - projected;
            let taken = TAKEN.with(std::cell::Cell::get) - taken;
            let (sealed, log) = (backend.object_reads() - sealed, backend.log_reads() - log);
            if run == "next" {
                assert!(session.conversation.messages.len() > messages - 10);
                assert!(
                    projected <= 12 && taken <= 12 && sealed <= 2 && log <= 12,
                    "on {messages} messages it projected {projected}, took {taken} into the \
                     prompt, and read {sealed} objects and the log {log} times"
                );
            }
        }
        assert!(compaction.window.bytes() > 0);
        assert!(compaction.run_facts.len() <= session.conversation.episodes.len() + 70);
        // The first run's seal read the window's messages anew.
        let (shared, copied) = outputs(&session, &compaction);
        assert!(
            shared > messages / 5 && copied == 0,
            "{shared} shared, {copied} copied"
        );
    }
}
