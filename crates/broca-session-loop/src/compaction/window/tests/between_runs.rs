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

pub(super) struct Picks(pub(super) u64);

impl Picks {
    pub(super) fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % bound.max(1)
    }
}

pub(super) fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

pub(super) fn triple() -> SessionTriple {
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
    /// Undos of messages that a view in force covered.
    undone_under_a_view: usize,
    /// Undos into sealed history.
    undone_sealed: usize,
    /// Chats that moved onto the compaction contract between two runs.
    enrolled: usize,
    /// Runs whose input ended with a call the next run's input answered.
    asked: usize,
    /// Texts delivered with a tool's result.
    rides: usize,
    /// Views that named a sealed message.
    named_sealed: usize,
    /// Those of them that named a message a text was delivered with.
    named_carriers: usize,
    reloads: usize,
    /// Runs that started with released content in their window.
    released: usize,
    /// Projections the runs made.
    projected: usize,
}

pub(super) async fn mid(session: &Session<&MemoryBackend>, ordinal: u64) -> String {
    let entry = session.entries(ordinal, 1).await.unwrap().remove(0);
    assert_eq!(entry.ordinal, ordinal);
    entry.state.facts.as_ref().unwrap().mid.clone()
}

/// Where a view cuts.
#[derive(Clone, Copy, PartialEq)]
enum Cuts {
    /// Before any of the window's runs, or often nowhere.
    Anywhere,
    /// Before its latest run.
    Late,
    Nowhere,
}

/// A view of the window that cuts before one of its runs and drops some of the tool turns after.
/// Sometimes it cuts inside a run, and sometimes it drops a message of sealed history too.
async fn view(
    session: &Session<&MemoryBackend>,
    version: u64,
    cuts: Cuts,
    picks: &mut Picks,
    happened: &mut Happened,
) -> View {
    let window_start = session.conversation.window_start();
    let starts: Vec<u64> = session
        .conversation
        .episodes
        .iter()
        .map(|episode| episode.start)
        .filter(|start| *start > window_start)
        .collect();
    let mut edits = Vec::new();
    if window_start > 2 && picks.below(3) == 0 {
        // Mostly one that a text was delivered with: the transcript then holds its envelope.
        let sealed = session.entries(2, window_start as usize - 2).await.unwrap();
        let carriers: Vec<_> = sealed
            .iter()
            .filter(|entry| !entry.state.delivered.is_empty())
            .collect();
        let named = if carriers.is_empty() || picks.below(4) == 0 {
            &sealed[picks.below(sealed.len())]
        } else {
            happened.named_carriers += 1;
            carriers[picks.below(carriers.len())]
        };
        let mid = named.state.facts.as_ref().unwrap().mid.clone();
        edits.push(Edit::new(version, EditOp::Drop { mid, part: None }));
        happened.named_sealed += 1;
    }
    // Often no cut, so that a view's drops release content of a window that stays.
    let mut from = window_start;
    let cut_at = match cuts {
        Cuts::Anywhere => starts.get(picks.below(starts.len() * 2)),
        Cuts::Late => starts.last(),
        Cuts::Nowhere => None,
    };
    if let Some(start) = cut_at {
        from = *start;
        // Behind the first tool turn of the run that starts there, when it has one.
        let turn = session.conversation.window_message(start + 2);
        let last = session.conversation.placed;
        if turn.is_some_and(|message| message.role() == broca_protocol::Role::Tool)
            && start + 3 < last
            && picks.below(2) == 0
        {
            from = start + 3;
        }
        let through = mid(session, from - 1).await;
        edits.push(Edit::new(version, EditOp::Cut { through }));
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

/// Undoes the chat from one of `inputs` on, the ordinals of its runs' first messages, and
/// ends the run the undo starts: from the `latest` run, or from any. Whether it could.
///
/// The store's undo leaves the views in the ledger it seals, so the new log is given copies of
/// them here, as a seal gives it. It undoes nothing below a cut in force, which would name a
/// message the chat no longer holds, nor, once history is sealed, anything below `marked`, where
/// the chat's first cut was recorded: the run loop refuses sealed history without a cut.
async fn undo(
    session: &mut Session<&MemoryBackend>,
    name: &str,
    inputs: &mut Vec<u64>,
    latest: bool,
    marked: Option<u64>,
    picks: &mut Picks,
    happened: &mut Happened,
) -> bool {
    let state = crate::compaction::restore_live(&*session, &bind())
        .await
        .unwrap();
    let mut settled = session
        .operations
        .enrolled
        .as_ref()
        .map_or(0, |enrolled| enrolled.through_ordinal);
    for edit in [state.applied(), state.latest()]
        .into_iter()
        .flatten()
        .flat_map(|view| &view.edits)
    {
        if let EditOp::Cut { through } = &edit.op {
            let through = session.find_message(through).await.unwrap().unwrap();
            settled = settled.max(through);
        }
    }
    if session.conversation.window_start() > 1 {
        settled = settled.max(marked.unwrap_or(u64::MAX));
    }
    let targets: Vec<u64> = inputs
        .iter()
        .copied()
        .filter(|ordinal| *ordinal > settled.max(1))
        .collect();
    if targets.is_empty() {
        return false;
    }
    // Mostly one of sealed history when there is any.
    let window_start = session.conversation.window_start();
    let sealed = targets.partition_point(|ordinal| *ordinal < window_start);
    let ordinal = if latest {
        targets[targets.len() - 1]
    } else if sealed > 0 && picks.below(4) > 0 {
        targets[picks.below(sealed)]
    } else {
        targets[targets.len() - 1 - picks.below(4.min(targets.len()))]
    };
    let mut end = None;
    let mut resend = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        match &record {
            Record::RunStart(_) => resend = vec![record],
            Record::Input(input) if input.placement == Placement::RunInput && resend.len() == 1 => {
                resend.push(record)
            }
            Record::EntryFacts(_) if resend.len() == 2 => resend.push(record),
            Record::RunEnd(_) => end = Some(record),
            _ => {}
        }
    }
    let (Some(Record::RunEnd(mut end)), 3) = (end, resend.len()) else {
        return false;
    };
    let undone = session.entries(ordinal, 1).await.unwrap().remove(0);
    // An answer to a call is sent again as an answer: a call can't stay open behind a later run.
    let mut edited = broca_protocol::Message::clone(&undone.message);
    edited.ordinal = None;
    for block in &mut edited.content {
        let text = format!("edited {name}").into();
        match block {
            ContentBlock::ToolResult(result) => result.output = ToolOutput::Text { text },
            other => *other = ContentBlock::Text { text },
        }
    }
    let edited = Arc::new(edited);
    for record in &mut resend {
        match record {
            Record::RunStart(start) => {
                start.run_id = name.into();
                start.send_id = Some(name.into());
            }
            Record::Input(input) => {
                input.run_id = name.into();
                input.message = Arc::clone(&edited);
            }
            Record::EntryFacts(facts) => Arc::make_mut(facts).run_id = Some(name.into()),
            _ => {}
        }
    }
    let views = crate::compaction::carried_views(&state, &session.operations).unwrap();
    happened.undone += 1;
    happened.undone_under_a_view += usize::from(state.applied().is_some());
    happened.undone_sealed += usize::from(ordinal < session.conversation.window_start());
    let target = mid(session, ordinal).await;
    let numbered = session.operations.on_contract().then_some(10_000);
    session.revert(&target, resend, numbered, 1).await.unwrap();
    end.run_id = name.into();
    let mut records = views;
    records.push(Record::RunEnd(end));
    session.append(&records, true).await.unwrap();
    inputs.retain(|input| *input < ordinal);
    inputs.push(ordinal);
    true
}

/// Text delivered with the result of `call`, under an envelope.
pub(super) fn ride(run: &str, call: &str) -> Record {
    use broca_session_store::record::{Notice, ResultAppend, RideEnvelope, RideForm};
    Record::ResultAppend(ResultAppend {
        run_id: run.into(),
        tool_call_id: ToolCallId(call.into()),
        text: format!("a note with {call}"),
        notice: Some(Notice {
            sender: "reminders".into(),
            template: None,
            answer_check: None,
        }),
        written_at_ms: Some(1_000),
        send_id: Some(format!("note-{call}")),
        ride: Some(RideEnvelope {
            named_speaker: None,
            call_key: format!("key-{call}"),
            sender: "reminders".into(),
            forms: vec!["tool_result".into()],
            form: RideForm::Append,
            speaks_for: None,
        }),
    })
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

/// The requests and the stored records of a chat of fourteen runs, with views, undos, rides and
/// reloads between them, as `seed` picks. A third of the chats start off the compaction contract
/// and enroll at a later run. `hands_over` says whether the chat's runs share one open session's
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
    let enrolls_at = if seed % 3 == 1 { 1 + picks.below(3) } else { 0 };
    let text = |role: &str, text: String| json!({"role": role, "content": [{"type": "text", "text": text}]});
    // The ordinal of each run's first message.
    let mut inputs = Vec::new();
    // The call the last run's input ended with.
    let mut asked: Option<String> = None;
    // How many messages the chat held when its first cut was recorded.
    let mut marked: Option<u64> = None;
    for at in 0..14 {
        let run = format!("run{at}");
        let contract = at >= enrolls_at;
        let mut input = Vec::new();
        if at == 0 && !contract {
            input.push(text("system", "You are a careful agent.".into()));
        }
        // Whether the run's input starts with the answer to the call the last one ended with.
        let answers = asked.is_some();
        if let Some(call) = asked.take() {
            input.push(json!({"role": "tool", "content": [{
                "type": "tool_result", "tool_call_id": call,
                "output": {"kind": "text", "text": format!("answer to {call}")},
            }]}));
        }
        input.push(text("user", format!("task {run}")));
        if contract && picks.below(4) == 0 {
            // A host's own turn, supplied with its call and the result.
            let call = format!("{run}-supplied");
            input.push(json!({"role": "assistant", "content": [{
                "type": "tool_call", "tool_call_id": call, "tool_name": "read",
                "input": {"path": "src/again.rs"},
            }]}));
            input.push(json!({"role": "tool", "content": [{
                "type": "tool_result", "tool_call_id": call,
                "output": {"kind": "text", "text": "fn main() {}"},
            }]}));
            input.push(text("user", format!("go on with {run}")));
        }
        let tool_steps = if contract { picks.below(6) } else { 0 };
        let mut steps: Vec<_> = (0..tool_steps)
            .map(|step| {
                // Calls that repeat earn warnings, which the prompt holds.
                let call = format!("{run}-{step}");
                match picks.below(4) {
                    0 => tool_step(&call),
                    _ => tool_step_on(&call, "src/again.rs"),
                }
            })
            .collect();
        if contract && picks.below(5) == 0 {
            // The input ends with a call, and the model fails before it answers anything.
            let call = format!("{run}-asked");
            input.push(json!({"role": "assistant", "content": [{
                "type": "tool_call", "tool_call_id": call, "tool_name": "read",
                "input": {"path": "src/asked.rs"},
            }]}));
            steps = vec![failed_step()];
            asked = Some(call);
            happened.asked += 1;
        } else {
            steps.push(answer_step(&format!("{run}-last")));
        }
        inputs.push(session.conversation.placed + 1);
        let window_start = session.conversation.window_start();
        let was_enrolled = session.operations.enrolled.is_some();
        happened.released += usize::from(!session.conversation.released_ordinals().is_empty());
        let projected = PROJECTED.with(std::cell::Cell::get);
        let starts = Starts {
            input,
            contract,
            render_config: None,
            // A chat's older runs count repeated calls from an assistant message of their input
            // on, its newer ones from the model's first answer.
            after_input: seed.is_multiple_of(2) && at > 5,
        };
        let sent = run_in(
            hands_over.then_some(&compaction),
            &mut session,
            &mut parts,
            &run,
            steps,
            starts,
        )
        .await;
        happened.projected += PROJECTED.with(std::cell::Cell::get) - projected;
        happened.seals += usize::from(session.conversation.window_start() > window_start);
        happened.enrolled += usize::from(!was_enrolled && session.operations.enrolled.is_some());
        if session.conversation.marker.is_some() {
            marked.get_or_insert(session.conversation.placed);
        }
        requests.extend(sent.iter().map(|opts| {
            format!(
                "{:?} {:?} {:?} {:?}",
                opts.prompt, opts.render_episodes, opts.applied_view_version, opts.tools
            )
        }));
        if tool_steps > 0 && asked.is_none() && picks.below(3) == 0 {
            let call = format!("{run}-{}", picks.below(tool_steps));
            session.append(&[ride(&run, &call)], true).await.unwrap();
            happened.rides += 1;
        }
        // In a third of the chats late cuts seal most of the history before the later views cut
        // nothing, so an undo can go below the cuts.
        let cuts = match (seed % 3, at) {
            (0, 0..=6) => Cuts::Late,
            (0, _) => Cuts::Nowhere,
            _ => Cuts::Anywhere,
        };
        if contract && (cuts == Cuts::Nowhere || picks.below(2) == 0) {
            version += 1;
            let view = view(&session, version, cuts, &mut picks, happened).await;
            let record = crate::compaction::view_record(None, &ReceivedView::from(view), None);
            session.append(&[record.unwrap()], true).await.unwrap();
        }
        // An answer to a call the undo took away would answer nothing.
        let undoes = picks.below(if answers || cuts == Cuts::Nowhere {
            2
        } else {
            4
        }) == 0;
        if undoes
            && undo(
                &mut session,
                &format!("undo{at}"),
                &mut inputs,
                answers,
                marked,
                &mut picks,
                happened,
            )
            .await
        {
            asked = None;
            marked = marked.filter(|_| session.conversation.marker.is_some());
        }
        if picks.below(6) == 0 {
            session.close().await.unwrap();
            session = Session::load(&backend, addr(), &triple(), &deployment)
                .await
                .unwrap();
            happened.reloads += 1;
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
    for seed in 0..40 {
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
    for (what, times) in [
        ("seals", taking.seals),
        ("undone", taking.undone),
        ("undone under a view", taking.undone_under_a_view),
        ("undone into sealed history", taking.undone_sealed),
        ("enrolled", taking.enrolled),
        ("asked", taking.asked),
        ("rides", taking.rides),
        ("named sealed", taking.named_sealed),
        ("named a sealed carrier", taking.named_carriers),
        ("reloads", taking.reloads),
        ("released", taking.released),
    ] {
        assert!(times > 5, "{what}: only {times} times");
    }
    assert!(
        taking.projected * 3 < deriving.projected * 2,
        "{taking:?} against {deriving:?}"
    );
}

/// What a run left of one session is nothing to another, though its records have the same
/// numbers: the other session's request under a view is the one it sends when served alone.
#[tokio::test]
async fn another_sessions_kept_window_is_not_taken_over() {
    async fn run(
        compaction: &Arc<v2::session::Session>,
        session: &mut Session<&MemoryBackend>,
        parts: &mut MemoryParts,
        run: &str,
    ) -> String {
        let state = crate::compaction::restore_live(&*session, &bind()).await;
        compaction.restore(state.unwrap()).await;
        let steps = vec![tool_step(&format!("{run}-0")), answer_step(run)];
        let sent = compacted_run_in(Some(compaction), session, parts, run, steps, None).await;
        masked(&format!("{:?}", sent[0].prompt))
    }

    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut requests = Vec::new();
    for served_another in [true, false] {
        let compaction = Arc::default();
        let (backend, another) = (MemoryBackend::default(), MemoryBackend::default());
        if served_another {
            let mut session = Session::create(&another, addr(), triple(), &deployment, false)
                .await
                .unwrap();
            run(
                &compaction,
                &mut session,
                &mut MemoryParts::default(),
                "first0",
            )
            .await;
        }
        let mut parts = MemoryParts::default();
        let mut session = Session::create(&backend, addr(), triple(), &deployment, false)
            .await
            .unwrap();
        run(&Arc::default(), &mut session, &mut parts, "other0").await;
        // A request renders from the stored prompt only under a view.
        let mid = mid(&session, 2).await;
        let edits = vec![Edit::new(1, EditOp::Drop { mid, part: None })];
        let view = ReceivedView::from(View::seal(1, edits));
        let record = crate::compaction::view_record(None, &view, None).unwrap();
        session.append(&[record], true).await.unwrap();
        requests.push(run(&compaction, &mut session, &mut parts, "other1").await);
    }
    assert!(requests[0].contains("task other0") && !requests[0].contains("other0-0"));
    assert_eq!(requests[0], requests[1]);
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
