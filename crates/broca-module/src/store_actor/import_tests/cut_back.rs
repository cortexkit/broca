//! A view whose cut goes back over messages an earlier cut sealed: on imported chats and chats that
//! start above message 1, what it costs over thousands of messages, and what the actor derives
//! from the view between runs.

use std::cell::{Cell, RefCell};

use broca_session_store::record::{PlanNote, PlanNoteKind, PlanNotes};

use super::*;

thread_local! {
    /// The stretches of messages asked of the sessions this thread's tests read as [`Unsealed`].
    pub(super) static READ: RefCell<Vec<(u64, u64)>> = const { RefCell::new(Vec::new()) };
    /// A message those sessions leave out of the stretches they read, as if it were gone.
    pub(super) static LOST: Cell<Option<u64>> = const { Cell::new(None) };
}

fn cut(version: u64, through: Option<&str>) -> View {
    let cut = through.map(|through| {
        let through = through.to_owned();
        (version, EditOp::Cut { through })
    });
    view_of(version, cut.into_iter().collect())
}

/// `export` as a session holds it after its import.
async fn imported_session(
    backend: &'static MemoryBackend,
    export: Vec<u8>,
    installed: Option<&View>,
) -> Session<&'static MemoryBackend> {
    let source = Source::of("cut-back", export, None);
    let (commands, served) = serve(create(backend).await.unwrap());
    imported(ask(&commands, source.import(source.params("imp-1"))).await);
    if let Some(view) = installed {
        let answer = ask(&commands, install_view(view)).await;
        assert!(
            matches!(answer, StoreOutcome::ViewInstalled(_)),
            "{answer:?}"
        );
    }
    drop(commands);
    served.await.unwrap()
}

/// An imported chat that came with a cut of its own, cut further by a later view, sends the
/// messages from the import's cut on again when a view goes back to it. Each request is that of
/// the same chat with nothing sealed, wherever the chat's first message stands. A view can't go
/// back further than that: it is refused, as before.
#[tokio::test]
async fn an_imported_chats_cut_goes_back_to_the_imports_own() {
    crate::chat_start::at_each_start(|| Box::pin(back_to_the_imports_cut())).await;
}

async fn back_to_the_imports_cut() {
    let own = cut(1, Some("msg_a2"));
    let mut sealed =
        imported_session(Box::leak(Box::default()), many_exchanges(6), Some(&own)).await;
    let mut whole = imported_session(Box::leak(Box::default()), many_exchanges(6), None).await;
    let (cutter, keeper) = (Compactor::default(), Compactor::default());
    let (mut sealed_parts, mut whole_parts) = (MemoryParts::default(), MemoryParts::default());
    let first = Writer::conversation(&sealed).first_ordinal();
    let views = [
        None,
        Some(own),
        Some(cut(2, Some("msg_a5"))),
        Some(cut(3, Some("msg_a2"))),
        Some(cut(4, Some("msg_a3"))),
    ];
    for (at, view) in views.into_iter().enumerate() {
        if let Some(view) = &view {
            keeper.answer_next_ride(view.clone());
            if view.version > 1 {
                cutter.answer_next_ride(view.clone());
            }
        }
        let (run, model) = (format!("r{at}"), format!("m{at}"));
        let run = (run.as_str(), model.as_str());
        let text = format!("Native {at}.");
        let after = run_once(&mut sealed, &mut sealed_parts, &cutter, run, &text).await;
        let expected = run_once(
            &mut Unsealed(&mut whole),
            &mut whole_parts,
            &keeper,
            run,
            &text,
        )
        .await;
        let Some(view) = view else {
            continue;
        };
        for session in [&sealed, &whole] {
            let applied = &Writer::operations(session).view_applied;
            assert_eq!(applied.as_ref().unwrap().view.version, view.version);
        }
        assert_eq!(as_read(&after), as_read(&expected), "view {}", view.version);
        let kept = match view.version {
            1 | 3 => 4,
            2 => 10,
            _ => 6,
        };
        let sent = after.prompt.iter().find_map(|message| message.ordinal);
        assert_eq!(sent, Some(first - 1 + kept), "view {}", view.version);
    }
    assert_eq!(
        Writer::conversation(&sealed).window_start(),
        first + 10,
        "nothing sealed was unsealed"
    );
    assert_eq!(Writer::conversation(&whole).window_start(), first);
    cutter.answer_next_ride(cut(5, None));
    let run = ("r5", "m5");
    run_once(&mut sealed, &mut sealed_parts, &cutter, run, "Native 5.").await;
    let calls = cutter.calls.lock().unwrap();
    let refused = calls
        .iter()
        .any(|(_, params)| params.to_string().contains("cut_before_move"));
    assert!(refused, "no cut would send what the import had cut");
}

/// The same on a chat with no import: a view with no cut starts at the session's first message,
/// which isn't message 1 when another session holds the start of the chat.
#[tokio::test]
async fn a_view_without_a_cut_starts_at_the_sessions_first_message() {
    crate::chat_start::at_each_start(|| Box::pin(back_to_the_first_message())).await;
}

async fn back_to_the_first_message() {
    let mut sealed = create(Box::leak(Box::default())).await.unwrap();
    let mut whole = create(Box::leak(Box::default())).await.unwrap();
    let (cutter, keeper) = (Compactor::default(), Compactor::default());
    let (mut sealed_parts, mut whole_parts) = (MemoryParts::default(), MemoryParts::default());
    let first = Writer::conversation(&sealed).first_ordinal();
    for at in 0..8u64 {
        // Views 1 to 5 cut through the second, sixth and second message again, nowhere, and
        // through the fourth.
        let view = at.checked_sub(2).filter(|version| *version > 0);
        let through = match view {
            Some(1 | 3) => Some(2),
            Some(2) => Some(6),
            Some(5) => Some(4),
            _ => None,
        };
        if let Some(version) = view {
            for (session, compactor) in [(&sealed, &cutter), (&whole, &keeper)] {
                let ordinals: Vec<u64> = through.iter().map(|at| first - 1 + at).collect();
                let mids = mids_at(session, &ordinals).await;
                compactor.answer_next_ride(cut(version, mids.first().map(String::as_str)));
            }
        }
        let (run, model) = (format!("r{at}"), format!("m{at}"));
        let run = (run.as_str(), model.as_str());
        let text = format!("Text {at}.");
        let after = run_once(&mut sealed, &mut sealed_parts, &cutter, run, &text).await;
        let mut whole = Unsealed(&mut whole);
        let expected = run_once(&mut whole, &mut whole_parts, &keeper, run, &text).await;
        assert_eq!(as_read(&after), as_read(&expected), "view {view:?}");
        let sent = after.prompt.iter().find_map(|message| message.ordinal);
        assert_eq!(sent, Some(first - 1 + through.unwrap_or(0)), "{view:?}");
        let applied = &Writer::operations(&sealed).view_applied;
        assert_eq!(applied.as_ref().map(|view| view.view.version), view);
    }
    assert_eq!(Writer::conversation(&sealed).window_start(), first + 6);
}

/// `exchanges` imported exchanges of about `words` * 25 bytes a message.
fn exchanges_of(exchanges: u64, words: usize) -> Vec<u8> {
    let messages: Vec<_> = (1..=exchanges)
        .flat_map(|n| {
            let text =
                |who: &str| format!("{who} {n}: {}", "words of ordinary length ".repeat(words));
            [
                serde_json::json!({"id": format!("msg_u{n}"), "type": "user",
                    "time": {"created": n * 10}, "text": text("Question")}),
                serde_json::json!({"id": format!("msg_a{n}"), "type": "assistant",
                    "time": {"created": n * 10 + 1, "completed": n * 10 + 2},
                    "content": [{"type": "text", "text": text("Answer")}]}),
            ]
        })
        .collect();
    serde_json::to_vec(&serde_json::json!({"info": {"id": "ses_head"}, "messages": messages}))
        .unwrap()
}

/// A chat of `back` + 2 imported messages (see [`exchanges_of`]) sealed behind a cut through the
/// last of them.
async fn sealed_chat(back: u64, words: usize) -> (&'static MemoryBackend, Compactor, MemoryParts) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let exchanges = back / 2 + 1;
    // The import's own cut, which no later view may go back past.
    let own = cut(1, Some("msg_a1"));
    let mut session = imported_session(backend, exchanges_of(exchanges, words), Some(&own)).await;
    let compactor = Compactor::default();
    let mut parts = MemoryParts::default();
    run_once(&mut session, &mut parts, &compactor, ("r1", "m1"), "One.").await;
    let last = format!("msg_a{exchanges}");
    compactor.answer_next_ride(cut(2, Some(&last)));
    run_once(&mut session, &mut parts, &compactor, ("r2", "m2"), "Two.").await;
    assert_eq!(Writer::conversation(&session).window_start(), back + 3);
    (backend, compactor, parts)
}

/// A cut that goes back over thousands of messages reads each of them once, a batch at a time,
/// and a later step under the same view reads nothing sealed. The times are written to
/// `target/scratch/cut-back-timing.txt`.
#[tokio::test]
async fn a_cut_that_goes_back_over_5_000_messages_reads_them_once_in_batches() {
    let mut report = String::new();
    for back in [1_000u64, 5_000] {
        // Short messages, so that the request with all of them fits the model's window.
        let (backend, compactor, mut parts) = sealed_chat(back, 1).await;
        let mut session = load(backend).await.unwrap();
        compactor.answer_next_ride(cut(3, Some("msg_a1")));
        // How many of the reads are of a sealed segment's messages. A run's start also looks up
        // by id what its ledger holds of the run before it.
        let messages_read = || {
            let reads = backend.take_object_read_trace();
            let messages = reads.iter().filter(|read| read.name.ends_with("/t"));
            messages.count()
        };
        backend.trace_object_reads();
        let started = std::time::Instant::now();
        run_once(&mut session, &mut parts, &compactor, ("r3", "m3"), "Three.").await;
        let step = started.elapsed();
        assert!(messages_read() > 0, "the step read the messages");
        backend.trace_object_reads();
        let started = std::time::Instant::now();
        let sent = run_once(&mut session, &mut parts, &compactor, ("r4", "m3"), "Four.").await;
        let next = started.elapsed();
        let first = sent
            .prompt
            .iter()
            .filter_map(|message| message.ordinal)
            .min();
        assert_eq!(first, Some(2), "the messages came back");
        assert_eq!(messages_read(), 0, "the next step reads nothing sealed");

        // Messages of ordinary size, as a restarted session's first step reads them.
        let (backend, _, _) = sealed_chat(back, 60).await;
        let mut session = load(backend).await.unwrap();
        let compaction = Arc::new(broca_core::compaction_v2::session::Session::default());
        compaction
            .state
            .lock()
            .await
            .restore_accepted(cut(3, Some("msg_a1")))
            .unwrap();
        let ctx = || broca_session_loop::compaction::Ctx {
            session: Arc::clone(&compaction),
            provider: "compactor".into(),
            preset: "head".into(),
            earlier: None,
            window: Default::default(),
        };
        let started = std::time::Instant::now();
        let first = broca_session_loop::compaction::transcript(&session, &ctx())
            .await
            .unwrap();
        let cold = started.elapsed();
        assert_eq!(first.sealed.messages().len() as u64, back + 1);
        let reads = (backend.object_reads(), backend.log_reads());
        let started = std::time::Instant::now();
        // Another run of the open session.
        broca_session_loop::compaction::transcript(&session, &ctx())
            .await
            .unwrap();
        let warm = started.elapsed();
        assert_eq!(reads, (backend.object_reads(), backend.log_reads()));
        READ.take();
        let whole = Unsealed(&mut session);
        broca_session_loop::compaction::transcript(&whole, &ctx())
            .await
            .unwrap();
        // The message cut through is read by its id.
        let mut next_read = 3;
        for (from, through) in READ.take() {
            assert_eq!(from, next_read, "each message once, in order");
            assert!(
                through - from < 1_024,
                "a batch at a time: {from} to {through}"
            );
            next_read = through + 1;
        }
        assert_eq!(next_read, back + 3);
        report.push_str(&format!(
            "{back} messages back: step {step:?}, next step {next:?}; \
             reading them at 1.5 KB each {cold:?}, again {warm:?}\n"
        ));
    }
    let scratch = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::write(scratch.join("cut-back-timing.txt"), &report).unwrap();
    eprint!("{report}");
}

/// The messages whose part numbers a send can name, by ordinal, after checking that each is
/// served as every other read of the chat serves it.
pub(super) async fn numbered(actor: &StoreActor<&'static MemoryBackend>) -> Vec<u64> {
    let state = actor.view_state().await.unwrap();
    let shown = actor.window_and_shown(&state).await.unwrap();
    let mut every = crate::store_entries::all_entries(&actor.session)
        .await
        .unwrap();
    every.retain(|entry| shown.iter().any(|shown| shown.ordinal == entry.ordinal));
    assert_eq!(shown, every);
    shown.iter().map(|entry| entry.ordinal).collect()
}

/// A message missing from what sealed history gives fails the step's read, wherever in the
/// stretch it is, instead of leaving a request without it.
#[tokio::test]
async fn a_message_missing_from_sealed_history_fails_the_read() {
    let (backend, _, _) = sealed_chat(40, 1).await;
    let mut session = load(backend).await.unwrap();
    let whole = Unsealed(&mut session);
    let read = || async {
        let compaction = Arc::new(broca_core::compaction_v2::session::Session::default());
        let back = cut(3, Some("msg_a1"));
        let mut state = compaction.state.lock().await;
        state.restore_accepted(back).unwrap();
        drop(state);
        let ctx = broca_session_loop::compaction::Ctx {
            session: compaction,
            provider: "compactor".into(),
            preset: "head".into(),
            earlier: None,
            window: Default::default(),
        };
        let read = broca_session_loop::compaction::transcript(&whole, &ctx).await;
        read.map(|transcript| transcript.sealed.messages().len())
    };
    assert_eq!(read().await.unwrap(), 41, "messages 2 to 42");
    for lost in [3, 20, 42] {
        LOST.set(Some(lost));
        let refused = format!("{:?}", read().await.unwrap_err());
        LOST.set(None);
        assert!(
            refused.contains("sealed history no longer holds messages 3 to 42"),
            "{lost}: {refused}"
        );
    }
}

/// A note about a plan change that stands after message `anchor`.
pub(super) fn noted(anchor: u64) -> Vec<PlanNotes> {
    vec![PlanNotes {
        generation: 1,
        anchor,
        notes: vec![PlanNote {
            kind: PlanNoteKind::System,
            text: "The instructions changed.".into(),
            form: "system_message".into(),
            tool: None,
            tool_dispatch: None,
        }],
        refused_tools: Vec::new(),
        model_key: "stub:m1".into(),
        blocks: None,
        moved_tools: Vec::new(),
    }]
}

/// A plan-change note in a message that a cut sealed is shown again by a view that goes back over
/// it, so the next run doesn't state the change a second time.
#[tokio::test]
async fn a_plan_note_a_view_brings_back_counts_as_shown() {
    let mut session = imported_session(Box::leak(Box::default()), many_exchanges(4), None).await;
    let compactor = Compactor::default();
    let mut parts = MemoryParts::default();
    run_once(&mut session, &mut parts, &compactor, ("r1", "m1"), "One.").await;
    compactor.answer_next_ride(cut(1, Some("msg_a3")));
    run_once(&mut session, &mut parts, &compactor, ("r2", "m2"), "Two.").await;
    assert_eq!(session.conversation.window_start(), 7);
    let mut session = Some(session);
    // View 1 stays applied and names message 6, and each view the message it cuts through. The
    // messages after the cut are read besides.
    for (version, through, first, named) in [
        (1, Some("msg_a3"), 7, 6),
        (2, Some("msg_a2"), 5, 4),
        (3, None, 1, 1),
        (4, Some("msg_a4"), 7, 6),
    ] {
        let mut open = session.take().unwrap();
        if version > 1 {
            let view = cut(version, through);
            let accepted = broca_session_loop::compaction::view_record(None, &view.into(), None);
            open.append(&[accepted.unwrap()], true).await.unwrap();
        }
        let actor = StoreActor::new(
            bind(),
            open,
            Arc::new(executor(Vec::new(), None)),
            Box::new(MemoryParts::default()),
        );
        assert_eq!(
            actor.first_sent(&noted(5)).await.unwrap(),
            first,
            "{version}"
        );
        assert_eq!(numbered(&actor).await, (named..=12).collect::<Vec<_>>());
        assert_eq!(
            actor.first_sent(&noted(8)).await.unwrap(),
            7,
            "a note in the window is shown whatever the view"
        );
        session = Some(actor.session);
    }
}

/// A long stretch of sealed messages is read beside the actor, so a run that takes thousands of
/// them back holds up nothing else the session serves, and is answered as the session itself
/// answers it. The actor reads a short stretch, and one that reaches the window, itself.
#[tokio::test]
async fn a_long_sealed_read_is_served_beside_the_actor() {
    use broca_session_store::session::SEALED_ENTRIES_IN_MEMORY;
    let long = SEALED_ENTRIES_IN_MEMORY as u64 + 40;
    let (backend, _, _) = sealed_chat(long + long % 2, 1).await;
    let store = load(backend).await.unwrap();
    let window = store.conversation.window_start();
    let expected = Writer::entries_between(&store, 2, long).await.unwrap();
    let alone = StoreActor::new(
        bind(),
        store,
        Arc::new(executor(Vec::new(), None)),
        Box::new(MemoryParts::default()),
    );
    let ask = tokio::sync::oneshot::channel;
    assert!(
        alone.read_beside(2, long, ask().0).await.is_some(),
        "it has no reader of its own"
    );
    let actor = alone.with_readers(Arc::new(move || backend));
    assert!(actor.read_beside(2, 4, ask().0).await.is_some(), "short");
    assert!(
        actor.read_beside(1, window, ask().0).await.is_some(),
        "it reaches the window"
    );
    let (reply, answer) = ask();
    assert!(actor.read_beside(2, long, reply).await.is_none());
    let read = answer.await.unwrap().unwrap();
    assert_eq!(read.len() as u64, long - 1);
    assert_eq!(read, expected);
}

/// A chat that enrolled in the compaction contract serves the messages from before as its
/// enrollment decided: here the first one hidden, and all of them numbered again. A stretch read
/// beside the actor is served so too.
#[tokio::test]
async fn a_long_sealed_read_beside_the_actor_is_served_as_enrolled() {
    use broca_protocol::content::{Message, Role};
    use broca_session_store::record::{
        CompactionEnrolled, EnrolledEntries, EnrolledEntry, EntryFacts,
    };
    use broca_session_store::session::{Carry, SEALED_ENTRIES_IN_MEMORY};

    let long = SEALED_ENTRIES_IN_MEMORY as u64 + 8;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    // The records of an imported question, as a pattern for the chat's own.
    let one = imported_session(Box::leak(Box::default()), exchanges_of(1, 1), None).await;
    let (mut start, mut input, mut facts) = (None, None, None);
    for (_, record) in one.records_from(1).await.unwrap() {
        match record {
            Record::RunStart(row) => start = Some(row),
            Record::Input(row) => input = Some(row),
            Record::EntryFacts(row) if facts.is_none() => facts = Some(EntryFacts::clone(&row)),
            _ => {}
        }
    }
    let (mut start, input, facts) = (start.unwrap(), input.unwrap(), facts.unwrap());
    start.seeded = None;
    let mut session = create(backend).await.unwrap();
    let place = |ordinal: u64| {
        let mut input = input.clone();
        let role = if ordinal == 1 {
            Role::System
        } else {
            Role::User
        };
        let text = format!("Message {ordinal}.").into();
        input.message = Arc::new(Message::new(role, vec![ContentBlock::Text { text }]));
        let facts = EntryFacts {
            ordinal,
            mid: format!("m{}", ordinal - 1),
            tag_base: 0,
            ..facts.clone()
        };
        [Record::Input(input), Record::EntryFacts(Arc::new(facts))]
    };
    for ordinal in 1..=long {
        session.append(&place(ordinal), true).await.unwrap();
    }
    let decided = |ordinal| EnrolledEntry {
        ordinal,
        tag_base: 100 + ordinal,
        written_at_ms: 100,
        suppressed: ordinal == 1,
        notice: None,
    };
    let entries = EnrolledEntries {
        entries: (1..=long).map(decided).collect(),
    };
    let overlay = session.put_enrollment(&entries).await.unwrap();
    let enrolled = Record::CompactionEnrolled(CompactionEnrolled {
        through_ordinal: long,
        tag_floor: 100,
        tag_high: 100 + long,
        overlay,
    });
    let [asked, asked_facts] = place(long + 1);
    let run = [Record::RunStart(start), asked, asked_facts, enrolled];
    session.append(&run, true).await.unwrap();
    session
        .seal_at_entry(long + 1, &Carry::default(), 1)
        .await
        .unwrap()
        .unwrap();
    let expected = Writer::entries_between(&session, 1, long).await.unwrap();
    assert!(expected[0].message.content.is_empty(), "it is hidden");
    let actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(MemoryParts::default()),
    )
    .with_readers(Arc::new(move || backend));
    let (reply, answer) = tokio::sync::oneshot::channel();
    assert!(actor.read_beside(1, long, reply).await.is_none());
    assert_eq!(answer.await.unwrap().unwrap(), expected);
}
