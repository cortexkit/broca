//! Imports into an archive session: later imports continue the count, every id keeps resolving,
//! and an import that would break either is refused with nothing written.

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaRef, Message, Role};
use futures::executor::block_on;
use sha2::{Digest as _, Sha256};

use super::{addr, call, deployment, facts, load, pin, snapshot, text, triple, try_create};
use crate::backend::MemoryBackend;
use crate::codec::hex;
use crate::head::SessionStart;
use crate::keys::Cipher;
use crate::record::{ImportReceipt, Input, Placement, Record, RunEnd, RunStart};
use crate::session::{NewInputMedia, Session, SessionError};

cipher_tests!(
    imports_continue_the_count_and_keep_every_id_across_seals,
    the_last_ordinal_is_accepted_and_the_one_after_it_refused,
    an_import_that_breaks_a_rule_is_refused_with_nothing_written,
    an_import_waits_for_an_open_tool_turn,
    a_session_from_another_constructor_takes_what_an_archive_refuses,
);

pub(super) fn start(run: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(
            serde_json::json!({"provider_module_id": "import", "model_id": "import"}),
        )
        .unwrap(),
        setup: Vec::new(),
        renderer_version: 0,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: Some(5),
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: Some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
    }))
}

pub(super) fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

pub(super) fn receipt() -> ImportReceipt {
    ImportReceipt {
        import_id: "archive-import".into(),
        digest: "d".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: ROWS,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    }
}

pub(super) fn result(id: &str, output: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_result", "tool_call_id": id,
        "output": {"kind": "text", "text": output}, "is_error": false
    }))
    .unwrap()
}

fn image(bytes: &[u8]) -> MediaRef {
    serde_json::from_value(serde_json::json!({
        "kind": "image", "mime": "image/png", "byte_size": bytes.len(),
        "sha256": hex(&Sha256::digest(bytes)), "width": 1, "height": 1,
    }))
    .unwrap()
}

/// How many rows one import holds.
pub(super) const ROWS: u64 = 4;

/// The last part number before the row at `ordinal`: ten a row, more than any row here takes.
pub(super) fn tag_base(ordinal: u64) -> u64 {
    100 + 10 * ((ordinal - 1) % 900)
}

/// One import: a picture, a tool call, its large result, and an answer. `messages` and `ids`
/// are what a read has to give back, kept from the source, never read from the store.
#[derive(Clone)]
pub(super) struct Import {
    pub(super) records: Vec<Record>,
    pub(super) media: Vec<NewInputMedia>,
    pub(super) ids: Vec<(String, u64)>,
    pub(super) messages: Vec<Message>,
}

pub(super) fn import(label: &str, first: u64) -> Import {
    let picture = format!("{label} picture").into_bytes();
    let messages = vec![
        Message::new(
            Role::User,
            vec![text(label), ContentBlock::Media(image(&picture))],
        ),
        Message::new(Role::Assistant, vec![text("calls"), call("c1")]),
        Message::new(Role::Tool, vec![result("c1", &"x".repeat(20 * 1024))]),
        Message::new(Role::Assistant, vec![text(&format!("{label} done"))]),
    ];
    let mut records = vec![start(label)];
    let mut ids = Vec::new();
    for (at, message) in messages.iter().enumerate() {
        let ordinal = first + at as u64;
        let mid = format!("{label}-{at}");
        records.push(Record::Input(Input {
            run_id: label.into(),
            placement: Placement::Imported,
            message: std::sync::Arc::new(message.clone()),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        }));
        let facts = facts(ordinal, mid.clone(), tag_base(ordinal), None);
        let Record::EntryFacts(mut facts) = facts else {
            unreachable!()
        };
        std::sync::Arc::make_mut(&mut facts).native = false;
        records.push(Record::EntryFacts(facts));
        ids.push((mid, ordinal));
    }
    records.push(end(label));
    Import {
        records,
        media: vec![NewInputMedia {
            record: 1,
            message: 0,
            block: 1,
            part: None,
            bytes: picture,
        }],
        ids,
        messages,
    }
}

impl Import {
    /// The facts of the import's row `at`.
    pub(super) fn facts(&mut self, at: usize) -> &mut crate::record::EntryFacts {
        match &mut self.records[2 + 2 * at] {
            Record::EntryFacts(facts) => std::sync::Arc::make_mut(facts),
            other => panic!("expected facts, not {other:?}"),
        }
    }
}

/// [`import`], whose first message holds two sends of one app. The message's own ids are those of
/// the first.
pub(super) fn joined(label: &str, first: u64) -> Import {
    let mut import = import(label, first);
    // The result is a short one, so that all four messages are sealed in one block.
    let changes = [
        (0, text("first words\n\nsecond words")),
        (2, result("c1", "short")),
    ];
    for (at, content) in changes {
        let Record::Input(input) = &mut import.records[1 + 2 * at] else {
            panic!("each message of an import is followed by its facts");
        };
        let message = std::sync::Arc::make_mut(&mut input.message);
        message.content[0] = content;
        import.messages[at] = message.clone();
    }
    let facts = import.facts(0);
    facts.sender = Some("app".into());
    facts.client_message_id = Some("app-1".into());
    let display = serde_json::json!({"joined_sends": [
        {"part": 0, "start": 0, "end": 11, "sender": "app", "client_message_id": "app-1"},
        {"part": 0, "start": 13, "end": 25, "sender": "app", "client_message_id": "app-2"},
    ]});
    facts.imported_display = Some(Box::new(broca_protocol::json::Json::from_value(&display)));
    import
}

/// Appends `import` with `ids` as the session's id map.
pub(super) async fn write(
    session: &mut Session<&MemoryBackend>,
    import: &Import,
    ids: Vec<(String, u64)>,
) -> Result<(), SessionError> {
    session
        .append_import(&import.records, import.media.clone(), ids, &receipt())
        .await
        .map(|_| ())
}

pub(super) fn ids(imports: &[&Import]) -> Vec<(String, u64)> {
    imports
        .iter()
        .flat_map(|import| import.ids.iter().cloned())
        .collect()
}

/// The session holds exactly the rows of `imports`, by number, by id, and in the pinned sealed
/// reader as far as they are sealed.
pub(super) async fn reads(session: &Session<&MemoryBackend>, cipher: Cipher, imports: &[&Import]) {
    let expected: Vec<(&(String, u64), &Message)> = imports
        .iter()
        .flat_map(|import| import.ids.iter().zip(&import.messages))
        .collect();
    let mut paged = Vec::new();
    let mut from = 0;
    loop {
        let page = session.entries(from, 3).await.unwrap();
        let Some(last) = page.last() else { break };
        from = last.ordinal + 1;
        paged.extend(page);
    }
    assert_eq!(paged.len(), expected.len());
    for (entry, ((mid, ordinal), message)) in paged.iter().zip(&expected) {
        assert_eq!(entry.ordinal, *ordinal);
        assert_eq!(*entry.message, **message, "{mid}");
        assert_eq!(entry.state.facts.as_ref().unwrap().mid, *mid);
        assert_eq!(session.find_message(mid).await.unwrap(), Some(*ordinal));
        let by_id = session.entry_by_mid(mid).await.unwrap().unwrap();
        assert_eq!(by_id, *entry, "{mid}");
        let message = session.message(*ordinal).await.unwrap();
        assert_eq!(message.as_ref(), Some(&entry.message));
    }
    let mids: Vec<String> = expected.iter().map(|((mid, _), _)| mid.clone()).collect();
    assert_eq!(session.entries_by_mid(&mids).await.unwrap(), paged);

    let rules = session.sealed_conversation();
    let window = session.conversation.window_start();
    let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
    let sealed = pinned.sealed_entries(rules, window, 0, 1_000).await;
    paged.retain(|entry| entry.ordinal < window);
    assert_eq!(sealed.unwrap(), paged);
}

/// Two imports in a row, with and without a seal and a cold reopen between them, for a session
/// that starts at 1 and one that starts at 901. The second import's map names both.
fn imports_continue_the_count_and_keep_every_id_across_seals(cipher: Cipher) {
    block_on(async {
        for (first_ordinal, tag_before) in [(1, 0), (901, 40)] {
            for seal_between in [true, false] {
                let session_start = SessionStart {
                    first_ordinal,
                    tag_before,
                };
                let backend = MemoryBackend::default();
                let mut session = try_create(&backend, cipher, session_start).await.unwrap();
                let one = import("one", first_ordinal);
                let two = import("two", first_ordinal + ROWS);
                write(&mut session, &one, ids(&[&one])).await.unwrap();
                reads(&session, cipher, &[&one]).await;
                if seal_between {
                    session.seal_import_end(1).await.unwrap();
                    reads(&session, cipher, &[&one]).await;
                    session.close().await.unwrap();
                    session = load(&backend, cipher).await.unwrap();
                }
                write(&mut session, &two, ids(&[&one, &two])).await.unwrap();
                reads(&session, cipher, &[&one, &two]).await;
                session.seal_import_end(2).await.unwrap();
                reads(&session, cipher, &[&one, &two]).await;
                session.close().await.unwrap();

                let session = load(&backend, cipher).await.unwrap();
                assert_eq!(session.session_start(), Some(session_start));
                assert_eq!(
                    session.conversation.window_start(),
                    first_ordinal + 2 * ROWS
                );
                reads(&session, cipher, &[&one, &two]).await;
            }
        }
    });
}

/// `write` refuses with `reason`, and the store and the writer are as they were.
pub(super) async fn refused(
    session: &mut Session<&MemoryBackend>,
    import: &Import,
    ids: Vec<(String, u64)>,
    reason: &str,
) {
    let before = snapshot(session.backend()).await;
    let at = (session.next_seq(), session.conversation.placed);
    match write(session, import, ids).await {
        Err(SessionError::Fold(message)) => {
            assert!(
                message.starts_with("the import can't be added to this archive")
                    && message.contains(reason),
                "{message:?} instead of {reason:?}"
            );
        }
        other => panic!("{other:?} instead of {reason:?}"),
    }
    assert_eq!(snapshot(session.backend()).await, before, "{reason}");
    assert_eq!((session.next_seq(), session.conversation.placed), at);
    assert!(!session.poisoned());
}

/// A read's upper bound is exclusive, so `u64::MAX - 1` is the last ordinal a row can have. An
/// import whose last row would pass it is refused whole, on an empty session and after a seal.
fn the_last_ordinal_is_accepted_and_the_one_after_it_refused(cipher: Cipher) {
    const PAST: &str = "past 18446744073709551614, the highest ordinal";
    block_on(async {
        let backend = MemoryBackend::default();
        let session_start = SessionStart {
            first_ordinal: u64::MAX - ROWS,
            tag_before: 0,
        };
        let mut session = try_create(&backend, cipher, session_start).await.unwrap();
        let one = import("one", u64::MAX - ROWS);
        assert_eq!(one.ids.last().unwrap().1, u64::MAX - 1);
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        reads(&session, cipher, &[&one]).await;
        session.seal_import_end(1).await.unwrap();
        reads(&session, cipher, &[&one]).await;
        let two = import("two", 1);
        refused(&mut session, &two, ids(&[&one, &two]), PAST).await;
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        reads(&session, cipher, &[&one]).await;
        assert_eq!(session.find_message("two-0").await.unwrap(), None);

        let backend = MemoryBackend::default();
        let session_start = SessionStart {
            first_ordinal: u64::MAX - ROWS + 1,
            tag_before: 0,
        };
        let mut session = try_create(&backend, cipher, session_start).await.unwrap();
        // The rows' own numbers stop one short of what they would need, so only the count
        // can catch the last row.
        let mut one = import("one", u64::MAX - ROWS);
        for at in 0..ROWS as usize {
            one.facts(at).ordinal = one.ids[at].1.saturating_add(1);
        }
        refused(&mut session, &one, ids(&[&one]), PAST).await;
        for session in [session, load(&backend, cipher).await.unwrap()] {
            reads(&session, cipher, &[]).await;
            assert_eq!(session.find_message("one-0").await.unwrap(), None);
        }
    });
}

/// A change to a valid second import and to the id map it would store, and why it's refused.
type Refusal = (
    &'static str,
    fn(&mut Import, &mut Vec<(String, u64)>),
    &'static str,
);

/// The place of `mid` in the map.
fn named<'a>(ids: &'a mut [(String, u64)], mid: &str) -> &'a mut (String, u64) {
    ids.iter_mut().find(|(named, _)| named == mid).unwrap()
}

/// The first import holds 901 to 904 and the second 905 to 908.
const REFUSALS: [Refusal; 21] = [
    (
        "a source id shaped like a position, on its row and in the map",
        |two, ids| {
            two.facts(1).mid = "m905".into();
            named(ids, "two-1").0 = "m905".into();
        },
        "the id m905 has a form reserved",
    ),
    (
        "a source id shaped like a minted one",
        |two, ids| {
            two.facts(1).mid = "g0123456789abcdef.7".into();
            named(ids, "two-1").0 = "g0123456789abcdef.7".into();
        },
        "the id g0123456789abcdef.7 has a form reserved",
    ),
    (
        "a reserved id only in the map",
        |_, ids| ids.push(("mfeed.3".into(), 905)),
        "the id mfeed.3 has a form reserved",
    ),
    (
        "a reserved id only on a row",
        |two, _| two.facts(3).mid = "m907".into(),
        "the id m907 has a form reserved",
    ),
    (
        "a map without a new row's id",
        |_, ids| ids.retain(|(mid, _)| mid != "two-2"),
        "doesn't give two-2 its message 907",
    ),
    (
        "a map with another spelling of a new row's id",
        |_, ids| named(ids, "two-2").0 = "Two-2".into(),
        "doesn't give two-2 its message 907",
    ),
    (
        "a map with a new row's id at another new row",
        |_, ids| named(ids, "two-2").1 = 906,
        "doesn't give two-2 its message 907",
    ),
    (
        "a map that drops an earlier id",
        |_, ids| ids.retain(|(mid, _)| mid != "one-1"),
        "the id map drops one-1",
    ),
    (
        "a map that drops every earlier id",
        |two, ids| *ids = two.ids.clone(),
        "the id map drops one-0",
    ),
    (
        "a map that moves an earlier id to another row",
        |_, ids| named(ids, "one-1").1 = 903,
        "the id map moves one-1 from message 902 to 903",
    ),
    (
        "a new row that takes an earlier row's id",
        |two, ids| {
            two.facts(0).mid = "one-3".into();
            ids.retain(|(mid, _)| mid != "one-3" && mid != "two-0");
            ids.push(("one-3".into(), 905));
        },
        "the id map moves one-3 from message 904 to 905",
    ),
    (
        "a map that names a message after the last row",
        |_, ids| ids.push(("later".into(), 909)),
        "gives later message 909, which no row holds",
    ),
    (
        "a map that names a message before the first row",
        |_, ids| ids.push(("before".into(), 900)),
        "gives before message 900, which no row holds",
    ),
    (
        "a map that names message 0",
        |_, ids| ids.push(("zero".into(), 0)),
        "gives zero message 0, which no row holds",
    ),
    (
        "a map that names an id twice",
        |_, ids| ids.push(("two-0".into(), 905)),
        "the id map names two-0 twice",
    ),
    (
        "facts for another message",
        |two, _| two.facts(0).ordinal = 1,
        "facts for message 1 don't follow its row",
    ),
    (
        "a first row below the numbers of the import before it",
        |two, _| two.facts(0).tag_base = 130,
        "message 905: tag_base 130 is below 131, a part number given before it",
    ),
    (
        "a later row below the numbers of the row before it",
        |two, _| two.facts(1).tag_base = 140,
        "message 906: tag_base 140 is below 141, a part number given before it",
    ),
    (
        "a row that starts over in the runner's numbering",
        |two, _| {
            two.facts(0).runner_tag_base = Some(7);
            two.facts(2).runner_tag_base = Some(6);
        },
        "message 907: its runner checkpoint 6 is below 7, reached before it",
    ),
    (
        "a run start without a compaction plan version",
        |two, _| {
            let Record::RunStart(start) = &mut two.records[0] else {
                panic!("an import begins with its run start");
            };
            start.compaction_plan_version = None;
        },
        "names no compaction plan version",
    ),
    (
        "a row without facts",
        |two, _| {
            two.records.remove(4);
        },
        "message 906 has no entry facts",
    ),
];

/// Each refusal, with the first import still open and with it sealed. The second import carries
/// a picture, so a refusal that came after its media was stored would show. The first import
/// reads back afterwards, also cold, and the second as it should have been is accepted.
fn an_import_that_breaks_a_rule_is_refused_with_nothing_written(cipher: Cipher) {
    block_on(async {
        for sealed in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = try_create(&backend, cipher, super::START).await.unwrap();
            let one = import("one", 901);
            let two = import("two", 905);
            write(&mut session, &one, ids(&[&one])).await.unwrap();
            if sealed {
                session.seal_import_end(1).await.unwrap();
            }
            for (name, change, reason) in REFUSALS {
                println!("{name}, sealed {sealed}");
                let mut changed = two.clone();
                let mut map = ids(&[&one, &two]);
                change(&mut changed, &mut map);
                refused(&mut session, &changed, map, reason).await;
                reads(&session, cipher, &[&one]).await;
                assert_eq!(session.find_message("two-0").await.unwrap(), None);
            }
            let mut unstarted = two.clone();
            unstarted.records.remove(0);
            unstarted.media[0].record = 0;
            let reason = "doesn't start with its seeded run start";
            refused(&mut session, &unstarted, ids(&[&one, &two]), reason).await;
            session.close().await.unwrap();

            // The map now has to be read back before the next import can be checked against it.
            let mut session = load(&backend, cipher).await.unwrap();
            refused(&mut session, &two, ids(&[&two]), "the id map drops one-0").await;
            reads(&session, cipher, &[&one]).await;
            write(&mut session, &two, ids(&[&one, &two])).await.unwrap();
            session.seal_import_end(2).await.unwrap();
            reads(&session, cipher, &[&one, &two]).await;
        }
    });
}

/// A native call that still runs holds the next ordinal without having placed it, so an import
/// can't tell where its rows go.
fn an_import_waits_for_an_open_tool_turn(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, super::START).await.unwrap();
        let turn = [super::assistant(vec![call("c0")])];
        session.append(&turn, true).await.unwrap();
        let one = import("one", 901);
        refused(&mut session, &one, ids(&[&one]), "a tool turn is open").await;
    });
}

/// The rules above belong to archives: a session from [`Session::create`] still writes an
/// import whose map drops an earlier id, holds a reserved one and names a message nothing holds.
fn a_session_from_another_constructor_takes_what_an_archive_refuses(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), true)
            .await
            .unwrap();
        let one = import("one", 1);
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        let mut two = import("two", 1 + ROWS);
        two.facts(1).mid = "m5".into();
        let map = vec![("two-0".to_owned(), 5), ("m900".to_owned(), 77)];
        write(&mut session, &two, map).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        assert_eq!(session.find_message("one-0").await.unwrap(), None);
        assert_eq!(session.find_message("two-0").await.unwrap(), Some(5));
        assert_eq!(session.find_message("m5").await.unwrap(), Some(6));
        assert_eq!(session.conversation.placed, 2 * ROWS);
    });
}
