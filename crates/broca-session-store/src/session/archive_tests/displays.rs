//! The display facts an imported row carries (`EntryFacts::imported_display`): which rows of
//! which session may have them, what is checked before they are stored and again at the seal,
//! and that every read gives them back as they were stored.

use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::ids::ToolCallId;
use broca_protocol::json::Json;
use futures::executor::block_on;
use serde_json::{json, Value};

use super::imports::{end, ids, import, receipt, refused, result, start, tag_base, write, Import};
use super::{addr, call, deployment, input, load, pin, snapshot, text, triple, try_create, START};
use crate::backend::{MemoryBackend, SessionBackend as _};
use crate::imported_display::{Member, MAX_BYTES};
use crate::keys::Cipher;
use crate::record::{
    CallFacts, EntryFacts, Placement, Record, RideNotice, Stream, TurnFacts, Unanswered,
};
use crate::session::{
    AppendSource, Carry, Recovery, RevertRefusal, Reverted, Session, SessionError, StoredLedger,
    GRACE_MS,
};

cipher_tests!(
    every_member_reads_back_unchanged_before_and_after_the_seal,
    a_log_with_displays_is_replayed_and_recovered,
    a_display_is_checked_with_its_own_rows_facts,
    only_a_prepared_import_of_an_archive_stores_a_display,
    a_chat_that_goes_on_seals_the_displays_it_came_with,
    a_chat_that_goes_on_is_reverted_after_the_rows_it_came_with,
    the_seal_checks_stored_displays_again,
);

type Archive<'a> = Session<&'a MemoryBackend>;

/// What a test changes in a valid import.
type Change = fn(&mut Import);

fn json(value: Value) -> Option<Box<Json>> {
    Some(Box::new(Json::from_value(&value)))
}

fn call_facts(id: &str, unanswered: Option<Unanswered>) -> CallFacts {
    CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: format!("key-{id}"),
        schema_pin: None,
        carrier: None,
        dispatched_to: None,
        dispatched_at_ms: None,
        finished_at_ms: None,
        unanswered,
        tool_route: None,
        display_fact: None,
    }
}

fn notice() -> RideNotice {
    RideNotice {
        part: 0,
        send_id: "send".into(),
        sender: "someone".into(),
        call_key: "key-answered".into(),
        text: "a reminder".into(),
        speaks_for: None,
        named_speaker: None,
    }
}

/// Four rows whose display facts use every member between them: a person's row with a picture,
/// a reply with a call answered on the row and one cut off, with thinking that was only shown beside
/// it, the runner's own row, and a row
/// whose numbers are unknown. Returns the import and each row's display facts, as written.
fn displayed(label: &str, first: u64) -> (Import, Vec<Value>) {
    let mut import = import(label, first);
    let picture = import.messages[0].content[1].clone();
    let messages = [
        Message::new(Role::User, vec![text("<w>words</w>"), picture]),
        Message::new(
            Role::Assistant,
            vec![
                text("One moment."),
                call("answered"),
                result("answered", "7"),
                call("lost"),
                ContentBlock::Reasoning {
                    text: "Where is it?".into(),
                    signature: None,
                },
            ],
        ),
        Message::new(Role::User, vec![text("stopped"), text("by the runner")]),
        Message::new(Role::Assistant, vec![text("done")]),
    ];
    let displays = vec![
        json!({
            "completed_at": 1_700_000_000_000u64,
            "part_keys": ["0", "1"],
            "part_numbers": [tag_base(first) + 1, null],
            "host_frames": [{"part": 0, "code": "mid_turn", "head_bytes": 3, "tail_bytes": 4}],
            "file_names": [{"part": 1, "name": "é picture.png"}],
        }),
        json!({
            "run": {"run_id": "source-run", "episode": "2", "final": true},
            "live_id": "live-2",
            "model_fallback": {"requested": "acme/one", "answered": "acme/two",
                "by": "provider", "cause": "round", "category": "busy"},
            "part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 4},
                {"part": "3", "order": 9}, {"part": "4", "order": 10}],
            "host_parts": [{"part": "0", "host_code": "server_fallback"}],
            "omitted": [3, 0],
            "left_out": [4],
            "notice_modes": [null, "turn_system"],
            "tools": [
                {"part": 1, "name": "lookup", "provider_executed": true},
                {"part": 2, "output_format": "json"},
                {"part": 3, "indeterminate": true, "unanswered": "gone_quiet"},
            ],
        }),
        json!({
            "runner_entry": {"code": "host_stopped"},
            "listed": false,
            "joined_sends": [{"part": 0, "start": 0, "end": 7, "sender": "someone"},
                {"part": 1, "start": 3, "end": 13, "sender": "somebody else"}],
        }),
        json!({"numbers_unknown": true}),
    ];
    let mut rows = 0;
    import.records = std::mem::take(&mut import.records)
        .into_iter()
        .flat_map(|mut record| {
            let mut turn = None;
            match &mut record {
                Record::Input(input) => input.message = Arc::new(messages[rows].clone()),
                Record::EntryFacts(facts) => {
                    let facts = Arc::make_mut(facts);
                    facts.imported_display = json(displays[rows].clone());
                    if rows == 2 {
                        facts.sender = Some("someone".into());
                    }
                    if rows == 1 {
                        facts.notices = vec![notice(), notice()];
                        turn = Some(Record::TurnFacts(Arc::new(TurnFacts {
                            ordinal: facts.ordinal,
                            calls: vec![
                                call_facts("answered", None),
                                call_facts("lost", Some(Unanswered::Interrupted)),
                            ],
                        })));
                    }
                    rows += 1;
                }
                _ => {}
            }
            [Some(record), turn].into_iter().flatten()
        })
        .collect();
    import.messages = messages.into();
    (import, displays)
}

/// The facts of the import's row `at`.
fn row_facts(import: &mut Import, at: usize) -> &mut EntryFacts {
    let facts = import.records.iter_mut().filter_map(|record| match record {
        Record::EntryFacts(facts) => Some(Arc::make_mut(facts)),
        _ => None,
    });
    facts.into_iter().nth(at).unwrap()
}

/// Every library read of a row gives the display facts, the message and the notices as the
/// source wrote them.
async fn reads(session: &Archive<'_>, cipher: Cipher, rows: &[(&Import, &[Value])]) {
    let mut expected = Vec::new();
    for (import, displays) in rows {
        for (((mid, ordinal), message), display) in
            import.ids.iter().zip(&import.messages).zip(*displays)
        {
            expected.push((*ordinal, mid.as_str(), message, display));
        }
    }
    let all = session.entries(0, 100).await.unwrap();
    assert_eq!(all.len(), expected.len());
    for (entry, (ordinal, mid, message, display)) in all.iter().zip(&expected) {
        assert_eq!((entry.ordinal, &*entry.message), (*ordinal, *message));
        let facts = entry.state.facts.as_ref().unwrap();
        assert_eq!(facts.mid, *mid);
        let stored = facts.imported_display.as_ref().unwrap();
        assert_eq!(stored.parse(), **display, "{mid}");
        assert_eq!(**stored, Json::from_value(display), "{mid}");
        let one = session.entries(*ordinal, 1).await.unwrap();
        assert_eq!(one, std::slice::from_ref(entry));
        let found = session.entry_by_mid(mid).await.unwrap();
        assert_eq!(found.as_ref(), Some(entry));
        let message = session.message(*ordinal).await.unwrap();
        assert_eq!(message.as_ref(), Some(&entry.message));
    }
    let window = session.conversation.window_start();
    let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
    let rules = session.sealed_conversation();
    let sealed = pinned.sealed_entries(rules, window, 0, 100).await.unwrap();
    let below: Vec<_> = all.into_iter().filter(|e| e.ordinal < window).collect();
    assert_eq!(sealed, below);
}

fn every_member_reads_back_unchanged_before_and_after_the_seal(cipher: Cipher) {
    let ((one, first), (two, second)) = (displayed("one", 901), displayed("two", 905));
    let used: Vec<&String> = first
        .iter()
        .flat_map(|display| display.as_object().unwrap().keys())
        .collect();
    for member in Member::ALL {
        assert!(
            used.iter().any(|name| *name == member.as_str()),
            "{member:?}"
        );
    }
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        reads(&session, cipher, &[(&one, &first)]).await;
        session.seal_import_end(1).await.unwrap();
        reads(&session, cipher, &[(&one, &first)]).await;
        write(&mut session, &two, ids(&[&one, &two])).await.unwrap();
        let both = [(&one, &first[..]), (&two, &second[..])];
        reads(&session, cipher, &both).await;
        let view = Session::view(&backend, addr(), &triple(), &deployment(cipher)).await;
        reads(&view.unwrap(), cipher, &both).await;
        session.seal_import_end(2).await.unwrap();
        session.collect(GRACE_MS + 3).await.unwrap();
        reads(&session, cipher, &both).await;
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        assert!(session.conversation.messages.is_empty());
        reads(&session, cipher, &both).await;
    });
}

/// Folds of the stored records other than a load: a replay from a log's start, one of the pinned
/// ledger, the media history, and a recovery that rebuilds the open log's lost checkpoint.
fn a_log_with_displays_is_replayed_and_recovered(cipher: Cipher) {
    async fn replays(session: &Archive<'_>, last_row: u64) {
        let stored = session.stored_records(session.backend());
        let last = session.next_seq() - 1;
        let log = stored.from_log_holding(1, last).await.unwrap();
        let mut conversation = log.checkpoint.conversation;
        for (_, record) in &log.records {
            if record.stream() == Stream::Transcript {
                conversation.apply(record).unwrap();
            }
        }
        assert_eq!(conversation.placed, last_row);
        session.media_history(last).await.unwrap();
    }

    let (one, displays) = displayed("one", 901);
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        replays(&session, 904).await;
        let deployment = deployment(cipher);
        let ledger = StoredLedger::open_replayed(&backend, addr(), &triple(), &deployment).await;
        assert!(ledger.unwrap().is_some());
        session.close().await.unwrap();
        // Opening a writer links the ledger to the records before it, so the recovery can prove
        // that only the checkpoint was lost.
        load(&backend, cipher).await.unwrap().close().await.unwrap();

        let log = backend.log_names(&addr())[0];
        let len = backend.log_end(&addr(), &log).await.unwrap();
        let mut bytes = backend.read_log(&addr(), &log, 0..len).await.unwrap();
        bytes[60] ^= 0x40;
        backend.set_log(&addr(), &log, bytes);
        let recovered = Session::recover(&backend, addr(), &triple(), &deployment, 1).await;
        assert!(matches!(recovered.unwrap(), Recovery::Recovered(_)));
        let session = load(&backend, cipher).await.unwrap();
        reads(&session, cipher, &[(&one, &displays)]).await;
        drop(session);

        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        replays(&session, 904).await;
    });
}

/// What the check of the value itself refuses is refused before anything is stored, with the
/// row's number and the check's own words, which quote nothing of the value.
fn a_display_is_checked_with_its_own_rows_facts(cipher: Cipher) {
    let cases: [(Change, &str); 7] = [
        (
            |one| row_facts(one, 0).imported_display = json(json!({"private words": 1})),
            "message 901: imported_display: a member isn't in the list",
        ),
        (
            |one| {
                let long = json!({"run": {"run_id": "x".repeat(MAX_BYTES), "episode": "1",
                    "final": true}});
                row_facts(one, 2).imported_display = json(long);
            },
            "message 903: imported_display: longer than 1 MiB",
        ),
        (
            // The next row has a call, a notice and as many blocks as this needs.
            |one| row_facts(one, 0).imported_display = json(json!({"omitted": [3]})),
            "message 901: imported_display.omitted at block 3: the message has no such block",
        ),
        (
            |one| drop(row_facts(one, 1).notices.pop()),
            "message 902: imported_display.notice_modes: not one item for each block",
        ),
        (
            |one| {
                for record in &mut one.records {
                    if let Record::TurnFacts(turn) = record {
                        Arc::make_mut(turn).calls[1].unanswered = Some(Unanswered::Denied);
                    }
                }
            },
            "message 902: imported_display.tools.indeterminate at block 3: contradicts another",
        ),
        (
            // The number the row before this one ends with.
            |one| row_facts(one, 2).imported_display = json(json!({"part_numbers": [120, null]})),
            "message 903, block 0: part number 120 is not above the message's base 120",
        ),
        (
            |one| row_facts(one, 3).imported_display = json(json!({"numbers_unknown": "words"})),
            "message 904: imported_display.numbers_unknown: a value the member doesn't take",
        ),
    ];
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        for (change, reason) in cases {
            let (mut one, _) = displayed("one", 901);
            change(&mut one);
            refused(&mut session, &one, ids(&[&one]), reason).await;
            let error = write(&mut session, &one, ids(&[&one])).await;
            let Err(SessionError::Fold(message)) = error else {
                panic!("{error:?}");
            };
            assert!(!message.contains("words"), "{message}");
        }
        let (one, displays) = displayed("one", 901);
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        reads(&session, cipher, &[(&one, &displays)]).await;
    });
}

/// Every other write of a valid display is refused with nothing written: by any session but an
/// archive, by any append but a prepared import's, and on any row that isn't an imported one.
fn only_a_prepared_import_of_an_archive_stores_a_display(cipher: Cipher) {
    fn unsupported<T>(result: Result<T, SessionError>) {
        assert!(matches!(
            result,
            Err(SessionError::UnsupportedImportedDisplay)
        ));
    }

    /// No append takes the display, whether its row is an imported one or a person's.
    async fn appends_refuse(session: &mut Archive<'_>, one: &Import) {
        let before = snapshot(session.backend()).await;
        let mut person = vec![input(one.messages[0].content.clone())];
        person.push(one.records[2].clone());
        for records in [&one.records, &one.records[1..3].to_vec(), &person] {
            unsupported(session.append(records, true).await);
            unsupported(session.append_feed(records, true).await);
            let mut media = one.media.clone();
            media[0].record = usize::from(records.len() > 2);
            unsupported(session.append_input_media(records, media, true).await);
        }
        assert_eq!(snapshot(session.backend()).await, before);
        assert!(!session.poisoned());
    }

    async fn prepare_refuses(session: &mut Archive<'_>, one: &Import) {
        let before = snapshot(session.backend()).await;
        unsupported(write(session, one, ids(&[one])).await);
        assert_eq!(snapshot(session.backend()).await, before);
        assert!(!session.poisoned());
    }

    block_on(async {
        let backend = MemoryBackend::default();
        let deployment = deployment(cipher);
        let session = Session::create(&backend, addr(), triple(), &deployment, true).await;
        let mut session = session.unwrap();
        let (one, _) = displayed("one", 1);
        appends_refuse(&mut session, &one).await;
        prepare_refuses(&mut session, &one).await;

        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (one, _) = displayed("one", 901);
        appends_refuse(&mut session, &one).await;

        let changes: [(Change, &str); 6] = [
            (
                |one| row_facts(one, 0).native = true,
                "imported row 901: entry facts mark the row as native",
            ),
            (
                |one| row_facts(one, 0).run_id = Some("one".into()),
                "imported row 901: entry facts name an owning run",
            ),
            (
                |one| {
                    let Record::Input(input) = &mut one.records[1] else {
                        panic!("the first row follows the run start");
                    };
                    input.placement = Placement::RunInput;
                },
                "isn't the group's imported row",
            ),
            (
                |one| {
                    let Record::RunStart(start) = &mut one.records[0] else {
                        panic!("an import begins with its run start");
                    };
                    start.seeded = None;
                },
                "doesn't start with its seeded run start",
            ),
            (
                |one| {
                    // The row's facts after the group's end.
                    let facts = one.records.remove(2);
                    one.records.push(facts);
                },
                "message 901 has no entry facts",
            ),
            (
                |one| drop(one.records.pop()),
                "the last imported group has no end",
            ),
        ];
        for (change, reason) in changes {
            let (mut one, _) = displayed("one", 901);
            change(&mut one);
            refused(&mut session, &one, ids(&[&one]), reason).await;
        }

        // A head with only the start or only the feature can't be opened, so change the open one.
        let whole = session.head.clone();
        session.head.features.clear();
        prepare_refuses(&mut session, &one).await;
        session.head = whole.clone();
        session.head.start = None;
        prepare_refuses(&mut session, &one).await;
        session.head = whole;
        write(&mut session, &one, ids(&[&one])).await.unwrap();

        // The rows are stored now. Only the seal that checks them may move them.
        let before = snapshot(&backend).await;
        let carry = Carry::default();
        unsupported(session.seal(None, 1).await);
        unsupported(session.seal_at_entry(903, &carry, 1).await);
        unsupported(session.cold(u64::MAX, 0, &carry).await);
        assert_eq!(snapshot(&backend).await, before);
        session.seal_import_end(1).await.unwrap();
    });
}

/// The replacement of an empty session in which a chat goes on with the rows of `one`, naming a
/// part before them when it has `earlier` messages.
async fn goes_on<'a>(
    backend: &'a MemoryBackend,
    cipher: Cipher,
    one: &Import,
    earlier: bool,
) -> Archive<'a> {
    use crate::head::{EarlierPart, SessionBeginning};
    use crate::session::{PartRef, PartThrough};
    let live = MemoryBackend::default();
    let session = Session::create(&live, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    let part = EarlierPart {
        store: "other".into(),
        part: PartRef {
            locator: "p1.a.b".into(),
            incarnation: "c".into(),
            position: "s1.1".into(),
            first: 1,
            tag_before: 0,
            through: PartThrough {
                ordinal: START.first_ordinal - 1,
                mid: "before".into(),
                tag_checkpoint: START.tag_before,
            },
        },
    };
    let beginning = SessionBeginning {
        start: START,
        earlier: earlier.then_some(part).into_iter().collect(),
    };
    let staged = session.stage_replacement(backend, 7, Some(beginning)).await;
    let mut staged = staged.unwrap();
    write(&mut staged, one, ids(&[one])).await.unwrap();
    staged.close().await.unwrap();
    load(backend, cipher).await.unwrap()
}

/// A chat that came from another runner seals its messages like any other once a cut leaves them
/// behind, and every reader still gets their display facts. Naming earlier parts, a freeze and a
/// run of its own each tell its session from an archive.
fn a_chat_that_goes_on_seals_the_displays_it_came_with(cipher: Cipher) {
    use crate::record::HarnessFrozen;
    block_on(async {
        let (one, displays) = displayed("one", 901);
        let rows: &[(&Import, &[Value])] = &[(&one, &displays)];
        let frozen = Record::HarnessFrozen(HarnessFrozen {
            move_id: "move".into(),
            request_key: "freeze".into(),
        });
        let Record::RunStart(mut ran) = start("own") else {
            unreachable!("`start` builds a run's start");
        };
        ran.seeded = None;
        let ran = vec![Record::RunStart(ran), end("own")];
        for (earlier, own) in [(true, vec![]), (false, vec![frozen]), (false, ran)] {
            let backend = MemoryBackend::default();
            let mut session = goes_on(&backend, cipher, &one, earlier).await;
            if !own.is_empty() {
                session.append(&own, true).await.unwrap();
            }
            let sealed = session.seal_at_entry(903, &Carry::default(), 1).await;
            assert!(sealed.unwrap().is_some());
            assert_eq!(session.conversation.window_start(), 903);
            reads(&session, cipher, rows).await;
            session.seal(None, 2).await.unwrap();
            session.close().await.unwrap();
            reads(&load(&backend, cipher).await.unwrap(), cipher, rows).await;
        }
    });
}

/// An undo names a message of the chat's own runs. One that names a row the chat came with is
/// refused as such, also before anything ran, and one that is carried out keeps those rows.
fn a_chat_that_goes_on_is_reverted_after_the_rows_it_came_with(cipher: Cipher) {
    fn asks(run: &str, ordinal: u64, mid: String) -> Vec<Record> {
        let Record::RunStart(mut begun) = start(run) else {
            unreachable!("`start` builds a run's start");
        };
        begun.seeded = None;
        begun.send_id = Some(format!("send-{run}"));
        let mut asked = input(vec![text(run)]);
        if let Record::Input(asked) = &mut asked {
            asked.run_id = run.into();
        }
        let facts = super::facts(ordinal, mid, START.tag_before + 1_000, None);
        vec![Record::RunStart(begun), asked, facts]
    }
    block_on(async {
        let (one, displays) = displayed("one", 901);
        for earlier in [true, false] {
            let backend = MemoryBackend::default();
            let mut session = goes_on(&backend, cipher, &one, earlier).await;
            let high = Some(START.tag_before + 1_000);
            let resend = asks("again", 0, String::new());
            let refused = session.revert(&one.ids[2].0, resend, high, 1).await;
            assert!(
                matches!(
                    refused,
                    Err(SessionError::RevertRefused(RevertRefusal::NotRunInput))
                ),
                "{refused:?}"
            );

            let mid = session.message_id(2);
            let mut own = asks("own", 905, mid.clone());
            own.push(end("own"));
            session.append(&own, true).await.unwrap();
            let resend = asks("again", 0, String::new());
            let reverted = session.revert(&mid, resend, high, 1).await;
            assert!(
                matches!(reverted, Ok(Reverted::Applied { ordinal: 905, .. })),
                "{reverted:?}"
            );
            let entries = session.entries(0, 100).await.unwrap();
            assert_eq!(entries.len(), 5);
            for (entry, display) in entries.iter().zip(&displays) {
                let facts = entry.state.facts.as_ref().unwrap();
                assert_eq!(facts.imported_display.as_ref().unwrap().parse(), *display);
            }
        }
    });
}

/// Values planted past the import's check, as damage or another writer could leave them.
fn the_seal_checks_stored_displays_again(cipher: Cipher) {
    /// The import as [`Session::prepare_import`] leaves it, its last row changed by `change`,
    /// appended without its checks to an archive that has the import's objects.
    async fn plant(
        session: &mut Archive<'_>,
        change: impl FnOnce(&mut EntryFacts),
    ) -> Result<u64, SessionError> {
        let (one, _) = displayed("one", 901);
        let prepared = session
            .prepare_import(
                &one.records,
                one.media.clone(),
                ids(&[&one]),
                &receipt(),
                None,
            )
            .await
            .unwrap();
        let mut planted = Import {
            records: prepared.records.clone(),
            ..one
        };
        change(row_facts(&mut planted, 3));
        let records = &planted.records;
        session
            .append_from(AppendSource::Import, records, true)
            .await
    }

    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let bad = json!({"numbers_unknown": true, "part_numbers": [7]});
        plant(&mut session, |facts| facts.imported_display = json(bad))
            .await
            .unwrap();
        let before = snapshot(&backend).await;
        let error = session.seal_import_end(1).await;
        let reason = "an import's end can't be sealed: message 904: imported_display.part_numbers \
             at block 0: contradicts another stored fact";
        assert!(
            matches!(&error, Err(SessionError::Fold(why)) if why == reason),
            "{error:?}"
        );
        assert_eq!(snapshot(&backend).await, before);

        // On a row whose facts say a run wrote it, the fold takes no display at all.
        let changes: [fn(&mut EntryFacts); 2] = [
            |facts| facts.native = true,
            |facts| facts.run_id = Some("one".into()),
        ];
        for change in changes {
            let backend = MemoryBackend::default();
            let mut session = try_create(&backend, cipher, START).await.unwrap();
            let error = plant(&mut session, change).await;
            assert!(
                matches!(&error, Err(SessionError::Fold(why))
                    if why.contains("UnsupportedImportedDisplay")),
                "{error:?}"
            );
        }

        // A group that names no id map.
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (one, _) = displayed("one", 901);
        let mut records = vec![start("one")];
        records.extend_from_slice(&one.records[1..3]);
        records.push(end("one"));
        let planted = session.append_from(AppendSource::Import, &records, true);
        planted.await.unwrap();
        let error = session.seal_import_end(1).await;
        assert!(
            matches!(&error, Err(SessionError::Fold(why))
                if why.contains("doesn't start an imported group")),
            "{error:?}"
        );
    });
}
