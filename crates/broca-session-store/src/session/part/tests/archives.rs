//! Parts of an archive: messages of another runner, imported and sealed.

use futures::executor::block_on;

use super::*;
use crate::idindex::{archived_call_hash, hash_key, IndexPages, IndexRoot};
use crate::record::{Placement, Record};
use crate::session::seal::Pruning;
use crate::session::Carry;
use broca_protocol::content::{Message, Role};

cipher_tests!(
    an_archives_part_counts_from_its_start,
    an_archives_calls_are_found_by_key_and_carrier,
    a_call_is_filed_once_whatever_its_seal_went_through,
    a_key_on_two_calls_is_never_answered_with_one_of_them,
    calls_settled_on_their_own_message_are_a_border,
    results_whose_call_an_earlier_part_holds_are_a_border,
    a_call_on_the_first_message_is_looked_for_there,
    a_call_lookup_costs_the_same_at_any_length,
);

/// An archive of `imports` sealed imports, each with one call keyed `call_key(n)`.
async fn sealed_archive(backend: &MemoryBackend, cipher: Cipher, imports: u64) -> PartRef {
    let mut session = archive(backend, cipher).await;
    for n in 0..imports {
        import(&mut session, n, &[(&call_key(n), Some(CARRIER))]).await;
        session.seal_import_end(1).await.unwrap();
    }
    session.sealed_part().await.unwrap().unwrap()
}

/// Appends imported rows without the checks an archive makes of an import.
async fn append_unchecked(session: &mut Session<&MemoryBackend>, records: &[Record]) {
    session
        .append_from(crate::session::AppendSource::Import, records, true)
        .await
        .unwrap();
}

/// Seals everything the session holds as `seal_import_end` does, without its checks of what an
/// import may hold.
async fn seal_unchecked(session: &mut Session<&MemoryBackend>) {
    let open_log = session.read_open_log().await.unwrap();
    let cut = session.next_seq();
    session
        .seal_read(
            crate::record::ChangeKind::Cut,
            Some(cut),
            Pruning::Nothing,
            &Carry::default(),
            open_log,
            1,
        )
        .await
        .unwrap();
}

/// The seqs filed for a call, straight from the index.
async fn filed(session: &Session<&MemoryBackend>, key: &str, carrier: Option<&str>) -> Vec<u64> {
    let frame = session.key.frame_key();
    let index = IndexPages {
        backend: &session.backend,
        addr: &session.addr,
        session: session.head.session_id,
        key: &frame,
    };
    let root: IndexRoot = index
        .read(session.head.id_index.as_ref().unwrap())
        .await
        .unwrap();
    let hash = archived_call_hash(&hash_key(&session.key), carrier, key);
    index.lookup(&root, &hash).await.unwrap()
}

fn an_archives_part_counts_from_its_start(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let early = sealed_archive(&backend, cipher, 2).await;
        assert_eq!((early.first, early.tag_before), (FIRST, TAG_BEFORE));
        assert_eq!(
            early.through,
            PartThrough {
                ordinal: FIRST + 7,
                mid: source_id(FIRST + 7),
                tag_checkpoint: TAG_BEFORE + 8,
            }
        );
        let mut session = load(&backend, cipher).await;
        import(&mut session, 2, &[(&call_key(2), Some(CARRIER))]).await;
        session.seal_import_end(1).await.unwrap();
        let part = session.sealed_part().await.unwrap().unwrap();
        let expected = session.entries(FIRST, ALL).await.unwrap();
        assert_eq!(expected.len(), 12);

        // The earlier reference opens as before, and the later import stays outside it.
        let opened = open(&backend, cipher, &early).await.unwrap();
        let entries = opened.entries(0, PageDirection::Forward, ALL).await;
        assert_eq!(entries.unwrap(), expected[..8]);
        assert_eq!(
            opened.entry_by_mid(&source_id(FIRST + 8)).await.unwrap(),
            None,
            "the newest import's id map names it"
        );
        assert_eq!(opened.block_by_number(TAG_BEFORE + 9).await.unwrap(), None);

        let opened = open(&backend, cipher, &part).await.unwrap();
        for entry in &expected {
            let mid = &entry.state.facts.as_ref().unwrap().mid;
            let found = opened.entry_by_mid(mid).await.unwrap();
            assert_eq!(found.as_ref(), Some(entry));
        }
        let page = opened.entries(FIRST - 1, PageDirection::Backward, 5).await;
        assert!(page.unwrap().is_empty());
        assert_eq!(opened.entry(FIRST - 1).await.unwrap(), None);
        // A number from before the archive is on none of its messages.
        assert_eq!(opened.block_by_number(TAG_BEFORE).await.unwrap(), None);
        for n in 0..3 {
            let (first, base) = (FIRST + n * ROUND, TAG_BEFORE + imported_before(n, 1));
            let numbered = [(first, 0), (first + 1, 0), (first + 1, 1), (first + 3, 0)];
            for (number, (ordinal, block)) in (base + 1..).zip(numbered) {
                let found = opened.block_by_number(number).await.unwrap().unwrap();
                assert_eq!((found.entry.ordinal, found.block), (ordinal, block));
            }
            let (asked, answered) = pictures(n);
            let medium = opened.media(first, 1, None).await.unwrap().unwrap();
            assert_eq!(medium.bytes, Some(asked));
            let medium = opened.media(first + 2, 0, Some(1)).await.unwrap().unwrap();
            assert_eq!(medium.bytes, Some(answered));
        }
    });
}

fn an_archives_calls_are_found_by_key_and_carrier(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = archive(&backend, cipher).await;
        // One key under two carriers and under broca itself, on one message and on two.
        import(
            &mut session,
            0,
            &[("same", Some(CARRIER)), ("same", None), ("alone", None)],
        )
        .await;
        session.seal_import_end(1).await.unwrap();
        import(
            &mut session,
            1,
            &[("same", Some("another")), ("later", None), ("last", None)],
        )
        .await;
        session.seal_import_end(1).await.unwrap();
        let part = session.sealed_part().await.unwrap().unwrap();
        let opened = open(&backend, cipher, &part).await.unwrap();
        let calls = [
            ("same", Some(CARRIER), Some(FIRST + 1)),
            ("same", None, Some(FIRST + 1)),
            ("alone", None, Some(FIRST + 1)),
            ("same", Some("another"), Some(FIRST + 5)),
            ("later", None, Some(FIRST + 5)),
            ("alone", Some(CARRIER), None),
            ("same", Some(""), None),
            ("unknown", None, None),
        ];
        for (key, carrier, ordinal) in calls {
            let found = opened.entry_by_call_key(key, carrier).await.unwrap();
            let scanned = opened
                .entry_by_call_key_reading_every_message(key, carrier)
                .await
                .unwrap();
            let entry = match ordinal {
                Some(ordinal) => opened.entry(ordinal).await.unwrap(),
                None => None,
            };
            assert_eq!(scanned, entry, "{key} {carrier:?}");
            // A miss is an answer: an archive's index covers every call.
            let expected = entry.map_or(CallLookup::NotInPart, |entry| {
                CallLookup::Found(Box::new(entry))
            });
            assert_eq!(found, expected, "{key} {carrier:?}");
        }
        // The second import's calls are filed, and outside a part that ends before it.
        let part = through(&session, FIRST + 3).await;
        let opened = open(&backend, cipher, &part).await.unwrap();
        for (key, carrier) in [("same", Some("another")), ("later", None)] {
            let found = opened.entry_by_call_key(key, carrier).await.unwrap();
            assert_eq!(found, CallLookup::NotInPart);
        }
    });
}

fn a_call_is_filed_once_whatever_its_seal_went_through(cipher: Cipher) {
    // A seal that fails after any number of its writes, then again, now to its end.
    for writes in 0..40 {
        let backend = MemoryBackend::default();
        let done = block_on(async {
            let mut session = archive(&backend, cipher).await;
            import(&mut session, 0, &[("key", Some(CARRIER))]).await;
            backend.fail_once(writes);
            let failed = session.seal_import_end(1).await.is_err();
            // A failure the seal never came to must not hit what follows.
            backend.fail_once(usize::MAX);
            drop(session);
            let mut session = load(&backend, cipher).await;
            if session.head.transcript_dir.is_none() {
                session.seal_import_end(1).await.unwrap();
            }
            // Seals with nothing of the call left to file, and a second import.
            session.seal(None, 1).await.unwrap();
            import(&mut session, 1, &[("other", Some(CARRIER))]).await;
            session.seal_import_end(1).await.unwrap();
            session.seal(None, 1).await.unwrap();
            for key in ["key", "other"] {
                assert_eq!(
                    filed(&session, key, Some(CARRIER)).await.len(),
                    1,
                    "{key} after a failure at write {writes}"
                );
            }
            let part = session.sealed_part().await.unwrap().unwrap();
            let opened = open(&backend, cipher, &part).await.unwrap();
            let found = opened.entry_by_call_key("key", Some(CARRIER)).await;
            assert!(matches!(found.unwrap(), CallLookup::Found(_)));
            !failed
        });
        if done {
            assert!(writes > 5, "the failures reached the whole seal");
            return;
        }
    }
    panic!("a seal takes fewer writes than that");
}

fn a_key_on_two_calls_is_never_answered_with_one_of_them(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = archive(&backend, cipher).await;
        // An import that repeats a key is refused before it is stored. Written by hand here, to
        // see that a lookup says so rather than choosing one.
        for n in 0..2 {
            let ordinal = FIRST + n * 2;
            let rows = [
                Message::new(Role::Assistant, vec![call("a")]),
                Message::new(Role::Tool, vec![result("a", "one", None)]),
            ];
            let [asks, answers] = rows.map(|row| input("import", Placement::Imported, row));
            let records: [Record; 5] = [
                asks,
                facts(ordinal, source_id(ordinal), TAG_BEFORE + n, false),
                turn(ordinal, &[("a", "twice", Some(CARRIER))]),
                answers,
                facts(
                    ordinal + 1,
                    source_id(ordinal + 1),
                    TAG_BEFORE + n + 1,
                    false,
                ),
            ];
            append_unchecked(&mut session, &records).await;
        }
        seal_unchecked(&mut session).await;
        assert_eq!(filed(&session, "twice", Some(CARRIER)).await.len(), 2);
        let part = session.sealed_part().await.unwrap().unwrap();
        let opened = open(&backend, cipher, &part).await.unwrap();
        let found = opened.entry_by_call_key("twice", Some(CARRIER)).await;
        assert_eq!(found.unwrap_err(), PartError::Damaged);
        let scanned = opened
            .entry_by_call_key_reading_every_message("twice", Some(CARRIER))
            .await;
        assert_eq!(scanned.unwrap_err(), PartError::Damaged);
        // Each is found in a part that holds only the first.
        let first = through(&session, FIRST + 1).await;
        let opened = open(&backend, cipher, &first).await.unwrap();
        let found = opened.entry_by_call_key("twice", Some(CARRIER)).await;
        assert!(matches!(found.unwrap(), CallLookup::Found(_)));
    });
}

fn calls_settled_on_their_own_message_are_a_border(cipher: Cipher) {
    use crate::record::Unanswered;
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = archive(&backend, cipher).await;
        // One call answered on the row itself, and one that a stored reason says nobody ran.
        let content = vec![call("a"), result("a", "one", None), call("b")];
        let message =
            Message::assistant_from(content, broca_protocol::request::ModelHandle::new("p", "m"));
        let turn_with = |reason: Option<Unanswered>| {
            let calls = [("a", "key-a", Some(CARRIER)), ("b", "key-b", Some(CARRIER))];
            let Record::TurnFacts(mut facts) = turn(FIRST, &calls) else {
                unreachable!("`turn` builds turn facts");
            };
            std::sync::Arc::make_mut(&mut facts).calls[1].unanswered = reason;
            Record::TurnFacts(facts)
        };
        let records = [
            input("import", Placement::Imported, message),
            facts(FIRST, source_id(FIRST), TAG_BEFORE, false),
            turn_with(None),
        ];
        append_unchecked(&mut session, &records).await;
        let open_call = backend.snapshot();
        append_unchecked(&mut session, &[turn_with(Some(Unanswered::NotExecuted))]).await;
        seal_unchecked(&mut session).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        assert_eq!(part.through.tag_checkpoint, TAG_BEFORE + 2);
        let opened = open(&backend, cipher, &part).await.unwrap();
        let entry = opened.entry(FIRST).await.unwrap();
        assert_eq!(entry, session.entries(FIRST, 1).await.unwrap().pop());
        let found = opened.entry_by_call_key("key-b", Some(CARRIER)).await;
        assert_eq!(found.unwrap(), CallLookup::Found(Box::new(entry.unwrap())));
        assert!(opened.tool_output(FIRST, 1).await.unwrap().is_some());

        // Without the reason, a later row could still answer it.
        let mut session = load(&open_call, cipher).await;
        seal_unchecked(&mut session).await;
        assert!(matches!(
            session.sealed_part().await.unwrap_err(),
            NoPartRef::CallsUnanswered { ordinal: FIRST }
        ));
    });
}

/// The session's first message can be results. The message that made the calls is then before the
/// session's first, so the search for it ends there and finds no call left open.
fn results_whose_call_an_earlier_part_holds_are_a_border(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = archive(&backend, cipher).await;
        for ordinal in [FIRST, FIRST + 1] {
            let message = Message::new(Role::Tool, vec![result("before", "late", None)]);
            let records = [
                input("import", Placement::Imported, message),
                facts(ordinal, source_id(ordinal), TAG_BEFORE, false),
            ];
            append_unchecked(&mut session, &records).await;
        }
        seal_unchecked(&mut session).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        assert_eq!((part.first, part.through.ordinal), (FIRST, FIRST + 1));
        let opened = open(&backend, cipher, &part).await.unwrap();
        let entries = opened.entries(0, PageDirection::Forward, ALL).await;
        assert_eq!(entries.unwrap().len(), 2);
    });
}

/// A part can't end at results while another call of their message is open. The search for that
/// message includes the session's first one, wherever its messages begin.
fn a_call_on_the_first_message_is_looked_for_there(cipher: Cipher) {
    for (first, tag_before) in [(1, 0), (FIRST, TAG_BEFORE)] {
        for answered in [false, true] {
            let backend = MemoryBackend::default();
            block_on(async {
                let deployment = deployment(cipher);
                let mut session = Session::create_at_ordinal(
                    &backend,
                    addr(),
                    triple(),
                    &deployment,
                    false,
                    first,
                    tag_before,
                )
                .await
                .unwrap();
                let model = broca_protocol::request::ModelHandle::new("p", "m");
                let calls = Message::assistant_from(vec![call("a"), call("b")], model);
                let mut results = vec![result("a", "one", None)];
                results.extend(answered.then(|| result("b", "two", None)));
                let records = [
                    input("import", Placement::Imported, calls),
                    facts(first, source_id(first), tag_before, false),
                    input(
                        "import",
                        Placement::Imported,
                        Message::new(Role::Tool, results),
                    ),
                    facts(first + 1, source_id(first + 1), tag_before + 2, false),
                ];
                append_unchecked(&mut session, &records).await;
                seal_unchecked(&mut session).await;
                let part = session.sealed_part().await;
                if answered {
                    assert_eq!(part.unwrap().unwrap().through.ordinal, first + 1);
                } else {
                    assert!(
                        matches!(&part, Err(NoPartRef::CallsUnanswered { ordinal }) if *ordinal == first + 1),
                        "from {first}: {part:?}"
                    );
                }
            });
        }
    }
}

fn a_call_lookup_costs_the_same_at_any_length(cipher: Cipher) {
    let mut costs = Vec::new();
    for imports in [3, 60] {
        let backend = MemoryBackend::default();
        block_on(async {
            let part = sealed_archive(&backend, cipher, imports).await;
            let watched = Watched::new(&backend);
            let opened = open(&watched, cipher, &part).await.unwrap();
            watched.take_reads();
            let found = opened.entry_by_call_key(&call_key(1), Some(CARRIER)).await;
            assert!(matches!(found.unwrap(), CallLookup::Found(_)));
            let hit = watched.take_reads().1;
            let found = opened.entry_by_call_key("unknown", Some(CARRIER)).await;
            assert_eq!(found.unwrap(), CallLookup::NotInPart);
            costs.push((hit, watched.take_reads().1));
        });
    }
    // The index holds at most sixteen runs a level, so its lookups stay a few reads: the root, a
    // list page for each run that may hold the key, a page, then the segment and its block twice.
    for (hit, miss) in &costs {
        assert!(*hit <= 24 && *miss <= 17, "{costs:?}");
    }
}
