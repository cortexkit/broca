//! How an archive takes an import: checked whole before any of it is stored, appended in
//! batches exactly as it was checked, and sealed only once it is whole.

use std::sync::Arc;

use broca_protocol::content::Role;
use futures::executor::block_on;

use super::imports::{end, ids, import, reads, receipt, refused, write, Import, ROWS};
use super::{input, load, snapshot, text, try_create, START};
use crate::backend::{MemoryBackend, SessionBackend as _};
use crate::codec::Message as _;
use crate::keys::Cipher;
use crate::record::{
    CallFacts, EntryFacts, ImportedId, ImportedIdMap, Placement, Record, SealedMove, TurnFacts,
    Unanswered,
};
use crate::session::import::id_map_name;
use crate::session::tests::billing_binding::binding;
use crate::session::{AppendSource, Carry, NewInputMedia, PreparedImport, Session, SessionError};

cipher_tests!(
    a_last_call_without_an_outcome_is_refused_and_one_with_a_reason_accepted,
    bytes_that_dont_match_are_refused_before_any_are_stored,
    an_import_is_accepted_in_batches_of_any_size,
    a_substituted_batch_is_refused,
    a_changed_prepared_record_is_refused,
    a_skipped_batch_is_refused,
    a_repeated_batch_is_refused,
    reordered_batches_are_refused,
    an_import_another_session_prepared_is_refused,
    only_the_import_prepared_last_is_appended,
    an_imported_row_is_never_appended_plainly,
    a_first_import_stopped_between_batches_is_never_sealed,
    a_second_import_stopped_between_batches_leaves_the_sealed_one_readable,
    the_seal_checks_the_open_log_again,
    billing_binding_is_not_a_seeded_archive_import_record,
);

type Archive<'a> = Session<&'a MemoryBackend>;

async fn archive(backend: &MemoryBackend, cipher: Cipher) -> Archive<'_> {
    try_create(backend, cipher, START).await.unwrap()
}

async fn prepare(
    session: &mut Archive<'_>,
    import: &Import,
    ids: Vec<(String, u64)>,
) -> PreparedImport {
    session
        .prepare_import(&import.records, import.media.clone(), ids, &receipt(), None)
        .await
        .unwrap()
}

/// An archive holding the sealed import `one`, and the import `two` prepared after it.
async fn prepared(
    backend: &MemoryBackend,
    cipher: Cipher,
) -> (Archive<'_>, Import, Import, PreparedImport) {
    let mut session = archive(backend, cipher).await;
    let (one, two) = (import("one", 901), import("two", 901 + ROWS));
    write(&mut session, &one, ids(&[&one])).await.unwrap();
    session.seal_import_end(1).await.unwrap();
    let prepared = prepare(&mut session, &two, ids(&[&one, &two])).await;
    (session, one, two, prepared)
}

/// The batch is refused, and neither the store nor the writer changed.
async fn batch_refused(session: &mut Archive<'_>, prepared: &PreparedImport, batch: &[Record]) {
    let before = snapshot(session.backend()).await;
    let at = (session.next_seq(), session.conversation.placed);
    let error = session.append_import_batch(prepared, batch).await;
    assert!(
        matches!(&error, Err(SessionError::Fold(why))
            if why.starts_with("the import can't be added to this archive")),
        "{error:?}"
    );
    assert_eq!(snapshot(session.backend()).await, before);
    assert_eq!((session.next_seq(), session.conversation.placed), at);
    assert!(!session.poisoned());
}

/// Appends what is left of `prepared` after its first `written` records, and seals it: a
/// refused batch before it did no harm.
async fn finish(
    session: &mut Archive<'_>,
    cipher: Cipher,
    prepared: &PreparedImport,
    written: usize,
    imports: &[&Import],
) {
    let rest = &prepared.records[written..];
    session.append_import_batch(prepared, rest).await.unwrap();
    session.seal_import_end(2).await.unwrap();
    reads(session, cipher, imports).await;
}

/// The last row of `import` turned into a call nobody answers.
fn ending_on_a_call(mut import: Import) -> Import {
    let message = broca_protocol::content::Message::new(Role::Assistant, vec![super::call("c9")]);
    let Some(Record::Input(input)) = import.records.iter_mut().rev().nth(2) else {
        panic!("an import ends with its last row, its facts and its end");
    };
    input.message = Arc::new(message.clone());
    *import.messages.last_mut().unwrap() = message;
    import
}

fn a_last_call_without_an_outcome_is_refused_and_one_with_a_reason_accepted(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let mut one = ending_on_a_call(import("one", 901));
        let reason = "imported row 904, block 0: call has neither a result nor an unanswered";
        refused(&mut session, &one, ids(&[&one]), reason).await;

        let turn = TurnFacts {
            ordinal: 904,
            calls: vec![CallFacts {
                tool_call_id: broca_protocol::ids::ToolCallId("c9".into()),
                call_key: "c9".into(),
                schema_pin: None,
                carrier: None,
                dispatched_to: None,
                dispatched_at_ms: None,
                finished_at_ms: None,
                unanswered: Some(Unanswered::Interrupted),
                tool_route: None,
                display_fact: None,
            }],
        };
        let end = one.records.len() - 1;
        one.records
            .insert(end, Record::TurnFacts(Arc::new(turn.clone())));
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        reads(&session, cipher, &[&one]).await;
        let last = session.entries(904, 1).await.unwrap().remove(0);
        assert_eq!(last.state.turn.as_deref(), Some(&turn));
    });
}

fn billing_binding_is_not_a_seeded_archive_import_record(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let mut session = archive(&store, cipher).await;
        let mut one = import("one", 901);
        one.records.insert(1, binding(false, None, None, false));
        refused(&mut session, &one, ids(&[&one]), "isn't imported history").await;
        let billing = one.records.remove(1);
        one.records.push(billing);
        refused(
            &mut session,
            &one,
            ids(&[&one]),
            "it isn't one imported group",
        )
        .await;
        one.records.pop();
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        reads(&session, cipher, &[&one]).await;
    });
}

/// The second medium and the move list are checked before the first medium is stored.
fn bytes_that_dont_match_are_refused_before_any_are_stored(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let one = import("one", 901);
        let before = snapshot(&backend).await;
        for (record, bytes) in [(1, b"other bytes".to_vec()), (3, Vec::new())] {
            let mut media = one.media.clone();
            let first = media[0].clone();
            media.push(NewInputMedia {
                record,
                bytes,
                ..first
            });
            let error = session
                .prepare_import(&one.records, media, ids(&[&one]), &receipt(), None)
                .await;
            assert!(matches!(error, Err(SessionError::Media(_))));
            assert_eq!(snapshot(&backend).await, before);
        }
        let mut moved = receipt();
        moved.sealed_move = Some(SealedMove {
            reader: "reader".into(),
            preset: "preset".into(),
            provider: "p".into(),
            model: "m".into(),
            variant: None,
            id: "id".into(),
            messages: 1,
            bytes: 3,
            sha256: "digest".into(),
        });
        for (receipt, list) in [
            (&moved, None),
            (&moved, Some(&b"four"[..])),
            (&receipt(), Some(&b"list"[..])),
        ] {
            let error = session
                .prepare_import(&one.records, one.media.clone(), ids(&[&one]), receipt, list)
                .await;
            assert!(
                matches!(&error, Err(SessionError::Fold(why)) if why.contains("move list")),
                "{:?}",
                error.err()
            );
            assert_eq!(snapshot(&backend).await, before);
        }
    });
}

/// Batches of one record part every row from its facts and every call from its result.
fn an_import_is_accepted_in_batches_of_any_size(cipher: Cipher) {
    block_on(async {
        for size in 1..=2 * ROWS as usize + 2 {
            let backend = MemoryBackend::default();
            let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
            for batch in prepared.records.chunks(size) {
                session.append_import_batch(&prepared, batch).await.unwrap();
            }
            reads(&session, cipher, &[&one, &two]).await;
            session.seal_import_end(2).await.unwrap();
            session.close().await.unwrap();
            let session = load(&backend, cipher).await.unwrap();
            reads(&session, cipher, &[&one, &two]).await;
        }
    });
}

fn a_substituted_batch_is_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
        let mut batch = prepared.records[..3].to_vec();
        let Record::Input(input) = &mut batch[1] else {
            panic!("the first row follows the run start");
        };
        Arc::make_mut(&mut input.message).content[0] = text("another text");
        batch_refused(&mut session, &prepared, &batch).await;
        batch_refused(&mut session, &prepared, &[]).await;
        finish(&mut session, cipher, &prepared, 0, &[&one, &two]).await;
    });
}

/// The records a caller holds can change after the check; what is appended can't.
fn a_changed_prepared_record_is_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, _, _, mut prepared) = prepared(&backend, cipher).await;
        let Record::EntryFacts(facts) = &mut prepared.records[2] else {
            panic!("the first row's facts follow it");
        };
        Arc::make_mut(facts).mid = "another-id".into();
        let batch = prepared.records.clone();
        batch_refused(&mut session, &prepared, &batch).await;
    });
}

fn a_skipped_batch_is_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
        batch_refused(&mut session, &prepared, &prepared.records[3..5]).await;
        let first = &prepared.records[..3];
        session.append_import_batch(&prepared, first).await.unwrap();
        batch_refused(&mut session, &prepared, &prepared.records[5..7]).await;
        finish(&mut session, cipher, &prepared, 3, &[&one, &two]).await;
    });
}

fn a_repeated_batch_is_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
        let first = &prepared.records[..3];
        session.append_import_batch(&prepared, first).await.unwrap();
        batch_refused(&mut session, &prepared, first).await;
        finish(&mut session, cipher, &prepared, 3, &[&one, &two]).await;
        batch_refused(&mut session, &prepared, &prepared.records).await;
    });
}

fn reordered_batches_are_refused(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
        let first = &prepared.records[..1];
        session.append_import_batch(&prepared, first).await.unwrap();
        // Two whole rows with their facts, in the other order.
        let mut swapped = prepared.records[3..5].to_vec();
        swapped.extend_from_slice(&prepared.records[1..3]);
        batch_refused(&mut session, &prepared, &swapped).await;
        finish(&mut session, cipher, &prepared, 1, &[&one, &two]).await;
    });
}

/// Neither another archive whose next record takes the same seq nor the same archive opened
/// again takes it.
fn an_import_another_session_prepared_is_refused(cipher: Cipher) {
    block_on(async {
        let (backend, other) = (MemoryBackend::default(), MemoryBackend::default());
        let (mut session, _, _, prepared) = prepared(&backend, cipher).await;
        let (mut other, ..) = self::prepared(&other, cipher).await;
        assert_eq!(other.next_seq(), session.next_seq());
        batch_refused(&mut other, &prepared, &prepared.records).await;
        let first = &prepared.records[..3];
        session.append_import_batch(&prepared, first).await.unwrap();
        session.close().await.unwrap();
        let mut session = load(&backend, cipher).await.unwrap();
        batch_refused(&mut session, &prepared, &prepared.records[3..]).await;
    });
}

fn only_the_import_prepared_last_is_appended(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, _, before) = prepared(&backend, cipher).await;
        let two = import("other", 901 + ROWS);
        let last = prepare(&mut session, &two, ids(&[&one, &two])).await;
        batch_refused(&mut session, &before, &before.records).await;

        // An import that isn't prepared leaves the last one as it is.
        let bad = ending_on_a_call(two.clone());
        refused(&mut session, &bad, ids(&[&one, &bad]), "call has neither").await;
        let first = &last.records[..3];
        session.append_import_batch(&last, first).await.unwrap();
        let later = import("later", 901 + ROWS + 1);
        let reason = "an earlier run isn't finished";
        refused(&mut session, &later, ids(&[&one, &two, &later]), reason).await;
        finish(&mut session, cipher, &last, 3, &[&one, &two]).await;
    });
}

/// Every way of appending refuses an imported row and an import's start before it stores
/// anything, and while an import isn't finished, everything a caller could add to it.
fn an_imported_row_is_never_appended_plainly(cipher: Cipher) {
    async fn all_refuse(
        session: &mut Archive<'_>,
        records: &[Record],
        media: Vec<NewInputMedia>,
        reason: &str,
    ) {
        let before = snapshot(session.backend()).await;
        let errors = [
            session.append(records, true).await.err(),
            session.append_feed(records, true).await.err(),
            session.append_input_media(records, media, true).await.err(),
        ];
        for error in errors {
            assert!(
                matches!(&error, Some(SessionError::Fold(why))
                    if why.starts_with("the records can't be added to this archive")
                        && why.contains(reason)),
                "{error:?}"
            );
        }
        assert_eq!(snapshot(session.backend()).await, before);
        assert!(!session.poisoned());
    }

    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, _, two, prepared) = prepared(&backend, cipher).await;
        let mut media = two.media.clone();
        media[0].record = 0;
        let only = "only a prepared import";
        all_refuse(&mut session, &two.records[1..3], media, only).await;
        all_refuse(&mut session, &two.records[..1], Vec::new(), only).await;
        let row = input(vec![text("a person's row")]);
        let plain = std::slice::from_ref(&row);
        session.append(plain, true).await.unwrap();
        // That row took the number of the import's first one.
        batch_refused(&mut session, &prepared, &prepared.records).await;

        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let one = import("one", 901);
        let prepared = prepare(&mut session, &one, ids(&[&one])).await;
        let written = prepared.records.len() - 1;
        session
            .append_import_batch(&prepared, &prepared.records[..written])
            .await
            .unwrap();
        let unfinished = "an import isn't finished";
        for record in [end("one"), row] {
            all_refuse(&mut session, &[record], Vec::new(), unfinished).await;
        }
        finish(&mut session, cipher, &prepared, written, &[&one]).await;
    });
}

/// Every seal refuses, with nothing written.
async fn never_seals(session: &mut Archive<'_>, row: u64) {
    let before = snapshot(session.backend()).await;
    let carry = Carry::default();
    let mut errors = vec![session.seal_import_end(5).await.err()];
    errors.push(session.seal(None, 5).await.err());
    errors.push(session.seal(Some(row), 5).await.err());
    errors.push(session.cold(u64::MAX, 0, &carry).await.err());
    errors.push(session.seal_at_entry(u64::MAX, &carry, 5).await.err());
    for error in errors {
        assert!(
            matches!(&error, Some(SessionError::Fold(why)) if why.contains("finished")),
            "{error:?}"
        );
    }
    assert_eq!(snapshot(session.backend()).await, before);
    assert!(!session.poisoned());
}

fn a_first_import_stopped_between_batches_is_never_sealed(cipher: Cipher) {
    block_on(async {
        let one = import("one", 901);
        for stop in 1..one.records.len() {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let prepared = prepare(&mut session, &one, ids(&[&one])).await;
            let first = &prepared.records[..stop];
            let at = session.append_import_batch(&prepared, first).await.unwrap();
            never_seals(&mut session, at + 1).await;
            session.close().await.unwrap();
            let mut session = load(&backend, cipher).await.unwrap();
            never_seals(&mut session, at + 1).await;
        }
    });
}

fn a_second_import_stopped_between_batches_leaves_the_sealed_one_readable(cipher: Cipher) {
    /// The rows of `one` read by number and id as they were sealed.
    async fn earlier(session: &Archive<'_>, one: &Import, sealed: &[crate::session::StoredEntry]) {
        assert_eq!(
            session.entries(0, ROWS as usize).await.unwrap(),
            sealed,
            "by number"
        );
        for ((mid, ordinal), entry) in one.ids.iter().zip(sealed) {
            assert_eq!(session.find_message(mid).await.unwrap(), Some(*ordinal));
            let found = session.entry_by_mid(mid).await.unwrap();
            assert_eq!(found.as_ref(), Some(entry));
        }
    }

    block_on(async {
        let two = import("two", 901 + ROWS);
        for stop in 1..two.records.len() {
            let backend = MemoryBackend::default();
            let (mut session, one, _, prepared) = prepared(&backend, cipher).await;
            let sealed = session.entries(0, ROWS as usize).await.unwrap();
            reads(&session, cipher, &[&one]).await;
            let first = &prepared.records[..stop];
            let at = session.append_import_batch(&prepared, first).await.unwrap();
            never_seals(&mut session, at + 1).await;
            earlier(&session, &one, &sealed).await;
            session.close().await.unwrap();
            let mut session = load(&backend, cipher).await.unwrap();
            never_seals(&mut session, at + 1).await;
            earlier(&session, &one, &sealed).await;
        }
    });
}

/// What a writer could never have appended is planted past the append's own checks. The seal
/// refuses each, naming what is wrong, and the open log stays as it was.
fn the_seal_checks_the_open_log_again(cipher: Cipher) {
    /// Changes the import of two groups' second one before it is written.
    type Planted = (fn(&mut Vec<Record>), &'static str);
    /// Changes the stored id map.
    type Changed = (fn(&mut Vec<ImportedId>), &'static str);
    const PLANTED: [Planted; 8] = [
        (
            // The rows after the call, up to the end.
            |records| drop(records.drain(5..9)),
            "imported row 906, block 1: call has neither",
        ),
        (
            // The last row, so the map names one that isn't there.
            |records| drop(records.drain(7..9)),
            "the id map gives two-3 message 908, which no row holds",
        ),
        (
            |records| facts_at(records, 4).mid = "another-id".into(),
            "the id map doesn't give another-id its message 906",
        ),
        (
            |records| {
                let Record::Input(input) = &mut records[1] else {
                    panic!("the first row follows the run start");
                };
                input.placement = Placement::DamageNotice;
            },
            "isn't the group's imported row",
        ),
        (
            // Below the last number of the import before it, which is sealed.
            |records| facts_at(records, 2).tag_base = 130,
            "message 905: tag_base 130 is below 131",
        ),
        (
            |records| facts_at(records, 8).tag_base = 141,
            "message 908: tag_base 141 is below 16",
        ),
        (
            |records| {
                let Record::RunStart(start) = &mut records[0] else {
                    panic!("an import begins with its run start");
                };
                start.compaction_plan_version = None;
            },
            "names no compaction plan version",
        ),
        (
            |records| drop(records.remove(2)),
            "message 905 has no entry facts",
        ),
    ];

    fn facts_at(records: &mut [Record], at: usize) -> &mut EntryFacts {
        match &mut records[at] {
            Record::EntryFacts(facts) => Arc::make_mut(facts),
            other => panic!("expected facts, not {other:?}"),
        }
    }

    async fn seal_refused(session: &mut Archive<'_>, reason: &str) {
        let before = snapshot(session.backend()).await;
        let error = session.seal_import_end(5).await;
        assert!(
            matches!(&error, Err(SessionError::Fold(why))
                if why.starts_with("an import's end can't be sealed") && why.contains(reason)),
            "{error:?} instead of {reason:?}"
        );
        assert_eq!(snapshot(session.backend()).await, before);
    }

    block_on(async {
        for (plant, reason) in PLANTED {
            let backend = MemoryBackend::default();
            let (mut session, _, _, prepared) = prepared(&backend, cipher).await;
            let mut records = prepared.records.clone();
            plant(&mut records);
            let append = session.append_from(AppendSource::Import, &records, true);
            append.await.unwrap();
            seal_refused(&mut session, reason).await;
        }

        // The stored id map changes under the writer: it lost an id of the first import, or it
        // names a message before the archive's first one, which only another session can hold.
        let changes: [Changed; 2] = [
            (
                |ids| ids.retain(|id| id.mid != "one-2"),
                "the id map drops one-2",
            ),
            (
                |ids| {
                    let mid = "a-older".into();
                    ids.insert(0, ImportedId { mid, ordinal: 900 })
                },
                "the id map gives a-older message 900, which no row holds",
            ),
        ];
        for (change, reason) in changes {
            let backend = MemoryBackend::default();
            let (mut session, _, _, prepared) = prepared(&backend, cipher).await;
            let records = &prepared.records;
            session
                .append_import_batch(&prepared, records)
                .await
                .unwrap();
            assert_eq!(session.first_ordinal(), 901);
            let name = id_map_name(session.operations.imported_ids.as_ref().unwrap());
            let key = session.key.frame_key();
            let stored = backend.get_object(session.address(), &name).await;
            let body = key.open_unit(name.as_bytes(), &stored.unwrap().unwrap());
            let mut map = ImportedIdMap::decode(&body.unwrap()).unwrap();
            change(&mut map.ids);
            let sealed = key.seal_unit(name.as_bytes(), &map.encode());
            backend.set_object(session.address(), &name, sealed);
            seal_refused(&mut session, reason).await;
        }
    });
}
