//! What a sealed archive holds: every row as its source had it, read by a handle that knows
//! nothing of the import, and one of the two states around a seal after any failure.

use std::sync::Arc;

use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, Role};
use futures::executor::block_on;

use super::imports::{ids, import, reads, receipt, result, write, Import, ROWS};
use super::{addr, deployment, load, text, triple, try_create, START};
use crate::backend::{BackendError, MemoryBackend};
use crate::fold::conversation::EntryState;
use crate::keys::Cipher;
use crate::record::{Record, Stream};
use crate::segment::SegmentError;
use crate::session::{PreparedImport, Session, SessionError, StoredEntry, GRACE_MS};

cipher_tests!(
    a_sealed_archive_gives_back_its_source_rows,
    a_tool_turn_too_large_for_a_block_is_refused_at_the_seal,
    a_refused_guard_leaves_no_new_row,
    a_refused_seal_commit_leaves_the_state_before_it,
    a_seal_commit_whose_reply_is_lost_reopens_sealed,
    a_failure_at_any_write_leaves_whole_imports,
);

type Archive<'a> = Session<&'a MemoryBackend>;

/// [`import`] with the metadata a source can have, and a last row holding what its provider
/// encrypted, signed or wants back unchanged. Storing the last kind needs a record feature the
/// plain import doesn't.
fn rich(label: &str, first: u64) -> Import {
    let mut import = import(label, first);
    let content = vec![
        ContentBlock::RedactedReasoning {
            data: format!("{label} encrypted").into(),
            provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
        },
        ContentBlock::Reasoning {
            text: "thinks".into(),
            signature: Some(format!("{label} signed").into()),
        },
        ContentBlock::ProviderItem {
            data: r#"{"type":"clock_call","id":"c"}"#.into(),
            provider_format: EncryptedReasoningFormat::OpenAiResponses,
        },
        text("done"),
    ];
    import.messages[ROWS as usize - 1].content = content;
    let mut messages = import.messages.iter();
    for (at, record) in (0..).zip(&mut import.records) {
        match record {
            Record::Input(input) => {
                input.message = Arc::new(messages.next().unwrap().clone());
                input.written_at_ms = Some(10_000 + at);
            }
            Record::EntryFacts(facts) => {
                let facts = Arc::make_mut(facts);
                facts.written_at_ms = Some(20_000 + at);
                facts.created_at_ms = Some(30_000 + at);
                facts.client_message_id = Some(format!("{label}-client-{at}"));
                facts.sender = Some("someone".into());
                facts.runner_tag_base = Some(facts.tag_base);
            }
            _ => {}
        }
    }
    import
}

/// What a read of each row has to answer, from the source.
fn entries(imports: &[&Import]) -> Vec<StoredEntry> {
    let mut entries: Vec<StoredEntry> = Vec::new();
    let mut ids = imports.iter().flat_map(|import| &import.ids);
    for record in imports.iter().flat_map(|import| &import.records) {
        match record {
            Record::Input(input) => {
                if input.message.role == Role::Tool {
                    entries.last_mut().unwrap().next = Some(Arc::clone(&input.message));
                }
                entries.push(StoredEntry {
                    ordinal: ids.next().unwrap().1,
                    message: Arc::clone(&input.message),
                    next: None,
                    state: EntryState::default(),
                    open: false,
                    pruned: false,
                });
            }
            Record::EntryFacts(facts) => {
                entries.last_mut().unwrap().state.facts = Some(Arc::clone(facts));
            }
            _ => {}
        }
    }
    entries
}

async fn prepare(session: &mut Archive<'_>, imports: &[&Import]) -> PreparedImport {
    let import = imports.last().unwrap();
    let media = import.media.clone();
    session
        .prepare_import(&import.records, media, ids(imports), &receipt(), None)
        .await
        .unwrap()
}

/// The transcript records of the session, sealed or open.
async fn transcript(session: &Archive<'_>) -> Vec<Record> {
    let records = session.records_from(1).await.unwrap().into_iter();
    records
        .map(|(_, record)| record)
        .filter(|record| record.stream() == Stream::Transcript)
        .collect()
}

/// The window holds no row, and the open log no transcript record.
async fn holds_nothing_open(session: &Archive<'_>, placed: u64) {
    assert!(session.conversation.messages.is_empty());
    assert_eq!(session.conversation.placed, placed);
    assert_eq!(session.conversation.window_start(), placed + 1);
    let open = session.open_log_records().await.unwrap();
    assert!(open.iter().all(|(_, r)| r.stream() == Stream::Ledger));
}

/// Two rich imports, the second into the sealed first, read the same from their source, open
/// and sealed, and by a fresh handle once the logs they were written to are deleted.
fn a_sealed_archive_gives_back_its_source_rows(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (mut one, mut two) = (rich("one", 901), rich("two", 901 + ROWS));
        // Keep a reply with a word, one explicitly without and one that predates the stamp.
        one.facts(1).turn_end_word = Some("sent".into());
        two.facts(1).turn_end_word = Some("".into());
        assert!(two.facts(3).turn_end_word.is_none());
        let mut written = Vec::new();
        for imports in [&[&one][..], &[&one, &two]] {
            let prepared = prepare(&mut session, imports).await;
            let records = &prepared.records;
            session
                .append_import_batch(&prepared, records)
                .await
                .unwrap();
            let is_row = |record: &&Record| record.stream() == Stream::Transcript;
            written.extend(records.iter().filter(is_row).cloned());

            let expected = entries(imports);
            assert_eq!(session.entries(0, 100).await.unwrap(), expected);
            assert_eq!(transcript(&session).await, written);
            let sealed = session.seal_import_end(1).await.unwrap();
            assert_eq!(sealed.kept_records, 0);
            holds_nothing_open(&session, 900 + expected.len() as u64).await;
            assert_eq!(session.entries(0, 100).await.unwrap(), expected);
            assert_eq!(transcript(&session).await, written);
        }
        session.collect(GRACE_MS + 2).await.unwrap();
        assert_eq!(backend.log_names(&addr()).len(), 1);
        session.close().await.unwrap();

        let fresh = load(&backend, cipher).await.unwrap();
        holds_nothing_open(&fresh, 900 + 2 * ROWS).await;
        assert_eq!(fresh.entries(0, 100).await.unwrap(), entries(&[&one, &two]));
        assert_eq!(transcript(&fresh).await, written);
        reads(&fresh, cipher, &[&one, &two]).await;
        for import in [&one, &two] {
            let ContentBlock::Media(picture) = &import.messages[0].content[1] else {
                panic!("the first row holds a picture");
            };
            let named = fresh.named_media(&picture.sha256).await.unwrap().unwrap();
            let bytes = fresh.named_media_bytes(&named).await.unwrap();
            assert_eq!(bytes, import.media[0].bytes);
        }
    });
}

/// The import accepts it, since only a block has the limit. The refused seal is undone.
fn a_tool_turn_too_large_for_a_block_is_refused_at_the_seal(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let mut one = import("one", 901);
        // Two result rows of one turn, neither too large by itself.
        let large = "y".repeat(33 << 20);
        one.messages[1].content.push(super::call("c2"));
        one.messages[2].content = vec![result("c1", &large)];
        one.messages[3] = one.messages[2].clone();
        one.messages[3].content = vec![result("c2", &large)];
        let mut messages = one.messages.iter();
        for record in &mut one.records {
            if let Record::Input(input) = record {
                input.message = Arc::new(messages.next().unwrap().clone());
            }
        }
        write(&mut session, &one, ids(&[&one])).await.unwrap();
        let stored = || {
            (
                backend.object_names(&addr()),
                backend.log_names(&addr()).len(),
            )
        };
        let before = stored();
        let refused = session.seal_import_end(1).await;
        assert!(matches!(
            refused,
            Err(SessionError::Segment(SegmentError::BadRecords(
                "a group of records too large for one block"
            )))
        ));
        assert_eq!(stored(), before);
        assert!(!session.poisoned());
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(session.conversation.window_start(), 901);
        reads(&session, cipher, &[&one]).await;
    });
}

/// An archive holding the sealed import `one`, and the import `two` prepared after it.
async fn prepared(
    backend: &MemoryBackend,
    cipher: Cipher,
) -> (Archive<'_>, Import, Import, PreparedImport) {
    let mut session = try_create(backend, cipher, START).await.unwrap();
    let (one, two) = (import("one", 901), rich("two", 901 + ROWS));
    write(&mut session, &one, ids(&[&one])).await.unwrap();
    session.seal_import_end(1).await.unwrap();
    let prepared = prepare(&mut session, &[&one, &two]).await;
    (session, one, two, prepared)
}

/// The session holds the first import alone, and none of the second one's ids.
async fn holds_only_the_first(session: &Archive<'_>, cipher: Cipher, one: &Import, two: &Import) {
    reads(session, cipher, &[one]).await;
    assert_eq!(session.conversation.placed, 900 + ROWS);
    for (mid, _) in &two.ids {
        assert_eq!(session.find_message(mid).await.unwrap(), None);
        assert_eq!(session.entry_by_mid(mid).await.unwrap(), None);
    }
}

/// Before its first row an import raises the reader features its rows need, on the state root
/// and in the head. Refused at either, it writes no row, and the same batch can be tried again.
fn a_refused_guard_leaves_no_new_row(cipher: Cipher) {
    block_on(async {
        for on_the_state_root in [true, false] {
            let backend = MemoryBackend::default();
            let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
            let version = session.head_version();
            let at = session.next_seq();
            if on_the_state_root {
                backend.refuse_features(true);
            } else {
                // The head is the first thing written: `two` needs a feature `one` didn't.
                backend.fail_once(0);
            }
            let records = &prepared.records;
            let refused = session.append_import_batch(&prepared, records).await;
            assert!(matches!(refused, Err(SessionError::Backend(_))));
            backend.refuse_features(false);
            assert_eq!((session.head_version(), session.next_seq()), (version, at));
            assert!(!session.poisoned());
            holds_only_the_first(&session, cipher, &one, &two).await;
            // What a reader finds in storage, without taking the writer's place.
            let deployment = deployment(cipher);
            let view = Session::view(&backend, addr(), &triple(), &deployment).await;
            holds_only_the_first(&view.unwrap(), cipher, &one, &two).await;

            session
                .append_import_batch(&prepared, records)
                .await
                .unwrap();
            session.seal_import_end(2).await.unwrap();
            reads(&session, cipher, &[&one, &two]).await;
        }
    });
}

/// Every write of the seal is refused in turn, its commit last. A writer whose record that
/// opens the seal or whose commit was refused stops, since it can't tell what is stored; after
/// any other refusal it goes on.
fn a_refused_seal_commit_leaves_the_state_before_it(cipher: Cipher) {
    block_on(async {
        let mut stopped = 0;
        for write in 0.. {
            let backend = MemoryBackend::default();
            let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
            let records = &prepared.records;
            session
                .append_import_batch(&prepared, records)
                .await
                .unwrap();
            backend.fail_once(write);
            if session.seal_import_end(2).await.is_ok() {
                break;
            }
            if session.poisoned() {
                stopped += 1;
                session = load(&backend, cipher).await.unwrap();
            }
            assert_eq!(session.conversation.window_start(), 901 + ROWS);
            reads(&session, cipher, &[&one, &two]).await;
            session.seal_import_end(3).await.unwrap();
            holds_nothing_open(&session, 900 + 2 * ROWS).await;
            reads(&session, cipher, &[&one, &two]).await;
        }
        assert_eq!(stopped, 2);
    });
}

fn a_seal_commit_whose_reply_is_lost_reopens_sealed(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut session, one, two, prepared) = prepared(&backend, cipher).await;
        let records = &prepared.records;
        session
            .append_import_batch(&prepared, records)
            .await
            .unwrap();
        let expected = session.entries(0, 100).await.unwrap();
        backend.lose_head_reply();
        let lost = session.seal_import_end(2).await;
        assert!(matches!(
            lost,
            Err(SessionError::Backend(BackendError::Io(_)))
        ));
        assert!(session.poisoned());
        drop(session);

        let mut session = load(&backend, cipher).await.unwrap();
        holds_nothing_open(&session, 900 + 2 * ROWS).await;
        assert_eq!(session.entries(0, 100).await.unwrap(), expected);
        reads(&session, cipher, &[&one, &two]).await;
        assert!(session.seal_import_end(3).await.is_err());
        reads(&session, cipher, &[&one, &two]).await;
    });
}

/// Whichever write of a second import and its seal fails, alone or with every write after it,
/// a new handle finds the first import with or without the whole second one.
fn a_failure_at_any_write_leaves_whole_imports(cipher: Cipher) {
    block_on(async {
        for for_good in [false, true] {
            let (mut without, mut with) = (0, 0);
            for write in 0.. {
                let backend = MemoryBackend::default();
                let mut session = try_create(&backend, cipher, START).await.unwrap();
                let (one, two) = (import("one", 901), rich("two", 901 + ROWS));
                super::imports::write(&mut session, &one, ids(&[&one]))
                    .await
                    .unwrap();
                session.seal_import_end(1).await.unwrap();
                if for_good {
                    backend.crash_after(Some(write));
                } else {
                    backend.fail_once(write);
                }
                let imported = super::imports::write(&mut session, &two, ids(&[&one, &two])).await;
                let done = imported.is_ok() && session.seal_import_end(2).await.is_ok();
                backend.crash_after(None);
                if done {
                    break;
                }
                drop(session);
                let session = load(&backend, cipher).await.unwrap();
                if session.conversation.placed == 900 + ROWS {
                    without += 1;
                    holds_only_the_first(&session, cipher, &one, &two).await;
                } else {
                    with += 1;
                    reads(&session, cipher, &[&one, &two]).await;
                }
            }
            assert!(without > 3 && with > 3, "{without} without, {with} with");
        }
    });
}
