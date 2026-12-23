//! What an import, its seal and a cut read of an archive: only its end, however long it is.

use broca_protocol::content::{Message, Role};
use futures::executor::block_on;
use serde_json::json;

use super::*;
use crate::codec::Message as _;
use crate::fold::conversation::HighMarks;
use crate::fold::operations::Operations;
use crate::record::{Placement, Record};
use crate::session::Recovery;

cipher_tests!(
    an_import_and_its_seal_read_as_much_at_any_length,
    no_seal_reads_more_as_the_archive_grows,
    a_cut_reads_as_much_at_any_length,
    a_cut_and_a_recovery_keep_the_marks_of_the_end_they_leave,
);

/// Which numbers the rows of an archive have: numbers they are counted for, numbers they list,
/// or counted ones where only the very first row also has a `runner_tag_base`, its start in the
/// numbering of the program that ran the chat.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Numbers {
    Counted,
    Listed,
    RunnerBaseFirst,
}

const ALL_NUMBERS: [Numbers; 3] = [Numbers::Counted, Numbers::Listed, Numbers::RunnerBaseFirst];

/// How many rows an import holds, each with one numbered text.
const ROWS: u64 = 2;

fn last_of(n: u64) -> u64 {
    FIRST + (n + 1) * ROWS - 1
}

fn rows(n: u64, numbers: Numbers) -> Rows {
    let run = format!("import-{n}");
    let mut records = vec![start(&run, true)];
    for ordinal in FIRST + n * ROWS..=last_of(n) {
        let base = TAG_BEFORE + ordinal - FIRST;
        let message = Message::new(Role::User, vec![text(&format!("text {ordinal}"))]);
        records.push(input(&run, Placement::Imported, message));
        let mut row = facts(ordinal, source_id(ordinal), base, false);
        let Record::EntryFacts(facts) = &mut row else {
            unreachable!("`facts` builds entry facts");
        };
        let facts = Arc::make_mut(facts);
        if numbers == Numbers::Listed {
            let listed = json!({"part_numbers": [base + 1]});
            facts.imported_display =
                Some(Box::new(broca_protocol::json::Json::from_value(&listed)));
        }
        if numbers == Numbers::RunnerBaseFirst && ordinal == FIRST {
            facts.runner_tag_base = Some(7);
        }
        records.push(row);
    }
    records.push(end(&run));
    Rows {
        records,
        media: Vec::new(),
    }
}

/// How far the numbers have come after import `n`.
fn marks(n: u64, numbers: Numbers) -> HighMarks {
    let number = TAG_BEFORE + (n + 1) * ROWS;
    let runner = match numbers {
        Numbers::Counted => 0,
        Numbers::Listed => number,
        Numbers::RunnerBaseFirst => 7,
    };
    HighMarks { number, runner }
}

fn ids_through(n: u64) -> Vec<(String, u64)> {
    (FIRST..=last_of(n))
        .map(|ordinal| (source_id(ordinal), ordinal))
        .collect()
}

async fn step(session: &mut Session<&MemoryBackend>, n: u64, numbers: Numbers) {
    let rows = rows(n, numbers);
    rows.append(session, ids_through(n)).await.unwrap();
    session.seal_import_end(1).await.unwrap();
}

/// What each step of import `n` reads: objects fetched from storage, and reads of a log.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Reads {
    prepare: (usize, usize),
    append: (usize, usize),
    seal: (usize, usize),
}

async fn counted_step(
    backend: &MemoryBackend,
    session: &mut Session<&MemoryBackend>,
    n: u64,
    numbers: Numbers,
) -> Reads {
    let now = || (backend.object_reads(), backend.log_reads());
    let since = |before: (usize, usize)| (now().0 - before.0, now().1 - before.1);
    let rows = rows(n, numbers);
    let before = now();
    let prepared = session
        .prepare_import(
            &rows.records,
            Vec::new(),
            ids_through(n),
            &import_receipt(),
            None,
        )
        .await
        .unwrap();
    let prepare = since(before);
    let before = now();
    session
        .append_import_batch(&prepared, &prepared.records)
        .await
        .unwrap();
    let append = since(before);
    let before = now();
    session.seal_import_end(1).await.unwrap();
    Reads {
        prepare,
        append,
        seal: since(before),
    }
}

/// The tenth and the hundredth import, by the writer that made the ones before it and by one
/// that just opened the archive.
fn an_import_and_its_seal_read_as_much_at_any_length(cipher: Cipher) {
    block_on(async {
        for numbers in ALL_NUMBERS {
            for reopened in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = archive(&backend, cipher).await;
                let mut counted = Vec::new();
                for n in 0..100 {
                    if n == 9 || n == 99 {
                        if reopened {
                            session.close().await.unwrap();
                            session = load(&backend, cipher).await;
                        }
                        let reads = counted_step(&backend, &mut session, n, numbers).await;
                        counted.push(reads);
                    } else {
                        step(&mut session, n, numbers).await;
                    }
                    assert_eq!(session.conversation.high_marks, Some(marks(n, numbers)));
                }
                // Only a writer that just opened the archive has to read its id map.
                let reads = Reads {
                    prepare: (usize::from(reopened), 0),
                    append: (0, 0),
                    seal: (5, 1),
                };
                assert_eq!(counted, [reads, reads], "{numbers:?}, reopened: {reopened}");
            }
        }
    });
}

/// A seal reads the newest id map and the one before it, the last page of both directories, and
/// the root of the index of ids and call keys. Every eighth one also merges the index's eight
/// newest runs, and every 64th one merges twice. The directories grow by a level of pages with
/// the 256th segment and then with the 65,536th.
fn no_seal_reads_more_as_the_archive_grows(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        for n in 0..320 {
            let reads = counted_step(&backend, &mut session, n, Numbers::Counted).await;
            assert_eq!((reads.prepare, reads.append), ((0, 0), (0, 0)));
            let merges = usize::from(n % 8 == 7) + usize::from(n % 64 == 63);
            let levels = if n <= 256 { 1 } else { 2 };
            let most = 3 + 2 * levels + 16 * merges;
            assert!(reads.seal.0 <= most, "import {n}: {reads:?}, not {most}");
            assert_eq!(reads.seal.1, 1);
        }
    });
}

/// A cut of the last import, of the one before it too, and one that falls in the open log.
fn a_cut_reads_as_much_at_any_length(cipher: Cipher) {
    block_on(async {
        for numbers in ALL_NUMBERS {
            for dropped in 0..3 {
                let mut counted = Vec::new();
                for imports in [10, 100] {
                    let backend = MemoryBackend::default();
                    let mut session = archive(&backend, cipher).await;
                    for n in 0..imports {
                        step(&mut session, n, numbers).await;
                    }
                    if dropped == 0 {
                        let rows = rows(imports, numbers);
                        let ids = ids_through(imports);
                        rows.append(&mut session, ids).await.unwrap();
                    }
                    session.close().await.unwrap();
                    let mut session = load(&backend, cipher).await;
                    let before = (backend.object_reads(), backend.log_reads());
                    let kept = imports - 1 - dropped;
                    session.cut_import(last_of(kept), 0, 2).await.unwrap();
                    counted.push((
                        backend.object_reads() - before.0,
                        backend.log_reads() - before.1,
                    ));
                    assert_eq!(session.conversation.high_marks, Some(marks(kept, numbers)));
                }
                assert_eq!(counted[0], counted[1], "{numbers:?}, {dropped} dropped");
            }
        }
    });
}

/// The marks and the knowledge of runs are the same after a cold reopen, and after a recovery
/// that rebuilt the state from a sealed copy or from the head, and imports go on from there.
fn a_cut_and_a_recovery_keep_the_marks_of_the_end_they_leave(cipher: Cipher) {
    async fn damaged(backend: &MemoryBackend, session: Session<&MemoryBackend>, cipher: Cipher) {
        session.close().await.unwrap();
        // What a second writer appends names the record before it, so the recovery can prove that
        // no record was lost with the damaged start of the log.
        let session = load(backend, cipher).await;
        let (log, end) = session.open_log();
        session.close().await.unwrap();
        let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
        bytes[60] ^= 0x40;
        backend.set_log(&addr(), &log, bytes);
        let key = deployment(cipher);
        let recovered = Session::recover(backend, addr(), &triple(), &key, 3).await;
        assert!(matches!(recovered.unwrap(), Recovery::Recovered(_)));
    }
    block_on(async {
        for numbers in ALL_NUMBERS {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            for n in 0..4 {
                step(&mut session, n, numbers).await;
            }
            session.cut_import(last_of(1), 0, 2).await.unwrap();
            let expected = Some(marks(1, numbers));
            assert_eq!(session.conversation.high_marks, expected);
            session.close().await.unwrap();
            let session = load(&backend, cipher).await;
            assert_eq!(session.conversation.high_marks, expected);
            damaged(&backend, session, cipher).await;
            let mut session = load(&backend, cipher).await;
            assert_eq!(session.operations.native_run, Some(false));
            // The recovery's own message starts above every number, those of dropped messages
            // too. Without it the marks are the kept messages' again.
            assert_eq!(session.conversation.placed, last_of(1) + 1);
            session.cut_import(last_of(1), 0, 4).await.unwrap();
            assert_eq!(session.conversation.high_marks, expected);
            step(&mut session, 2, numbers).await;
            assert_eq!(session.conversation.high_marks, Some(marks(2, numbers)));

            // An archive that never sealed anything: its first state comes from the head.
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let first = rows(0, numbers);
            first.append(&mut session, ids_through(0)).await.unwrap();
            damaged(&backend, session, cipher).await;
            let session = load(&backend, cipher).await;
            assert_eq!(session.conversation.placed, last_of(0));
            let expected = Some(marks(0, numbers));
            assert_eq!(session.conversation.high_marks, expected);
            assert_eq!(session.operations.native_run, Some(false));
        }

        // Neither is stored for a session of another kind, so its state keeps the bytes it had.
        let backend = MemoryBackend::default();
        let session = chat(&backend, cipher, 2, 1).await;
        assert_eq!(session.conversation.high_marks, None);
        assert_eq!(session.operations.native_run, None);
        let without = Operations::encode(&session.operations);
        let mut with = Operations::clone(&session.operations);
        with.native_run = Some(false);
        assert_ne!(Operations::encode(&with), without);
    });
}
