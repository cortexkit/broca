//! Imports whose messages name media without bringing their bytes.

use futures::executor::block_on;

use super::*;
use crate::record::{InputMedia, Record};
use crate::session::{ImportMedia, NewInputMedia};

cipher_tests!(
    a_medium_brought_or_held_once_reads_back_on_every_message_that_names_it,
    a_medium_whose_bytes_nobody_brings_is_refused_with_nothing_written,
    a_medium_named_as_lost_is_kept_as_a_reference_without_bytes,
);

type Archive<'a> = Session<&'a MemoryBackend>;

fn ids_through(n: u64) -> Vec<(String, u64)> {
    (FIRST..FIRST + (n + 1) * ROUND)
        .map(|ordinal| (source_id(ordinal), ordinal))
        .collect()
}

/// Import `n` with the pictures of `label`: one on its first message, one in the result on its
/// third. It brings the bytes of those `brought` keeps.
fn rows(n: u64, label: &str, brought: impl Fn(&NewInputMedia) -> bool) -> Rows {
    let mut rows = Rows::of(n, &[(&call_key(n), None)], label);
    rows.media.retain(brought);
    rows
}

/// The pictures on the messages of import `n`, as a reader of the sealed archive gets them.
async fn sealed_pictures(
    backend: &MemoryBackend,
    cipher: Cipher,
    session: &Archive<'_>,
    n: u64,
) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let part = session.sealed_part().await.unwrap().unwrap();
    let opened = open(backend, cipher, &part).await.unwrap();
    let first = FIRST + n * ROUND;
    let asked = opened.media(first, 1, None).await.unwrap().unwrap();
    let answered = opened.media(first + 2, 0, Some(1)).await.unwrap().unwrap();
    (asked.bytes, answered.bytes)
}

/// The bytes come once: with another message of the same import, whichever is first, or with an
/// earlier import that is still in the open log.
fn a_medium_brought_or_held_once_reads_back_on_every_message_that_names_it(cipher: Cipher) {
    block_on(async {
        // Both messages carry one picture, and only one of them brings it.
        for bringing in [0, 1] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let mut rows = rows(0, "both", |_| true);
            let (asked, _) = pictures("both");
            rows.records[6] = {
                let answer = result("c0", "result", Some(&asked));
                let message = broca_protocol::content::Message::new(
                    broca_protocol::content::Role::Tool,
                    vec![answer],
                );
                input("import-0", crate::record::Placement::Imported, message)
            };
            rows.media[1].bytes.clone_from(&asked);
            rows.media = vec![rows.media.swap_remove(bringing)];
            rows.append(&mut session, ids_through(0)).await.unwrap();
            session.seal_import_end(1).await.unwrap();
            let read = sealed_pictures(&backend, cipher, &session, 0).await;
            assert_eq!(read, (Some(asked.clone()), Some(asked)));
        }

        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let brings = rows(0, "again", |_| true);
        brings.append(&mut session, ids_through(0)).await.unwrap();
        let brings_none = rows(1, "again", |_| false);
        let stored = backend.object_names(&addr()).len();
        brings_none
            .append(&mut session, ids_through(1))
            .await
            .unwrap();
        // Its id map and its receipt, and no picture again.
        assert_eq!(backend.object_names(&addr()).len(), stored + 2);
        session.seal_import_end(1).await.unwrap();
        let (asked, answered) = pictures("again");
        for n in 0..2 {
            let read = sealed_pictures(&backend, cipher, &session, n).await;
            assert_eq!(read, (Some(asked.clone()), Some(answered.clone())), "{n}");
        }
    });
}

fn a_medium_whose_bytes_nobody_brings_is_refused_with_nothing_written(cipher: Cipher) {
    async fn stored(backend: &MemoryBackend) -> (Vec<u8>, u64, Vec<String>, u64) {
        let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
        let mut length = 0;
        for log in backend.log_names(&addr()) {
            length += backend.log_end(&addr(), &log).await.unwrap();
        }
        (head, version, backend.object_names(&addr()), length)
    }
    async fn refused(session: &mut Archive<'_>, rows: Rows, n: u64, said: &str) {
        let backend = *session.backend();
        let (before, next) = (stored(backend).await, session.next_seq());
        let error = rows.append(session, ids_through(n)).await.unwrap_err();
        let SessionError::Fold(error) = error else {
            panic!("{error:?}");
        };
        assert!(error.contains(said), "{error:?} instead of {said:?}");
        assert_eq!(stored(backend).await, before);
        assert_eq!(session.next_seq(), next);
        assert!(!session.poisoned());
    }
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let (asked, answered) = pictures("lost");
        let digest = |bytes: &[u8]| image(bytes).sha256;
        let (first, third) = (FIRST, FIRST + 2);
        let said = format!(
            "message {first} names the medium {} without",
            digest(&asked)
        );
        refused(&mut session, rows(0, "lost", |_| false), 0, &said).await;
        let said = format!(
            "message {third} names the medium {} without",
            digest(&answered)
        );
        let only_asked = rows(0, "lost", |new| new.part.is_none());
        refused(&mut session, only_asked, 0, &said).await;

        // Where a stored object is, only the store says.
        let mut located = rows(0, "lost", |_| true);
        let Record::Input(input) = &mut located.records[1] else {
            unreachable!("an import's first row");
        };
        input.media.push(InputMedia {
            block: 1,
            part: None,
            log: crate::codec::Id128([1; 16]),
            generation: crate::codec::Id128([2; 16]),
            seq: 3,
        });
        let said = format!("message {first} says itself where its media are stored");
        refused(&mut session, located, 0, &said).await;

        // A sealed message has the picture, but nothing says so without a search.
        let whole = rows(0, "lost", |_| true);
        whole.append(&mut session, ids_through(0)).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        let fifth = FIRST + ROUND;
        let said = format!(
            "message {fifth} names the medium {} without",
            digest(&asked)
        );
        refused(&mut session, rows(1, "lost", |_| false), 1, &said).await;
        let whole = rows(1, "lost", |_| true);
        whole.append(&mut session, ids_through(1)).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        let read = sealed_pictures(&backend, cipher, &session, 1).await;
        assert_eq!(read, (Some(asked), Some(answered)));
    });
}

/// Only the picture that is named as lost may come without its bytes. Its message reads back
/// whole, and a later import that has the bytes again stores them for its own message.
fn a_medium_named_as_lost_is_kept_as_a_reference_without_bytes(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        let (asked, answered) = pictures("gone");
        let lost = |bytes: &[u8]| ImportMedia {
            brought: Vec::new(),
            lost: [image(bytes).sha256].into(),
        };
        let without = rows(0, "gone", |_| false);
        let refused = without.append_with(&mut session, lost(&asked), ids_through(0));
        let SessionError::Fold(said) = refused.await.unwrap_err() else {
            panic!("another error");
        };
        let named = image(&answered).sha256;
        assert!(
            said.contains(&format!("names the medium {named} without")),
            "{said}"
        );

        let first = rows(0, "gone", |new| new.part.is_some());
        let media = ImportMedia {
            brought: first.media.clone(),
            ..lost(&asked)
        };
        let written = first.append_with(&mut session, media, ids_through(0));
        written.await.unwrap();
        session.seal_import_end(1).await.unwrap();
        let read = sealed_pictures(&backend, cipher, &session, 0).await;
        assert_eq!(read, (None, Some(answered.clone())));
        let part = session.sealed_part().await.unwrap().unwrap();
        let opened = open(&backend, cipher, &part).await.unwrap();
        let kept = opened.media(FIRST, 1, None).await.unwrap().unwrap();
        assert_eq!(kept.reference, image(&asked));

        let again = rows(1, "gone", |_| true);
        again.append(&mut session, ids_through(1)).await.unwrap();
        session.seal_import_end(1).await.unwrap();
        let read = sealed_pictures(&backend, cipher, &session, 1).await;
        assert_eq!(read, (Some(asked), Some(answered.clone())));
        let read = sealed_pictures(&backend, cipher, &session, 0).await;
        assert_eq!(read, (None, Some(answered)));
    });
}
