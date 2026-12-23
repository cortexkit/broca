//! A session that continues a chat keeps the parts holding the chat's older messages in its head,
//! exactly as they were published, whatever rewrites the head later.

use std::path::{Path, PathBuf};

use super::*;
use crate::codec::ByteBuf;
use crate::head::{EarlierPart, EarlierParts, SessionBeginning, WrappedKey};
use crate::keys::wrap_with_id;
use crate::session::restore::{restore, Restored};
use crate::session::{Carry, Cold, PartRef, PartThrough, Reverted};

cipher_tests!(
    a_replacement_publishes_the_beginning_with_its_first_head,
    a_beginning_that_cannot_be_true_is_refused_with_nothing_written,
    a_session_keeps_the_beginning_it_has,
    a_stored_head_whose_earlier_parts_are_wrong_is_refused,
    an_interrupted_publication_finishes_with_its_beginning,
    seals_and_a_collection_keep_the_beginning,
    a_cold_mark_keeps_the_beginning,
    a_recovery_and_a_repair_keep_the_beginning,
    a_restore_keeps_the_beginning,
    reverts_keep_the_beginning,
);

const FIRST: u64 = 1_401;
const TAGS: u64 = 9_311;

fn part(first: u64, tag_before: u64, ordinal: u64, tag_checkpoint: u64) -> EarlierPart {
    EarlierPart {
        store: "thalamus-harness".into(),
        part: PartRef {
            locator: format!("p1.fedcba9876543210.{}", "c".repeat(64)),
            incarnation: "d".repeat(32),
            position: format!("s1.{ordinal}"),
            first,
            tag_before,
            through: PartThrough {
                ordinal,
                mid: format!("old-{ordinal}"),
                tag_checkpoint,
            },
        },
    }
}

fn beginning() -> SessionBeginning {
    SessionBeginning {
        start: SessionStart {
            first_ordinal: FIRST,
            tag_before: TAGS,
        },
        earlier: vec![part(1, 0, 900, 40), part(901, 40, 1_400, TAGS)],
    }
}

/// The empty session a chat's import replaces.
async fn empty(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    let deployment = deployment(cipher);
    Session::create(backend, addr(), triple(), &deployment, false)
        .await
        .unwrap()
}

/// A session in `backend` that continues a chat at [`beginning`].
async fn continuing<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    let live = MemoryBackend::default();
    let session = empty(&live, cipher).await;
    session
        .stage_replacement(backend, 7, Some(beginning()))
        .await
        .unwrap()
}

/// The stored head, a writer's next load, a view and the pinned sealed reader all give the
/// beginning that was published.
async fn keeps<B: SessionBackend + Copy>(backend: B, cipher: Cipher) {
    let SessionBeginning { start, earlier } = beginning();
    let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (head, _) = head::open(&stored, &deployment(cipher)).unwrap();
    assert_eq!(head.start, Some(start));
    let parts = EarlierParts {
        parts: earlier.clone(),
    };
    assert_eq!(head.earlier, Some(parts));
    assert_eq!(head.features, [SEALED_IMPORT_FEATURE]);

    let answers = |session: &Session<B>| {
        assert_eq!(session.first_ordinal(), FIRST);
        assert_eq!(session.tag_before(), TAGS);
        assert_eq!(session.earlier(), earlier);
        assert!(session.conversation.window_start() >= FIRST);
    };
    let deployment = deployment(cipher);
    answers(
        &Session::view(backend, addr(), &triple(), &deployment)
            .await
            .unwrap(),
    );
    let pinned = pin(backend, cipher).await.unwrap().unwrap();
    assert_eq!(pinned.first_ordinal(), FIRST);
    assert_eq!(pinned.tag_before(), TAGS);
    assert_eq!(pinned.earlier(), earlier);
    answers(&load(backend, cipher).await.unwrap());
}

fn of_run(mut record: Record, run: &str) -> Record {
    match &mut record {
        Record::RunStart(start) => {
            start.seeded = None;
            start.send_id = Some(format!("send-{run}"));
            start.written_at_ms = Some(1);
        }
        Record::Input(input) => input.run_id = run.into(),
        Record::Assistant(assistant) => assistant.run_id = run.into(),
        _ => {}
    }
    record
}

/// Appends finished runs `from..to` of a question and an answer, and gives the questions' ids.
async fn runs<B: SessionBackend>(session: &mut Session<B>, from: u64, to: u64) -> Vec<String> {
    let mut mids = Vec::new();
    for n in from..to {
        let run = format!("run-{n}");
        let ordinal = session.conversation.placed + 1;
        let tag = TAGS + 2 * n;
        let mid = session.message_id(2);
        let question = [
            of_run(imports::start(&run), &run),
            of_run(input(vec![text(&format!("ask {n}"))]), &run),
            facts(ordinal, mid.clone(), tag, None),
        ];
        session.append(&question, true).await.unwrap();
        mids.push(mid);
        let answer = [
            of_run(assistant(vec![text(&format!("answer {n}"))]), &run),
            facts(ordinal + 1, session.message_id(1), tag + 1, None),
        ];
        session.append(&answer, true).await.unwrap();
        session.append(&[imports::end(&run)], true).await.unwrap();
    }
    mids
}

fn a_replacement_publishes_the_beginning_with_its_first_head(cipher: Cipher) {
    block_on(async {
        let folder = Folder::new();
        let local = LocalBackend::new(&folder.0);
        let staged = continuing(&local, cipher).await;
        assert_eq!(folder.features(), [SEALED_IMPORT_FEATURE]);
        assert_eq!(staged.conversation.placed, FIRST - 1);
        assert_eq!(staged.operations.tag_high_water, TAGS);
        staged.close().await.unwrap();
        keeps(&local, cipher).await;

        // A session that starts its chat says so, and names no earlier part.
        let live = MemoryBackend::default();
        let session = empty(&live, cipher).await;
        assert_eq!((session.first_ordinal(), session.tag_before()), (1, 0));
        assert!(session.earlier().is_empty());
        // One that continues a chat doesn't have to say where the messages before it are.
        let elsewhere = MemoryBackend::default();
        let unnamed = SessionBeginning {
            earlier: Vec::new(),
            ..beginning()
        };
        let staged = session
            .stage_replacement(&elsewhere, 7, Some(unnamed))
            .await
            .unwrap();
        assert_eq!(staged.first_ordinal(), FIRST);
        assert!(staged.earlier().is_empty());
        assert_eq!(staged.head().earlier, None);
    });
}

fn a_beginning_that_cannot_be_true_is_refused_with_nothing_written(cipher: Cipher) {
    type Change = fn(&mut SessionBeginning);
    let cases: [(&str, Change); 4] = [
        ("first_ordinal is 0", |it| it.start.first_ordinal = 0),
        (
            "the earlier parts don't end where the session starts",
            |it| it.start.first_ordinal += 1,
        ),
        (
            "the earlier parts' messages don't follow each other",
            |it| it.earlier.swap(0, 1),
        ),
        ("an earlier part's store name is malformed", |it| {
            it.earlier[0].store = "A".into()
        }),
    ];
    block_on(async {
        let live = MemoryBackend::default();
        let session = empty(&live, cipher).await;
        for (reason, change) in cases {
            let folder = Folder::new();
            let mut changed = beginning();
            change(&mut changed);
            let staging = LocalBackend::new(&folder.0);
            let error = session
                .stage_replacement(&staging, 7, Some(changed))
                .await
                .err()
                .expect("a refusal");
            assert_eq!(refused_start(&error), Some(reason), "{error:?}");
            assert_eq!(std::fs::read_dir(&folder.0).unwrap().count(), 0, "{reason}");
        }
    });
}

/// Staging a session that already begins somewhere keeps that, and never moves it.
fn a_session_keeps_the_beginning_it_has(cipher: Cipher) {
    block_on(async {
        // `continuing` leaves a staged head behind that names the log it replaced, and such a
        // session is never replaced again. So this one is written by hand.
        let backend = MemoryBackend::default();
        let session = try_create(&backend, cipher, beginning().start)
            .await
            .unwrap();
        session.close().await.unwrap();
        rewrite_head(&backend, cipher, |head| {
            head.earlier = Some(EarlierParts {
                parts: beginning().earlier,
            });
        })
        .await;
        let session = load(&backend, cipher).await.unwrap();

        for given in [None, Some(beginning())] {
            let staging = MemoryBackend::default();
            let staged = session.stage_replacement(&staging, 7, given).await.unwrap();
            staged.close().await.unwrap();
            keeps(&staging, cipher).await;
        }
        let mut other = beginning();
        other.earlier[0].store = "broca".into();
        let unnamed = SessionBeginning {
            earlier: Vec::new(),
            ..beginning()
        };
        for given in [other, unnamed] {
            let staging = MemoryBackend::default();
            assert!(matches!(
                session.stage_replacement(&staging, 7, Some(given)).await,
                Err(SessionError::Fold(_))
            ));
            assert!(staging.read_head(&addr()).await.unwrap().is_none());
        }
    });
}

/// A head some other program wrote is refused by every way of opening it, also while its
/// creation isn't finished, and nothing is written.
fn a_stored_head_whose_earlier_parts_are_wrong_is_refused(cipher: Cipher) {
    let parts = |parts| Some(EarlierParts { parts });
    block_on(async {
        for creating in [false, true] {
            let backend = stored(cipher, creating).await;
            rewrite_head(&backend, cipher, |head| head.earlier = parts(Vec::new())).await;
            refuses_to_open(&backend, cipher, "the list of earlier parts is empty").await;

            let backend = stored(cipher, creating).await;
            rewrite_head(&backend, cipher, |head| {
                head.earlier = parts(vec![part(1, 0, 899, 40)]);
            })
            .await;
            let reason = "the earlier parts don't end where the session starts";
            refuses_to_open(&backend, cipher, reason).await;

            let backend = stored(cipher, creating).await;
            rewrite_head(&backend, cipher, |head| {
                head.earlier = parts(vec![part(1, 0, 900, 40)]);
                head.start = None;
                head.features.clear();
            })
            .await;
            refuses_to_open(&backend, cipher, "earlier parts without a start").await;
        }
    });
}

fn an_interrupted_publication_finishes_with_its_beginning(cipher: Cipher) {
    block_on(async {
        let live = MemoryBackend::default();
        let session = empty(&live, cipher).await;
        let mut interrupted = 0;
        for writes in 1.. {
            let backend = MemoryBackend::default();
            backend.crash_after(Some(writes));
            let staged = session
                .stage_replacement(&backend, 7, Some(beginning()))
                .await;
            backend.crash_after(None);
            if staged.is_ok() {
                break;
            }
            interrupted += 1;
            load(&backend, cipher).await.unwrap().close().await.unwrap();
            keeps(&backend, cipher).await;
        }
        assert!(interrupted >= 3, "{interrupted} cuts");
    });
}

fn seals_and_a_collection_keep_the_beginning(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = continuing(&backend, cipher).await;
        runs(&mut session, 0, 4).await;
        for (sealed, now) in [(4, 100), (6, 200)] {
            let cut = FIRST + sealed;
            let done = session.seal_at_entry(cut, &Carry::default(), now).await;
            assert!(done.unwrap().is_some());
            assert_eq!(session.conversation.window_start(), cut);
            assert_eq!(session.earlier(), beginning().earlier);
        }
        let grace = crate::session::GRACE_MS;
        assert!(session.collect(200 + 2 * grace).await.unwrap() > 0);
        session.close().await.unwrap();
        keeps(&backend, cipher).await;

        // The data key wrapped again, under another deployment key.
        if cipher == Cipher::XChaCha20Poly1305 {
            let other = DeploymentKey::new(9, &[8; 32]);
            let (stored, version) = backend.read_head(&addr()).await.unwrap().unwrap();
            let (mut head, key) = head::open(&stored, &deployment(cipher)).unwrap();
            let (deployment, wrapped) = wrap_with_id(&other, &head.session_id, &key).unwrap();
            head.keys = vec![WrappedKey {
                id: key.id,
                deployment,
                wrapped: ByteBuf(wrapped),
            }];
            backend
                .write_head(
                    &addr(),
                    &head::seal(&head, &key),
                    Some(version),
                    version + 1,
                )
                .await
                .unwrap();
            let session = Session::load(&backend, addr(), &triple(), &other).await;
            let session = session.unwrap();
            assert_eq!(session.first_ordinal(), FIRST);
            assert_eq!(session.earlier(), beginning().earlier);
            assert_eq!(session.entries(0, 100).await.unwrap().len(), 8);
        }
    });
}

fn a_cold_mark_keeps_the_beginning(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = continuing(&backend, cipher).await;
        runs(&mut session, 0, 2).await;
        let cold = session.cold(1_000_000, 10, &Carry::default()).await;
        assert!(matches!(cold, Ok(Cold::Applied { .. })), "{cold:?}");
        session.close().await.unwrap();
        let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
        let (head, _) = head::open(&stored, &deployment(cipher)).unwrap();
        assert_eq!(head.cold_since_ms, Some(1_000_000));
        keeps(&backend, cipher).await;
    });
}

/// Damages the byte at `at` of the open log and recovers. Returns whether records were lost.
async fn recovers(backend: &MemoryBackend, cipher: Cipher, at: u64) -> bool {
    let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (head, _) = head::open(&stored, &deployment(cipher)).unwrap();
    let log = head.open_log.unwrap().change;
    let end = backend.log_end(&addr(), &log).await.unwrap();
    let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
    bytes[at as usize] ^= 0x40;
    backend.set_log(&addr(), &log, bytes);
    assert!(matches!(
        load(backend, cipher).await,
        Err(SessionError::NeedsRecovery)
    ));
    let recovered = Session::recover(backend, addr(), &triple(), &deployment(cipher), 1_000).await;
    let Ok(Recovery::Recovered(recovered)) = recovered else {
        panic!("nothing was recovered");
    };
    recovered.loss_aware
}

fn a_recovery_and_a_repair_keep_the_beginning(cipher: Cipher) {
    block_on(async {
        // The first log's checkpoint is rebuilt from the head, and nothing is lost.
        let backend = MemoryBackend::default();
        let mut session = continuing(&backend, cipher).await;
        runs(&mut session, 0, 1).await;
        session.close().await.unwrap();
        load(&backend, cipher).await.unwrap().close().await.unwrap();
        assert!(!recovers(&backend, cipher, 60).await);
        keeps(&backend, cipher).await;
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(session.conversation.placed, FIRST + 1);

        // Records are lost: a run the damage interrupted is closed, and history is changed.
        let backend = MemoryBackend::default();
        let mut session = continuing(&backend, cipher).await;
        runs(&mut session, 0, 1).await;
        session
            .append(&[of_run(imports::start("open"), "open")], true)
            .await
            .unwrap();
        let at = session.open_log().1;
        let ordinal = session.conversation.placed + 1;
        let lost = [
            of_run(input(vec![text("lost")]), "open"),
            facts(ordinal, session.message_id(1), TAGS + 10, None),
        ];
        session.append(&lost, false).await.unwrap();
        drop(session);
        assert!(recovers(&backend, cipher, at + 60).await);
        keeps(&backend, cipher).await;
    });
}

fn files(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

/// A backup that lists the store before a seal and reads the head after it lacks what the seal
/// made. The restore goes back to the head before it, under a new incarnation.
fn a_restore_keeps_the_beginning(cipher: Cipher) {
    let folder = Folder::new();
    let local = LocalBackend::new(&folder.0);
    block_on(async {
        let mut session = continuing(&local, cipher).await;
        runs(&mut session, 0, 2).await;
        let incarnation = session.head().incarnation;
        let before = files(&folder.0);
        session.seal(None, 1_000).await.unwrap();
        drop(session);
        let heads = folder.0.join("heads");
        for made in files(&folder.0) {
            if !before.contains(&made) && !made.starts_with(&heads) {
                std::fs::remove_file(made).unwrap();
            }
        }
        // The backend above still has the removed log open; the restored copy is a new process's.
        let local = LocalBackend::new(&folder.0);
        assert!(load(&local, cipher).await.is_err());
        let restored = restore(&local, &addr(), &deployment(cipher), 42).await;
        assert!(
            matches!(restored, Ok(Restored::Repaired { .. })),
            "{restored:?}"
        );
        let session = load(&local, cipher).await.unwrap();
        assert_ne!(session.head().incarnation, incarnation);
        assert_eq!(session.conversation.placed, FIRST + 3);
        session.close().await.unwrap();
        keeps(&local, cipher).await;
    });
}

/// An undo in the open log, one into sealed history, and one of the session's first message, which
/// leaves the replacing message at the session's first number.
fn reverts_keep_the_beginning(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = continuing(&backend, cipher).await;
        let mids = runs(&mut session, 0, 5).await;
        let cut = FIRST + 4;
        let sealed = session.seal_at_entry(cut, &Carry::default(), 1).await;
        assert!(sealed.unwrap().is_some());
        let undone = [(4, FIRST + 8), (1, FIRST + 2), (0, FIRST)];
        for ((target, ordinal), tag_high) in undone.into_iter().zip(TAGS + 100..) {
            let run = format!("resend-{target}");
            let resend = vec![
                of_run(imports::start(&run), &run),
                of_run(input(vec![text(&run)]), &run),
                facts(0, String::new(), tag_high, None),
            ];
            let reverted = session
                .revert(&mids[target], resend, Some(tag_high), 2)
                .await;
            let Ok(Reverted::Applied { ordinal: at, .. }) = reverted else {
                panic!("{reverted:?}");
            };
            assert_eq!(at, ordinal);
            session.append(&[imports::end(&run)], true).await.unwrap();
            let entries = session.entries(0, 100).await.unwrap();
            assert_eq!(entries.first().unwrap().ordinal, FIRST);
            assert_eq!(entries.last().unwrap().ordinal, ordinal);
            assert_eq!(entry_text(entries.last().unwrap()), run);
            assert_eq!(session.earlier(), beginning().earlier);
        }
        session.close().await.unwrap();
        keeps(&backend, cipher).await;
    });
}
