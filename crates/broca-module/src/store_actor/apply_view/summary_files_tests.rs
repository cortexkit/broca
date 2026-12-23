//! A summary read back from disk and extended decides as one made of the whole history, and a file
//! that was written for another history, or damaged, is ignored.

use super::*;
use crate::store_actor::apply_view::{build::SealedHistory, summary_files::SummaryFiles};
use broca_session_store::codec::Id128;
use broca_session_store::record::{EnrolledEntries, EnrolledEntry, EnrollmentOverlayRef};
use broca_session_store::session::EnrollmentOverlay;

fn state_root(name: &str) -> std::path::PathBuf {
    let root = broca_test_support::scratch_root().join(format!("{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

/// What an enrollment over the first `through` messages decides: every third is suppressed.
fn overlay(through: u64) -> EnrollmentOverlay {
    let entries = (1..=through)
        .map(|ordinal| EnrolledEntry {
            ordinal,
            tag_base: 0,
            written_at_ms: 1,
            suppressed: ordinal.is_multiple_of(3),
            notice: None,
        })
        .collect();
    EnrollmentOverlay::new(Arc::new(EnrolledEntries { entries }), 1).unwrap()
}

/// The history of a session that enrolled.
fn enrolled(history: &History, seq: u64) -> History {
    History {
        enrollment: Some(EnrollmentOverlayRef {
            log: Id128([1; 16]),
            generation: Id128([2; 16]),
            seq,
        }),
        ..history.clone()
    }
}

struct Chat {
    actor: StoreActor<&'static MemoryBackend>,
    backend: &'static MemoryBackend,
    history: History,
    overlay: Option<EnrollmentOverlay>,
    before: u64,
}

impl Chat {
    async fn new(messages: Vec<Message>, window_start: u64) -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let actor = fixture_on(backend, messages, window_start, None).await;
        Self {
            history: History::of(&actor.session),
            before: actor.summary_before(),
            overlay: None,
            actor,
            backend,
        }
    }

    fn enroll(&mut self, through: u64) {
        self.overlay = Some(overlay(through));
        self.history = enrolled(&self.history, through);
    }

    fn sealed(&self) -> SealedHistory<&'static MemoryBackend> {
        SealedHistory {
            records: self.actor.session.stored_records(self.backend),
            rules: self.actor.session.sealed_conversation(),
            window: self.actor.session.conversation.window_start(),
            overlay: self.overlay.clone(),
        }
    }

    /// The summary of the messages before ordinal `before`, continuing `from`.
    async fn summary(&self, from: Option<SealedSummary>, before: u64) -> SealedSummary {
        let from = from.unwrap_or_else(|| SealedSummary::new(self.history.clone(), 1));
        self.sealed()
            .summarize(from, before, &Default::default())
            .await
            .unwrap()
    }

    /// The summary `files` keep for this chat, when it still fits.
    async fn kept(&self, files: &SummaryFiles) -> Option<SealedSummary> {
        let address = self.actor.session.address();
        self.sealed()
            .kept(files, address, &self.history, self.before)
            .await
    }
}

#[tokio::test]
async fn a_summary_continued_from_disk_is_the_one_made_of_the_whole_history() {
    let root = state_root("summary-files-continued");
    let (mut running, mut suppressed) = (0, 0);
    for seed in 0..60usize {
        let (messages, window_start) = generated(seed);
        let mut chat = Chat::new(messages, window_start).await;
        let address = chat.actor.session.address().clone();
        if seed % 2 == 1 {
            chat.enroll(chat.before / 2);
            suppressed += 1;
        }
        let whole = chat.summary(None, chat.before).await;
        for before in [2, chat.before / 3, chat.before - 1, chat.before] {
            // Each read is by a broca that holds nothing else of the files.
            let earlier = chat.summary(None, before).await;
            SummaryFiles::under(&root)
                .write(&address, &earlier)
                .unwrap();
            let kept = chat.kept(&SummaryFiles::under(&root)).await.unwrap();
            assert_eq!(kept, earlier, "seed {seed}, before {before}");
            let continued = chat.summary(Some(kept), chat.before).await;
            assert_eq!(continued, whole, "seed {seed}, continued from {before}");
        }
        running += whole.ordinals().map_or(0, |ordinals| ordinals.count());
    }
    assert!(running > 100 && suppressed == 30);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_file_of_another_history_or_a_damaged_one_is_ignored() {
    let root = state_root("summary-files-ignored");
    let files = SummaryFiles::under(&root);
    let (messages, window_start) = generated(7);
    let mut chat = Chat::new(messages.clone(), window_start).await;
    let address = chat.actor.session.address().clone();
    let file = root.join("restart-cache/sealed-summaries").join(&address.0);
    let summary = chat.summary(None, chat.before).await;
    let history = chat.history.clone();
    files.write(&address, &summary).unwrap();
    assert_eq!(chat.kept(&files).await, Some(summary.clone()));

    // An undo raises the history version, a repair draws a new incarnation, and an enrollment
    // changes how earlier messages are served.
    let mut undone = history.clone();
    undone.replaced();
    let repaired = History {
        incarnation: [9; 16],
        ..history.clone()
    };
    for other in [undone, repaired, enrolled(&history, 5)] {
        chat.history = other;
        assert_eq!(chat.kept(&files).await, None, "{:?}", chat.history);
    }
    chat.history = enrolled(&history, 6);
    let of_enrolled = SealedSummary {
        history: enrolled(&history, 5),
        ..summary.clone()
    };
    files.write(&address, &of_enrolled).unwrap();
    assert_eq!(chat.kept(&files).await, None, "another enrollment");
    chat.history = history;

    // Sealed history that ends before the summary does.
    files.write(&address, &summary).unwrap();
    let before = std::mem::replace(&mut chat.before, summary.before - 1);
    assert_eq!(chat.kept(&files).await, None);
    chat.before = before;

    // A folder put back from a backup, and continued: as many messages under the same history,
    // but others.
    let (ordinal, mid) = summary.newest.clone().unwrap();
    let other = SealedSummary {
        newest: Some((ordinal, format!("{mid}0"))),
        ..summary.clone()
    };
    files.write(&address, &other).unwrap();
    assert_eq!(chat.kept(&files).await, None);

    // Files another rule made, or that aren't whole.
    files.write(&address, &summary).unwrap();
    assert!(chat.kept(&files).await.is_some());
    let whole = std::fs::read(&file).unwrap();
    for bytes in [
        Vec::new(),
        whole[..whole.len() - 1].to_vec(),
        whole.iter().map(|byte| byte ^ 1).collect(),
    ] {
        std::fs::write(&file, bytes).unwrap();
        assert_eq!(chat.kept(&files).await, None);
    }
    files.write_by_rule(&address, &summary, u32::MAX).unwrap();
    assert_eq!(chat.kept(&files).await, None);

    // A summary that ends before the first id can't be checked later: none is written.
    std::fs::remove_file(&file).unwrap();
    let unnamed = SealedSummary {
        newest: None,
        ..summary
    };
    files.write(&address, &unnamed).unwrap();
    assert!(!file.exists());
    let _ = std::fs::remove_dir_all(&root);
}

/// Taking a summary from disk reads the one message that proves it still fits, however long the
/// history is.
#[tokio::test]
async fn taking_a_summary_from_disk_reads_a_bounded_number_of_objects() {
    let root = state_root("summary-files-reads");
    let (mut whole_reads, mut kept_reads) = (Vec::new(), Vec::new());
    for messages in [3_000u64, 12_000] {
        // Texts that don't compress, so reading a message costs its length.
        let mut words = 7u64;
        let mut unlike = || {
            let word = |_| {
                words = words
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                format!("{words:016x}")
            };
            text(Role::User, &(0..20).map(word).collect::<String>())
        };
        let messages: Vec<_> = (0..messages).map(|_| unlike()).collect();
        let window_start = messages.len() as u64 - 20;
        let chat = Chat::new(messages, window_start).await;
        let address = chat.actor.session.address().clone();
        let files = SummaryFiles::under(&root);
        let bytes = chat.backend.object_bytes_read();
        let earlier = chat.summary(None, chat.before - 50).await;
        whole_reads.push(chat.backend.object_bytes_read() - bytes);
        files.write(&address, &earlier).unwrap();

        let (reads, bytes) = (
            chat.backend.object_reads(),
            chat.backend.object_bytes_read(),
        );
        let kept = chat.kept(&files).await.expect("it fits");
        let summary = chat.summary(Some(kept), chat.before).await;
        let reads = chat.backend.object_reads() - reads;
        let bytes = chat.backend.object_bytes_read() - bytes;
        assert_eq!(summary.before, chat.before);
        assert!(reads <= 12, "{window_start} sealed messages: {reads} reads");
        kept_reads.push(bytes);
    }
    assert!(whole_reads[1] > 3 * whole_reads[0], "{whole_reads:?}");
    assert!(
        kept_reads.iter().all(|bytes| bytes * 5 < whole_reads[0]),
        "{kept_reads:?} bytes, where the whole histories take {whole_reads:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// What the rule decides about one history of every kind of message. When this fails because
/// the rule was changed, or the projection it reads, raise `RULE` in `summary_files` together with
/// the expected summary here: files written before then hold what the old rule decided.
#[tokio::test]
async fn the_rule_decides_as_its_number_says() {
    let (mut messages, _) = generated(9);
    messages.push(text(Role::System, "system"));
    messages.extend(["", "tail", "tail"].map(|tail| text(Role::User, tail)));
    let window_start = messages.len() as u64;
    let mut chat = Chat::new(messages, window_start).await;
    let decided = |summary: SealedSummary| {
        (
            summary.before,
            summary.running,
            summary.last_visible,
            summary.last_non_system,
        )
    };
    let served = decided(chat.summary(None, chat.before).await);
    chat.enroll(94);
    let enrolled = decided(chat.summary(None, chat.before).await);
    // The assistant messages with a call whose result came in a second message, then the system
    // message at the end and the newest visible message before it. The enrollment suppresses 54.
    let expected = |running: &[u64]| (97, Some(running.to_vec()), Some(95), Some(92));
    assert_eq!(super::super::summary_files::RULE, 1);
    assert_eq!(served, expected(&[16, 35, 54, 73, 92]));
    assert_eq!(enrolled, expected(&[16, 35, 73, 92]));
}
