//! After a restart the first view of a long chat takes the summary an earlier broca left on disk,
//! and reads only the history sealed since.

use super::long_chat::{grow, mid};
use super::on_disk::OnDisk;
use super::*;
use broca_session_store::synthetic::Long;
use std::sync::atomic::Ordering;

/// Applies the chat's view `version`: a cut ten messages further into the window at each version.
/// Answers how many sealed messages were read beside the actor for its check.
async fn next_view(chat: &OnDisk, version: u64) -> u64 {
    let session = chat.load().await;
    let start = session.conversation.window_start();
    let through = mid(&session, start + 10 * version).await;
    session.close().await.unwrap();
    let view = View::seal(version, vec![Edit::new(version, EditOp::Cut { through })]);
    let summaries = chat.runtime.sealed_view_summaries_for_test();
    let read = summaries.read_by_builds.load(Ordering::Relaxed);
    let answer = chat.send_view(&view).await;
    let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, answer)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
        "{outcome:?}"
    );
    chat.closed().await;
    broca_test_support::wait_until("the summary to be written", || async {
        match summaries.files().unwrap().written() {
            true => Ok(()),
            false => Err("a summary waits".into()),
        }
    })
    .await;
    summaries.read_by_builds.load(Ordering::Relaxed) - read
}

async fn window_start(chat: &OnDisk) -> u64 {
    let session = chat.load().await;
    let start = session.conversation.window_start();
    session.close().await.unwrap();
    start
}

#[tokio::test]
async fn a_restarted_broca_reads_only_what_was_sealed_since_the_last_summary() {
    let chat = OnDisk::seeded("summary-restarted", None).await;
    let long = Long {
        window: 400,
        ..Long::new(5_000)
    };
    let mut session = chat.load().await;
    grow(&mut session, &long, Some("ck-mc")).await;
    session.close().await.unwrap();
    // The last sealed message is read with the window, not summarized.
    let sealed = window_start(&chat).await - 2;
    assert!(sealed > 4_000);
    assert_eq!(next_view(&chat, 2).await, sealed, "nothing was kept before");
    assert_eq!(next_view(&chat, 3).await, 0, "the summary is in memory");

    let chat = chat.restarted().await;
    assert_eq!(next_view(&chat, 4).await, 0, "the summary is on disk");

    // A run applies the newest view and seals at its cut. Nothing summarizes what it sealed
    // before broca stops, as when broca dies between a cut and the write.
    chat.run("applies", None).await;
    let since = window_start(&chat).await - 2 - sealed;
    assert!(since > 20, "the run sealed {since} messages");
    let chat = chat.restarted().await;
    assert_eq!(
        next_view(&chat, 5).await,
        since,
        "only what was sealed since"
    );
    let chat = chat.restarted().await;
    assert_eq!(
        next_view(&chat, 6).await,
        0,
        "the longer summary is on disk"
    );

    // A file that can't be read costs the whole reading, and is replaced.
    let file = chat
        .dir
        .join("restart-cache/sealed-summaries")
        .join(&chat.addr.0);
    std::fs::write(&file, b"not a summary").unwrap();
    let chat = chat.restarted().await;
    assert_eq!(next_view(&chat, 7).await, sealed + since);
    let chat = chat.restarted().await;
    assert_eq!(next_view(&chat, 8).await, 0);

    // What deletes, moves away or archives a chat forgets it through this call.
    assert!(file.exists());
    chat.runtime.forget_sealed_view_summary(&chat.addr);
    assert!(!file.exists());
    let _ = std::fs::remove_dir_all(&chat.dir);
}
