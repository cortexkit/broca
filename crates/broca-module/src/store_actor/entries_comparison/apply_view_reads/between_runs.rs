//! What an open chat keeps of its window between runs shows on a line of its own in the memory
//! report, and goes when the chat is closed for being idle.

use super::*;
use crate::store_actor::memory_tests::report;
use crate::store_actor::tests::idle;

#[tokio::test]
async fn an_idle_chat_reports_the_window_it_keeps_and_closing_it_drops_the_window() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::<MemoryParts>::default());
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let actor = actor(
        session,
        parts,
        Some(Arc::clone(&gate)),
        Some(Arc::clone(&hold)),
    );
    let compaction = Arc::downgrade(&actor.compaction_session);
    let (commands, served) = serve_until_idle(actor, backend);
    let sent = send_planned(
        &commands,
        "seed",
        untooled("start"),
        "plan-1",
        Some(compacting_manifest(false)),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    hold.reached.notified().await;
    let during = report(&commands).await.holders;
    assert!(during.compaction_entries > 0, "{during:?}");
    assert_eq!(during.kept_window, 0, "the run in progress holds it");
    gate.notify_one();
    completed(&commands, "seed").await;
    idle(&commands).await;
    let between = report(&commands).await.holders;
    assert!(between.kept_window > 0, "{between:?}");
    assert_eq!(between.compaction_entries, 0, "{between:?}");
    assert_eq!(between.summed(), between, "the total counts it");
    // Nothing more is sent: the chat closes for being idle, though its commands stay open.
    drop(served.await.unwrap());
    assert!(
        compaction.upgrade().is_none(),
        "a closed chat's compaction state is dropped, and its kept window with it"
    );
    drop(commands);
}
