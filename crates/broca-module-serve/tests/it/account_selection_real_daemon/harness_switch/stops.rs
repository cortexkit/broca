//! The module is killed at the worst moments of a move and started again. The coordinator repeats
//! its request, gets the answer it would have had, and the chat is there once and whole.

use super::*;

/// Kills the module `id`, which the daemon then starts again. It does so three times in ten minutes
/// and then gives up, so no test kills a module more often.
pub(super) fn kill_module(rig: &Rig, id: &str) {
    #[cfg(unix)]
    {
        let daemon = rig.daemon.id().unwrap().to_string();
        let killed = std::process::Command::new("pkill")
            .args(["-KILL", "-P", &daemon, "-f", &format!("ckdev-{id}")])
            .status()
            .unwrap();
        assert!(killed.success(), "the daemon supervises a live {id}");
    }
    #[cfg(windows)]
    crate::windows_supervisor::live_child(&rig.daemon, &rig.root.join("data-home"), id)
        .unwrap_or_else(|error| panic!("the daemon supervises a live {id}: {error}"))
        .force_stop()
        .unwrap();
}

impl Switch {
    pub(super) fn kill(&self) {
        kill_module(&self.rig, "broca");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_that_came_is_handed_on_whenever_the_module_was_killed() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    // Right after the import's answer, the chat is there once: the repeat answers the same.
    let request = switch.source.import("first");
    let taken = switch
        .answer("first", ops::HARNESS_MOVE_IMPORT, request.clone())
        .await;
    switch.kill();
    let again = switch
        .answer("first", ops::HARNESS_MOVE_IMPORT, request)
        .await;
    assert_eq!(again, taken);
    switch.running("first").await;
    let before = switch.messages("first").await;
    let mids: std::collections::BTreeSet<_> = mids(&before).into_iter().collect();
    assert_eq!(mids.len(), before.len(), "no message is there twice");

    let frozen = switch.freeze("first").await;
    switch.kill();
    assert_eq!(switch.freeze("first").await, frozen);
    let sent = json!({"prompt": "late", "send_id": "late",
        "model": {"provider": "anthropic", "model": MODEL}});
    let refused = switch.ask("first", "session.send", sent).await;
    assert_eq!(code(&refused), "session_moving");

    let exported = switch.export("first", &frozen, "broca").await;
    let for_reader = switch.export("first", &frozen, READER).await;
    let reader = switch.connect_as(READER).await;
    let method = ops::HARNESS_MOVE_PACKAGE_PAGE;
    let names = json!({"package_id": for_reader["package_id"]});
    let package = switch.pages(&reader, method, names.clone()).await;
    switch.kill();
    assert_eq!(switch.export("first", &frozen, "broca").await, exported);
    assert_eq!(switch.export("first", &frozen, READER).await, for_reader);
    // Built again by another process, the package has the same bytes.
    assert_eq!(switch.pages(&reader, method, names).await, package);
    switch.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_is_taken_in_and_left_whenever_the_module_was_killed() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    switch.running("first").await;
    let before = switch.messages("first").await;
    let frozen = switch.freeze("first").await;
    let exported = switch.export("first", &frozen, "broca").await;
    let import = Switch::import_request(&frozen, &exported, "second");
    let taken = switch
        .answer("second", ops::HARNESS_MOVE_IMPORT, import.clone())
        .await;
    switch.kill();
    let again = switch
        .answer("second", ops::HARNESS_MOVE_IMPORT, import)
        .await;
    assert_eq!(again, taken);
    assert_eq!(facts(&switch.messages("second").await), facts(&before));

    let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
    let method = ops::SEALED_HISTORY_LEAVE;
    switch.answer("first", method, leave.clone()).await;
    switch.kill();
    switch.answer("first", method, leave).await;
    assert_eq!(facts(&switch.messages("second").await), facts(&before));
    switch.turn("second", "after-the-move").await;
    let later = switch.messages("second").await;
    assert_eq!(facts(&later[..before.len()]), facts(&before));
    switch.finish();
}

/// The coordinator gives up after the import. The new session goes, whenever the module is
/// killed, and the chat goes on in the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aborted_move_leaves_the_chat_only_where_it_was() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    switch.running("first").await;
    let before = switch.messages("first").await;
    let frozen = switch.freeze("first").await;
    let exported = switch.export("first", &frozen, "broca").await;
    let import = Switch::import_request(&frozen, &exported, "second");
    switch
        .answer("second", ops::HARNESS_MOVE_IMPORT, import)
        .await;
    let abort = json!({"move_id": MOVE_ON, "request_key": "abort"});
    let method = ops::HARNESS_MOVE_ABORT;
    assert_eq!(
        switch.answer("second", method, abort.clone()).await,
        json!({})
    );
    switch.kill();
    assert_eq!(
        switch.answer("second", method, abort.clone()).await,
        json!({})
    );
    let head = switch.ask("second", "session.head", json!({})).await;
    assert_eq!(code(&head), "unknown_session");
    // A chat that goes on isn't dropped by the move that brought it.
    let brought = json!({"move_id": MOVE_IN, "request_key": "abort the first move"});
    switch.answer("first", method, abort).await;
    let refused = switch.ask("first", method, brought).await;
    assert_eq!(code(&refused), errors::HARNESS_MOVE_STARTED);
    switch.turn("first", "after-the-abort").await;
    let later = switch.messages("first").await;
    assert_eq!(facts(&later[..before.len()]), facts(&before));
    switch.finish();
}
