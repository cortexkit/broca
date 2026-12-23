//! The setting is turned off while chats are on their way.

use super::*;

impl Switch {
    /// Turns the setting off, and starts broca again as a change of it does.
    async fn stop_offering(&self) {
        let path = self.rig.root.join("broca.jsonc");
        let mut settings: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        settings["harness_switch"] = json!(false);
        std::fs::write(&path, settings.to_string()).unwrap();
        self.kill();
        broca_test_support::wait_until("broca without the offer", || async {
            let describe = self.answer("any", "role.describe", json!({})).await;
            match describe.get("harness_move") {
                None => Ok(()),
                Some(_) => Err("still offered".into()),
            }
        })
        .await;
    }
}

/// Without the offer every operation is an unknown method and nothing is declared. A chat that a
/// move had frozen can be used again, and one that moved can be left and its part deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turning_the_setting_off_lets_moves_end_and_none_begin() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    // Frozen, and nothing more.
    switch.running("frozen").await;
    let frozen_before = switch.messages("frozen").await;
    switch.freeze("frozen").await;
    // On its way from one session to the other, and not left yet.
    switch.running("first").await;
    let before = switch.messages("first").await;
    let frozen = switch.freeze("first").await;
    let exported = switch.export("first", &frozen, "broca").await;
    let import = Switch::import_request(&frozen, &exported, "second");
    switch
        .answer("second", ops::HARNESS_MOVE_IMPORT, import.clone())
        .await;
    switch.stop_offering().await;

    let describe = switch.answer("any", "role.describe", json!({})).await;
    cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    let declared = describe.to_string();
    let abort = json!({"move_id": MOVE_ON, "request_key": "abort"});
    let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
    let part = &frozen["sealed"]["parts"][1];
    let release = json!({"request_key": "release", "part": {"store": part["store"],
        "locator": part["locator"], "incarnation": part["incarnation"]}});
    let page = json!({"package_id": exported["package_id"], "offset": 0, "limit": 10});
    let stranger = switch.connect_as(STRANGER).await;
    for (method, params) in [
        (ops::HARNESS_MOVE_FREEZE, Switch::freeze_request()),
        (
            ops::HARNESS_MOVE_EXPORT,
            Switch::export_request(&frozen, "broca"),
        ),
        (ops::HARNESS_MOVE_PACKAGE_PAGE, page.clone()),
        (ops::HARNESS_MOVE_MEDIA_PAGE, page),
        (ops::HARNESS_MOVE_IMPORT, import),
        (ops::HARNESS_MOVE_ABORT, abort.clone()),
        (
            ops::HARNESS_MOVE_RELEASE_PACKAGE,
            json!({"package_id": exported["package_id"]}),
        ),
        (ops::SEALED_HISTORY_LEAVE, leave.clone()),
        (ops::SEALED_HISTORY_RELEASE_PART, release.clone()),
    ] {
        assert!(!declared.contains(method), "{method} is declared");
        // For a chat that never moved nothing is known, and for one that did nobody else learns
        // that it did.
        let plain = switch.ask("plain", method, params.clone()).await;
        assert_eq!(code(&plain), "unknown_method", "{method}");
        let theirs = switch
            .ask_on(&stranger, "first", false, method, params.clone())
            .await;
        assert_eq!(code(&theirs), "unknown_method", "{method}");
        // Even in the middle of a move, only what ends it is answered.
        if ![ops::HARNESS_MOVE_ABORT, ops::SEALED_HISTORY_LEAVE].contains(&method) {
            let ours = switch.ask("first", method, params).await;
            assert_eq!(code(&ours), "unknown_method", "{method}");
        }
    }
    assert!(describe.get("sealed_history").is_none());
    for group in ["\"harness_move\"", "\"sealed_history\""] {
        assert!(!declared.contains(group), "{group} is declared");
    }

    // The frozen chat still reads and still refuses messages, until its freeze is lifted.
    let sent = json!({"prompt": "late", "send_id": "late",
        "model": {"provider": "anthropic", "model": MODEL}});
    let refused = switch.ask("frozen", "session.send", sent).await;
    assert_eq!(code(&refused), "session_moving");
    assert_eq!(
        facts(&switch.messages("frozen").await),
        facts(&frozen_before)
    );
    for _ in 0..2 {
        let lifted = switch
            .answer("frozen", ops::HARNESS_MOVE_ABORT, abort.clone())
            .await;
        assert_eq!(lifted, json!({}));
    }
    switch.turn("frozen", "after-the-abort").await;

    // The chat that had arrived goes on in its new session, and the old one is left.
    for _ in 0..2 {
        let left = switch
            .answer("first", ops::SEALED_HISTORY_LEAVE, leave.clone())
            .await;
        assert_eq!(left, json!({}));
    }
    switch.turn("second", "after-the-move").await;
    let after = switch.messages("second").await;
    assert_eq!(facts(&after[..before.len()]), facts(&before));
    let method = ops::SEALED_HISTORY_RELEASE_PART;
    let refused = switch.ask("first", method, release.clone()).await;
    assert_eq!(code(&refused), errors::SEALED_PART_IN_USE);
    switch.answer("second", "session.release", json!({})).await;
    broca_test_support::wait_until("the part to be released", || async {
        match switch.ask("first", method, release.clone()).await {
            Ok(answer) if answer == json!({"released": true}) => Ok(()),
            answer => Err(format!("{answer:?}")),
        }
    })
    .await;
    switch.finish();
}
