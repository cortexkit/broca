//! The old setting does not affect the move offer, even when the runner restarts mid-move.

use super::callers::assert_not_permitted;
use super::*;

impl Switch {
    fn broca_process_stamp(&self) -> Result<(u64, u64), String> {
        let path = self
            .rig
            .root
            .join("data-home/cortexkit/run/live-children.json");
        let bytes = std::fs::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
        let roster: Value = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        let child = roster["children"]
            .as_array()
            .ok_or("supervisor roster has no children array")?
            .iter()
            .find(|child| child["module_id"] == "broca")
            .ok_or("supervisor roster has no broca child")?;
        let pid = child["pid"]
            .as_u64()
            .ok_or("broca has no PID in the roster")?;
        let start = child["start_time"]
            .as_u64()
            .ok_or("broca has no start time in the roster")?;
        Ok((pid, start))
    }

    pub(super) async fn restart_with_legacy_setting(&self, value: Option<bool>) {
        let old = self.broca_process_stamp().expect("broca is supervised");
        let path = self.rig.root.join("broca.jsonc");
        let mut settings: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        if let Some(value) = value {
            settings["harness_switch"] = json!(value);
        } else {
            settings.as_object_mut().unwrap().remove("harness_switch");
        }
        std::fs::write(&path, settings.to_string()).unwrap();
        self.kill();
        // The old instance can give the same offer. Wait for a new child before asking for it.
        broca_test_support::wait_until(
            "replacement broca process after the settings edit",
            || async {
                if self.broca_process_stamp()? == old {
                    Err(format!(
                        "the supervisor still names the old broca child {old:?}"
                    ))
                } else {
                    Ok(())
                }
            },
        )
        .await;
        self.rig.wait_for_initial_ready().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_true_still_offers_moves_after_restart() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    switch.restart_with_legacy_setting(Some(true)).await;
    assert_move_offer(&switch).await;
    switch.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_false_keeps_moves_offered_and_in_progress_after_restart() {
    assert_moves_survive_settings_edit(Some(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_legacy_setting_keeps_moves_offered_and_in_progress_after_restart() {
    assert_moves_survive_settings_edit(None).await;
}

/// A chat that a move had frozen can be used again; one that moved can be left and its part deleted.
async fn assert_moves_survive_settings_edit(value: Option<bool>) {
    let Some(switch) = Switch::start_with(json!({"harness_switch": true}), None).await else {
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
    switch.restart_with_legacy_setting(value).await;
    assert_move_offer(&switch).await;

    let abort = json!({"move_id": MOVE_ON, "request_key": "abort"});
    let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
    let part = &frozen["sealed"]["parts"][1];
    let release = json!({"request_key": "release", "part": {"store": part["store"],
        "locator": part["locator"], "incarnation": part["incarnation"]}});
    let page = json!({"package_id": exported["package_id"], "offset": 0, "limit": 10});
    let mut media = page.clone();
    media["media_ref"] = json!(format!(
        "{}:application/pdf",
        sha256(&stand_ins::document())
    ));
    let stranger = switch.connect_as(STRANGER).await;
    // Nothing about the unfinished move is disclosed to a stranger after restart.
    for (session, method, params) in [
        ("first", ops::HARNESS_MOVE_FREEZE, Switch::freeze_request()),
        (
            "first",
            ops::HARNESS_MOVE_EXPORT,
            Switch::export_request(&frozen, "broca"),
        ),
        ("first", ops::HARNESS_MOVE_PACKAGE_PAGE, page),
        ("first", ops::HARNESS_MOVE_MEDIA_PAGE, media),
        ("second", ops::HARNESS_MOVE_IMPORT, import),
        ("first", ops::HARNESS_MOVE_ABORT, abort.clone()),
        (
            "first",
            ops::HARNESS_MOVE_RELEASE_PACKAGE,
            json!({"package_id": exported["package_id"]}),
        ),
        ("first", ops::SEALED_HISTORY_LEAVE, leave.clone()),
        ("first", ops::SEALED_HISTORY_RELEASE_PART, release.clone()),
    ] {
        let denied = switch
            .ask_on(&stranger, session, false, method, params)
            .await;
        assert_not_permitted(denied, method);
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
