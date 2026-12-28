//! Who may ask for what: the daemon says which module calls and under which scope, and only the
//! chat's owner moves it. The reader of a package reads that package and nothing else.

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

    async fn restart_after_refusal(&self) {
        let old = self.broca_process_stamp().expect("broca is supervised");
        self.kill();
        // Wait for the replacement process, not another reply from the old one.
        broca_test_support::wait_until(
            "replacement broca process after a refused import",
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

/// A refused import leaves an empty session. The coordinator cancels on its own
/// management route, without a scope, even if the runner has since restarted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_after_refused_import_is_a_no_op_for_the_coordinator_only() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    let session = "destination";
    let mut bad = switch.source.import(session);
    bad["package"]["sha256"] = json!("0".repeat(64));
    let refusal = switch
        .ask(session, ops::HARNESS_MOVE_IMPORT, bad)
        .await
        .unwrap_err();
    assert_eq!(refusal["code"], "harness_move_package_invalid");
    assert_eq!(refusal["detail"]["reason"], "digest_mismatch");
    let abort = json!({"move_id": MOVE_IN, "request_key": "move-in:abort_destination"});
    let stranger = switch.connect_as(STRANGER).await;
    for restart in [false, true] {
        if restart {
            switch.restart_after_refusal().await;
        }
        for scoped in [false, true] {
            let denied = switch
                .ask_on(
                    &stranger,
                    session,
                    scoped,
                    ops::HARNESS_MOVE_ABORT,
                    abort.clone(),
                )
                .await;
            assert_not_permitted(denied, "abort by another module");
        }
        for scoped in [false, false, true] {
            let result = switch
                .ask_on(
                    &switch.owner,
                    session,
                    scoped,
                    ops::HARNESS_MOVE_ABORT,
                    abort.clone(),
                )
                .await;
            assert_eq!(result, Ok(json!({})), "restart {restart}, scoped {scoped}");
        }
    }
    // The failed attempt and its cancellations do not occupy the destination.
    switch.arrive(session).await;
    switch.opens(session).await;
    switch.finish();
}

/// The refusal says that the caller may not ask, and nothing about the chat.
fn assert_not_permitted(answer: Result<Value, Value>, what: &str) {
    let refusal = answer.expect_err(what);
    assert_eq!(
        refusal["code"],
        errors::HARNESS_MOVE_NOT_PERMITTED,
        "{what}: {refusal}"
    );
    let members: Vec<_> = refusal.as_object().unwrap().keys().collect();
    assert!(refusal.get("detail").is_none(), "{what}: {members:?}");
    for named in [MOVE_ON, MOVE_IN, "in-use", COMPACTOR, "thalamus"] {
        assert!(!refusal.to_string().contains(named), "{what}: {refusal}");
    }
}

/// Each operation by itself, asked by a module that is neither the owner nor the reader, on a
/// route of its own and on one under the owner's scope, before and after the chat moved on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_else_moves_a_chat_or_reads_its_package() {
    let Some(switch) = Switch::start().await else {
        return;
    };
    let stranger = switch.connect_as(STRANGER).await;
    let reader = switch.connect_as(READER).await;
    // `asker` is refused `method` on `session`, whichever route it asks on.
    let refused = async |asker: &SubcConnection, session: &str, method: &str, params: &Value| {
        for scoped in [false, true] {
            let answer = switch
                .ask_on(asker, session, scoped, method, params.clone())
                .await;
            assert_not_permitted(answer, &format!("{method} on {session}, scoped {scoped}"));
        }
    };
    switch.running("chat").await;

    let freeze = Switch::freeze_request();
    refused(&stranger, "chat", ops::HARNESS_MOVE_FREEZE, &freeze).await;
    refused(&reader, "chat", ops::HARNESS_MOVE_FREEZE, &freeze).await;
    // Nothing was written: the chat still takes messages.
    switch.turn("chat", "after-the-refused-freeze").await;
    let frozen = switch.freeze("chat").await;

    let export = Switch::export_request(&frozen, STRANGER);
    refused(&stranger, "chat", ops::HARNESS_MOVE_EXPORT, &export).await;
    refused(&reader, "chat", ops::HARNESS_MOVE_EXPORT, &export).await;
    let exported = switch.export("chat", &frozen, READER).await;
    let id = &exported["package_id"];

    let page = json!({"package_id": id, "offset": 0, "limit": 10});
    refused(&stranger, "chat", ops::HARNESS_MOVE_PACKAGE_PAGE, &page).await;
    refused(&stranger, "its own", ops::HARNESS_MOVE_PACKAGE_PAGE, &page).await;
    let media_ref = format!("{}:application/pdf", sha256(&stand_ins::document()));
    let mut media = page.clone();
    for named in [media_ref.as_str(), "no such file"] {
        media["media_ref"] = json!(named);
        refused(&stranger, "its own", ops::HARNESS_MOVE_MEDIA_PAGE, &media).await;
    }
    let release = json!({"package_id": id});
    refused(
        &stranger,
        "chat",
        ops::HARNESS_MOVE_RELEASE_PACKAGE,
        &release,
    )
    .await;
    // The reader reads, and only the coordinator lets the package go.
    refused(&reader, "chat", ops::HARNESS_MOVE_RELEASE_PACKAGE, &release).await;
    switch
        .ask_on(&reader, "own", false, ops::HARNESS_MOVE_PACKAGE_PAGE, page)
        .await
        .unwrap();

    // Another module's import into the owner's sessions: one that runs, and one that a move
    // brought. The very request that brought it is refused like any other.
    let into_running = switch.source.import("chat");
    refused(&stranger, "chat", ops::HARNESS_MOVE_IMPORT, &into_running).await;

    let abort = json!({"move_id": MOVE_ON, "request_key": "abort"});
    refused(&stranger, "chat", ops::HARNESS_MOVE_ABORT, &abort).await;
    refused(&reader, "chat", ops::HARNESS_MOVE_ABORT, &abort).await;
    let leave = json!({"move_id": MOVE_ON, "request_key": "leave"});
    refused(&stranger, "chat", ops::SEALED_HISTORY_LEAVE, &leave).await;
    refused(&reader, "chat", ops::SEALED_HISTORY_LEAVE, &leave).await;
    let part = &frozen["sealed"]["parts"][1];
    let release_part = json!({"request_key": "release", "part": {"store": part["store"],
        "locator": part["locator"], "incarnation": part["incarnation"]}});
    let method = ops::SEALED_HISTORY_RELEASE_PART;
    refused(&stranger, "its own", method, &release_part).await;

    // Nobody but the owner learns that the chat went on elsewhere.
    switch
        .answer("chat", ops::SEALED_HISTORY_LEAVE, leave.clone())
        .await;
    let page = json!({"package_id": id, "offset": 0, "limit": 10});
    for (session, method, params) in [
        ("chat", ops::HARNESS_MOVE_FREEZE, &freeze),
        ("chat", ops::HARNESS_MOVE_EXPORT, &export),
        ("chat", ops::HARNESS_MOVE_IMPORT, &into_running),
        ("chat", ops::HARNESS_MOVE_ABORT, &abort),
        ("chat", ops::SEALED_HISTORY_LEAVE, &leave),
        ("its own", ops::HARNESS_MOVE_PACKAGE_PAGE, &page),
        ("its own", ops::HARNESS_MOVE_RELEASE_PACKAGE, &release),
        ("its own", ops::SEALED_HISTORY_RELEASE_PART, &release_part),
    ] {
        refused(&stranger, session, method, params).await;
    }
    let freeze = switch.ask("chat", ops::HARNESS_MOVE_FREEZE, freeze).await;
    assert_eq!(code(&freeze), errors::SESSION_LEFT);
    switch.finish();
}
