use cortexkit_role_llm_runner::ops::{
    HARNESS_MOVE_ABORT, HARNESS_MOVE_EXPORT, HARNESS_MOVE_FREEZE, SEALED_HISTORY_LEAVE,
};

use super::{
    accepted, backup,
    fixture::{completed, first, opening},
    json, keys, pass_time, prepare_backup, run, send, Arc, Attempt, Cipher, Outcomes, Rig, Sample,
    Script, Wire, OWNER, SEND, START,
};

const CHATS: [&str; 2] = ["switching", "switched"];

async fn history(wire: &mut Wire, owner: u16) -> Sample {
    wire.call(
        owner,
        OWNER,
        "unchanged_history",
        "session.history",
        json!({"form":"display"}),
    )
    .await
}

pub(super) async fn freeze_and_export(wire: &mut Wire, channel: u16, chat: &str) {
    let move_id = format!("move-{chat}");
    let frozen = wire
        .call(
            channel,
            OWNER,
            "freeze",
            HARNESS_MOVE_FREEZE,
            json!({"move_id":move_id,"request_key":"freeze-key"}),
        )
        .await;
    let answer = accepted(&frozen);
    assert_eq!(answer["idle"], true, "{frozen:?}");
    assert!(answer["through"]["mid"].is_string(), "{frozen:?}");
    let exported = wire.call(channel, OWNER, "export", HARNESS_MOVE_EXPORT, json!({
        "move_id":move_id,"through_mid":answer["through"]["mid"],"reader":"other-runner","request_key":"export-key"
    })).await;
    assert!(
        accepted(&exported)["package_id"].is_string(),
        "{exported:?}"
    );
}

pub(super) async fn leave(
    wire: &mut Wire,
    channel: u16,
    caller: &'static str,
    chat: &str,
    key: &str,
) -> Sample {
    wire.call(
        channel,
        caller,
        "leave_switch",
        SEALED_HISTORY_LEAVE,
        json!({"move_id":format!("move-{chat}"),"request_key":key}),
    )
    .await
}

async fn abort(wire: &mut Wire, channel: u16, caller: &'static str, key: &str) -> Sample {
    wire.call(
        channel,
        caller,
        "abort_switch",
        HARNESS_MOVE_ABORT,
        json!({"move_id":"restore:fixture","request_key":key}),
    )
    .await
}

async fn strangers(
    wire: &mut Wire,
    exchange: &'static str,
    chat: &'static str,
    outcomes: &mut Outcomes,
) {
    let stranger = wire.bind(chat, false).await;
    let wrong = leave(wire, stranger, "stranger", chat, "stranger-leave").await;
    outcomes.check(
        "a caller without access cannot confirm a move",
        chat,
        wrong.has_error("harness_move_not_permitted"),
        &[&wrong],
    );
    outcomes.record(exchange, chat, wrong);
    let wrong = abort(wire, stranger, "stranger", "stranger-abort").await;
    outcomes.check(
        "a stranger's reserved abort cannot lift anything",
        chat,
        wrong.frame == "response" && wrong.result() == json!({}),
        &[&wrong],
    );
    outcomes.record(exchange, chat, wrong);
    for (method, params) in [
        ("session.head", json!({})),
        ("session.read", json!({"include_display_facts":true})),
        ("session.history", json!({"form":"display"})),
        (
            SEND,
            send("stranger-send", "The stranger must not write here.", false),
        ),
    ] {
        let reply = wire
            .call(stranger, "stranger", "stranger_listed", method, params)
            .await;
        outcomes.check(
            "a caller without access cannot read or write the source",
            chat,
            reply.frame == "error",
            &[&reply],
        );
        outcomes.record(exchange, chat, reply);
    }
}

/// A present destination is a commitment to leave, not permission to try a source send.
/// A source that is still frozen must refuse new sends before the confirmation too.
pub(super) async fn confirm_destination(wire: &mut Wire, script: &Script, outcomes: &mut Outcomes) {
    let calls = script.calls();
    for chat in CHATS {
        let owner = wire.bind(chat, true).await;
        let before = history(wire, owner).await;
        strangers(wire, "restore", chat, outcomes).await;
        if chat == "switching" {
            let blocked = wire
                .call(
                    owner,
                    OWNER,
                    "frozen_send",
                    SEND,
                    send(
                        "refused-while-frozen",
                        "Must not be written while frozen.",
                        false,
                    ),
                )
                .await;
            outcomes.check(
                "the backed-up freeze fences the source before confirmation",
                chat,
                blocked.has_error("session_moving"),
                &[&blocked],
            );
            outcomes.record("restore", chat, blocked);
        } else {
            let miss = abort(wire, owner, OWNER, "no-freeze").await;
            outcomes.check(
                "a backup from before the freeze has nothing to lift",
                chat,
                miss.frame == "response" && miss.result() == json!({}),
                &[&miss],
            );
            outcomes.record("restore", chat, miss);
        }
        let after = history(wire, owner).await;
        // Opening a writer can leave a tenure record even when the request makes no chat change.
        // The display, work counters and successful confirmation together check for a change.
        outcomes.check(
            "refused and no-op switch calls do not change the chat",
            chat,
            before.frame == "response" && before.body == after.body,
            &[&before, &after],
        );
        let left = leave(wire, owner, OWNER, chat, "confirmed-leave").await;
        outcomes.check(
            "the owner confirms the leave on an untouched restored source",
            chat,
            left.frame == "response" && left.result() == json!({}),
            &[&left],
        );
        outcomes.record("restore", chat, left);
    }
    outcomes.check(
        "confirming a switch cannot send work",
        "switches",
        script.calls() == calls,
        &[],
    );
}

pub(super) async fn check_left_after_start(
    wire: &mut Wire,
    exchange: &'static str,
    script: &Script,
    outcomes: &mut Outcomes,
) {
    let calls = script.calls();
    for chat in CHATS {
        let owner = wire.bind(chat, true).await;
        let lift = abort(wire, owner, OWNER, "after-confirmation").await;
        outcomes.check(
            "a confirmed leave survives startup and cannot be lifted",
            chat,
            lift.frame == "response" && lift.result() == json!({}),
            &[&lift],
        );
        outcomes.record(exchange, chat, lift);
        for (method, params) in [
            ("session.read", json!({"include_display_facts":true})),
            ("session.history", json!({"form":"display"})),
            (
                SEND,
                send(
                    "refused-after-leave",
                    "Must not be written after a leave.",
                    false,
                ),
            ),
        ] {
            let reply = wire.call(owner, OWNER, "left_fence", method, params).await;
            outcomes.check(
                "a left chat refuses transcripts and new sends after startup",
                chat,
                reply.has_error("session_left"),
                &[&reply],
            );
            outcomes.record(exchange, chat, reply);
        }
    }
    outcomes.check(
        "left fences do not send work",
        "switches",
        script.calls() == calls,
        &[],
    );
}

pub(super) async fn scenario(cipher: Cipher, present: bool, outcomes: &mut Outcomes) {
    let source = Rig::new(false);
    let script = Arc::new(Script::default());
    let mut clock = START;
    super::set_clock(&source.state, clock);
    let mut wire = Wire::start(&source.state, cipher, &script).await;
    for chat in CHATS {
        let owner = wire.bind(chat, true).await;
        first(
            &mut wire,
            owner,
            opening(chat, "The source runner's conversation."),
        )
        .await;
    }
    let switching = wire.bind("switching", true).await;
    freeze_and_export(&mut wire, switching, "switching").await;
    backup(&source);
    let switched = wire.bind("switched", true).await;
    freeze_and_export(&mut wire, switched, "switched").await;
    for (chat, channel) in [("switching", switching), ("switched", switched)] {
        assert_eq!(
            accepted(&leave(&mut wire, channel, OWNER, chat, "original-leave").await),
            json!({})
        );
    }
    wire.close().await;

    let rig = Rig::new(false);
    super::set_clock(&rig.state, clock);
    // The replacement computer receives the backed-up chats, not the source's local leave marks.
    prepare_backup(&rig, &source.entry());
    rig.place().await.unwrap();
    let provide = || Ok(keys(cipher));
    let attempt = || Attempt {
        keys: Some(&provide),
        ..Default::default()
    };
    rig.start_at(&attempt(), clock).await.unwrap();
    let mut wire = pass_time(&rig, cipher, &script, &mut clock, outcomes).await;
    let exchange = if present {
        "restore"
    } else {
        "restore_destination_absent"
    };
    for chat in CHATS {
        let owner = wire.bind(chat, true).await;
        for (case, method, params) in [
            ("initial_head", "session.head", json!({})),
            (
                "initial_read",
                "session.read",
                json!({"include_display_facts":true}),
            ),
            ("initial_read", "session.history", json!({"form":"display"})),
        ] {
            let reply = wire.call(owner, OWNER, case, method, params).await;
            outcomes.check(
                "the restored source still serves its transcript before coordination",
                chat,
                reply.frame == "response",
                &[&reply],
            );
            outcomes.record(exchange, chat, reply);
        }
    }
    if present {
        confirm_destination(&mut wire, &script, outcomes).await;
        wire.close().await;
        wire = Wire::start(&rig.state, cipher, &script).await;
        check_left_after_start(&mut wire, exchange, &script, outcomes).await;
    } else {
        destination_absent(&mut wire, &script, outcomes).await;
    }
    wire.close().await;
}

async fn destination_absent(wire: &mut Wire, script: &Script, outcomes: &mut Outcomes) {
    for chat in CHATS {
        let owner = wire.bind(chat, true).await;
        let before = history(wire, owner).await;
        let no_work = script.calls();
        strangers(wire, "restore_destination_absent", chat, outcomes).await;
        let after_stranger = history(wire, owner).await;
        outcomes.check(
            "unauthorized switch calls do not change the source",
            chat,
            before.frame == "response"
                && before.body == after_stranger.body
                && script.calls() == no_work,
            &[&before, &after_stranger],
        );

        let thaw = abort(wire, owner, OWNER, "confirmed-missing").await;
        let expected = if chat == "switching" {
            json!({"lifted":"frozen"})
        } else {
            json!({})
        };
        let after_abort = history(wire, owner).await;
        outcomes.check(
            "a reserved abort lifts only the existing freeze",
            chat,
            thaw.frame == "response"
                && thaw.result() == expected
                && (chat == "switching" || before.body == after_abort.body),
            &[&thaw, &before, &after_abort],
        );
        outcomes.record("restore_destination_absent", chat, thaw);
        let repeat = abort(wire, owner, OWNER, "confirmed-missing-repeat").await;
        outcomes.check(
            "a second reserved abort does not change anything or start work",
            chat,
            repeat.frame == "response" && repeat.result() == json!({}) && script.calls() == no_work,
            &[&repeat],
        );
        outcomes.record("restore_destination_absent", chat, repeat);

        let fresh = send(
            "continue-on-source",
            "Only the source now owns this conversation.",
            false,
        );
        let sent = wire
            .call(owner, OWNER, "fresh_send", SEND, fresh.clone())
            .await;
        if sent.frame == "response" && sent.result()["run_id"].is_string() {
            completed(wire, owner, &run(&sent)).await;
            let again = wire.call(owner, OWNER, "kept_receipt", SEND, fresh).await;
            outcomes.check(
                "the source starts the new turn exactly once after the coordinator's abort",
                chat,
                script.calls().model.len() == no_work.model.len() + 1
                    && again.result()["run_id"] == sent.result()["run_id"],
                &[&sent, &again],
            );
            outcomes.record("restore_destination_absent", chat, again);
        } else {
            outcomes.check(
                "the source is usable when the destination is known to be absent",
                chat,
                false,
                &[&sent],
            );
        }
        outcomes.record("restore_destination_absent", chat, sent);
        let late = leave(wire, owner, OWNER, chat, "late-leave").await;
        outcomes.check(
            "an old leave cannot end a thawed or changed restored chat",
            chat,
            late.has_error("session_not_frozen"),
            &[&late],
        );
        outcomes.record("restore_destination_absent", chat, late);
        let read = wire
            .call(
                owner,
                OWNER,
                "after_refused_leave",
                "session.read",
                json!({"include_display_facts":true}),
            )
            .await;
        outcomes.check(
            "the source remains readable after refusing a stale leave",
            chat,
            read.frame == "response",
            &[&read],
        );
        outcomes.record("restore_destination_absent", chat, read);
    }
}
