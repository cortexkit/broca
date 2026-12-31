use super::*;
use broca_session_store::record::{Resumed, Retention, RetentionEvent};
use broca_session_store::session::SessionHoldRefusal;

fn resume(run: &str, from: u64) -> Record {
    Record::Resumed(Resumed {
        run_id: run.into(),
        resumed_from_seq: from,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

#[tokio::test]
async fn hold_notices_compare_person_action_and_share_only_the_record_position() {
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let Record::SessionHold(mut same_word) = hold(true, 1) else {
        unreachable!("hold builds a hold record");
    };
    same_word.reason = Some("auth_required".into());
    same_word.at_ms = 20; // The account wait's cause time, not its first wait time.
    let mut duplicate = same_word.clone();
    duplicate.rev = 2;
    duplicate.at_ms += 1;

    let first = session.next_seq();
    session
        .append(
            &[
                send("auth", Some("shared-key"), module("occipital"), true, false),
                account("auth", AccountWaitReason::AuthRequired, None),
                send("ordinary", Some("shared-key"), module("aft"), false, false),
                send("third", Some("other-key"), module("aft"), false, false),
                Record::SessionHold(same_word),
                Record::SessionHold(duplicate),
                Record::Retention(Retention {
                    event: RetentionEvent::Released,
                    at_ms: 60,
                    policy: None,
                }),
            ],
            false,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &[
            ("occipital", "shared-key", first, "pending"),
            ("occipital", "shared-key", first + 1, "pending"),
            ("aft", "shared-key", first + 2, "pending"),
            ("aft", "other-key", first + 3, "pending"),
            ("occipital", "shared-key", first + 4, "pending"),
            ("aft", "shared-key", first + 4, "pending"),
            ("aft", "other-key", first + 4, "pending"),
            ("occipital", "shared-key", first + 6, "pending"),
            ("aft", "shared-key", first + 6, "pending"),
            ("aft", "other-key", first + 6, "pending"),
        ],
    );
    assert!(session.operations.session_hold().is_none());
}

#[tokio::test]
async fn run_notices_mask_only_joiners_with_an_account_wait_without_a_hold() {
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let first = session.next_seq();
    session
        .append(
            &[
                send("plain", Some("plain-key"), module("aft"), true, false),
                account("plain", AccountWaitReason::AuthRequired, None),
                ordered("mixed", &["steer", "idle_start"]),
                send("mixed", Some("mixed-key"), module("occipital"), true, false),
                account("mixed", AccountWaitReason::AccountLimit, None),
                ordered("idle", &["idle_start"]),
                send("idle", Some("idle-key"), module("aft"), true, false),
                account("idle", AccountWaitReason::AccountFree, None),
                ordered("starting", &["steer", "idle_start"]),
                send("starting", Some("start-key"), module("aft"), true, false),
                account("starting", AccountWaitReason::AccountLimit, None),
                run_start(RUN, Some("starting"), None),
                promoted("plain", "plain-key"),
                pause(RUN),
                pause(RUN),
                resume(RUN, first + 14),
                end(RUN),
            ],
            false,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &[
            ("aft", "plain-key", first, "pending"),
            ("aft", "plain-key", first + 1, "pending"),
            ("occipital", "mixed-key", first + 3, "pending"),
            ("occipital", "mixed-key", first + 4, "pending"),
            ("aft", "idle-key", first + 6, "pending"),
            ("aft", "idle-key", first + 7, "pending"),
            ("aft", "start-key", first + 9, "pending"),
            ("aft", "start-key", first + 10, "pending"),
            ("aft", "start-key", first + 11, "active"),
            ("occipital", "mixed-key", first + 11, "pending"),
            ("aft", "plain-key", first + 12, "pending"),
            ("aft", "start-key", first + 13, "paused"),
            ("aft", "plain-key", first + 13, "pending"),
            ("occipital", "mixed-key", first + 13, "pending"),
            ("aft", "start-key", first + 14, "paused"),
            ("aft", "plain-key", first + 15, "pending"),
            ("occipital", "mixed-key", first + 15, "pending"),
            ("aft", "start-key", first + 16, "finished"),
            ("aft", "plain-key", first + 16, "pending"),
            ("occipital", "mixed-key", first + 16, "pending"),
        ],
    );
}

#[tokio::test]
async fn hold_notices_after_reopening_use_orders_even_when_reopened_unheld() {
    let rig = Rig::new();
    let mut session = rig.create().await;
    session
        .append(
            &[
                run_start(RUN, None, None),
                ordered("idle", &["idle_start"]),
                send("idle", Some("idle-key"), module("aft"), false, false),
                ordered("mixed", &["steer", "idle_start"]),
                send(
                    "mixed",
                    Some("mixed-key"),
                    module("occipital"),
                    false,
                    false,
                ),
                ordered("only-steer", &["steer"]),
                send(
                    "only-steer",
                    Some("only-steer-key"),
                    module("aft"),
                    false,
                    false,
                ),
            ],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 100).await.unwrap();
    session.close().await.unwrap();

    let mut session = rig.load().await;
    let sink = rig.observe(&mut session).await;
    rig.expect(&sink, &[]);
    let first = session.next_seq();
    session
        .append(&[hold(true, 1), end(RUN)], false)
        .await
        .unwrap();
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &[
            ("aft", "idle-key", first, "pending"),
            ("occipital", "mixed-key", first + 1, "pending"),
        ],
    );
}

#[tokio::test]
async fn replaced_history_discards_unsynced_notices_and_uses_the_new_hold_and_waits() {
    let rig = Rig::new();
    let branch = Rig::new();
    let mut session = rig.create().await;
    let mut replacement = branch.create().await;
    let prefix = [
        send("equal", Some("equal"), module("occipital"), true, false),
        account("equal", AccountWaitReason::AccountLimit, None),
        send(
            "ordinary",
            Some("ordinary-key"),
            module("aft"),
            false,
            false,
        ),
        send("unkeyed", None, module("aft"), false, false),
    ];
    session.append(&prefix, true).await.unwrap();
    replacement.append(&prefix, true).await.unwrap();
    let sink = rig.observe(&mut session).await;
    session
        .append(
            &[
                account("equal", AccountWaitReason::RoutingHold, None),
                vault("ordinary", true),
            ],
            false,
        )
        .await
        .unwrap();
    assert!(session.unsynced());
    rig.expect(&sink, &[]);
    replacement
        .append(
            &[
                hold(true, 5),
                account("equal", AccountWaitReason::AuthRequired, None),
                send("new", Some("new-key"), module("aft"), false, false),
                send(
                    "unproved",
                    Some("unproved"),
                    module("occipital"),
                    false,
                    false,
                ),
            ],
            true,
        )
        .await
        .unwrap();

    session.replace_with(replacement);
    session.sync().await.unwrap();
    rig.expect(&sink, &[]);
    assert!(matches!(
        session.append(&[hold(false, 4)], true).await,
        Err(SessionError::SessionHoldRefused(
            SessionHoldRefusal::StaleRevision { current: 5 }
        ))
    ));
    rig.expect(&sink, &[]);
    let lift = session.next_seq();
    session
        .append(
            &[
                hold(false, 6),
                account("equal", AccountWaitReason::AuthRequired, None),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(
        &sink,
        &[
            ("occipital", "equal", lift, "pending"),
            ("aft", "new-key", lift, "pending"),
            ("aft", "ordinary-key", lift, "pending"),
        ],
    );
}

#[tokio::test]
async fn replaced_history_keeps_only_matching_keys_and_lists_and_refreshes_the_going_run() {
    let rig = Rig::new();
    let branch = Rig::new();
    let mut session = rig.create().await;
    let mut replacement = branch.create().await;
    let surviving = [
        ordered("mixed", &["steer", "idle_start"]),
        send("mixed", Some("mixed"), module("aft"), false, false),
        send("rank", None, module("aft"), false, false),
        send("rank", Some("rank"), module("aft"), false, false),
    ];
    session.append(&surviving, true).await.unwrap();
    session
        .append(
            &[
                send("sender", Some("sender"), module("occipital"), false, false),
                send("priority", Some("priority"), module("aft"), false, false),
                send("opt-in", Some("opt-in"), module("aft"), false, false),
                send("order", Some("order"), module("aft"), false, false),
            ],
            true,
        )
        .await
        .unwrap();
    let sink = rig.observe(&mut session).await;

    replacement
        .append(&[run_start(RUN, None, None)], true)
        .await
        .unwrap();
    replacement.append(&surviving, true).await.unwrap();
    replacement
        .append(
            &[
                send("sender", Some("sender"), module("aft"), false, false),
                send("priority", Some("priority"), module("aft"), false, true),
                send("opt-in", Some("opt-in"), module("aft"), true, false),
                ordered("order", &["idle_start"]),
                send("order", Some("order"), module("aft"), false, false),
                ordered("unknown-order", &["steer", "idle_start"]),
                send(
                    "unknown-order",
                    Some("order-key"),
                    module("occipital"),
                    true,
                    false,
                ),
                account("unknown-order", AccountWaitReason::AccountLimit, None),
            ],
            true,
        )
        .await
        .unwrap();
    session.replace_with(replacement);
    rig.expect(&sink, &[]);
    let first = session.next_seq();
    session
        .append(
            &[
                hold(true, 1),
                pause(RUN),
                hold(false, 2),
                account("unknown-order", AccountWaitReason::AuthRequired, None),
                promoted("unknown-order", "order-key"),
                resume(RUN, first + 4),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(
        &sink,
        &[
            ("aft", "rank", first, "pending"),
            ("aft", "mixed", first + 1, "pending"),
            ("aft", "mixed", first + 2, "pending"),
            ("aft", "rank", first + 2, "pending"),
            ("occipital", "order-key", first + 3, "pending"),
            ("occipital", "order-key", first + 5, "pending"),
        ],
    );
}
