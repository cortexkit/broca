//! `session.head` of a chat with earlier parts. An app that opens the chat reads it first, and
//! refuses the whole chat when its numbers don't fit together (`HeadMeta::snapshot_consistent`).

use std::sync::atomic::Ordering;

use cortexkit_role_llm_runner::read::{HeadCut, HeadMeta};

use super::super::tag_map_tests::note_a_tool;
use super::super::tag_read_tests::mover;
use super::cuts::cut;
use super::unreadable::broken;
use super::*;
use crate::store_actor::tests::plan_manifest;

async fn head(side: &Side, key: &BindIdentity) -> HeadMeta {
    let head = side.registry.head(key).await.unwrap();
    let head: HeadMeta = serde_json::from_value(json!(head)).unwrap();
    assert!(head.snapshot_consistent(), "{head:?}");
    head
}

/// The cut through message `ordinal`, as `session.entries` describes that message.
async fn cut_through(side: &Side, ordinal: u64) -> HeadCut {
    let select = json!({"by": "after", "after_ordinal": ordinal - 1, "limit": 1});
    let page = entries(side, &side.key, select).await.unwrap();
    let entry = &page["entries"][0];
    assert_eq!(entry["ordinal"], ordinal);
    let text = |name: &str| entry[name].as_str().unwrap().to_owned();
    let written_at = entry["written_at"].as_u64().unwrap();
    HeadCut::new(text("mid"), text("digest"), written_at)
}

/// Runs of a new session under a view that cuts through `mid`, which its second pair of runs is the
/// first to see. They take six steps.
async fn runs_with_a_cut(side: &Side, name: &str, mid: &str) {
    for pair in ["1", "2"] {
        let ids = ["a", "note", "b"].map(|n| format!("{name}-{pair}-{n}"));
        note_a_tool(side, ids.each_ref().map(String::as_str)).await;
        if pair == "1" {
            assert_eq!(cut(side, 1, mid).await, "accepted", "{name}");
        }
    }
    closed(side).await;
}

fn three_steps(name: &str) -> [Vec<NormalizedEvent>; 3] {
    [
        text_step(&format!("{name}1"), "Done."),
        tool_step(&format!("{name}2")),
        text_step(&format!("{name}3"), "It says file contents."),
    ]
}

/// The chat starts at 1 until a view cuts it, wherever its session does. A cut at the border names
/// the last message of the last part, one after it a message of the session's own.
#[test]
fn a_head_counts_the_chats_messages_from_the_first_part_on() {
    on_a_large_stack("a_head_counts_the_chats_messages", || async {
        let mut chat = chat(["c", "d"].iter().flat_map(|n| three_steps(n)).collect()).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let uncut = head(side, key).await;
        assert_eq!((uncut.first_ordinal, uncut.cut), (Some(1), None));
        let newest = uncut.last_ordinal.unwrap();
        assert!(newest > chat.first());

        let border = chat.parts.last().unwrap().part.through.clone();
        assert_eq!(cut(side, 1, &border.mid).await, "accepted");
        note_a_tool(side, ["t1", "tq", "t2"]).await;
        closed(side).await;
        let expected = cut_through(side, border.ordinal).await;
        let reads = Arc::clone(&chat.store().chat_parts.reads);
        for ask in 0..2 {
            let at_the_border = head(side, key).await;
            assert_eq!(at_the_border.first_ordinal, Some(border.ordinal + 1));
            assert_eq!(at_the_border.cut.as_ref(), Some(&expected));
            assert!(at_the_border.last_ordinal.unwrap() > newest);
            let read = reads.swap(0, Ordering::Relaxed);
            assert!(ask == 0 || read == 0, "the second head read {read} times");
        }

        let own = read_one(side, key, chat.first()).await;
        assert_eq!(cut(side, 2, own["mid"].as_str().unwrap()).await, "accepted");
        note_a_tool(side, ["u1", "uq", "u2"]).await;
        let after = head(side, key).await;
        assert!(after.first_ordinal.unwrap() > border.ordinal + 1);
        let through = after.first_ordinal.unwrap() - 1;
        assert_eq!(after.cut, Some(cut_through(side, through).await));
        chat.side.key = chat.old.clone();
    });
}

/// The actor that holds the session never reads a part, and its head still names the cut at the
/// border, during a turn as well. The closed session's head says the same.
#[test]
fn a_head_of_an_open_session_names_the_cut_at_the_border() {
    on_a_large_stack("a_head_of_an_open_session_names_the_cut", || async {
        let steps = ["c", "d"].iter().flat_map(|n| three_steps(n));
        let steps = steps.chain([text_step("e1", "Slowly.")]).collect();
        let mut chat = chat::chat_with(steps, true).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let border = chat.parts.last().unwrap().part.through.clone();
        for pair in ["1", "2"] {
            note_a_tool(
                side,
                ["a", "note", "b"]
                    .map(|n| format!("{n}{pair}"))
                    .each_ref()
                    .map(String::as_str),
            )
            .await;
            if pair == "1" {
                assert_eq!(cut(side, 1, &border.mid).await, "accepted");
            }
        }
        let gate = side.gate.as_ref().unwrap();
        // What the last waiting step left behind.
        let _ = tokio::time::timeout(Duration::from_millis(1), gate.notified()).await;
        let sent = side
            .send_request(
                "held",
                super::super::tag_map_tests::owned("take your time"),
                Some(planned("plan-1", None)),
            )
            .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");

        let away = side.dir.join("away");
        std::fs::rename(chat.archives(), &away).unwrap();
        // The part may still be open from the runs before.
        chat.store().chat_parts.opened.forget();
        let unread = head(side, key).await;
        assert_eq!((unread.first_ordinal, unread.cut), (Some(1), None));
        std::fs::rename(&away, chat.archives()).unwrap();

        let reads = Arc::clone(&chat.store().chat_parts.reads);
        reads.store(0, Ordering::Relaxed);
        let during = head(side, key).await;
        assert_eq!(during.last_run_state.as_ref().unwrap().state, "active");
        assert!(side.registry.open_handle(key).is_some());
        assert!(reads.swap(0, Ordering::Relaxed) > 0);
        assert_eq!(during.first_ordinal, Some(border.ordinal + 1));
        assert_eq!(during.cut, Some(cut_through(side, border.ordinal).await));

        // A release that names another state is answered with the head, which the actor finishes
        // itself: it takes the message that was read before.
        let owner = broca_protocol::BindPrincipal::Reserved {
            module_id: "prefrontal-core".into(),
        };
        let other = cortexkit_role_llm_runner::session_retention::ReleaseExpect::new("other", 1);
        reads.store(0, Ordering::Relaxed);
        let refused = side
            .registry
            .route_session_release(key, Some(owner), &Default::default(), Some(other))
            .await;
        let Ok(crate::actor::ReleaseOutcome::RevisionChanged(refused)) = refused else {
            panic!("{refused:?}");
        };
        let refused: HeadMeta = serde_json::from_value(json!(refused)).unwrap();
        assert!(refused.snapshot_consistent(), "{refused:?}");
        assert_eq!(
            (refused.first_ordinal, &refused.cut),
            (during.first_ordinal, &during.cut)
        );

        side.settled("held").await;
        side.assert_completed("held").await;
        closed(side).await;
        let after = head(side, key).await;
        assert_eq!(
            (after.first_ordinal, after.cut),
            (during.first_ordinal, during.cut)
        );
        assert_eq!(reads.swap(0, Ordering::Relaxed), 0, "read once per view");
        chat.side.key = chat.old.clone();
    });
}

/// A chat that has no message after the border ends with its last part.
#[test]
fn a_head_of_a_session_without_messages_ends_with_the_last_part() {
    on_a_large_stack("a_head_of_a_session_without_messages", || async {
        let mut chat = chat(vec![]).await;
        let parts = chat.parts.clone();
        let last = parts.last().unwrap().part.through.ordinal;
        let key = chat::started(&mut chat, &parts, "empty").await;
        let head = head(&chat.side, &key).await;
        assert_eq!(head.first_ordinal, Some(1));
        assert_eq!(head.last_ordinal, Some(last));
        assert_eq!(head.cut, None);

        // Its owner releases the session with the numbers of the head it read.
        let view = chat.store().current_view(&key).await.unwrap().unwrap();
        let revision = crate::store_head::revision(&view);
        assert_eq!(revision.last_ordinal, head.last_ordinal);
        chat.side.key = chat.old.clone();
    });
}

/// Taking such a session over answers with the chat's newest message as well.
#[test]
fn an_adoption_answers_with_the_chats_newest_message() {
    on_a_large_stack("an_adoption_answers_with_the_chats_newest", || async {
        let mut chat = chat(vec![]).await;
        let parts = chat.parts.clone();
        let last = parts.last().unwrap().part.through.ordinal;
        let composition = json!({"providers": [], "step_transform_items": []});
        let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition);
        let plan = json!({
            "model": {"provider": "stub", "model": "m"},
            "tool_items": [], "system_text_items": [], "step_transform_items": [],
            "composition_digest": digest.unwrap(),
            "composition": composition,
        });
        let plan: Value =
            serde_json::from_str(plan_manifest("", plan).plan.as_json_text()).unwrap();
        let adoption: cortexkit_role_llm_runner::adopt::AdoptRequest =
            serde_json::from_value(json!({"send_id": "adopt", "plan": plan})).unwrap();

        // The session's run was admitted with this plan.
        let mut start = chat::first_start(&chat).await;
        start.run_choices.as_mut().unwrap()["manifest"]["plan_identity"] =
            json!(crate::adopt::plan_identity(&adoption).unwrap());
        let key = chat::started_as(&mut chat, &parts, "adopted", start).await;
        let registry = &chat.side.registry;
        let (owner, scope) = (Some(chat::owner()), Default::default());
        let adopted = registry.route_adopt(&key, owner, scope, adoption, None, true);
        assert_eq!(adopted.await.unwrap().last_ordinal, Some(last));
        chat.side.key = chat.old.clone();
    });
}

/// So does taking over a session that nobody has used, which records its plan and owner too. The
/// request again gets the same answer.
#[test]
fn an_adoption_that_opens_the_session_answers_with_the_chats_newest_message() {
    on_a_large_stack("an_adoption_that_opens_the_session", || async {
        let mut chat = chat(vec![]).await;
        let last = chat.parts.last().unwrap().part.through.ordinal;
        let key = chat::continuing(&chat.side, &chat.parts, "adopted").await;
        let composition = json!({"providers": [], "step_transform_items": []});
        let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition);
        let body = json!({
            "model": {"provider": "stub", "model": "m"},
            "tool_items": [], "system_text_items": [], "step_transform_items": [],
            "composition_digest": digest.unwrap(),
            "composition": composition,
        });
        let plan: Value =
            serde_json::from_str(plan_manifest("", body.clone()).plan.as_json_text()).unwrap();
        let adoption: cortexkit_role_llm_runner::adopt::AdoptRequest =
            serde_json::from_value(json!({"send_id": "adopt", "plan": plan})).unwrap();
        let identity = crate::adopt::plan_identity(&adoption).unwrap();
        let (owner, scope) = mover();
        let scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
            scope,
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        });
        let opening = Arc::new(plan_manifest(&identity, body));
        let registry = &chat.side.registry;
        for _ in 0..2 {
            let (owner, scope, opening) = (owner.clone(), scope.clone(), Arc::clone(&opening));
            let adopted = registry
                .route_adopt(
                    &key,
                    Some(owner),
                    scope,
                    adoption.clone(),
                    Some(crate::adopt::Opening {
                        value: opening,
                        import_generation: None,
                    }),
                    true,
                )
                .await;
            assert_eq!(adopted.unwrap().last_ordinal, Some(last));
        }
        chat.side.key = chat.old.clone();
    });
}

/// While the part with the cut's message can't be read, the head leaves the cut out, and the chat
/// still opens. Once the part is back, the same session's head names the cut.
#[test]
fn a_head_leaves_out_a_cut_that_cannot_be_read() {
    on_a_large_stack("a_head_leaves_out_a_cut", || async {
        let mut chat = chat(
            (0..12)
                .flat_map(|n| three_steps(&format!("c{n}")))
                .collect(),
        )
        .await;
        for broken in broken(&chat).await {
            let name = broken.name;
            let through = broken.part.part.through.clone();
            let parts = [chat.parts[0].clone(), broken.part];
            chat.side.key = chat::continuing(&chat.side, &parts, name).await;
            let side = &chat.side;
            runs_with_a_cut(side, name, &through.mid).await;
            let unread = head(side, &side.key).await;
            assert_eq!(
                (unread.first_ordinal, unread.cut),
                (Some(1), None),
                "{name}"
            );
            assert!(unread.last_ordinal.unwrap() > through.ordinal, "{name}");
        }

        chat.side.key = chat::continuing(&chat.side, &chat.parts, "away").await;
        let side = &chat.side;
        let border = chat.parts.last().unwrap().part.through.clone();
        runs_with_a_cut(side, "away", &border.mid).await;
        let away = side.dir.join("away");
        std::fs::rename(chat.archives(), &away).unwrap();
        assert_eq!(head(side, &side.key).await.cut, None);
        std::fs::rename(&away, chat.archives()).unwrap();
        let back = head(side, &side.key).await;
        assert_eq!(back.cut, Some(cut_through(side, border.ordinal).await));
        assert_eq!(back.first_ordinal, Some(border.ordinal + 1));
        chat.side.key = chat.old.clone();
    });
}
