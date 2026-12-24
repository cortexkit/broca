//! Where a compaction view may cut in a chat with earlier parts, when its ids are looked up in the
//! stored parts themselves.

use std::sync::atomic::Ordering;

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};

use super::super::tag_map_tests::note_a_tool;
use super::chat;
use super::unreadable::broken;
use super::*;

/// What `session.apply_view` answers for a view that cuts through `mid`: `accepted`, or the
/// refusal.
pub(super) async fn cut(side: &Side, version: u64, mid: &str) -> Value {
    let through = mid.to_owned();
    let view = View::seal(version, vec![Edit::new(version, EditOp::Cut { through })]);
    let params = json!({ "view": view });
    match side
        .compaction(Some("ck-mc"), "session.apply_view", params)
        .await
    {
        Ok(answer) => answer.get("refusal").unwrap_or(&answer["answer"]).clone(),
        Err(refusal) => refusal,
    }
}

/// A view may cut at the border, which costs no read of a part. One that cuts earlier is refused
/// with the border's id, whichever module wrote the part that holds the message, and an id that is
/// in no part is unknown.
#[test]
fn a_cut_is_looked_up_in_the_stored_parts() {
    on_a_large_stack("a_cut_is_looked_up_in_the_stored_parts", || async {
        let mut chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let border = chat.parts.last().unwrap().part.through.mid.clone();
        let mut older = Vec::new();
        for at in 0..chat.parts.len() {
            let first = *chat.held(at).start();
            let mid = read_one(side, key, first).await["mid"].clone();
            older.push(mid.as_str().unwrap().to_owned());
        }
        let own = read_one(side, key, chat.first()).await["mid"].clone();
        let reads = Arc::clone(&chat.store().chat_parts.reads);
        reads.store(0, Ordering::Relaxed);
        assert_eq!(cut(side, 1, &border).await, "accepted");
        assert_eq!(cut(side, 2, own.as_str().unwrap()).await, "accepted");
        assert_eq!(cut(side, 3, &border).await, "accepted");
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        for mid in older {
            assert_eq!(
                cut(side, 4, &mid).await,
                json!({"code": "cut_before_move", "moved_through": border}),
                "{mid}"
            );
        }
        assert_eq!(
            cut(side, 4, "nobody has this").await,
            json!({"code": "unknown_message", "mid": "nobody has this"})
        );
        chat.side.key = chat.old.clone();
    });
}

/// While a part can't be read, a cut that it alone could tell about is refused as such, with the
/// reason, and one at the border is accepted.
#[test]
fn a_cut_in_a_part_that_cannot_be_read_says_so() {
    on_a_large_stack("a_cut_in_a_part_that_cannot_be_read_says_so", || async {
        let steps = |n: usize| {
            [
                text_step(&format!("c{n}"), "Done."),
                tool_step(&format!("d{n}")),
                text_step(&format!("e{n}"), "It says file contents."),
            ]
        };
        let mut chat = chat((0..5).flat_map(steps).collect()).await;
        for broken in broken(&chat).await {
            let name = broken.name;
            let parts = [chat.parts[0].clone(), broken.part.clone()];
            chat.side.key = chat::continuing(&chat.side, &parts, name).await;
            let ids = ["1", "note", "2"].map(|n| format!("{name}-{n}"));
            note_a_tool(&chat.side, ids.each_ref().map(String::as_str)).await;
            let side = &chat.side;
            let through = &broken.part.part.through;
            assert_eq!(cut(side, 1, &through.mid).await, "accepted", "{name}");
            for mid in ["sample/903", "nobody has this"] {
                let refusal = cut(side, 2, mid).await;
                let detail = &refusal["detail"];
                assert_eq!(refusal["code"], "sealed_part_unreadable", "{refusal}");
                assert_eq!(detail["reason"], broken.reason.reason(), "{refusal}");
                assert_eq!(detail["through"]["ordinal"], through.ordinal, "{refusal}");
            }
        }
        chat.side.key = chat.old.clone();
    });
}
