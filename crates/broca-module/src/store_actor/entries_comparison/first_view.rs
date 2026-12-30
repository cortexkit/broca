//! A view that a compaction provider hands over while it answers Setup.

use broca_core::compaction_v2::protocol::read::Role;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

use super::*;

/// Before it answers the next Setup, the compaction provider hands over a view of `version` that
/// puts `texts` in front of the chat. Nobody sees its answer, so it checks that itself.
fn hand_over_at_setup(side: &Side, version: u64, texts: &'static [&'static str]) {
    let (registry, key) = (side.registry.clone(), side.key.clone());
    BEFORE_READY.set(Some(Box::pin(async move {
        let edits = texts.iter().enumerate().map(|(index, text)| {
            let id = format!("known-{version}-{index}");
            let message = InsertedMessage::new(id, Role::User, vec![(*text).into()]);
            let at = InsertAt::Start;
            Edit::new(version, EditOp::Insert { at, message })
        });
        let view = View::seal(version, edits.collect());
        let params = serde_json::value::to_raw_value(&json!({ "view": view })).unwrap();
        let answer = registry
            .route_compaction_v2(
                &key,
                Some("ck-mc".into()),
                "session.apply_view".into(),
                params,
            )
            .await
            .map(|answer| serde_json::from_str::<Value>(answer.get()).unwrap());
        assert_eq!(answer.unwrap(), json!({"answer": "accepted"}));
    })));
}

async fn turn(side: &Side, run: &str, text: &str, first: bool) {
    let plan = planned("plan-1", first.then(|| compacting_manifest(false)));
    let sent = side.send_request(run, untooled(text), Some(plan)).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    side.settled(run).await;
    side.assert_completed(run).await;
    let left = BEFORE_READY.with_borrow(Option::is_some);
    assert!(!left, "{run} sent no Setup");
}

/// The texts of each request's user messages, in order.
fn asked(side: &Side) -> Vec<Vec<String>> {
    let texts = |request: broca_protocol::request::CallOptions| {
        let user = |message: &&broca_protocol::Message| {
            message.role == broca_protocol::content::Role::User
        };
        let messages = request.prompt.iter().filter(user);
        messages
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.to_string()),
                _ => None,
            })
            .collect()
    };
    side.sent().into_iter().map(texts).collect()
}

/// A chat's first Setup comes when its first message is already there. A view handed over then is
/// in the first request, so the model never answers without it and the next request keeps the
/// first one's start.
#[tokio::test]
async fn a_view_that_comes_with_the_first_setup_is_in_the_first_request() {
    let side = side(vec![tool_step("a1"), text_step("a2", "Done.")], false, true).await;
    hand_over_at_setup(&side, 1, &["What we know.", "What came before."]);
    turn(&side, "r1", "first", true).await;

    let expected = ["What we know.", "What came before.", "§1§ first"];
    assert_eq!(asked(&side), [expected, expected]);
    let applied = side.compaction(Some("ck-mc"), "session.applied_view", json!({}));
    assert_eq!(applied.await.unwrap()["view"]["version"], 1);
}

/// With a view already in force, one that comes with a later Setup waits for the next step, as
/// every view does: the request at hand keeps the start that the provider has cached.
#[tokio::test]
async fn a_view_that_comes_with_a_later_setup_waits_for_the_next_step() {
    let steps = vec![
        text_step("a1", "One."),
        tool_step("a2"),
        text_step("a3", "Two."),
    ];
    let side = side(steps, false, true).await;
    hand_over_at_setup(&side, 1, &["What we know."]);
    turn(&side, "r1", "first", true).await;
    // A new actor doesn't know that the provider was set up, and asks it again.
    let registry = &side.registry;
    broca_test_support::wait_until("the idle session to close", || async {
        match registry.open_handle(&side.key) {
            None => Ok(()),
            Some(_) => Err("the session is still open".to_owned()),
        }
    })
    .await;

    hand_over_at_setup(&side, 2, &["What we know now."]);
    turn(&side, "r2", "second", false).await;
    assert_eq!(
        asked(&side)[1..],
        [
            ["What we know.", "§1§ first", "§3§ second"],
            ["What we know now.", "§1§ first", "§3§ second"]
        ]
    );
}
