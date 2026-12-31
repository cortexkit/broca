//! A view that a compaction provider hands over while it answers Setup.

use broca_core::compaction_v2::protocol::read::Role;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use broca_session_store::keys::{Cipher, DeploymentKey};

use super::*;

/// A lost Setup answer is not a lost view. The runner must use the acknowledged view once
/// even if the second Setup returns ready without handing over another copy.
#[tokio::test]
async fn the_first_view_survives_a_lost_ready() {
    use cortexkit_role_compaction::setup::SetupRequest;
    SETUPS.with_borrow_mut(Vec::clear);
    let side = side(vec![tool_step("a1"), text_step("a2", "Done.")], false, true).await;
    hand_over_at_setup(&side, 1, &["What we know.", "What came before."]);
    LOSE_READY.set(true);
    turn(&side, "r1", "first", true).await;
    let expected = ["What we know.", "What came before.", "§1§ first"];
    assert_eq!(asked(&side), [expected, expected]);
    let applied = side
        .compaction(Some("ck-mc"), "session.applied_view", json!({}))
        .await
        .unwrap();
    assert_eq!(applied["view"]["version"], 1);
    let setups = SETUPS.take();
    assert_eq!(setups.len(), 2);
    for params in setups {
        let setup: SetupRequest = serde_json::from_value(params.clone()).unwrap();
        assert_eq!(setup.view_in_setup, Some(true));
        assert!(setup.applied_view.is_none());
        assert_eq!(serde_json::to_value(&setup).unwrap(), params);
    }
}

/// Before it answers the next Setup, the compaction provider hands over a view of `version` that
/// puts `texts` in front of the chat. The test checks the reply inside the callback.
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
    SETUPS.with_borrow_mut(Vec::clear);
    let side = side(vec![tool_step("a1"), text_step("a2", "Done.")], false, true).await;
    hand_over_at_setup(&side, 1, &["What we know.", "What came before."]);
    turn(&side, "r1", "first", true).await;

    let expected = ["What we know.", "What came before.", "§1§ first"];
    assert_eq!(asked(&side), [expected, expected]);
    let applied = side.compaction(Some("ck-mc"), "session.applied_view", json!({}));
    assert_eq!(applied.await.unwrap()["view"]["version"], 1);
    let setups = SETUPS.take();
    assert_eq!(setups.len(), 1);
    assert_eq!(setups[0]["view_in_setup"], true);
}

/// With a view already in force, one that comes with a later Setup waits for the next step, as
/// every view does: the request at hand keeps the start that the provider has cached.
mod a_view_that_comes_with_a_later_setup_waits_for_the_next_step {
    use super::*;

    #[tokio::test]
    async fn plain() {
        after_reopen(Cipher::None).await;
    }

    #[tokio::test]
    async fn encrypted() {
        after_reopen(Cipher::XChaCha20Poly1305).await;
    }
}

async fn after_reopen(cipher: Cipher) {
    SETUPS.with_borrow_mut(Vec::clear);
    let steps = vec![
        text_step("a1", "One."),
        tool_step("a2"),
        text_step("a3", "Two."),
    ];
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(cipher);
    let side = side_in(steps, false, true, IDLE, deployment).await;
    hand_over_at_setup(&side, 1, &["What we know."]);
    turn(&side, "r1", "first", true).await;
    wait_closed(&side).await;
    let stored = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.head().cipher(), cipher);
    drop(stored);

    // A new actor doesn't know that the provider was set up, and asks it again.
    hand_over_at_setup(&side, 2, &["What we know now."]);
    turn(&side, "r2", "second", false).await;
    let setups = SETUPS.take();
    assert_eq!(setups.len(), 2);
    assert_eq!(setups[0]["view_in_setup"], true);
    assert!(setups[1].get("view_in_setup").is_none());
    assert_eq!(setups[1]["applied_view"]["version"], 1);
    assert_eq!(
        asked(&side)[1..],
        [
            ["What we know.", "§1§ first", "§3§ second"],
            ["What we know now.", "§1§ first", "§3§ second"]
        ]
    );
}

async fn wait_closed(side: &Side) {
    broca_test_support::wait_until("the idle session to close", || async {
        match side.registry.open_handle(&side.key) {
            None => Ok(()),
            Some(_) => Err("the session is still open".to_owned()),
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "writes synthetic chats for a previous release to read"]
async fn write_view_in_setup_rollback_chats() {
    let out = std::path::PathBuf::from(std::env::var_os("BROCA_ROLLBACK_OUT").unwrap());
    std::fs::create_dir_all(&out).unwrap();
    for (name, cipher) in [
        ("view_in_setup_plain", Cipher::None),
        ("view_in_setup_encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let dir = out.join(name);
        std::fs::create_dir(&dir).unwrap();
        let mut side = side_with_events_at(
            dir,
            Build {
                gated: false,
                compaction: true,
                hooks: false,
                idle: IDLE,
            },
            vec![text_step("a1", "Done.")],
            DeploymentKey::new(1, &[7; 32]).creating(cipher),
            None,
        )
        .await;
        hand_over_at_setup(&side, 1, &["What we know."]);
        turn(&side, "r1", "first", true).await;
        assert_eq!(asked(&side), [["What we know.", "§1§ first"]]);
        wait_closed(&side).await;
        side.keep_storage = true;
    }
}
