//! `fits`: whether the chat's last request already has a size the next model accepts.

use super::*;

/// Runs one more turn with `step` under `view`, then freezes with `limit`.
async fn after_turn(module: &Module, view: Option<&View>, step: Vec<NormalizedEvent>) -> Serving {
    let chat = Serving::open(module, vec![step]).await;
    if let Some(view) = view {
        accept_view(&chat.commands, view).await;
    }
    mid_run_preview::start_run_keyed(
        &chat.commands,
        Some(200_000),
        3,
        crate::actor::SendKey::Minted,
    )
    .await;
    until_idle(&chat.commands).await;
    chat
}

async fn fits(chat: &Serving, limit: Option<u64>) -> bool {
    let answer = freeze(&chat.commands, sealed("one", limit)).await;
    answer.sealed.expect("the chat has a closed part").fits
}

/// `text_step`, answered with `usage`.
fn used(usage: broca_protocol::Usage) -> Vec<NormalizedEvent> {
    let mut step = confirmed(text_step("a3", "done"));
    for event in &mut step {
        if let NormalizedEvent::Control(ProviderControl::Finished { usage: sent, .. }) = event {
            *sent = usage;
        }
    }
    step
}

/// Fresh, cache read and cache written tokens count together, and the limit itself still fits.
#[tokio::test]
async fn the_whole_input_is_held_against_the_limit() {
    let (module, view) = two_turns().await;
    let step = used(broca_protocol::Usage {
        input_tokens: Some(1_000),
        cached_input_tokens: Some(200),
        cache_write_tokens: Some(30),
        output_tokens: Some(5_000),
        ..Default::default()
    });
    let chat = after_turn(&module, Some(&view), step).await;
    assert!(fits(&chat, Some(1_230)).await);
    assert!(!fits(&chat, Some(1_229)).await);
    assert!(!fits(&chat, None).await, "nobody named a limit");
    drop(chat.close().await);
    // Everything is read from the records, so a restart changes nothing.
    let chat = Serving::open(&module, Vec::new()).await;
    assert!(fits(&chat, Some(1_230)).await);
    drop(chat.close().await);
}

/// The view that applies now shaped no request yet, so nobody knows how large one is under it.
#[tokio::test]
async fn a_step_under_an_older_view_says_nothing() {
    let (module, view) = two_turns().await;
    let chat = after_turn(&module, Some(&view), used(text_usage())).await;
    assert!(fits(&chat, Some(u64::MAX)).await);
    accept_view(&chat.commands, &newer(&view)).await;
    assert!(!fits(&chat, Some(u64::MAX)).await);
    drop(chat.close().await);
}

/// The newest step counts, also when it failed. The one before it isn't taken in its place.
#[tokio::test]
async fn a_failed_newest_step_says_nothing() {
    let (module, view) = two_turns().await;
    let failed = vec![NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(serde_json::json!({
            "class": "permanent", "message": "the request is refused", "status": 400,
        }))
        .unwrap(),
        retries_used: 0,
    })];
    drop(
        after_turn(&module, Some(&view), used(text_usage()))
            .await
            .close()
            .await,
    );
    let chat = after_turn_as(&module, "failing", failed).await;
    assert!(!fits(&chat, Some(u64::MAX)).await);
    drop(chat.close().await);
}

#[tokio::test]
async fn a_step_without_usage_says_nothing() {
    let (module, view) = two_turns().await;
    let chat = after_turn(&module, Some(&view), used(Default::default())).await;
    assert!(!fits(&chat, Some(u64::MAX)).await);
    drop(chat.close().await);
}

fn text_usage() -> broca_protocol::Usage {
    broca_protocol::Usage {
        input_tokens: Some(100),
        output_tokens: Some(20),
        ..Default::default()
    }
}

/// One more turn, in a run of its own.
async fn after_turn_as(module: &Module, run: &str, step: Vec<NormalizedEvent>) -> Serving {
    let chat = Serving::open(module, vec![step]).await;
    waiting::send(&chat.commands, run, broca_protocol::Delivery::Queue, None).await;
    until_idle(&chat.commands).await;
    chat
}
