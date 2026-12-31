use super::*;
use crate::late_results_store::Disposition;
use crate::store_actor::differential::held::intake::claimed_picture;
use broca_protocol::ToolOutputPart;
use broca_session_store::record::{HarnessHeldResult, ToolReply};

mod object_faults;
#[cfg(feature = "test-clock")]
mod record_fault;

const FIRST: &str = "the first answer's picture";
const COMPETING: &str = "a competing answer's different picture";

async fn sequential_chat() -> Masked {
    let chat = Masked::new(
        &[("held", Answer::Held), ("next", Answer::Text("next reply"))],
        &["held"],
    )
    .await;
    let mut plan = masked_plan(false);
    let manifest = Arc::make_mut(plan.manifest.as_mut().unwrap());
    for tool in Arc::make_mut(&mut manifest.tools) {
        tool.execution_mode = broca_protocol::ExecutionMode::Sequential;
    }
    *chat.hook().ops.lock().unwrap() =
        Some(json!([{"op": "append", "block": 0, "text": " (edited)"}]));
    chat.send_run_with_plan("r1", plan, |_| {}).await;
    chat.side.idle().await;
    assert_dispatches(&chat.side, &["held"]);
    chat
}

fn assert_dispatches(side: &Side, expected: &[&str]) {
    let log = side.script().dispatched.lock().unwrap();
    let ids: Vec<_> = log.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, expected);
}

async fn picture_feed(chat: &Masked, is_error: bool) -> Intake {
    let rig = Intake::for_key(&chat.side, chat.registration("held").call_key).await;
    let mut result = picture(FIRST, IMAGE);
    result["isError"] = json!(is_error);
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries[0].result = Some(result);
        entries[1].result = Some(picture(COMPETING, OTHER_IMAGE));
    }
    rig
}

fn assert_receipts(rig: &Intake, expected: &[Option<Disposition>]) {
    let entries = rig.feed.entries.lock().unwrap();
    assert_eq!(entries.len(), expected.len());
    for (entry, expected) in entries.iter().zip(expected) {
        assert_eq!(
            rig.store.receipt(&entry.intake_key("tools")).unwrap(),
            *expected
        );
    }
}

async fn assert_pending(chat: &Masked) -> Arc<HarnessHeldResult> {
    let side = &chat.side;
    let saved = chat.saved().await;
    let [saved] = saved.as_slice() else {
        panic!("expected one saved answer, found {}", saved.len());
    };
    assert_eq!(saved.event_id, "event-1");
    assert_eq!(saved.result.tool_call_id.0, "held");
    assert!(saved.result.output.model_text().contains(FIRST));
    assert!(!saved.result.output.model_text().contains(COMPETING));
    assert_eq!(saved.media.len(), 1);
    assert!(saved.hooked.is_some());
    assert!(side.outcomes().await.is_empty());
    assert!(side.records().await.iter().all(|record| !matches!(
        record,
        Record::ToolReply(_) | Record::Resumed(_) | Record::RunEnd(_)
    )));
    assert_dispatches(side, &["held"]);
    assert_eq!(media_object_count(&side.dir), 1);
    Arc::clone(saved)
}

async fn assert_published(chat: &Masked, is_error: bool) -> ToolReply {
    let side = &chat.side;
    chat.completed().await;
    let replies: Vec<_> = side
        .records()
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply),
            _ => None,
        })
        .collect();
    let [held, next] = replies.as_slice() else {
        panic!(
            "expected one terminal reply per call, found {}",
            replies.len()
        );
    };
    assert_eq!(held.result.tool_call_id.0, "held");
    assert_eq!(held.result.is_error, is_error);
    assert!(held.result.output.model_text().contains(FIRST));
    assert!(!held.result.output.model_text().contains(COMPETING));
    assert_eq!(held.media.len(), 1);
    assert_eq!(next.result.tool_call_id.0, "next");
    assert!(next.media.is_empty());
    assert_dispatches(side, &["held", "next"]);
    assert_eq!(chat.hook().count(), 2, "one hook per call");
    assert_eq!(media_object_count(&side.dir), 1);
    let params = json!({
        "sha256": claimed_picture(IMAGE).sha256,
        "offset": 0,
        "length": IMAGE.len(),
    });
    let served = ServeHandler::media_read(&side.registry, &side.key, params)
        .await
        .unwrap();
    assert_eq!(served["data"], json!(STANDARD.encode(IMAGE)));
    held.clone()
}

fn next_request(chat: &Masked, is_error: bool) -> (String, broca_protocol::ModelHandle) {
    use broca_core::provider::Provider as _;

    let provider = &chat.side.executor.provider;
    let calls = provider.inner.calls();
    let next = calls.last().expect("the resumed step called the model");
    let results: Vec<_> = next
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) if result.tool_call_id.0 == "held" => Some(result),
            _ => None,
        })
        .collect();
    let [held] = results.as_slice() else {
        panic!(
            "expected one held result in the request, found {}",
            results.len()
        );
    };
    assert_eq!(held.is_error, is_error);
    let ToolOutput::Parts { parts } = &held.output else {
        panic!("the model must receive the picture as a media part");
    };
    let media: Vec<_> = parts
        .iter()
        .filter_map(|part| match part {
            ToolOutputPart::Media { media } => Some(media.clone()),
            ToolOutputPart::Text { .. } => None,
        })
        .collect();
    assert_eq!(
        media,
        [broca_core::media_validation::validate_media(IMAGE, "image/png").unwrap()]
    );
    (
        broca_core::render::request_digest_hex(&provider.render_request(next)),
        next.target_model
            .clone()
            .expect("the actual request has a target"),
    )
}

#[tokio::test]
async fn crash_wake_replays_a_saved_picture_like_a_normal_late_reply() {
    replay_saved_picture(false).await;
}

#[tokio::test]
async fn crash_wake_replays_a_saved_error_picture_like_a_normal_late_reply() {
    replay_saved_picture(true).await;
}

async fn replay_saved_picture(is_error: bool) {
    let normal = sequential_chat().await;
    let live_feed = picture_feed(&normal, is_error).await;
    live_feed.tick().await;
    assert_eq!(live_feed.acks(), 1);
    let normal_reply = assert_published(&normal, is_error).await;
    assert!(normal.saved().await.is_empty());
    assert_eq!(normal.side.executor.provider.inner.calls().len(), 2);

    let initial = sequential_chat().await;
    let sleeping = initial.restarted().await;
    let side = &sleeping.side;
    seed(side, &[synthetic_session_hold(true)]).await;
    let offer = picture_feed(&sleeping, is_error).await;
    let db = rusqlite::Connection::open(side.dir.join("late-results.db")).unwrap();
    // Cut after the chat's successful save, before intake can record a receipt or acknowledge it.
    db.execute_batch(
        "CREATE TRIGGER lose_saved_picture_receipt BEFORE INSERT ON receipts
         WHEN NEW.event_id = 'event-1'
         BEGIN SELECT RAISE(FAIL, 'test receipt write failure'); END;",
    )
    .unwrap();
    offer.tick().await;
    assert_eq!(offer.acks(), 0);
    assert_receipts(&offer, &[None, Some(Disposition::NoOp)]);
    let saved = assert_pending(&sleeping).await;
    assert_eq!(saved.result.is_error, is_error);
    assert_eq!(sleeping.hook().count(), 1);
    assert!(side.executor.provider.inner.calls().is_empty());

    let reopened = sleeping.restarted().await;
    let side = &reopened.side;
    assert_eq!(assert_pending(&reopened).await.as_ref(), saved.as_ref());
    let replay = picture_feed(&reopened, is_error).await;
    assert_receipts(&replay, &[None, None]);
    // Keep the receipts available to inspect: a successful provider ack consumes them.
    replay.refuse_acks(true);
    assert!(replay.try_tick().await.is_err());
    assert_eq!(replay.acks(), 0);
    assert_receipts(
        &replay,
        &[Some(Disposition::Delivered), Some(Disposition::NoOp)],
    );
    replay.refuse_acks(false);
    replay.tick().await;
    assert_eq!(replay.acks(), 1);
    assert_receipts(&replay, &[None, None]);
    assert_eq!(assert_pending(&reopened).await.as_ref(), saved.as_ref());
    assert_eq!(reopened.hook().count(), 1);
    assert!(side.executor.provider.inner.calls().is_empty());

    let waking = reopened.restarted().await;
    let side = &waking.side;
    seed(side, &[synthetic_session_hold(false)]).await;
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    let reply = assert_published(&waking, is_error).await;
    assert_eq!(reply.media, saved.media);
    assert_eq!(reply.result, normal_reply.result);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(
        next_request(&waking, is_error),
        next_request(&normal, is_error)
    );

    // Offer both events again, with no intake receipts to hide a duplicate delivery.
    let duplicate = picture_feed(&waking, is_error).await;
    assert_receipts(&duplicate, &[None, None]);
    duplicate.tick().await;
    assert_eq!(duplicate.acks(), 1);
    assert_eq!(duplicate.delivery.calls.load(Ordering::SeqCst), 0);
    assert_eq!(assert_published(&waking, is_error).await.media, saved.media);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);

    for chat in [&normal, &initial, &sleeping, &reopened, &waking] {
        assert!(chat.side.registry.stop_and_seal().await);
    }
}
