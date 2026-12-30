//! Pictures in the late result of a held call: the chat keeps them as it keeps those of a call that
//! was answered at once, on every way in which a late result comes, and across a crash.

use base64::{engine::general_purpose::STANDARD, Engine};
use broca_core::media_validation::validate_media;
use broca_protocol::content::media_not_shown_marker;
use broca_protocol::{MediaMarkerReason, MediaRef};
use broca_session_store::record::ToolReply;

use super::super::super::intake::{claimed_picture, LARGEST_PICTURE};
use super::*;
use crate::late_results_puller::DELIVERY_STUCK_AFTER;

/// [`IMAGE`] between two texts, as its provider sends it.
fn body() -> Value {
    json!({"content": [
        {"type": "text", "text": "one"},
        {"type": "image", "mimeType": "image/png", "data": STANDARD.encode(IMAGE)},
        {"type": "text", "text": "two"},
    ]})
}

fn picture() -> MediaRef {
    validate_media(IMAGE, "image/png").unwrap()
}

/// `between` where the picture stood.
fn output(between: ToolOutputPart) -> ToolOutput {
    let text = |text: &str| ToolOutputPart::Text { text: text.into() };
    ToolOutput::Parts {
        parts: vec![text("one"), between, text("two")],
    }
}

/// A chat whose run is paused for the call `held`, made in one step with `others`.
async fn waiting(others: &[(&'static str, Answer)], for_person: bool) -> Side {
    let mut answers = vec![("held", Answer::Held)];
    answers.extend(others.iter().cloned());
    let made: Vec<_> = answers.iter().map(|(id, _)| (*id, "read")).collect();
    let steps = vec![
        calls_step(&made),
        crate::store_actor::tests::text_step("last", "done"),
    ];
    let script = Script::new(&answers, &[]);
    let side = Side::scripted(Cipher::XChaCha20Poly1305, script, steps).await;
    if for_person {
        *side.executor.tools.6.lock().unwrap() = vec!["held"];
    }
    side.send_planned_as(false, Some(owner())).await;
    side.idle().await;
    side
}

/// The provider's feed with one entry, the late result `body` of the call `held`.
async fn late(side: &Side, body: Value) -> Intake {
    let rig = feed_of(side, side.script().sent_key("held")).await;
    rig.feed.entries.lock().unwrap()[0].result = Some(body);
    rig
}

/// Every result the chat holds for the call `id`.
async fn replies(side: &Side, id: &str) -> Vec<ToolReply> {
    let records = side.records().await.into_iter();
    let replies = records.filter_map(|record| match record {
        Record::ToolReply(reply) if reply.result.tool_call_id.0 == id => Some(reply),
        _ => None,
    });
    replies.collect()
}

/// The files in the folder `dir` that hold pictures, as paths in it.
fn objects(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    fn walk(root: &std::path::Path, folder: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, found);
            } else if path.to_string_lossy().contains("-media-") {
                found.push(path.strip_prefix(root).unwrap().to_owned());
            }
        }
    }
    let mut found = Vec::new();
    walk(dir, dir, &mut found);
    found
}

/// The chat has one result for the held call, with the picture in its place, and its bytes can be
/// read where the result says and by a client.
async fn assert_kept(side: &Side) {
    let replies = replies(side, "held").await;
    let [reply] = replies.as_slice() else {
        panic!("the call has one result, not {}", replies.len());
    };
    let kept = output(ToolOutputPart::Media { media: picture() });
    assert_eq!(reply.result.output, kept);
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    assert_eq!(view.record_media(reply, 1).await.unwrap(), IMAGE);
    let read = json!({"sha256": picture().sha256, "offset": 0, "length": IMAGE.len()});
    let served = ServeHandler::media_read(&side.registry, &side.key, read).await;
    assert_eq!(served.unwrap()["data"], json!(STANDARD.encode(IMAGE)));
}

/// The pictures in the model's latest request.
fn told_pictures(side: &Side) -> Vec<MediaRef> {
    let calls = side.executor.provider.inner.calls();
    let messages = calls.last().expect("the model is asked").prompt.iter();
    let results = messages
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(&result.output),
            _ => None,
        });
    let parts = results.flat_map(|output| match output {
        ToolOutput::Parts { parts } => parts.as_slice(),
        _ => &[],
    });
    let pictures = parts.filter_map(|part| match part {
        ToolOutputPart::Media { media } => Some(media.clone()),
        ToolOutputPart::Text { .. } => None,
    });
    pictures.collect()
}

/// The run is paused for the call. Its late picture is stored, served and sent to the model as that
/// of a call that was answered at once with the same reply. Serving the entry again, or another
/// entry for the same call, stores nothing more.
#[tokio::test]
async fn a_late_picture_is_kept_like_the_picture_of_a_call_answered_at_once() {
    let side = waiting(&[("shot", Answer::Around("one", "two"))], false).await;
    let rig = late(&side, body()).await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    until_state(&side, "completed").await;
    assert_kept(&side).await;
    let at_once = replies(&side, "shot").await.remove(0).result;
    let mut later = replies(&side, "held").await.remove(0).result;
    later.tool_call_id = at_once.tool_call_id.clone();
    assert_eq!(later, at_once);
    assert_eq!(told_pictures(&side), [picture(), picture()]);

    let stored = objects(&side.dir);
    assert_eq!(stored.len(), 1, "one object holds both copies: {stored:?}");
    let mut again = rig.feed.entries.lock().unwrap()[0].clone();
    again.event_id = "event-2".into();
    rig.feed.entries.lock().unwrap().push(again);
    rig.tick().await;
    assert_eq!(rig.acks(), 2);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    assert_eq!(objects(&side.dir), stored);
    assert_kept(&side).await;
    assert!(side.registry.stop_and_seal().await);
}

/// The step of the call still runs. The picture is in the chat before its provider hears so: a
/// process that ends right then leaves both the result and the picture.
#[tokio::test]
async fn a_late_picture_is_kept_while_a_sibling_runs() {
    let step = Step::new(&["held", "slow"], &[]).await;
    let side = &step.side;
    let rig = late(side, body()).await;
    rig.refuse_acks(true);
    assert!(rig.try_tick().await.is_err());
    assert_eq!(outcomes(side).await, [completed("held")]);
    let crashed = side.restarted().await;
    assert_kept(&crashed).await;

    rig.refuse_acks(false);
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    side.script().let_answer("slow");
    step.ended("completed").await;
    assert_kept(side).await;
    assert_eq!(told_pictures(side), [picture()]);
    assert!(crashed.registry.stop_and_seal().await);
    assert!(side.registry.stop_and_seal().await);
}

/// The process ends before the picture or its result is written, or between the two. The provider
/// still has the entry, and the next process, which opens the closed chat for it, keeps the picture.
#[tokio::test]
async fn a_crash_before_the_result_is_kept_loses_no_picture() {
    for picture_written in [false, true] {
        let side = waiting(&[], false).await;
        let next = side.restarted().await;
        assert!(next.registry.slot_state(&next.key).is_none());
        if picture_written {
            // The first process goes on, and of what it writes only the picture is on the disk of
            // the next one.
            late(&side, body()).await.tick().await;
            let written = objects(&side.dir);
            assert_eq!(written.len(), 1, "{written:?}");
            for object in &written {
                let target = next.dir.join(object);
                std::fs::create_dir_all(target.parent().unwrap()).unwrap();
                std::fs::copy(side.dir.join(object), target).unwrap();
            }
        }
        assert!(replies(&next, "held").await.is_empty());

        let rig = late(&next, body()).await;
        rig.tick().await;
        assert_eq!(rig.acks(), 1);
        until_state(&next, "completed").await;
        assert_kept(&next).await;
        assert_eq!(told_pictures(&next), [picture()]);
        // `sent_key` refuses a call that was sent twice.
        next.script().sent_key("held");
        assert!(next.registry.stop_and_seal().await);
        side.idle().await;
        assert!(side.registry.stop_and_seal().await);
    }
}

/// The process ends after the result is kept and before its provider hears so. The next one tells
/// the provider and writes nothing more.
#[tokio::test]
async fn a_crash_before_the_ack_keeps_the_picture_once() {
    let side = waiting(&[], false).await;
    let rig = late(&side, body()).await;
    rig.refuse_acks(true);
    assert!(rig.try_tick().await.is_err());
    until_state(&side, "completed").await;

    let next = side.restarted().await;
    let stored = objects(&next.dir);
    assert_eq!(stored.len(), 1, "{stored:?}");
    let rig = late(&next, body()).await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);
    assert_eq!(objects(&next.dir), stored);
    assert_kept(&next).await;
    assert!(next.registry.stop_and_seal().await);
    assert!(side.registry.stop_and_seal().await);
}

/// The run can't go on because its account is signed out. The late result is written all the same,
/// with its picture, before the run pauses for the sign-in.
#[tokio::test]
async fn a_late_picture_is_kept_by_a_run_that_waits_for_a_sign_in() {
    let side = waiting(&[], false).await;
    side.executor.signed_out.store(true, Ordering::SeqCst);
    let rig = late(&side, body()).await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    side.idle().await;
    assert_eq!(side.status().await["state"], "paused");
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_kept(&side).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A picture that is larger than a chat keeps leaves the marker that says so, and no object.
#[tokio::test]
async fn a_late_picture_over_the_limit_leaves_its_marker() {
    let side = waiting(&[], false).await;
    let mut large = body();
    large["content"][1]["padded"] = true.into();
    let rig = late(&side, large).await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    until_state(&side, "completed").await;
    let mut bytes = IMAGE.to_vec();
    bytes.resize(LARGEST_PICTURE + 1, 0);
    let marker = media_not_shown_marker(&claimed_picture(&bytes), MediaMarkerReason::TooLarge);
    let marked = output(ToolOutputPart::Text {
        text: marker.into(),
    });
    let reply = replies(&side, "held").await.remove(0);
    assert_eq!(reply.result.output, marked);
    assert!(reply.media.is_empty());
    assert!(objects(&side.dir).is_empty());
    assert!(told_pictures(&side).is_empty());
    assert!(side.registry.stop_and_seal().await);
}

/// What the coordinator of a move hears of the frozen chat.
async fn frozen_answer(side: &Side) -> (bool, Option<String>) {
    // A chat that only waits may have closed since it was last asked.
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    let answer = freeze_live(&actor).await;
    (answer.idle, answer.paused)
}

/// While a freeze keeps the run, a late result with a picture stays with its provider: the chat
/// refuses it once, writes nothing, and goes on naming the held call to the coordinator, also in the
/// next process. After the freeze is lifted the next pull brings it in like any other.
#[tokio::test]
async fn a_late_picture_waits_at_its_provider_while_its_chat_is_frozen() {
    let held = (false, Some("tool_held".to_owned()));
    for restarts in [false, true] {
        let first = waiting(&[], true).await;
        assert_eq!(frozen_answer(&first).await, held);
        let mut rig = late(&first, body()).await;
        let mut next = None;
        if restarts {
            rig.tick().await;
            assert_eq!((rig.acks(), rig.stuck()), (0, 0));
            next = Some(first.restarted().await);
        }
        let side = next.as_ref().unwrap_or(&first);
        if restarts {
            rig = late(side, body()).await;
        }
        for _ in 0..=DELIVERY_STUCK_AFTER {
            rig.tick().await;
        }
        assert_eq!((rig.acks(), rig.stuck()), (0, 0));
        assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
        assert!(replies(side, "held").await.is_empty());
        assert!(objects(&side.dir).is_empty());
        let saved = |record: &Record| matches!(record, Record::HarnessHeldResult(_));
        assert!(!side.records().await.iter().any(saved));
        assert_eq!(frozen_answer(side).await, held);

        side.registry.enable_restart_resumes();
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        thaw_parked(side, &actor).await;
        assert_eq!(rig.acks(), 0);
        rig.tick().await;
        assert_eq!(rig.acks(), 1);
        assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 2);
        until_state(side, "completed").await;
        assert_kept(side).await;
        assert_eq!(told_pictures(side), [picture()]);
        assert!(side.registry.stop_and_seal().await);
        if restarts {
            assert!(first.registry.stop_and_seal().await);
        }
    }
}

/// A late text is saved under the freeze. The coordinator still hears of the held call until the
/// freeze is lifted, as it does for a picture that waits at its provider.
#[tokio::test]
async fn a_frozen_chat_names_its_held_call_also_after_a_late_text_is_saved() {
    let side = waiting(&[], true).await;
    let held = (false, Some("tool_held".to_owned()));
    assert_eq!(frozen_answer(&side).await, held);
    let rig = feed_of(&side, side.script().sent_key("held")).await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(frozen_answer(&side).await, held);
    assert!(side.registry.stop_and_seal().await);
}
