//! The pictures and other files of a late result, and of what a call says when it is handed back,
//! beside those of the same reply when it answers the call at once.

use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_core::tool_media::MediaCapture as _;
use broca_core::UncutResult;
use broca_protocol::MediaRef;
use broca_session_loop::PendingMedia;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

/// A batch of a chat that takes files, and what it took.
fn capturing() -> (BatchCtx, Arc<PendingMedia>) {
    let mut ctx = ctx();
    let media = Arc::new(PendingMedia::default());
    ctx.media_capture = Some(media.clone());
    (ctx, media)
}

fn id() -> ToolCallId {
    ToolCallId("call".into())
}

/// What the plane makes of `reply` as the call's answer, or as its last word before the call is
/// handed back.
async fn dispatched(ctx: &BatchCtx, reply: serde_json::Value, handed_back: bool) -> UncutResult {
    let rig = Rig::new(true, true, true, true);
    rig.person_yield.store(handed_back, Ordering::SeqCst);
    *rig.reply.lock().unwrap() = reply;
    let plane = rig.plane(true);
    let call = call("call");
    let manifest = manifest_with_yield(Some("tool-result/v1"), true, true);
    plane
        .batch_started(ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    plane
        .register_dispatch_group(ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    let key = DispatchKey {
        call_key: "lineage:1",
        held_recorder: Some(rig.as_ref()),
    };
    match plane.dispatch_keyed(ctx, &call, key).await {
        DispatchResult::Completed(result) | DispatchResult::Yielded { result, .. } => result,
        _ => panic!("the call has an answer"),
    }
}

fn late(reply: serde_json::Value) -> UncutResult {
    use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};
    let entry = LateEntry::new(
        kinds::RESULT,
        "reserved:broca",
        "ref",
        1,
        "reserved:broca",
        "lineage:1",
        "event-1",
        1,
    )
    .with_result(reply);
    crate::late_results::late_entry_tool_result(&id(), &entry).unwrap()
}

fn text(text: &str) -> serde_json::Value {
    json!({"type": "text", "text": text})
}

fn image(data: &str) -> serde_json::Value {
    json!({"type": "image", "mimeType": "image/png", "data": data, "width": 1, "height": 1})
}

#[tokio::test]
async fn a_late_reply_and_a_handed_back_one_keep_the_files_of_a_direct_answer() {
    let pdf = STANDARD.encode(b"%PDF-1.7\nfixture\n%%EOF");
    let never_captured = json!({
        "kind": "image", "mime": "image/png", "byte_size": 1, "sha256": "ab".repeat(32),
    });
    // Each reply, with how many files the chat takes of it and whether it is cut.
    let cases = [
        (
            "a picture between two texts",
            json!({"content": [text("one"), image(PNG), text("two")]}),
            1,
            false,
        ),
        (
            "a failed call",
            json!({"content": [text("no"), image(PNG)], "isError": true, "errorCode": "not_found"}),
            1,
            false,
        ),
        (
            "a picture over the text limit",
            json!({"content": [text(&"x".repeat(60_000)), image(PNG), text("gone")]}),
            1,
            true,
        ),
        (
            "a picture that is none",
            json!({"content": [text("one"), image("AAAA")]}),
            0,
            false,
        ),
        (
            "a document",
            json!({"content": [text("one"), {"type": "resource", "resource": {
                "uri": "file:///note.pdf", "mimeType": "application/pdf", "blob": pdf,
            }}]}),
            1,
            false,
        ),
        (
            "a picture that is only named",
            json!({"content": [text("one"), {"type": "media", "media": never_captured}]}),
            0,
            false,
        ),
    ];
    for (name, reply, files, cut) in cases {
        let taken = |ctx: &BatchCtx, media: &PendingMedia| -> Vec<MediaRef> {
            media.captured_for(&ctx.batch_id, &id())
        };
        let (ctx, media) = capturing();
        let answer = dispatched(&ctx, reply.clone(), false).await;
        let expected = crate::content_v1::stored(answer);
        let expected_files = taken(&ctx, &media);
        assert_eq!(expected_files.len(), files, "{name}");
        assert_eq!(expected.cut.is_some(), cut, "{name}");

        // A batch that stops before it writes the result leaves the files for the next one.
        let waiting = late(reply.clone());
        for _ in 0..2 {
            let (ctx, media) = capturing();
            let result = waiting.clone().capture_files(&ctx).await;
            assert!(!result.has_files(), "{name}");
            assert_eq!(crate::content_v1::stored(result), expected, "{name}");
            assert_eq!(taken(&ctx, &media), expected_files, "{name}");
        }

        if reply["isError"] == true {
            // A call that is handed back hasn't failed.
            continue;
        }
        let (ctx, media) = capturing();
        let mut interim = reply;
        interim["held"] = json!({"reason": "running", "yielded": true});
        let handed_back = dispatched(&ctx, interim, true).await;
        assert_eq!(crate::content_v1::stored(handed_back), expected, "{name}");
        assert_eq!(taken(&ctx, &media), expected_files, "{name}");
    }
}

/// Where no chat takes the files, a late result says in words that they aren't shown, as an answer
/// that came at once does there.
#[tokio::test]
async fn a_late_reply_without_a_chat_for_its_files_says_so_in_words() {
    let reply = json!({"content": [text("one"), image(PNG)]});
    let answer = dispatched(&ctx(), reply.clone(), false).await;
    let expected = crate::content_v1::stored(answer);
    assert!(matches!(&expected.output, ToolOutput::Text { .. }));
    let waiting = late(reply);
    assert!(waiting.has_files());
    let captured = waiting.clone().capture_files(&ctx()).await;
    assert_eq!(crate::content_v1::stored(captured), expected);
    assert_eq!(crate::content_v1::stored(waiting), expected);
}
