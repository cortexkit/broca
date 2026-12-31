use std::sync::Arc;

use broca_protocol::content::{ToolOutput, ToolOutputPart, ToolResult};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::media_event::MediaEvent;

use super::*;
use crate::backend::{BackendError, MemoryBackend};
use crate::codec::Digest;
use crate::record::{
    Assistant, BatchEnd, BatchStart, CallOutcome, HarnessHeldResult, HookedHeldResult, MediaObject,
    SessionHold, ToolHeld, ToolIntent, ToolOutcome, ToolReply,
};
use crate::session::{
    MediaError, MediaIndexSave, MediaItem, NewMedia, StoredCapture, StoredMediaId,
    StoredMediaIndex, StoredObject,
};

const RUN: &str = "photos";
const BATCH: &str = "photo-batch";
const CALL: &str = "held-photo";
const KEY: &str = "held-key";
const NEW: &[u8] = b"new image";
const AVAILABLE: &[u8] = b"image already available";
const MISSING: &[u8] = b"image already named but missing";

cipher_tests!(
    saved_media_is_reachable_before_it_is_readable,
    saved_media_is_never_published_by_cancel,
    saved_media_storage_failures_do_not_commit_the_answer,
);

#[cfg(feature = "fs-override")]
cipher_tests!(saved_media_wal_sync_failure_does_not_confirm_the_answer,);

fn hold(on: bool, rev: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: None,
        at_ms: rev,
    })
}

fn assistant(run: &str, call: &str) -> Record {
    let call = serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": call, "tool_name": "photo", "input": {}
    }))
    .unwrap();
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: 1,
        provider_message_id: MessageId(format!("message-{run}")),
        message: Arc::new(Message::assistant_from(vec![call], model())),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

async fn sleeping<B: SessionBackend>(backend: &B, cipher: Cipher) -> Session<&B> {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    session.feed_media().await.unwrap();
    let mut request = photo("look at these", AVAILABLE);
    request.content.push(ContentBlock::Media(image(MISSING)));
    let mut attached = image_bytes(AVAILABLE);
    attached.record = 1;
    session
        .append_input_media(
            &[start(RUN, Vec::new()), input(RUN, request)],
            vec![attached],
            true,
        )
        .await
        .unwrap();
    session
        .append(
            &[
                assistant(RUN, CALL),
                Record::BatchStart(BatchStart {
                    run_id: RUN.into(),
                    batch_id: BATCH.into(),
                    step_id: 1,
                    planned: vec![ToolCallId(CALL.into())],
                    mid: None,
                    shown_tags: Vec::new(),
                }),
                Record::ToolIntent(ToolIntent {
                    run_id: RUN.into(),
                    batch_id: BATCH.into(),
                    tool_call_id: ToolCallId(CALL.into()),
                    tool_name: None,
                    module_id: Some("tools".into()),
                    args_digest: Digest([0; 32]),
                    args: None,
                    call_key: Some(KEY.into()),
                    approval_digest: None,
                    dispatched_at_ms: None,
                    schema_pin: None,
                    hooks: None,
                    key_derived: None,
                    tool_route: None,
                    wake_at_ms: None,
                }),
                Record::ToolHeld(ToolHeld {
                    batch_id: BATCH.into(),
                    tool_call_id: ToolCallId(CALL.into()),
                    call_key: KEY.into(),
                    module: "tools".into(),
                    reason: "waiting".into(),
                    detail_digest: None,
                    held_at_ms: 10,
                    sequential: false,
                }),
                hold(true, 1),
            ],
            true,
        )
        .await
        .unwrap();
    session
}

fn result(call: &str, images: &[&[u8]]) -> ToolResult {
    let mut parts = vec![ToolOutputPart::Text {
        text: "photos".into(),
    }];
    parts.extend(images.iter().map(|bytes| ToolOutputPart::Media {
        media: image(bytes),
    }));
    ToolResult {
        tool_call_id: ToolCallId(call.into()),
        output: ToolOutput::Parts { parts },
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    }
}

fn answer(images: &[&[u8]]) -> Record {
    Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
        run_id: RUN.into(),
        batch_id: BATCH.into(),
        tool_call_id: ToolCallId(CALL.into()),
        module: "tools".into(),
        call_key: KEY.into(),
        event_id: "offered-answer".into(),
        result: result(CALL, images),
        hooked: Some(HookedHeldResult::default()),
        media: Vec::new(),
    }))
}

fn parts(images: &[&[u8]]) -> Vec<NewMedia> {
    images
        .iter()
        .enumerate()
        .map(|(index, bytes)| NewMedia {
            record: 0,
            part: index + 1,
            bytes: bytes.to_vec(),
        })
        .collect()
}

async fn save(session: &mut Session<&MemoryBackend>, images: &[&[u8]]) -> Arc<HarnessHeldResult> {
    let (_, mut appended) = session
        .append_media(&[answer(images)], parts(images), true)
        .await
        .unwrap();
    let Record::HarnessHeldResult(saved) = appended.pop().unwrap() else {
        unreachable!()
    };
    saved
}

fn reply(run: &str, batch: &str, result: ToolResult, media: Vec<MediaObject>) -> Record {
    Record::ToolReply(ToolReply {
        run_id: run.into(),
        batch_id: Some(batch.into()),
        result,
        finished_at_ms: None,
        tags_v1: None,
        media,
    })
}

fn terminal(run: &str, batch: &str, call: &str, outcome: CallOutcome) -> Record {
    Record::ToolOutcome(ToolOutcome {
        run_id: run.into(),
        batch_id: batch.into(),
        tool_call_id: ToolCallId(call.into()),
        outcome,
        result_digest: Digest([0; 32]),
        is_error: outcome != CallOutcome::Completed,
        reason: None,
        finished_at_ms: None,
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: None,
        activity_watermark_ms: None,
    })
}

async fn visible_reply(
    session: &mut Session<&MemoryBackend>,
    images: &[&[u8]],
) -> (u64, ToolReply) {
    let (run, batch, call) = ("later-run", "later-batch", "later-call");
    session
        .append(
            &[
                start(run, Vec::new()),
                assistant(run, call),
                Record::BatchStart(BatchStart {
                    run_id: run.into(),
                    batch_id: batch.into(),
                    step_id: 1,
                    planned: vec![ToolCallId(call.into())],
                    mid: None,
                    shown_tags: Vec::new(),
                }),
            ],
            true,
        )
        .await
        .unwrap();
    let (seq, records) = session
        .append_media(
            &[
                reply(run, batch, result(call, images), Vec::new()),
                terminal(run, batch, call, CallOutcome::Completed),
                Record::BatchEnd(BatchEnd {
                    run_id: run.into(),
                    batch_id: batch.into(),
                }),
                end(run),
            ],
            parts(images),
            true,
        )
        .await
        .unwrap();
    let Record::ToolReply(reply) = records.into_iter().next().unwrap() else {
        unreachable!()
    };
    (seq, reply)
}

async fn assert_hidden<B: SessionBackend>(session: &Session<B>) {
    for (bytes, named) in [(NEW, false), (MISSING, true)] {
        let reference = image(bytes);
        let found = session.named_media(&reference.sha256).await.unwrap();
        assert_eq!(found.is_some(), named, "digest {}", reference.sha256);
        if let Some(found) = found {
            assert_eq!(found.reference, reference);
            assert!(!found.stored());
            assert!(matches!(
                session.named_media_bytes(&found).await,
                Err(SessionError::Media(MediaError::Missing(_)))
            ));
        }
        assert!(session.open_log_medium(&reference.sha256).is_none());
        assert!(matches!(
            session.window_media(&reference).await,
            Err(SessionError::Media(MediaError::Missing(_)))
        ));
        if let Some(index) = session.saved_named_media().await.unwrap() {
            assert!(index.get(&reference.sha256).is_none());
        }
    }
    assert_readable(session, AVAILABLE).await;
}

async fn assert_readable<B: SessionBackend>(session: &Session<B>, bytes: &[u8]) {
    let found = session
        .named_media(&image(bytes).sha256)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.named_media_bytes(&found).await.unwrap(), bytes);
}

async fn reachable_media(
    backend: &MemoryBackend,
    key: &DeploymentKey,
) -> BTreeMap<String, Vec<u8>> {
    let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (files, finding) = super::super::reachable(backend, &addr(), key, &head, version, None)
        .await
        .unwrap();
    assert_eq!(finding, None);
    files
        .into_iter()
        .filter(|(name, _)| name.starts_with("objects/") && name.contains("-media-"))
        .collect()
}

// Act as the media index owner for these fixtures. Use the store's feeds so readers match
// media objects to captures by digest just as they would with an index saved by the engine.
async fn seal_with_index(
    session: &mut Session<&MemoryBackend>,
    index: &mut StoredMediaIndex,
    at_ms: u64,
) {
    let feed = session.take_media();
    for (sha256, object) in feed.objects {
        if !index.objects.iter().any(|first| first.sha256 == sha256) {
            index.objects.push(StoredObject { sha256, object });
        }
    }
    for item in feed.items {
        match item {
            MediaItem::Event(MediaEvent::RunStart { record, inputs, .. }) => {
                for input in inputs {
                    index
                        .captures
                        .extend(input.skeleton.slots.into_iter().map(|slot| StoredCapture {
                            id: StoredMediaId {
                                record,
                                message: input.message,
                                block: slot.block,
                                part: None,
                            },
                            reference: slot.reference,
                            ordinal: Some(input.ordinal),
                            tool_call: None,
                            first_step: None,
                            person: true,
                        }));
                }
            }
            MediaItem::Event(MediaEvent::ToolResult {
                record,
                call,
                ordinal,
                media,
                ..
            }) => {
                index
                    .captures
                    .extend(media.into_iter().map(|part| StoredCapture {
                        id: StoredMediaId {
                            record,
                            message: 0,
                            block: 0,
                            part: Some(part.part),
                        },
                        reference: part.reference,
                        ordinal,
                        tool_call: Some(call.clone()),
                        first_step: None,
                        person: false,
                    }));
            }
            _ => {}
        }
    }
    let snapshot = MediaIndexSave {
        index: index.clone(),
        through: session.next_seq() - 1,
    };
    session.set_media_index_source(Box::new(move || Some(snapshot.clone())));
    session.seal(None, at_ms).await.unwrap();
}

fn saved_media_is_reachable_before_it_is_readable(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let backend = MemoryBackend::default();
        let mut session = sleeping(&backend, cipher).await;
        let mut index = StoredMediaIndex::default();
        let before = session.entries(1, 10).await.unwrap();
        assert!(before.last().unwrap().open);
        let first = session.next_seq();
        let available_name = session.media_object_name(&image(AVAILABLE)).unwrap();
        let images = [NEW, NEW, AVAILABLE, MISSING];
        let saved = save(&mut session, &images).await;
        assert_eq!(saved.result, result(CALL, &images));
        let [a, b, reused, c] = saved.media.as_slice() else {
            panic!("expected one pointer per media part");
        };
        assert_eq!(a.seq, first);
        assert_eq!(
            *b,
            MediaObject {
                part: 2,
                ..a.clone()
            }
        );
        assert_eq!(
            *c,
            MediaObject {
                part: 4,
                ..a.clone()
            }
        );
        assert_eq!((a.part, reused.part), (1, 3));
        assert_eq!(
            backend
                .object_names(&addr())
                .into_iter()
                .filter(|name| name.contains("-media-"))
                .count(),
            3,
        );

        let mut expected = BTreeMap::new();
        for (object, bytes) in [(a, NEW), (reused, AVAILABLE), (c, MISSING)] {
            let name = crate::session::media::object_name(
                &session.key,
                &object.log,
                &object.generation,
                object.seq,
                &image(bytes).sha256,
            );
            if bytes == AVAILABLE {
                assert_eq!(name, available_name);
            }
            let sealed = backend.get_object(&addr(), &name).await.unwrap().unwrap();
            assert_eq!(
                session
                    .key
                    .frame_key()
                    .open_unit(name.as_bytes(), &sealed)
                    .unwrap(),
                bytes
            );
            expected.insert(format!("objects/{}/{name}", addr().0), sealed);
        }
        assert_eq!(reachable_media(&backend, &key).await, expected);
        assert_eq!(session.entries(1, 10).await.unwrap(), before);
        assert_hidden(&session).await;

        seal_with_index(&mut session, &mut index, 100).await;
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let named = view.saved_named_media().await.unwrap().unwrap();
        let available = named.get(&image(AVAILABLE).sha256).unwrap();
        assert_eq!(view.named_media_bytes(available).await.unwrap(), AVAILABLE);
        assert!(index
            .captures
            .iter()
            .any(|capture| capture.reference == image(MISSING)));
        assert_eq!(reachable_media(&backend, &key).await, expected);
        assert_eq!(view.entries(1, 10).await.unwrap(), before);
        assert_hidden(&view).await;

        session.append(&[hold(false, 2)], true).await.unwrap();
        seal_with_index(&mut session, &mut index, 101).await;
        let (_, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(!checkpoint.operational.session_hold().unwrap().on);
        // Check the checkpoint separately: the saved-answer record in the sealed segment
        // also names the same objects.
        let checkpoint_pointers: Vec<_> = super::super::named_by_checkpoint(&checkpoint)
            .into_iter()
            .filter_map(|file| match file {
                super::super::Named::Medium { sha256, object } => Some((sha256, object)),
                _ => None,
            })
            .collect();
        assert_eq!(
            checkpoint_pointers,
            images
                .iter()
                .zip(&saved.media)
                .map(|(bytes, object)| (image(bytes).sha256, object.clone()))
                .collect::<Vec<_>>()
        );
        assert_eq!(reachable_media(&backend, &key).await, expected);
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        session.feed_media().await.unwrap();
        let stored = session
            .operations
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .as_ref()
            .unwrap();
        assert_eq!(stored.saved_held_result(0), Some(saved.as_ref()));
        assert_eq!(session.entries(1, 10).await.unwrap(), before);
        assert_hidden(&session).await;
        // Simulate the resumed loop placing the settled reply, with the original pointers.
        session
            .append(
                &[
                    reply(RUN, BATCH, saved.result.clone(), saved.media.clone()),
                    terminal(RUN, BATCH, CALL, CallOutcome::Completed),
                    Record::BatchEnd(BatchEnd {
                        run_id: RUN.into(),
                        batch_id: BATCH.into(),
                    }),
                    end(RUN),
                ],
                true,
            )
            .await
            .unwrap();
        for bytes in images {
            assert_readable(&session, bytes).await;
        }
        seal_with_index(&mut session, &mut index, 102).await;
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let named = view.saved_named_media().await.unwrap().unwrap();
        for bytes in images {
            assert_readable(&session, bytes).await;
            let medium = named.get(&image(bytes).sha256).unwrap();
            assert_eq!(session.named_media_bytes(medium).await.unwrap(), bytes);
        }
        let (_, later) = visible_reply(&mut session, &[NEW]).await;
        assert_eq!(later.media, std::slice::from_ref(a));
        assert_eq!(reachable_media(&backend, &key).await, expected);
    });
}

fn saved_media_is_never_published_by_cancel(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let backend = MemoryBackend::default();
        let mut session = sleeping(&backend, cipher).await;
        let mut index = StoredMediaIndex::default();
        let saved = save(&mut session, &[NEW, MISSING]).await;
        seal_with_index(&mut session, &mut index, 100).await;
        let pending_files = reachable_media(&backend, &key).await;
        assert_eq!(pending_files.len(), 3);
        assert_hidden(&session).await;

        let Record::RunEnd(mut cancelled) = end(RUN) else {
            unreachable!()
        };
        cancelled.reason = RunFinishReason::Cancelled;
        let mut interrupted = result(CALL, &[]);
        interrupted.is_error = true;
        session
            .append(
                &[
                    reply(RUN, BATCH, interrupted, Vec::new()),
                    terminal(RUN, BATCH, CALL, CallOutcome::Interrupted),
                    Record::BatchEnd(BatchEnd {
                        run_id: RUN.into(),
                        batch_id: BATCH.into(),
                    }),
                    Record::RunEnd(cancelled),
                ],
                true,
            )
            .await
            .unwrap();
        assert_hidden(&session).await;
        seal_with_index(&mut session, &mut index, 101).await;
        let (_, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(checkpoint.operational.session_hold().unwrap().on);
        assert!(checkpoint
            .operational
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .is_none());
        // Only the saved-answer record in the sealed segment still names the unpublished objects.
        assert_eq!(reachable_media(&backend, &key).await, pending_files);
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(view.saved_named_media().await.unwrap().is_some());
        assert_hidden(&view).await;
        session.close().await.unwrap();
        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        session.feed_media().await.unwrap();
        assert_hidden(&session).await;

        let (seq, later) = visible_reply(&mut session, &[NEW, MISSING]).await;
        for ((pointer, original), (part, bytes)) in later
            .media
            .iter()
            .zip(&saved.media)
            .zip([(1, NEW), (2, MISSING)])
        {
            assert_ne!(pointer, original);
            assert_eq!(pointer.seq, seq);
            assert_eq!(pointer.part, part);
            assert_eq!(session.record_media(&later, part).await.unwrap(), bytes);
            assert_readable(&session, bytes).await;
        }
        assert_eq!(later.media.len(), 2);
        seal_with_index(&mut session, &mut index, 102).await;
        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let named = view.saved_named_media().await.unwrap().unwrap();
        for bytes in [NEW, MISSING] {
            assert_readable(&session, bytes).await;
            let medium = named.get(&image(bytes).sha256).unwrap();
            assert_eq!(session.named_media_bytes(medium).await.unwrap(), bytes);
        }
        assert_eq!(
            reachable_media(&backend, &key).await.len(),
            pending_files.len() + 2
        );
    });
}

fn saved_media_storage_failures_do_not_commit_the_answer(cipher: Cipher) {
    block_on(async {
        for successful_writes in 0..3 {
            let key = deployment(cipher);
            let backend = MemoryBackend::default();
            let mut session = sleeping(&backend, cipher).await;
            // Require the format features before counting the object write, object sync and log append.
            for feature in [
                broca_records::floor::HARNESS_FREEZE_FEATURE,
                broca_records::floor::HOOKED_HELD_RESULT_FEATURE,
            ] {
                session.require_record_feature(feature).await.unwrap();
            }
            let (log, len) = session.open_log();
            backend.fail_once(successful_writes);
            assert!(matches!(
                session
                    .append_media(&[answer(&[NEW])], parts(&[NEW]), true)
                    .await,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            assert_eq!(session.poisoned(), successful_writes == 2);
            assert_eq!(backend.log_end(&addr(), &log).await.unwrap(), len);
            assert_eq!(reachable_media(&backend, &key).await.len(), 1);
            drop(session);

            let mut session = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            let first = session.next_seq();
            let saved = save(&mut session, &[NEW]).await;
            assert_eq!(saved.media[0].seq, first);
            assert_eq!(reachable_media(&backend, &key).await.len(), 2);
            assert_hidden(&session).await;
        }
    });
}

#[cfg(feature = "fs-override")]
fn saved_media_wal_sync_failure_does_not_confirm_the_answer(cipher: Cipher) {
    block_on(async {
        let root = Root::new("saved-media-wal-sync");
        let backend = LocalBackend::new(&root.0);
        let mut session = sleeping(&backend, cipher).await;
        let (log, _) = session.open_log();
        let name = crate::session::media::object_name(
            &session.key,
            &log,
            &session.head().generation,
            session.next_seq(),
            &image(NEW).sha256,
        );
        let path = root.0.join("objects").join(addr().0).join(name);
        crate::backend::before_next_log_sync_for_test(root.0.clone(), move || {
            assert!(
                path.is_file(),
                "the object must be stored before the WAL sync"
            );
            Err(std::io::Error::other("saved reply WAL sync failed"))
        });
        assert!(matches!(
            session.append_media(&[answer(&[NEW])], parts(&[NEW]), true).await,
            Err(SessionError::Backend(BackendError::Io(error))) if error.to_string() == "saved reply WAL sync failed"
        ));
        assert!(session.poisoned());
        drop(session);
        let view = Session::view(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert_hidden(&view).await;
    });
}
