use std::sync::atomic::Ordering::Relaxed;

use broca_core::media_uploads::{UploadStaging, Uploads};

use super::*;

cipher_tests!(
    send_stage_foreign_and_absent_do_equal_work,
    send_stage_latest_run_does_not_read_saved_media_index,
    send_stage_preflight_handoff_is_positional
);

fn upload(store: &Side, uploads: &Uploads, bytes: &[u8], mime: &str) -> String {
    let now = crate::person_media::now_seconds();
    let request = json!({"mime": mime, "bytes": bytes.len(), "sha256": digest(bytes)});
    let id = uploads
        .begin(&store.key, &serde_json::from_value(request).unwrap(), now)
        .unwrap()
        .upload_id;
    uploads.append(&store.key, &id, 0, bytes, now).unwrap();
    uploads.commit(&store.key, &id, now).unwrap();
    id
}

async fn send_stage_preflight_handoff_is_positional(cipher: Cipher) {
    let store = side(
        vec![
            crate::store_actor::tests::text_step("a1", "first"),
            crate::store_actor::tests::text_step("a2", "second"),
        ],
        cipher,
    )
    .await;
    let uploads = Uploads::at(&store.dir);
    let png = bytes_of(PNG);
    let ids = [
        upload(&store, &uploads, &png, "image/jpeg"),
        upload(&store, &uploads, &png, "image/png"),
    ];
    let mut first = photo("look at both", &[&ids[0], &ids[1]]);
    let mut preflight = first.clone();
    let staged = crate::person_media::stage(Some(&uploads), &store.key, &mut preflight).unwrap();
    let namespace = std::fs::read(origin(&store)).unwrap();
    assert_eq!(namespace.len(), 16);
    for (index, id) in ids.iter().enumerate() {
        // The actor must use the held observation, even if staging disappears before handoff.
        for dir in ["refs", "objects"] {
            std::fs::remove_file(store.dir.join("media-uploads").join(dir).join(id)).unwrap();
        }
        let UploadStaging::Miss { tag: Some(tag), .. } =
            uploads.read_committed_with_link(&store.key, id, crate::person_media::now_seconds())
        else {
            panic!("the released reader must be able to derive a lookup tag");
        };
        let item = &staged[index];
        let proof = item.proof();
        assert!(proof.matches_id(id));
        assert_eq!(proof.tag(), tag);
        assert_eq!(proof.declared_mime(), ["image/jpeg", "image/png"][index]);
        assert_eq!(item.reference().mime, "image/png");
        assert_eq!(item.reference().sha256, digest(&png));
        assert_eq!(item.reference().byte_size, png.len() as u64);
        assert_eq!(item.bytes().as_slice(), png);
        let encoded = format!("{item:#?} {proof:#?}");
        for secret in [id, &tag, &format!("{namespace:?}"), &format!("{png:?}")] {
            assert!(
                !encoded.contains(secret),
                "staged upload Debug leaked evidence"
            );
        }
    }
    assert_ne!(staged[0].proof().tag(), staged[1].proof().tag());
    assert_eq!(staged[0].reference(), staged[1].reference());
    let preflight_json = serde_json::to_value(&preflight).unwrap();
    assert!(preflight_json.get("staged_uploads").is_none());
    first.staged_uploads.clone_from(&preflight.staged_uploads);
    assert!(broca_provider::person_media::references(&first.input)
        .next()
        .is_none());
    let outcome = store.send("first", first).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    store.idle().await;

    let runtime = store.registry.store_runtime().unwrap();
    let view = || runtime.current_view(&store.key);
    let before = view().await.unwrap().unwrap().next_seq();
    assert_bad_handoff_is_refused(&store, &preflight).await;
    assert_only_writer_reopened(&view().await.unwrap().unwrap(), before).await;

    // Both representations are valid. With references already placed, the actor leaves them
    // in place rather than putting the same attachments in the input a second time.
    let outcome = store.send("with-references", preflight).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    store.idle().await;
    let view = view().await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    let expected = json!([
        {"tag": staged[0].proof().tag(), "sha256": digest(&png), "bytes": png.len(), "mime": "image/jpeg"},
        {"tag": staged[1].proof().tag(), "sha256": digest(&png), "bytes": png.len(), "mime": "image/png"},
    ]);
    let receipts: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(&start.run_choices.as_ref().unwrap()["record"]),
            _ => None,
        })
        .collect();
    assert_eq!(receipts.len(), 2);
    for receipt in receipts {
        assert_eq!(receipt["uploads"], expected);
    }
    let messages = records
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::Input(input) if input.message.role == Role::User => Some(input),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(messages.len(), 2);
    for input in messages {
        let message = input.message;
        assert_eq!(message.content.len(), 3);
        assert_eq!(
            message.content[1..],
            [
                ContentBlock::Media(staged[0].reference().clone()),
                ContentBlock::Media(staged[1].reference().clone())
            ]
        );
        assert_eq!(input.media.len(), 2);
        assert_eq!((input.media[0].block, input.media[1].block), (1, 2));
        assert_eq!(input.media[0].seq, input.media[1].seq);
    }
}

async fn assert_bad_handoff_is_refused(
    store: &Side,
    preflight: &broca_protocol::request::SubmissionRequest,
) {
    let mut missing = preflight.clone();
    missing.staged_uploads = None;
    let mut unrelated = missing.clone();
    unrelated.input[0].content[1] =
        ContentBlock::Media(inspect_media(&bytes_of(WIDE), "image/png").unwrap());
    let mut wrong_identity = preflight.clone();
    Arc::make_mut(wrong_identity.staged_uploads.as_mut().unwrap())
        .identity
        .session = "stale-session".into();
    let mut missing_item = preflight.clone();
    Arc::make_mut(missing_item.staged_uploads.as_mut().unwrap())
        .items
        .pop();
    let mut swapped_ids = preflight.clone();
    // Both items have the same digest and length, so only their ID bindings detect this swap.
    Arc::make_mut(swapped_ids.staged_uploads.as_mut().unwrap())
        .items
        .swap(0, 1);
    let mut wrong_digest = preflight.clone();
    let ContentBlock::Media(media) = &mut wrong_digest.input[0].content[1] else {
        unreachable!()
    };
    media.sha256 = "f".repeat(64);
    let mut wrong_length = preflight.clone();
    let ContentBlock::Media(media) = &mut wrong_length.input[0].content[1] else {
        unreachable!()
    };
    media.byte_size += 1;

    for (name, request) in [
        ("missing", missing),
        ("unrelated references", unrelated),
        ("identity", wrong_identity),
        ("count", missing_item),
        ("order", swapped_ids),
        ("digest", wrong_digest),
        ("length", wrong_length),
    ] {
        let outcome = store.send(name, request).await;
        let SendOutcome::Error(message) = outcome else {
            panic!("the {name} case must refuse before acceptance: {outcome:?}");
        };
        let expected = if name == "identity" {
            "staged uploads belong to another session"
        } else {
            "staged uploads do not match request attachments"
        };
        assert!(message.ends_with(expected), "{name}: {message}");
    }
}

async fn send_stage_foreign_and_absent_do_equal_work(cipher: Cipher) {
    let store = side(Vec::new(), cipher).await;
    let png = bytes_of(PNG);
    let mut writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        Vec::new(),
        inspect_media(&png, "image/png").unwrap(),
        &png,
    )
    .await;
    writer.seal(None, 1_000).await.unwrap();
    let index = objects(&store, &store.key).join(writer.head().id_index.as_ref().unwrap());
    writer.close().await.unwrap();
    let actor = link_actor(&store).await;
    let runtime = store.registry.store_runtime().unwrap();
    let counts = || {
        [
            runtime.object_reads.load(Relaxed),
            runtime.object_range_reads.load(Relaxed),
            runtime.log_reads.load(Relaxed),
            runtime.checkpoint_frame_reads.load(Relaxed),
        ]
    };
    let foreign = BindIdentity::new(&store.key.project_root, &store.key.harness, "foreign");
    for (broken_origin, broken_index) in [(false, false), (true, false), (false, true)] {
        std::fs::write(
            origin(&store),
            if broken_origin {
                &ORIGIN[..15]
            } else {
                &ORIGIN
            },
        )
        .unwrap();
        let backup = index.with_extension("backup");
        if broken_index {
            std::fs::rename(&index, &backup).unwrap();
            std::fs::create_dir(&index).unwrap();
        }
        let mut work = Vec::new();
        for expires in [None, Some(0), Some(u64::MAX)] {
            let metadata = expires.map(|expires| staged_ref(&store, &foreign, &png, expires, true));
            let before = counts();
            let outcome = actor
                .stage_media(&mut photo("do not send", &[ID]), None)
                .await;
            let error = match outcome {
                Err(SendOutcome::Upload(error)) => error,
                Err(other) => panic!("expected a staging refusal, got {other:?}"),
                Ok(_) => panic!("the attachment must be refused"),
            };
            assert_eq!(error.subject, ID);
            assert_eq!(
                error.code,
                if broken_origin || broken_index {
                    "upload_store_failed"
                } else {
                    "unknown_upload"
                }
            );
            let after = counts();
            work.push(std::array::from_fn::<_, 4, _>(|i| after[i] - before[i]));
            if let Some(metadata) = metadata {
                std::fs::remove_file(metadata).unwrap();
            }
        }
        assert_eq!(work, vec![work[0]; 3]);
        if broken_origin {
            assert_eq!(work[0], [0; 4]);
        } else {
            assert!(work[0][0] > 0, "the upload-tag lookup must read the index");
        }
        if broken_index {
            std::fs::remove_dir(&index).unwrap();
            std::fs::rename(&backup, &index).unwrap();
        }
    }
}

async fn send_stage_latest_run_does_not_read_saved_media_index(cipher: Cipher) {
    use broca_session_store::session::{
        MediaIndexSave, StoredCapture, StoredMediaId, StoredMediaIndex, StoredObject,
    };

    for keep_open_copy in [false, true] {
        let store = side(Vec::new(), cipher).await;
        let png = bytes_of(PNG);
        let reference = inspect_media(&png, "image/png").unwrap();
        std::fs::write(origin(&store), ORIGIN).unwrap();
        let mut writer = plant(
            &store,
            &store.key,
            &core(),
            Acceptance::Direct,
            vec![entry(TAG, &png, "image/jpeg")],
            reference.clone(),
            &png,
        )
        .await;
        let sealed = writer
            .stored_media_copies(&reference.sha256)
            .await
            .unwrap()
            .pop()
            .unwrap();
        writer
            .append(
                &cold_read::input(
                    2,
                    vec![ContentBlock::Text {
                        text: "keep this entry open".into(),
                    }],
                ),
                true,
            )
            .await
            .unwrap();
        let saved = MediaIndexSave {
            index: StoredMediaIndex {
                captures: vec![StoredCapture {
                    id: StoredMediaId {
                        record: sealed.record_seq,
                        message: 0,
                        block: 1,
                        part: None,
                    },
                    reference: reference.clone(),
                    ordinal: Some(1),
                    tool_call: None,
                    first_step: None,
                    person: true,
                }],
                objects: vec![StoredObject {
                    sha256: reference.sha256.clone(),
                    object: sealed.object.clone(),
                }],
                ..Default::default()
            },
            through: writer.next_seq() - 1,
        };
        writer.set_media_index_source(Box::new(move || Some(saved.clone())));
        writer
            .seal_at_entry(2, &Default::default(), 1_000)
            .await
            .unwrap()
            .expect("a seal must remove the first reference from the open log");
        let expected = if keep_open_copy {
            writer
                .append_input_media(
                    &cold_read::input(3, vec![ContentBlock::Media(reference.clone())]),
                    vec![NewInputMedia {
                        record: 0,
                        message: 0,
                        block: 0,
                        part: None,
                        bytes: png.clone(),
                    }],
                    true,
                )
                .await
                .unwrap();
            let copies = writer.stored_media_copies(&reference.sha256).await.unwrap();
            assert_eq!(copies.len(), 2);
            assert_ne!(copies[1].object, sealed.object);
            std::fs::write(
                object_file(&store, sealed.object.seq),
                b"corrupt sealed copy",
            )
            .unwrap();
            copies[1].object.clone()
        } else {
            sealed.object
        };
        let Record::RunStart(mut later) = cold_read::start() else {
            unreachable!()
        };
        later.run_id = "text-only-later-run".into();
        let Record::RunEnd(mut finish) = end() else {
            unreachable!()
        };
        finish.run_id = later.run_id.clone();
        writer
            .append(&[Record::RunStart(later), Record::RunEnd(finish)], true)
            .await
            .unwrap();
        writer.close().await.unwrap();

        let runtime = store.registry.store_runtime().unwrap();
        let view = runtime.current_view(&store.key).await.unwrap().unwrap();
        assert!(view.has_saved_named_media());
        assert_eq!(
            view.open_log_medium(&reference.sha256)
                .and_then(|medium| medium.stored_object()),
            keep_open_copy.then(|| expected.clone())
        );
        let index = files_under(&objects(&store, &store.key))
            .into_iter()
            .find(|file| file.file_name().unwrap() == "mi")
            .unwrap();
        let object_reads = || runtime.object_reads.load(Relaxed);
        let mut reads = Vec::new();
        for fault in [false, true] {
            if fault {
                std::fs::remove_file(&index).unwrap();
                std::fs::create_dir(&index).unwrap();
                assert!(
                    view.saved_named_media().await.is_err(),
                    "the fault must fail an index read"
                );
            }
            let actor = link_actor(&store).await;
            let mut request = photo("look", &[ID]);
            let before = object_reads();
            let stage = actor
                .stage_media(
                    &mut request,
                    Some((Some(Box::new(image_profile())), "stub/m".into())),
                )
                .await
                .unwrap_or_else(|error| panic!("open copy: {keep_open_copy}, saved index fault: {fault}, refusal: {error:?}"));
            reads.push(object_reads() - before);
            assert!(request.staged_uploads.is_none());
            assert_eq!(
                broca_provider::person_media::references(&request.input).collect::<Vec<_>>(),
                [&reference]
            );
            let proof = stage[0].media.proof();
            assert!(proof.matches_id(ID));
            assert_eq!(proof.tag(), TAG);
            assert_eq!(proof.declared_mime(), "image/jpeg");
            assert_eq!(stage[0].media.reference().mime, "image/png");
            let mut held = broca_session_loop::HeldInputMedia::default();
            stage[0].hold(&mut held);
            assert!(!held.is_empty());
            // The chosen physical copy is readable even when its naming record predates the
            // last run retained in the actor.
            let copy = broca_session_store::session::StoredMediaCopy {
                record_seq: expected.seq,
                reference: reference.clone(),
                object: expected.clone(),
            };
            assert_eq!(view.read_stored_media_copy(&copy).await.unwrap(), png);
        }
        assert_eq!(reads[0], reads[1]);
    }
}
