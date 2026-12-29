use std::sync::atomic::Ordering::Relaxed;

use super::*;

cipher_tests!(
    send_stage_foreign_and_absent_do_equal_work,
    send_stage_latest_run_does_not_read_saved_media_index
);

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
