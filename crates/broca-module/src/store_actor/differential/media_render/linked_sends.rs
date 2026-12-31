use broca_core::media_validation::inspect_media;
use broca_protocol::{Delivery, RunId};
use broca_provider::media_profile::{ByteLimit, DimensionLimit, MediaProfile, MediaQuirk};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{SessionAddr, SessionBackend},
    record::{QueuedSend, Record, Retraction},
    session::{stored_media, NewInputMedia, Session, StoredMediaCopy},
};

use super::*;
use crate::store_actor::differential::media::links::{self, Acceptance, ID, ORIGIN, TAG};

mod queue_fallback;

cipher_tests!(
    linked_sends_render_in_content_order,
    linked_sends_store_verified_bytes_instead_of_a_damaged_alias,
    linked_send_refusals_precede_acceptance,
    linked_sends_use_detected_type_and_limits
);

pub(super) fn admission_profile(model: &str) -> MediaProfile {
    let mut profile = image_profile();
    match model {
        "gemini-2.5-pro" => broca_provider::media_profile::select_media_profile(
            broca_provider::spec::WireFamilyId::Gemini,
            Some(MediaQuirk::Google),
            model,
            profile.modalities,
            Some(profile.context_tokens),
        ),
        "small-bytes" => {
            profile.image.max_item_bytes = Some(ByteLimit::Decoded(64));
            profile
        }
        "small-dimensions" => {
            profile.dimension_limits = vec![DimensionLimit {
                above_count: 0,
                max_side_px: 2,
                counts_documents: false,
            }];
            profile
        }
        "text-only" => {
            profile.modalities =
                broca_provider::spec::InputModalities::from_value(&json!(["text"]));
            profile
        }
        _ => profile,
    }
}

async fn linked_sends_use_detected_type_and_limits(cipher: Cipher) {
    const GIF: &str =
        "47494638396101000100800000000000ffffff21f90401000000002c00000000010001000002024401003b";
    for (hex, declared, model, refusal) in [
        (PNG, "image/gif", "gemini-2.5-pro", None),
        (GIF, "image/png", "gemini-2.5-pro", Some("mime")),
        (GIF, "image/png", "m", None),
        (PNG, "image/jpeg", "text-only", Some("modality")),
        (WIDE, "image/jpeg", "small-bytes", Some("limit")),
        (WIDE, "image/jpeg", "small-dimensions", Some("limit")),
    ] {
        let store = Rendered::new(true, three_texts(), false, cipher).await;
        let bytes = bytes_of(hex);
        let reference = inspect_media(&bytes, declared).unwrap();
        assert_ne!(reference.mime, declared);
        std::fs::write(links::origin(&store.side), ORIGIN).unwrap();
        let writer = links::plant(
            &store.side,
            &store.side.key,
            &super::super::core(),
            Acceptance::Direct,
            vec![links::entry(TAG, &bytes, declared)],
            reference.clone(),
            &bytes,
        )
        .await;
        let first = writer.next_seq();
        writer.close().await.unwrap();
        let request = |ids: &[&str]| {
            let mut request = photo("detected attachment", ids);
            request.model.model_id = model.into();
            request
        };
        if let Some(refusal) = refusal {
            let staged = store.side.uploaded(&bytes).await;
            let staged_refusal = store.side.send("staged", request(&[&staged])).await;
            let linked_refusal = store.side.send("linked", request(&[ID])).await;
            assert_eq!(staged_refusal, linked_refusal);
            if refusal != "limit" {
                assert!(
                    matches!(linked_refusal, SendOutcome::DeliveryRefused { code: "media_unsupported", ref message, .. } if message.ends_with(refusal)),
                    "{linked_refusal:?}"
                );
                let open = store
                    .side
                    .upload(
                        &super::super::core(),
                        "session.upload_begin",
                        json!({
                            "mime": "image/png", "bytes": bytes.len(), "sha256": reference.sha256
                        }),
                    )
                    .await
                    .unwrap();
                let open = open["upload_id"].as_str().unwrap();
                for id in [staged.as_str(), ID] {
                    assert_upload(
                        store.side.send("order", request(&[id, open])).await,
                        "upload_not_committed",
                        open,
                    );
                }
            } else {
                assert!(
                    matches!(linked_refusal, SendOutcome::MediaTooLarge(_)),
                    "{linked_refusal:?}"
                );
            }
            assert!(store.sent().is_empty());
            let view = store
                .side
                .registry
                .store_runtime()
                .unwrap()
                .current_view(&store.side.key)
                .await
                .unwrap()
                .unwrap();
            links::assert_only_writer_reopened(&view, first).await;
        } else {
            let sent = store.side.send("linked", request(&[ID])).await;
            assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
            store.side.idle().await;
            let sent = store.sent();
            let body = String::from_utf8_lossy(sent.last().unwrap().as_ref().unwrap());
            assert!(
                body.contains(&reference.mime) && body.contains(&base64(&bytes)),
                "{body}"
            );
        }
    }
}

fn tag(id: &str) -> String {
    let mut tag = b"broca/upload-link/v1".to_vec();
    tag.extend_from_slice(&ORIGIN);
    tag.extend_from_slice(id.as_bytes());
    super::super::media::digest(&tag)
}

fn assert_upload(outcome: SendOutcome, code: &str, id: &str) {
    let SendOutcome::Upload(error) = outcome else {
        panic!("expected {code}: {outcome:?}");
    };
    assert_eq!(error.code, code);
    assert_eq!(error.subject, id);
}

async fn keyed_send(store: &Rendered, run: &str, id: &str, uploads: &[&str]) -> SendOutcome {
    use crate::{actor::SendKey, executor::RunKind};
    let key = SendKey::SendId(id.into());
    let request = store
        .side
        .caller
        .shape(run, &key, photo("explicit attachment", uploads));
    store
        .side
        .registry
        .route_submission(
            &store.side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap()
}

async fn linked_send_refusals_precede_acceptance(cipher: Cipher) {
    let store = Rendered::new(true, three_texts(), false, cipher).await;
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/png").unwrap();
    let conflicting = "c".repeat(64);
    let unknown = "f".repeat(64);
    let writer = links::plant(
        &store.side,
        &store.side.key,
        &super::super::core(),
        Acceptance::Direct,
        vec![
            links::entry(TAG, &png, "image/jpeg"),
            links::entry(&tag(&conflicting), &png, "image/jpeg"),
            links::entry(&tag(&conflicting), &png, "image/png"),
        ],
        reference.clone(),
        &png,
    )
    .await;
    let before = writer.next_seq();
    let copies = writer.stored_media_copies(&reference.sha256).await.unwrap();
    writer.close().await.unwrap();
    let object = links::object_file(&store.side, copies[0].object.seq);
    let original = std::fs::read(&object).unwrap();
    let origin = links::origin(&store.side);

    let open = store
        .side
        .upload(
            &super::super::core(),
            "session.upload_begin",
            json!({
                "mime": "image/png", "bytes": png.len(), "sha256": reference.sha256
            }),
        )
        .await
        .unwrap();
    let open = open["upload_id"].as_str().unwrap();
    for namespace in [None, Some(ORIGIN.as_slice())] {
        if let Some(namespace) = namespace {
            std::fs::write(&origin, namespace).unwrap();
        }
        assert_upload(
            keyed_send(&store, "refused", "try", &[&unknown, open]).await,
            "unknown_upload",
            &unknown,
        );
        assert_upload(
            keyed_send(&store, "refused", "try", &[open, &unknown]).await,
            "upload_not_committed",
            open,
        );
        assert_upload(
            keyed_send(&store, "refused", "try", &[&conflicting]).await,
            "unknown_upload",
            &conflicting,
        );
    }
    let foreign = BindIdentity::new(
        &store.side.key.project_root,
        &store.side.key.harness,
        "foreign",
    );
    for expiry in [0, u64::MAX] {
        let metadata = links::staged_ref(&store.side, &foreign, &png, expiry, true);
        assert_upload(
            keyed_send(&store, "refused", "try", &[ID]).await,
            "unknown_upload",
            ID,
        );
        std::fs::remove_file(metadata).unwrap();
    }
    std::fs::write(&origin, &ORIGIN[..15]).unwrap();
    assert_upload(
        keyed_send(&store, "refused", "try", &[ID]).await,
        "upload_store_failed",
        ID,
    );
    std::fs::write(&origin, ORIGIN).unwrap();
    std::fs::remove_file(&object).unwrap();
    assert_upload(
        keyed_send(&store, "refused", "try", &[ID]).await,
        "upload_gone",
        ID,
    );
    std::fs::create_dir(&object).unwrap();
    assert_upload(
        keyed_send(&store, "refused", "try", &[ID]).await,
        "upload_store_failed",
        ID,
    );
    std::fs::remove_dir(&object).unwrap();
    std::fs::write(&object, original).unwrap();
    assert_upload(
        keyed_send(&store, "refused", "try", &[ID, open]).await,
        "upload_not_committed",
        open,
    );

    let runtime = store.side.registry.store_runtime().unwrap();
    let view = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    links::assert_only_writer_reopened(&view, before).await;
    assert!(view.operations.queue.is_empty());
    assert!(store.sent().is_empty());
    let accepted = keyed_send(&store, "refused", "try", &[ID]).await;
    assert!(
        matches!(accepted, SendOutcome::Active { .. }),
        "{accepted:?}"
    );
    store.side.idle().await;
    let count = store.sent().len();
    std::fs::write(&origin, &ORIGIN[..15]).unwrap();
    assert!(matches!(
        keyed_send(&store, "refused", "try", &[ID]).await,
        SendOutcome::Finished { .. }
    ));
    assert_upload(
        keyed_send(&store, "another", "another", &[ID]).await,
        "upload_store_failed",
        ID,
    );
    assert_eq!(store.sent().len(), count);

    let store = store.restarted(true, three_texts()).await;
    let runtime = store.side.registry.store_runtime().unwrap();
    let prior = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    runtime
        .backend(StorageClass::Ordinary)
        .delete_session(prior.address(), prior.position().version)
        .await
        .unwrap();
    runtime.settled_runs().forget_media(
        &prior.address().0,
        crate::store_status::ForgetMediaReason::Retention,
    );
    let replacement = links::plant(
        &store.side,
        &store.side.key,
        &super::super::core(),
        Acceptance::Direct,
        Vec::new(),
        reference,
        &png,
    )
    .await;
    let replacement_end = replacement.next_seq();
    replacement.close().await.unwrap();
    std::fs::write(&origin, ORIGIN).unwrap();
    assert_upload(
        keyed_send(&store, "refused", "try", &[ID]).await,
        "unknown_upload",
        ID,
    );
    let view = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    links::assert_only_writer_reopened(&view, replacement_end).await;
    assert_eq!(store.sent().len(), count);
}

async fn linked_sends_store_verified_bytes_instead_of_a_damaged_alias(cipher: Cipher) {
    for (delivery, busy, duplicate_first) in [
        (Delivery::Queue, false, Some(false)),
        (Delivery::Queue, false, Some(true)),
        (Delivery::Queue, true, None),
        (Delivery::Steer, true, None),
    ] {
        for damage in [None, Some(b"damaged bytes".as_slice())] {
            let store = Rendered::new(true, three_texts(), busy, cipher).await;
            let png = bytes_of(PNG);
            let reference = inspect_media(&png, "image/png").unwrap();
            let [intact, damaged] = plant_two_copies(&store.side, &reference, &png).await;
            let intact_bytes = std::fs::read(&intact).unwrap();
            match damage {
                Some(corrupt) => std::fs::write(&damaged, corrupt).unwrap(),
                None => std::fs::remove_file(&damaged).unwrap(),
            }
            if busy {
                assert!(matches!(
                    store.side.send("busy", photo("wait here", &[ID])).await,
                    SendOutcome::Active { .. }
                ));
            } else {
                assert!(matches!(
                    store.side.send("first", text("establish the owner")).await,
                    SendOutcome::Active { .. }
                ));
                store.side.idle().await;
            }
            let runtime = store.side.registry.store_runtime().unwrap();
            let start = runtime
                .current_view(&store.side.key)
                .await
                .unwrap()
                .unwrap()
                .next_seq();
            let staged = if duplicate_first.is_some() {
                Some(store.side.uploaded(&png).await)
            } else {
                None
            };
            let ids = match (duplicate_first, staged.as_deref()) {
                (Some(true), Some(staged)) => vec![staged, ID],
                (Some(false), Some(staged)) => vec![ID, staged],
                _ => vec![ID],
            };
            let (outcome, logs) = broca_test_support::capture_logs(store.side.deliver(
                "linked",
                photo("restored attachment", &ids),
                delivery,
            ))
            .await;
            let queued = busy && delivery == Delivery::Queue;
            if queued {
                assert!(
                    matches!(outcome, SendOutcome::Pending { .. }),
                    "{outcome:?}: {logs:?}"
                );
            } else {
                assert!(
                    matches!(outcome, SendOutcome::Active { .. }),
                    "{outcome:?}: {logs:?}"
                );
            }

            // Leave the queued send in the write-ahead log for the new process to drain.
            if queued {
                store.side.registry.begin_accepting_drain(u64::MAX);
                broca_test_support::wait_until(
                    "the active run finishes before restart",
                    || async {
                        store.side.gate.as_ref().unwrap().notify_one();
                        let active = store.side.registry.slot_counts().runs_in_flight;
                        (active == 0)
                            .then_some(())
                            .ok_or_else(|| format!("{active} runs still in flight"))
                    },
                )
                .await;
            } else {
                store.side.release_to_idle().await;
            }
            let store = store.restarted(true, three_texts()).await;
            let runtime = store.side.registry.store_runtime().unwrap();
            let view = runtime
                .current_view(&store.side.key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(view.operations.queue.len(), usize::from(queued));
            let records = view.records_from(start).await.unwrap();
            let (seq, pointers) = records
                .iter()
                .filter(|(_, record)| {
                    if queued {
                        matches!(record, Record::QueuedSend(_))
                    } else if busy {
                        matches!(record, Record::Steer(_))
                    } else {
                        matches!(record, Record::Input(_))
                    }
                })
                .find_map(|(seq, record)| {
                    let pointers = stored_media(record);
                    (!pointers.is_empty()).then_some((*seq, pointers))
                })
                .expect("the accepting record stores its attachments");
            assert_eq!(pointers.len(), ids.len());
            assert!(
                pointers.iter().all(|(digest, object)| {
                    digest == &reference.sha256 && object == &pointers[0].1 && object.seq == seq
                }),
                "{pointers:?}"
            );
            let copy = StoredMediaCopy {
                record_seq: seq,
                reference: reference.clone(),
                object: pointers[0].1.clone(),
            };
            assert_eq!(view.read_stored_media_copy(&copy).await.unwrap(), png);
            assert_eq!(std::fs::read(&intact).unwrap(), intact_bytes);
            match damage {
                Some(corrupt) => assert_eq!(std::fs::read(&damaged).unwrap(), corrupt),
                None => assert!(!damaged.exists()),
            }
            if queued {
                std::fs::remove_file(links::origin(&store.side)).unwrap();
                store
                    .side
                    .registry
                    .recover_store_crash_orphans()
                    .await
                    .unwrap();
                store.side.idle().await;
            }
            let sent = store.sent();
            let last = String::from_utf8_lossy(sent.last().unwrap().as_ref().unwrap());
            assert!(
                last.contains("restored attachment") && last.contains(&base64(&png)),
                "{last}"
            );
        }
    }
}

async fn plant_two_copies(
    store: &Side,
    reference: &broca_protocol::MediaRef,
    png: &[u8],
) -> [std::path::PathBuf; 2] {
    std::fs::write(links::origin(store), ORIGIN).unwrap();
    let runtime = store.registry.store_runtime().unwrap();
    let mut writer = Session::create(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(&store.key)),
        crate::store_open::triple(&store.key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    // Both earlier acceptances ended before placement. They provide stored objects and a link
    // without starting a run whose settings could constrain the first real send.
    for (submission, link) in [("sealed-fixture", true), ("open-fixture", false)] {
        let queue = Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
            submission_id: submission.into(),
            send_id: None,
            input: vec![broca_protocol::content::Message::new(
                broca_protocol::content::Role::User,
                vec![ContentBlock::Media(reference.clone())],
            )],
            setup: Vec::new(),
            written_at_ms: None,
            ts_ms: None,
            request: None,
            receipt: link.then(|| {
                broca_protocol::json::Json::from_value(
                    &json!({"uploads": [links::entry(TAG, png, "image/jpeg")]}),
                )
            }),
            delivery: None,
            message_marks: None,
        });
        let end = Record::Retraction(Retraction {
            submission_id: submission.into(),
            failure: None,
            ended: None,
        });
        writer
            .append_input_media(
                &[queue, end],
                vec![NewInputMedia {
                    record: 0,
                    message: 0,
                    block: 0,
                    part: None,
                    bytes: png.to_vec(),
                }],
                true,
            )
            .await
            .unwrap();
        if link {
            writer.seal(None, 1_000).await.unwrap();
        }
    }
    let earlier = writer.stored_media_copies(&reference.sha256).await.unwrap();
    assert_eq!(earlier.len(), 2);
    writer.close().await.unwrap();
    std::array::from_fn(|i| links::object_file(store, earlier[i].object.seq))
}

async fn linked_sends_render_in_content_order(cipher: Cipher) {
    for (delivery, busy) in [
        (Delivery::Queue, false),
        (Delivery::Queue, true),
        (Delivery::Steer, true),
    ] {
        for reopen in [false, true] {
            let mut store = Rendered::new(true, three_texts(), busy, cipher).await;
            let png = bytes_of(PNG);
            let wide = bytes_of(WIDE);
            let other = "a".repeat(64);
            std::fs::write(links::origin(&store.side), ORIGIN).unwrap();
            let mut writer = links::plant(
                &store.side,
                &store.side.key,
                &super::super::core(),
                Acceptance::Direct,
                vec![
                    links::entry(TAG, &png, "image/jpeg"),
                    links::entry(&tag(&other), &png, "image/png"),
                ],
                inspect_media(&png, "image/png").unwrap(),
                &png,
            )
            .await;
            if reopen {
                let position = writer.position();
                writer.seal(None, 1_000).await.unwrap();
                assert_ne!(writer.position(), position);
            }
            writer.close().await.unwrap();
            if reopen {
                store.side.registry = registry(
                    &store.side.dir,
                    None,
                    three_texts(),
                    store.side.gate.clone(),
                    &store.sent,
                    None,
                    cipher,
                )
                .await;
            }
            assert_eq!(store.side.stored_mode(), cipher);

            for (id, mime) in [(ID, "image/jpeg"), (&other, "image/png")] {
                let committed = store
                    .side
                    .upload(
                        &super::super::core(),
                        "session.upload_commit",
                        json!({"upload_id": id}),
                    )
                    .await
                    .unwrap();
                assert_eq!(committed["mime"], mime);
                assert_eq!(committed["sha256"], super::super::media::digest(&png));
                assert_eq!(committed["bytes"], png.len());
            }
            if reopen {
                // Expiry is enough to use the link: the collector need not have run yet.
                links::staged_ref(&store.side, &store.side.key, &png, 0, true);
                std::fs::write(store.side.dir.join("media-uploads/objects").join(ID), &png)
                    .unwrap();
            }

            if busy {
                assert!(matches!(
                    store.side.send("busy", text("wait here")).await,
                    SendOutcome::Active { .. }
                ));
            }
            let staged = store.side.uploaded(&wide).await;
            let outcome = store
                .side
                .deliver(
                    "linked",
                    photo("mixed attachments", &[ID, &staged, &other]),
                    delivery,
                )
                .await;
            if busy && delivery == Delivery::Queue {
                assert!(
                    matches!(outcome, SendOutcome::Pending { .. }),
                    "{outcome:?}"
                );
            } else {
                assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
            }
            store.side.release_to_idle().await;

            let sent = store.sent();
            let body: Value =
                serde_json::from_slice(sent.last().unwrap().as_ref().unwrap()).unwrap();
            let content = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|message| message["content"].as_array())
                .find(|parts| parts.iter().any(|part| part["text"] == "mixed attachments"))
                .expect("the request contains the linked send's message");
            let images: Vec<_> = content
                .iter()
                .filter(|part| part["type"] == "image")
                .map(|part| {
                    (
                        part["source"]["media_type"].as_str().unwrap(),
                        part["source"]["data"].as_str().unwrap(),
                    )
                })
                .collect();
            let png64 = base64(&png);
            let wide64 = base64(&wide);
            assert_eq!(
                images,
                [
                    ("image/png", png64.as_str()),
                    ("image/png", wide64.as_str()),
                    ("image/png", png64.as_str()),
                ],
                "{delivery:?}, busy: {busy}, reopened: {reopen}"
            );
        }
    }
}
