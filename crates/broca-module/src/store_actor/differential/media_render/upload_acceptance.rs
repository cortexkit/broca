use broca_core::media_uploads::{UploadStaging, Uploads};
use broca_protocol::{Delivery, DeliveryOrder, RunId};
use broca_session_store::{record::Record, session::stored_media};

use super::*;
use crate::actor::SendKey;
use crate::serve::{SendRequest, SendResponse, ServeHandler};
use crate::store_actor::differential::media::{digest, links};

#[cfg(feature = "test-clock")]
mod durability;
mod lifetime;
mod reach;
mod unchanged;

cipher_tests!(
    upload_acceptance_preflight_and_delivery_paths,
    upload_acceptance_damaged_origin_and_validation,
);

struct Upload {
    id: String,
    bytes: Vec<u8>,
    mime: &'static str,
}

impl Upload {
    fn staged(side: &Side, hex: &str, mime: &'static str) -> Self {
        let bytes = bytes_of(hex);
        // Stage through the real upload store without opening a session. The serve upload
        // methods authorize callers against a session's first plan or existing owner.
        let uploads = Uploads::at(&side.dir);
        let now = crate::person_media::now_seconds();
        let declaration = serde_json::from_value(
            json!({"mime": mime, "bytes": bytes.len(), "sha256": digest(&bytes)}),
        )
        .unwrap();
        let id = uploads
            .begin(&side.key, &declaration, now)
            .unwrap()
            .upload_id;
        uploads.append(&side.key, &id, 0, &bytes, now).unwrap();
        assert_eq!(uploads.commit(&side.key, &id, now).unwrap().mime, mime);
        Self { id, bytes, mime }
    }

    fn remove_staging(&self, side: &Side) {
        let root = side.dir.join("media-uploads");
        for path in [
            root.join("refs").join(&self.id),
            root.join("objects").join(&self.id),
        ] {
            std::fs::remove_file(&path).unwrap();
            assert!(!path.exists());
        }
        // The serve layer may have marked this upload for later collection.
        let mark = root.join("sent").join(&self.id);
        if mark.exists() {
            std::fs::remove_file(mark).unwrap();
        }
    }

    fn expected_link(&self, side: &Side) -> Value {
        // The reader must be able to derive the writer's exact tag after staging is removed.
        let UploadStaging::Miss { tag: Some(tag), .. } =
            Uploads::at(&side.dir).commit_with_link(&side.key, &self.id, 0)
        else {
            panic!("the reader cannot look up the upload after staging cleanup");
        };
        json!({"tag": tag, "sha256": digest(&self.bytes), "bytes": self.bytes.len(), "mime": self.mime})
    }

    async fn assert_reader_replies(&self, side: &Side) {
        for operation in links::OPERATIONS {
            operation.assert_linked(
                operation.call(&side.registry, &side.key, &self.id).await,
                &self.id,
                &self.bytes,
                self.mime,
            );
        }
    }
}

async fn serve_send(
    side: &Side,
    run: &str,
    send_id: Option<&str>,
    request: SubmissionRequest,
    delivery: Delivery,
    order: Option<DeliveryOrder>,
) -> Result<SendResponse, crate::serve::ServeError> {
    let key = send_id.map_or(SendKey::Minted, |id| SendKey::SendId(id.into()));
    side.registry
        .send(SendRequest {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            conversation_key: None,
            session: side.key.clone(),
            run_id: Some(RunId(run.into())),
            send_id: send_id.map(str::to_owned),
            title: None,
            request: Box::new(side.caller.shape(run, &key, request)),
            skip_materialization: false,
            kind: RunKind::FreshOrResume,
            delivery,
            stop_sequences_named: false,
            plan: None,
            order,
        })
        .await
}

async fn records(side: &Side) -> Vec<(u64, Record)> {
    let runtime = side.registry.store_runtime().unwrap();
    match runtime.current_view(&side.key).await.unwrap() {
        Some(view) => view.records_from(1).await.unwrap(),
        None => Vec::new(),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Owner {
    Start,
    Queue,
    Steer,
}

fn receipts(records: &[(u64, Record)]) -> Vec<(u64, Owner, Value)> {
    records
        .iter()
        .filter_map(|(seq, record)| {
            let (owner, receipt) = match record {
                Record::RunStart(start) => (
                    Owner::Start,
                    start.run_choices.as_ref()?.get("record")?.clone(),
                ),
                Record::QueuedSend(queued) => (Owner::Queue, queued.receipt.as_ref()?.parse()),
                Record::Steer(steer) => (Owner::Steer, steer.receipt.as_ref()?.parse()),
                _ => return None,
            };
            let uploads = receipt.get("uploads")?.clone();
            Some((*seq, owner, uploads))
        })
        .collect()
}

fn assert_rendered(store: &Rendered, caption: &str, uploads: &[&Upload]) {
    let sent = store.sent();
    let content = sent
        .iter()
        .rev()
        .filter_map(|result| result.as_ref().ok())
        .find_map(|body| {
            let body: Value = serde_json::from_slice(body).unwrap();
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|message| message["content"].as_array())
                .find(|parts| {
                    parts.iter().any(|part| {
                        part["text"]
                            .as_str()
                            .is_some_and(|text| text.contains(caption))
                    })
                })
                .cloned()
        })
        .unwrap_or_else(|| panic!("no provider request contains {caption:?}: {sent:?}"));
    let images: Vec<_> = content
        .iter()
        .filter(|part| part["type"] == "image")
        .map(|part| part["source"].clone())
        .collect();
    let expected: Vec<_> = uploads
        .iter()
        .map(|upload| json!({"type":"base64", "media_type":"image/png", "data":base64(&upload.bytes)}))
        .collect();
    assert_eq!(images, expected);
}

async fn upload_acceptance_preflight_and_delivery_paths(cipher: Cipher) {
    for (busy, send_id, delivery, modes, owner) in [
        (false, Some("key"), Delivery::Queue, None, Owner::Start),
        (false, None, Delivery::Queue, None, Owner::Start),
        (true, Some("key"), Delivery::Queue, None, Owner::Queue),
        (true, None, Delivery::Queue, None, Owner::Queue),
        (true, None, Delivery::Steer, None, Owner::Steer),
        (true, None, Delivery::Interrupt, None, Owner::Queue),
        (
            true,
            None,
            Delivery::Queue,
            Some(["tool_result", "steer"]),
            Owner::Queue,
        ),
    ] {
        let store = Rendered::new(true, three_texts(), busy, cipher).await;
        let jpeg = Upload::staged(&store.side, PNG, "image/jpeg");
        let png = Upload::staged(&store.side, PNG, "image/png");
        let wide = Upload::staged(&store.side, WIDE, "image/png");
        assert_ne!(jpeg.id, png.id);
        if busy {
            // A run that already holds an image has a renderer ready for a later steer.
            assert!(matches!(
                store
                    .side
                    .send("busy", photo("wait here", &[&png.id]))
                    .await,
                SendOutcome::Active { .. }
            ));
        }
        let before = records(&store.side).await.last().map_or(0, |(seq, _)| *seq);
        let outcome = serve_send(
            &store.side,
            "attachments",
            send_id,
            photo(
                "ordered attachments",
                &[&jpeg.id, &wide.id, &png.id, &jpeg.id],
            ),
            delivery,
            modes.map(|modes| serde_json::from_value(json!({"modes": modes})).unwrap()),
        )
        .await;
        assert!(
            matches!(
                outcome,
                Ok(SendResponse::Active { .. } | SendResponse::Pending { .. })
            ),
            "{delivery:?} {modes:?}: {outcome:?}"
        );
        if modes.is_some() {
            // A plain steer makes the running step yield so the ordered send can land there.
            assert!(matches!(
                store
                    .side
                    .deliver("yield", text("and this"), Delivery::Steer)
                    .await,
                SendOutcome::Active { .. }
            ));
        }
        store.side.release_to_idle().await;
        assert_eq!(store.side.stored_mode(), cipher);

        for upload in [&jpeg, &png, &wide] {
            upload.remove_staging(&store.side);
        }
        let after = records(&store.side)
            .await
            .into_iter()
            .filter(|(at, _)| *at > before)
            .collect::<Vec<_>>();
        let linked = receipts(&after);
        let [(seq, actual_owner, list)] = linked.as_slice() else {
            panic!("expected one accepting receipt, got {linked:?}");
        };
        assert_eq!(actual_owner, &owner, "{delivery:?} {modes:?}");
        assert_eq!(
            list,
            &json!([
                jpeg.expected_link(&store.side),
                wide.expected_link(&store.side),
                png.expected_link(&store.side),
                jpeg.expected_link(&store.side),
            ])
        );
        let attached = after
            .iter()
            .filter(|(at, record)| {
                if owner == Owner::Start {
                    *at > *seq && matches!(record, Record::Input(_))
                } else {
                    at == seq
                }
            })
            .flat_map(|(_, record)| stored_media(record))
            .map(|(sha256, _)| sha256)
            .collect::<Vec<_>>();
        assert_eq!(
            attached,
            [&jpeg, &wide, &png, &jpeg].map(|upload| digest(&upload.bytes))
        );
        if delivery == Delivery::Queue && busy && modes.is_none() {
            assert!(after.iter().any(|(at, record)| *at > *seq
                && matches!(record, Record::RunStart(start) if start.submission_id.is_some())));
        }
        assert_rendered(&store, "ordered attachments", &[&jpeg, &wide, &png, &jpeg]);
    }
}

async fn upload_acceptance_damaged_origin_and_validation(cipher: Cipher) {
    let store = both(three_texts(), false, cipher).await;
    let upload = Upload::staged(&store.side, PNG, "image/jpeg");
    let origin_path = links::origin(&store.side);
    assert!(
        !origin_path.exists(),
        "committing an upload does not create an origin"
    );
    let corrupt = b"damaged-origin";
    std::fs::write(&origin_path, corrupt).unwrap();
    let before = records(&store.side).await;
    let outcome = store
        .side
        .send("denied", photo("never send this", &[&upload.id]))
        .await;
    let SendOutcome::Upload(error) = outcome else {
        panic!("expected a transient upload refusal: {outcome:?}");
    };
    assert_eq!(error.code, "upload_store_failed");
    assert_eq!(error.error_class(), broca_protocol::ErrorClass::Transient);
    assert_eq!(records(&store.side).await, before);
    assert_eq!(std::fs::read(&origin_path).unwrap(), corrupt);
    assert_eq!(store.sent().len(), 1);

    assert!(matches!(
        store.side.send("text", text("text is still allowed")).await,
        SendOutcome::Active { .. }
    ));
    store.side.idle().await;
    assert!(receipts(&records(&store.side).await).is_empty());
    assert_eq!(std::fs::read(&origin_path).unwrap(), corrupt);
    std::fs::remove_file(&origin_path).unwrap();

    assert!(matches!(
        store
            .side
            .send("recovered", photo("after the refusal", &[&upload.id]))
            .await,
        SendOutcome::Active { .. }
    ));
    store.side.idle().await;
    assert_rendered(&store, "after the refusal", &[&upload]);
    upload.remove_staging(&store.side);
    let expected = upload.expected_link(&store.side);
    let before = records(&store.side).await;
    assert!(
        matches!(receipts(&before).as_slice(), [(_, Owner::Start, list)] if *list == json!([expected]))
    );

    let session = format!("{:?}", store.side.key);
    let logs = broca_test_support::LogCapture::observe(move |event| {
        event
            .fields
            .get("session")
            .is_some_and(|field| field == &session)
    });
    // Losing the only stored object makes this formerly accepted upload return upload_gone.
    let object = before
        .iter()
        .flat_map(|(_, record)| stored_media(record))
        .next()
        .unwrap()
        .1;
    std::fs::remove_file(links::object_file(&store.side, object.seq)).unwrap();
    let outcome = store
        .side
        .send("missing", photo("never send this", &[&upload.id]))
        .await;
    let SendOutcome::Upload(error) = outcome else {
        panic!("expected the refused upload: {outcome:?}");
    };
    assert_eq!(error.code, "upload_gone");
    assert_eq!(error.subject, upload.id);
    assert_eq!(records(&store.side).await, before);
    assert_eq!(store.sent().len(), 3);
    let events = logs.events();
    assert!(
        events.iter().any(|event| event
            .fields
            .get("code")
            .is_some_and(|code| code == "upload_gone")),
        "the actor's refusal warning must be captured"
    );
    let public = format!("{events:?}");
    let origin = std::fs::read(&origin_path).unwrap();
    for secret in [
        upload.id,
        expected["tag"].as_str().unwrap().into(),
        base64(&origin),
        format!("{origin:?}"),
        base64(&upload.bytes),
        format!("{:?}", upload.bytes),
    ] {
        assert!(
            !public.contains(&secret),
            "the captured warning contains private upload data"
        );
    }
}
