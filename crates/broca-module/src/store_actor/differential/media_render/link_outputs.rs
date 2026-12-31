use broca_core::hooks::{HookAnswer, HookCall};
use broca_core::media_uploads::{UploadStaging, Uploads};
use broca_core::{HookPlane, HookUnavailable};
use broca_protocol::json::Json;
use broca_protocol::{Role, RunId, SessionScope};
use broca_session_store::record::Record;
use cortexkit_role_compaction::read::Role as ExportRole;
use cortexkit_role_llm_runner::read::MediaMode;

use super::super::media::links::{self, Acceptance, Operation, ID, OPERATIONS, ORIGIN, TAG};
use super::*;
use crate::serve::{ServeHandler, SessionReadRequest};

cipher_tests!(upload_links_do_not_change_send_outputs);

#[derive(Default)]
struct Hooks(Mutex<Vec<(String, Value)>>);

#[async_trait]
impl HookPlane for Hooks {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.0.lock().unwrap().push((provider.into(), json!(call)));
        Ok(serde_json::from_value(json!({
            "answer": "ops", "ops": [{"op": "prepend", "block": 0, "text": "[checked] "}]
        }))
        .unwrap())
    }
}

#[derive(Debug, PartialEq)]
struct Outputs {
    sends: Vec<SendOutcome>,
    result: Value,
    transcript: Vec<Value>,
    provider: Vec<Vec<u8>>,
    hooks: Vec<(String, Value)>,
    exported: Vec<broca_neutral::NeutralMessage>,
}

async fn upload_links_do_not_change_send_outputs(cipher: Cipher) {
    let staged = exercise(cipher, false).await;
    let linked = exercise(cipher, true).await;
    assert_eq!(linked.sends, staged.sends);
    assert_eq!(linked.result, staged.result);
    assert_eq!(linked.transcript, staged.transcript);
    assert_eq!(linked.provider, staged.provider, "model request bytes");
    assert_eq!(linked.hooks, staged.hooks, "hook calls");
    assert_eq!(
        linked.exported, staged.exported,
        "exported messages and media"
    );
}

async fn exercise(cipher: Cipher, linked: bool) -> Outputs {
    let mut store = Rendered::new(true, Vec::new(), true, cipher).await;
    let hooks = Arc::new(Hooks::default());
    let script = Arc::new(crate::store_actor::tests::Gated {
        inner: broca_core::provider::StubProvider::new(vec![
            text_step("a1", "ready"),
            text_step("a2", "placed"),
            text_step("a3", "resent"),
        ]),
        gate: store.side.gate.clone(),
        render_config: Some(image_render_config()),
        notes_sends: false,
        hold: None,
        attempt_digest: None,
        draft_shape: None,
    });
    store.side.registry = registry_with_executor(
        &store.side.dir,
        Arc::new(RenderExecutor {
            script,
            sent: Arc::clone(&store.sent),
            compactor: None,
            fork_sent: None,
            hooks: Some(hooks.clone()),
        }),
        None,
        cipher,
    )
    .await;

    let png = bytes_of(PNG);
    let reference = broca_core::media_validation::inspect_media(&png, "image/png").unwrap();
    let private = if linked {
        vec![links::entry(TAG, &png, "image/jpeg")]
    } else {
        Vec::new()
    };
    let writer = links::plant(
        &store.side,
        &store.side.key,
        &super::super::core(),
        Acceptance::QueuedBeforeFirstRun,
        private,
        reference,
        &png,
    )
    .await;
    let first_new = writer.next_seq();
    writer.close().await.unwrap();

    let plan = super::super::controls::noting_plan("pass");
    // The invalid origin would refuse an upload absent from staging. A text-only send
    // must not try to stage anything, and must produce the same request bytes on both sides.
    let origin = links::origin(&store.side);
    if linked {
        std::fs::create_dir(&origin).unwrap();
    }
    let attempts = || crate::person_media::STAGING_ATTEMPTS.with(std::cell::Cell::get);
    let before = attempts();
    let busy = send_planned(&store, "busy", text("wait here"), &plan).await;
    assert!(matches!(busy, SendOutcome::Active { .. }), "{busy:?}");
    assert_eq!(
        attempts(),
        before,
        "a text-only send tried to stage attachments"
    );
    if linked {
        let Err(crate::serve::ServeError::Upload(error)) = Operation::Status
            .call(&store.side.registry, &store.side.key, ID)
            .await
        else {
            panic!("the invalid origin did not refuse an upload miss");
        };
        assert_eq!(error.code, "upload_store_failed");
        assert_eq!(error.subject, ID);
        std::fs::remove_dir(&origin).unwrap();
        std::fs::write(&origin, ORIGIN).unwrap();
    } else {
        links::staged_ref(&store.side, &store.side.key, &png, u64::MAX, true);
        std::fs::write(store.side.dir.join("media-uploads/objects").join(ID), &png).unwrap();
        assert!(!origin.exists());
    }
    for operation in OPERATIONS {
        operation.assert_linked(
            operation
                .call(&store.side.registry, &store.side.key, ID)
                .await,
            ID,
            &png,
            "image/jpeg",
        );
    }

    let attachment = photo("same attachment", &[ID]);
    let queued = send_planned(&store, "placed", attachment.clone(), &plan).await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    store.side.release_to_idle().await;
    let resent = send_planned(&store, "resent", attachment, &plan).await;
    assert!(matches!(resent, SendOutcome::Active { .. }), "{resent:?}");
    store.side.release_to_idle().await;

    let runtime = store.side.registry.store_runtime().unwrap();
    let view = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    let tag = if linked {
        TAG.to_owned()
    } else {
        let UploadStaging::Answer(Ok(staged)) = Uploads::at(&store.side.dir)
            .read_committed_for_send(&store.side.key, ID, crate::person_media::now_seconds())
        else {
            panic!("the staged upload must still have its checked tag");
        };
        staged.tag
    };
    let expected = json!([links::entry(&tag, &png, "image/jpeg")]);
    let (mut queued_count, mut drained_count, mut direct_count) = (0, 0, 0);
    for (seq, mut record) in view.records_from(first_new).await.unwrap() {
        match &mut record {
            Record::QueuedSend(send) => {
                queued_count += 1;
                let mut receipt = send.receipt.as_ref().unwrap().parse();
                assert_eq!(
                    receipt.as_object_mut().unwrap().remove("uploads"),
                    Some(expected.clone())
                );
                send.receipt = Some(Json::from_value(&receipt));
            }
            Record::RunStart(start) if start.run_id == "placed" => {
                drained_count += 1;
                assert!(start.submission_id.is_some());
                assert!(start
                    .run_choices
                    .as_ref()
                    .unwrap()
                    .pointer("/record/uploads")
                    .is_none());
            }
            Record::RunStart(start) if start.run_id == "resent" => {
                direct_count += 1;
                assert!(start.submission_id.is_none());
                let receipt = start.run_choices.as_mut().unwrap()["record"]
                    .as_object_mut()
                    .unwrap();
                assert_eq!(receipt.remove("uploads"), Some(expected.clone()));
            }
            _ => {}
        }
        // After removing uploads from the queued and direct receipts, check each full record
        // for leaked tags.
        let remaining = format!("{record:?}");
        assert!(
            !remaining.contains(TAG) && !remaining.contains(&tag),
            "upload tag propagated outside its acceptance receipt in record {seq}"
        );
    }
    assert_eq!((queued_count, drained_count, direct_count), (1, 1, 1));

    outputs(&store, &hooks, vec![busy, queued, resent], &png).await
}

async fn outputs(store: &Rendered, hooks: &Hooks, sends: Vec<SendOutcome>, png: &[u8]) -> Outputs {
    let registry = &store.side.registry;
    let key = &store.side.key;
    let mut result = registry
        .run_result(key, RunId("resent".into()))
        .await
        .unwrap();
    let reply = result.final_message.as_mut().expect("the resend finished");
    assert_eq!(reply.text, "resent");
    assert!(!reply.mid.is_empty());
    // The final message, like the transcript rows, has a chat-local identifier.
    reply.mid.clear();
    let result = json!(result);

    let mut transcript = Vec::new();
    for mode in [MediaMode::Inline, MediaMode::Blocks] {
        let mut request = SessionReadRequest::new(key.clone(), None, None);
        request.media = mode;
        request.include_display_facts = true;
        let page = registry.read(request).await.unwrap();
        assert_eq!(
            page.messages
                .iter()
                .filter(|row| matches!(row.message.role, Role::User | Role::Assistant))
                .count(),
            6,
            "all three turns are visible"
        );
        transcript.push(super::super::comparable_read(&page));
    }

    let provider: Vec<_> = store.sent().into_iter().map(Result::unwrap).collect();
    assert_eq!(provider.len(), 3);
    let encoded = base64(png);
    for request in &provider[1..] {
        let body = std::str::from_utf8(request).unwrap();
        assert!(
            body.contains(&encoded) && body.contains("[checked] same attachment"),
            "{body}"
        );
    }
    let mut hooks = hooks.0.lock().unwrap().clone();
    assert_eq!(
        hooks.len(),
        3,
        "a pre-user hook must run once for each send"
    );
    assert_eq!(
        hooks
            .iter()
            .filter(|(_, hook)| hook.to_string().contains("same attachment"))
            .count(),
        2
    );
    // The hook received the send's wall-clock time; the two chats ran at different times.
    for (_, call) in &mut hooks {
        assert!(call["at_ms"].as_u64().unwrap() > 0);
        call["at_ms"] = json!(1);
    }

    let mut exported = super::super::exported(registry, key).await.unwrap();
    assert_eq!(
        exported
            .iter()
            .filter(|row| matches!(row.entry.role, ExportRole::User | ExportRole::Assistant))
            .count(),
        6,
        "all three turns are exported"
    );
    assert_eq!(
        exported
            .iter()
            .filter(|message| !message.media.is_empty())
            .count(),
        2
    );
    // Independent chats mint their own message IDs and stamp their own times. Keep all
    // exported messages, parts, media and other facts, and compare the presence of times.
    for message in &mut exported {
        message.entry.mid.clear();
        message.entry.written_at = u64::from(message.entry.written_at != 0);
        message.entry.completed_at = message.entry.completed_at.map(|_| 1);
        for field in ["written_at", "created_at", "completed_at"] {
            if let Some(time) = message.facts.get_mut(field) {
                *time = json!(!time.is_null());
            }
        }
    }
    Outputs {
        sends,
        result,
        transcript,
        provider,
        hooks,
        exported,
    }
}
