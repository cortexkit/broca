use super::*;
use broca_provider::{families::AnthropicMessages, wire::WireFamily};

fn compacted(text: &str, tools: &[&str], id: &str) -> broca_records::record::PlanManifest {
    let mut value = plan(text, tools, None, None);
    value["compaction_item"] = serde_json::json!({"provider":"compactor", "preset":"default"});
    manifest(&value, id)
}

fn note(body: &serde_json::Value) -> (usize, Vec<u8>) {
    let (at, message) = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .find(|(_, message)| {
            message["role"] == "system" && message["content"].to_string().contains("tool_addition")
        })
        .expect("a native declaration stays a separate conversation message");
    (at, serde_json::to_vec(message).unwrap())
}

#[tokio::test]
async fn a_sealed_anchor_redelivers_the_same_native_note_at_the_next_run_start() {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    let first = compacted("before", &["read"], "plan-1");
    let pending = compacted("after", &["read", "search"], "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "ready")),
        confirmed(text_step("a2", "noted")),
        text_step("a3", "done"),
    ]);
    exec.planes.compaction = Some(Arc::new(Compactor));
    let (module, executor) = module_with_executor(exec, true, true).await;
    send_limited(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending.clone(), Some(NOTE)).await;
    send_limited(&module, "r2", None).await;
    let mut session = module.load().await;
    let old = session.operations.plan.as_ref().unwrap().notes[0].clone();
    let entry = session.entries(old.anchor, 1).await.unwrap();
    let through = entry[0].state.facts.as_ref().unwrap().mid.clone();
    let view = ReceivedView::from(View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]));
    session
        .append(
            &[broca_session_loop::compaction::view_record(None, &view, None).unwrap()],
            true,
        )
        .await
        .unwrap();
    drop(session);
    send_limited(&module, "r3", None).await;
    let calls = executor.provider.inner.calls();
    let frozen = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    let (earlier, old_bytes) = note(&AnthropicMessages.shape(&frozen, &calls[1]));
    let sent = AnthropicMessages.shape(&frozen, &calls[2]);
    let (at, bytes) = note(&sent);
    assert!(earlier > 0);
    assert_eq!(at + 1, sent["messages"].as_array().unwrap().len());
    assert_eq!(bytes, old_bytes);
    assert_eq!(names(&calls[2]), ["read"]);
    let session = module.load().await;
    let state = session.operations.plan.as_ref().unwrap();
    assert!(state.pending.is_some());
    assert_eq!(state.notes.len(), 2);
    assert_ne!(state.notes[1].anchor, old.anchor);
    assert_eq!(state.notes[1].notes, old.notes);
}

#[tokio::test]
async fn plan_note_preview_reads_released_window_after_a_seal() {
    preview_after_seal(false).await;
}

#[tokio::test]
async fn plan_note_preview_warns_and_admits_when_storage_cannot_be_read() {
    preview_after_seal(true).await;
}

async fn preview_after_seal(read_fails: bool) {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    use broca_records::session_storage::StorageClass;
    use broca_session_loop::Writer;
    use broca_session_store::{
        codec::hex,
        record::{Marker, ViewApplied},
        session::Carry,
    };
    use broca_test_support::LogCapture;
    use tokio::sync::oneshot;

    use crate::actor::{LineageCmd, SendKey};

    let first = compacted("before", &["read"], "plan-1");
    let pending = compacted("after", &["read", "search"], "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "ready")),
        confirmed(text_step("a2", "noted")),
        confirmed(text_step("a3", "later reply")),
        text_step("a4", "done"),
    ]);
    exec.planes.compaction = Some(Arc::new(Compactor));
    let (module, executor) = module_with_executor(exec, true, true).await;
    send_limited(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    send_limited(&module, "r2", None).await;
    send_limited(&module, "r3", None).await;

    let mut session = module.load().await;
    let old = session.operations.plan.as_ref().unwrap().notes[0].clone();
    assert_eq!(old.blocks, Some(true));
    assert!(old.anchor > session.conversation.window_start());
    let through = session.entry_mid_at(old.anchor - 1).await.unwrap().unwrap();
    let first_kept_mid = session.entry_mid_at(old.anchor).await.unwrap().unwrap();
    let mid = session.entry_mid_at(old.anchor + 1).await.unwrap().unwrap();
    // The anchor is in the window, but its next visible message will no longer be an
    // assistant reply. Only the real preview can tell that the note needs redelivery.
    let view = ReceivedView::from(View::seal(
        1,
        vec![
            Edit::new(1, EditOp::Cut { through }),
            Edit::new(2, EditOp::Drop { mid, part: None }),
        ],
    ));
    let carried = [
        broca_session_loop::compaction::view_record(None, &view, None).unwrap(),
        Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: view.view().version,
            checksum: view.view().checksum.to_string(),
            head_kept: Some(true),
        }),
    ];
    let marker = Record::Marker(Marker {
        view_version: view.view().version,
        first_kept_mid,
        first_kept_ordinal: old.anchor,
        checkpoint: 0,
        harness: Some(module.key.harness.clone()),
        session: Some(module.key.session.clone()),
    });
    session
        .append(&[carried[0].clone(), carried[1].clone(), marker], true)
        .await
        .unwrap();
    session
        .seal_at_entry(
            old.anchor,
            &Carry {
                records: &carried,
                window_repetition: None,
            },
            0,
        )
        .await
        .unwrap()
        .expect("earlier messages leave the window");
    assert_eq!(session.conversation.window_start(), old.anchor);
    session.release(&[(old.anchor, vec![0])]);
    assert_eq!(session.conversation.released_ordinals(), [old.anchor]);

    let class = StorageClass::Ordinary;
    let position = session.position();
    let log = class
        .store_root(&module.dir)
        .join("logs")
        .join(broca_core::session_addr(&module.key))
        .join(hex(&position.log.0));
    let cipher = session.head().cipher();
    let runtime = module.registry.store_runtime().unwrap();
    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(runtime.parts_for(class, cipher).clone()),
    )
    .with_deployment_storage(runtime.backend(class), runtime.deployment_shared(), cipher);
    actor.registry = Some(module.registry.handle());

    let mut req = request("r4");
    req.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    req.context_limit = Some(200_000);
    req.principal = Some(core());
    req.tools = None;
    req.policy_allowed = Default::default();
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::Send {
        session_class: None,
        retention: None,
        stop_sequences_named: false,
        conversation_key: None,
        title: None,
        run_id: broca_protocol::RunId("r4".into()),
        request: Box::new(req),
        kind: crate::RunKind::FreshOrResume,
        key: SendKey::Minted,
        skip_materialization: false,
        delivery: broca_protocol::Delivery::Queue,
        plan: Some(Box::new(SendPlan {
            identity: "plan-1".into(),
            manifest: None,
            model_check: None,
        })),
        order: None,
        reply,
    };
    // The command decides which note to send before it serves any writes from the run task.
    // Empty the fixture's log only during that decision: even reads on an open handle fail.
    let saved = read_fails.then(|| {
        let bytes = std::fs::read(&log).unwrap();
        std::fs::write(&log, []).unwrap();
        bytes
    });
    let capture = LogCapture::new();
    let stopped = capture.scope_future(actor.handle(command)).await;
    if let Some(bytes) = saved {
        std::fs::write(log, bytes).unwrap();
    }
    assert!(!stopped);
    let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (outcome, _) = tokio::join!(answer, actor.run_to_end());
        outcome.unwrap()
    })
    .await
    .expect("the actor answers the send");
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    let warnings: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| {
            event
                .message()
                .starts_with("plan-note preview could not read")
        })
        .collect();
    assert_eq!(warnings.len(), usize::from(read_fails), "{warnings:?}");
    if let Some(warning) = warnings.first() {
        assert_eq!(warning.level, tracing::Level::WARN);
        assert!(warning.fields["error"].contains("UnexpectedEof"));
    }

    let plan = actor.session.operations.plan.as_ref().unwrap();
    assert!(plan.pending.is_some());
    assert_eq!(plan.notes.len(), if read_fails { 1 } else { 2 });
    if !read_fails {
        assert!(plan.notes[1].anchor > old.anchor);
        assert_eq!(plan.notes[1].notes, old.notes);
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 4);
    let frozen = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    let sent = AnthropicMessages.shape(&frozen, &calls[3]);
    assert_eq!(sent["messages"].to_string().contains(NOTE), !read_fails);
}

struct Compactor;

#[async_trait::async_trait]
impl broca_core::CompactionPlane for Compactor {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("the fixture uses the current compaction contract")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: serde_json::Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => "received",
            "compaction.ride" => "nothing",
            _ => panic!("unexpected method {method}"),
        };
        Ok(serde_json::value::to_raw_value(&serde_json::json!({"answer":answer})).unwrap())
    }
}

async fn send_limited(
    module: &Module,
    run: &str,
    first: Option<&broca_records::record::PlanManifest>,
) {
    let mut req = request(run);
    req.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    req.context_limit = Some(200_000);
    send_request(module, run, first, &mut req).await;
}
