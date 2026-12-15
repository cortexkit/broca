use super::{transitions::*, *};
use broca_protocol::{ContentBlock, NormalizedEvent, ProviderControl};
use broca_provider::{families::AnthropicMessages, wire::WireFamily};

fn direct() -> PlanManifest {
    program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"], "direct":["read"]}),
    )
}

fn gone() -> PlanManifest {
    program_surface("gone", &["codemode"], json!({"tools":[], "direct":[]}))
}

fn without_form(executor: &LoopExecutor) {
    let mut frozen = executor.provider.render_config.clone().unwrap();
    frozen["anthropic_turn_system"] = json!(false);
    *executor.next_render_config.lock().unwrap() = Some(frozen);
}

#[tokio::test]
async fn program_removal_gate_only_moved_restarts_then_renders_once_and_corrects_gate_only() {
    let mut steps = vec![writer::confirmed(text_step("seed", "ready"))];
    for (id, tool) in [
        ("only-moved", true),
        ("form-returns", false),
        ("rendered-moved", true),
        ("only-plain", true),
        ("form-returns-again", false),
        ("rendered-plain", true),
        ("unchanged", true),
    ] {
        if tool {
            steps.push(attempted(id, "read"));
        }
        steps.push(writer::confirmed(text_step(&format!("{id}-done"), "done")));
    }
    let form = Arc::new(Form(true, false.into()));
    let (mut module, executor) = module_with_form(writer::claude(steps), form.clone()).await;
    writer::send_claude(&module, "initial", Some(&direct())).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    without_form(&executor);
    writer::send_claude(&module, "only-moved", None).await;

    module.registry = open_registry(&module.dir, executor.clone(), form, "restart-leases").await;
    // The actor learns the returning form only once the route has resolved again.
    writer::send_claude(&module, "form-returns", None).await;
    writer::send_claude(&module, "rendered-moved", None).await;
    assert_accepts(note_refresh(&module, 2, &gone(), None).await, false);
    without_form(&executor);
    writer::send_claude(&module, "only-plain", None).await;
    writer::send_claude(&module, "form-returns-again", None).await;
    writer::send_claude(&module, "rendered-plain", None).await;
    writer::send_claude(&module, "unchanged", None).await;

    let log = records(&module).await;
    assert!(intents(&log).is_empty());
    assert!(!log
        .iter()
        .any(|record| matches!(record, Record::RefreshApplied(_))));
    for id in ["only-moved", "rendered-moved"] {
        assert_reply(&log, id, Some(MOVED));
    }
    for id in ["only-plain", "rendered-plain", "unchanged"] {
        assert_reply(&log, id, Some(PLAIN));
    }
    let deliveries = log
        .iter()
        .filter_map(|record| match record {
            Record::PlanNotes(delivery) => Some((
                delivery.generation,
                delivery.moved_tools.as_slice(),
                delivery
                    .notes
                    .iter()
                    .map(|note| note.text.as_str())
                    .collect::<Vec<_>>(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        deliveries,
        [
            (1, &["read".into()][..], vec![]),
            (1, &["read".into()][..], vec![MOVED]),
            (2, &[][..], vec![]),
            (2, &[][..], vec![PLAIN]),
        ]
    );
    let requests = executor.provider.inner.calls();
    assert!(note_texts(&requests[1]).is_empty());
    assert_eq!(note_texts(&requests[4]), [MOVED]);
    assert_eq!(note_texts(&requests[6]), [MOVED]);
    assert_eq!(note_texts(&requests[9]), [MOVED, PLAIN]);
    assert_eq!(note_texts(&requests[11]), [MOVED, PLAIN]);
}

fn note_texts(opts: &broca_protocol::CallOptions) -> Vec<String> {
    shown(opts)
        .into_iter()
        .filter_map(|(_, turn, text)| turn.then_some(text))
        .collect()
}

const SIGNATURE: &str = "fixture-thinking-signature";

fn signed_call() -> Vec<NormalizedEvent> {
    let mut step = attempted("control", "reader");
    for event in &mut step {
        if let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) = event {
            message.content.insert(
                0,
                ContentBlock::Reasoning {
                    text: "A recorded reasoning block".into(),
                    signature: Some(SIGNATURE.into()),
                },
            );
        }
    }
    writer::confirmed(step)
}

async fn after_signed_prefix(
    moved: bool,
) -> (
    broca_provider::wire::FrozenRenderConfig,
    broca_protocol::CallOptions,
) {
    let first = program_surface("plan-1", &["read", "reader"], json!({}));
    let mut exec = writer::claude(vec![
        writer::confirmed(text_step("seed", "ready")),
        signed_call(),
        writer::confirmed(text_step("done", "done")),
    ]);
    let mut frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    frozen.reasoning = broca_provider::policy::ReasoningPolicy::AnthropicInterleaved {
        budget_tokens: 1024,
        last_turn_only: true,
        cross_model: broca_provider::policy::CrossModelThinking::SameModelOnly,
    };
    exec.provider.render_config = Some(serde_json::to_value(&frozen).unwrap());
    let (module, executor) = module_with_executor(exec, true, false).await;
    writer::send_claude(&module, "initial", Some(&first)).await;
    if moved {
        let next = program_surface(
            "next",
            &["reader", "codemode"],
            json!({"tools":["read", "reader"],"direct":["reader"]}),
        );
        assert_accepts(note_refresh(&module, 1, &next, None).await, false);
    }
    writer::send_claude(&module, "ordinary", None).await;
    let opts = executor.provider.inner.calls()[2].clone();
    (frozen, opts)
}

#[tokio::test]
async fn program_removal_note_does_not_change_prefix_or_signed_reasoning_decisions() {
    let (frozen, plain) = after_signed_prefix(false).await;
    let (_, mut with_note) = after_signed_prefix(true).await;
    assert_eq!(note_texts(&with_note), [MOVED]);
    // The diagnostic note must not change what the native renderer does with signed thinking.
    let control = AnthropicMessages.shape(&frozen.for_step(&plain), &plain);
    let noted = AnthropicMessages.shape(&frozen.for_step(&with_note), &with_note);
    let signed_blocks = |body: &Value| {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().into_iter().flatten())
            .filter(|block| block["signature"] == SIGNATURE)
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(signed_blocks(&control).len(), 1);
    assert_eq!(signed_blocks(&control), signed_blocks(&noted));
    with_note.prompt.retain(|message| !message.turn_system);
    assert_eq!(
        AnthropicMessages.render(&frozen.for_step(&plain), &plain),
        AnthropicMessages.render(&frozen.for_step(&with_note), &with_note),
    );
}

#[tokio::test]
async fn program_removal_dropped_and_restored_anchors_do_not_resurrect_stale_wording() {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    use broca_session_store::record::ViewApplied;

    let mut first = writer::compacted("Same instructions.", &["read"], "plan-1");
    set_program_selection(
        &mut first,
        "fixture",
        json!({"tools":["read"],"direct":["read"]}),
    );
    let mut moved = writer::compacted("Same instructions.", &["codemode"], "moved");
    set_program_selection(
        &mut moved,
        "fixture",
        json!({"tools":["read","codemode"], "direct":["codemode"]}),
    );
    let mut gone = moved.clone();
    gone.plan_identity = "gone".into();
    set_program_selection(
        &mut gone,
        "fixture",
        json!({"tools":["codemode"], "direct":["codemode"]}),
    );
    let mut steps = vec![writer::confirmed(text_step("seed", "ready"))];
    for id in ["original", "lost-reach", "regained-reach"] {
        steps.push(attempted(id, "read"));
        steps.push(writer::confirmed(text_step(&format!("{id}-done"), "done")));
    }
    let mut exec = writer::claude(steps);
    exec.planes.compaction = Some(Arc::new(writer::Compactor));
    let (module, executor) = module_with_executor(exec, true, false).await;
    writer::send_limited(&module, "seed", Some(&first)).await;
    assert_accepts(note_refresh(&module, 1, &moved, None).await, false);
    writer::send_limited(&module, "original", None).await;

    let mut session = module.load().await;
    let anchor = session.operations.plan.as_ref().unwrap().notes[0].anchor;
    let entries = session.entries(anchor, 1).await.unwrap();
    let mid = entries[0].state.facts.as_ref().unwrap().mid.clone();
    let cut = ReceivedView::from(View::seal(
        1,
        vec![Edit::new(1, EditOp::Drop { mid, part: None })],
    ));
    let applied = |view: &ReceivedView| {
        Record::ViewApplied(ViewApplied {
            step_id: 2,
            version: view.view().version,
            checksum: view.view().checksum.to_string(),
            head_kept: Some(true),
        })
    };
    session
        .append(
            &[
                broca_session_loop::compaction::view_record(None, &cut, None).unwrap(),
                applied(&cut),
            ],
            true,
        )
        .await
        .unwrap();
    drop(session);

    assert_accepts(note_refresh(&module, 2, &gone, None).await, false);
    writer::send_limited(&module, "lost-reach", None).await;
    let restored = ReceivedView::from(View::seal(2, vec![]));
    let mut session = module.load().await;
    session
        .append(
            &[
                broca_session_loop::compaction::view_record(Some(&cut), &restored, None).unwrap(),
                applied(&restored),
            ],
            true,
        )
        .await
        .unwrap();
    drop(session);

    assert_accepts(note_refresh(&module, 3, &moved, None).await, false);
    writer::send_limited(&module, "regained-reach", None).await;
    let log = records(&module).await;
    assert!(intents(&log).is_empty());
    assert_reply(&log, "original", Some(MOVED));
    assert_reply(&log, "lost-reach", Some(PLAIN));
    assert_reply(&log, "regained-reach", Some(MOVED));
    let calls = executor.provider.inner.calls();
    assert_eq!(note_texts(&calls[1]), [MOVED]);
    assert_eq!(note_texts(&calls[3]), [PLAIN]);
    assert_eq!(note_texts(&calls[5]), [MOVED, PLAIN, MOVED]);
}
