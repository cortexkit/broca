use super::*;
use broca_protocol::{session_change::ToolRemoval, ToolOutput};
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_store::record::{PlanNote, PlanNoteKind, PlanNotes};
use serde_json::{json, Value};

mod mid_run;

const MOVED: &str = "Tool \"read\" is now available only inside code programs. \
                     Call it as tools.read from codemode, not directly.";
const PLAIN: &str = "Tool \"read\" is no longer available. Do not call it.";

pub(super) fn program_surface(id: &str, offered: &[&str], params: Value) -> PlanManifest {
    let value = plan("Same instructions.", offered, None, None);
    let mut surface = manifest(&value, id);
    set_program_selection(&mut surface, "fixture", params);
    surface
}

pub(super) fn set_program_selection(surface: &mut PlanManifest, provider: &str, params: Value) {
    let mut definition: Value = serde_json::from_str(surface.plan.as_json_text()).unwrap();
    definition["tool_items"] = json!([{"provider":provider, "preset":"s", "params":params}]);
    surface.plan = OpaqueJson::from_json_text(definition.to_string()).unwrap();
    surface.fetches = serde_json::from_value(json!([{
        "provider":provider, "catalog_digest":"answered", "tools":surface.tools,
    }]))
    .unwrap();
}

fn moved_surface() -> PlanManifest {
    program_surface(
        "program-only",
        &["codemode"],
        json!({"tools":["read", "codemode"],"direct":["codemode"]}),
    )
}

async fn import_moved(module: &Module, model: &str) {
    append_moved(module, model, None).await;
}

async fn append_moved(module: &Module, model: &str, blocks: Option<bool>) {
    let mut session = module.load().await;
    let anchor = session
        .entries(1, usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .rfind(|entry| entry.message.role == Role::User)
        .unwrap()
        .ordinal;
    session
        .append(
            &[Record::PlanNotes(PlanNotes {
                generation: 1,
                anchor,
                notes: vec![PlanNote {
                    kind: PlanNoteKind::ToolRemoval,
                    text: MOVED.into(),
                    form: "turn_system".into(),
                    tool: None,
                    tool_dispatch: None,
                }],
                refused_tools: vec!["read".into()],
                moved_tools: vec!["read".into()],
                model_key: model.into(),
                blocks,
            })],
            true,
        )
        .await
        .unwrap();
}

async fn flush(module: &Module) {
    module
        .registry
        .session_flush_prefix(
            &module.key,
            Some(&core()),
            &SendScope::default(),
            "flush".into(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn program_removal_direct_return_after_an_unanswered_correction() {
    let direct = program_surface("plan-1", &["read"], json!({}));
    let (module, executor) = module_with_executor(
        writer::claude(vec![
            text_step("a1", "ready"),
            writer::failed_without_reply(),
            read_step("refused"),
            text_step("a3", "done"),
            text_step("a4", "done"),
        ]),
        true,
        true,
    )
    .await;
    writer::send_claude(&module, "r1", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    append_moved(&module, "anthropic:claude-opus-5-5", Some(true)).await;
    writer::refresh(&module, 2, direct, None).await;
    // The correction at r2 is legal until the next user message follows it without an
    // intervening assistant reply. The earlier move at r1 is still visible.
    for id in ["r2", "r3", "r4"] {
        writer::send_claude(&module, id, None).await;
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 5);
    for request in [&calls[1], &calls[2], &calls[4]] {
        let notes: Vec<_> = shown(request)
            .into_iter()
            .filter_map(|(_, turn, text)| turn.then_some(text))
            .collect();
        assert_eq!(notes, [MOVED, PLAIN]);
    }
    let log = records(&module).await;
    assert!(!log
        .iter()
        .any(|r| matches!(r, Record::ToolIntent(_) | Record::RefreshApplied(_))));
    assert!(log.iter().any(
        |r| matches!(r, Record::ToolReply(reply) if reply.result.is_error
        && matches!(&reply.result.output, ToolOutput::Error { message, .. } if message == PLAIN))
    ));
    assert_eq!(
        log.iter()
            .filter(|r| matches!(r, Record::PlanNotes(_)))
            .count(),
        3
    );
}

#[tokio::test]
async fn program_removal_responses_keeps_the_correction_at_its_original_input() {
    let direct = program_surface("plan-1", &["read"], json!({}));
    let (module, executor) = module_with_executor(
        writer::responses(vec![
            text_step("a1", "ready"),
            writer::failed_without_reply(),
            text_step("a3", "done"),
        ]),
        true,
        true,
    )
    .await;
    writer::send_on_same_model(&module, "r1", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    append_moved(&module, "openai:gpt-6-luna", Some(true)).await;
    writer::refresh(&module, 2, direct, None).await;
    for id in ["r2", "r3"] {
        writer::send_on_same_model(&module, id, None).await;
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 3);
    let previous = shown(&calls[1]);
    let next = shown(&calls[2]);
    assert_eq!(previous.last().unwrap().2, PLAIN);
    assert!(previous
        .iter()
        .any(|(_, turn, text)| *turn && text == MOVED));
    assert!(next.starts_with(&previous));
    assert_eq!(next.len(), previous.len() + 1);
    assert_eq!(
        records(&module)
            .await
            .iter()
            .filter(|r| matches!(r, Record::PlanNotes(_)))
            .count(),
        2
    );
}

#[tokio::test]
async fn program_removal_pending_direct_return_dispatches_only_after_full_apply() {
    pending_direct_return(false).await;
}

#[tokio::test]
async fn program_removal_changed_transport_does_not_restore_pending_dispatch() {
    pending_direct_return(true).await;
}

async fn pending_direct_return(changed_transport: bool) {
    let direct = program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"],"direct":["read"]}),
    );
    let (module, executor) = module(
        vec![
            text_step("seed", "ready"),
            read_step("pending"),
            text_step("pending-done", "done"),
            read_step("applied"),
            text_step("applied-done", "done"),
        ],
        true,
    )
    .await;
    send(&module, "r1", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    let model = request("r1").model;
    import_moved(
        &module,
        &format!("{}:{}", model.provider_module_id, model.model_id),
    )
    .await;

    let mut returning = direct.clone();
    if changed_transport {
        // The returned direct definition is identical, but its provider now freezes another
        // dispatch declaration. A text correction cannot replace those transport facts.
        let mut fetch = serde_json::to_value(&returning.fetches[0]).unwrap();
        fetch["declarations_frozen"] = json!({"call_keepalive":true});
        returning.fetches[0] = serde_json::from_value(fetch).unwrap();
        returning.plan_identity = "returning-transport".into();
    }
    assert_accepts(note_refresh(&module, 2, &returning, None).await, false);
    send(&module, "r2", None).await;
    let pending = records(&module).await;
    assert!(!pending
        .iter()
        .any(|record| matches!(record, Record::ToolIntent(_) | Record::RefreshApplied(_))));
    assert!(pending.iter().any(|record| matches!(record,
        Record::ToolReply(reply) if reply.result.is_error
            && matches!(&reply.result.output, ToolOutput::Error { message, .. } if message == PLAIN)
    )));
    assert!(pending.iter().any(|record| matches!(record,
        Record::PlanNotes(delivery) if delivery.generation == 2 && delivery.moved_tools.is_empty()
            && delivery.refused_tools == ["read"] && delivery.notes.len() == 1
            && delivery.notes[0].kind == PlanNoteKind::ToolRemoval && delivery.notes[0].text == PLAIN
    )));
    let shown = shown(&executor.provider.inner.calls()[1]);
    for text in [MOVED, PLAIN] {
        assert!(shown
            .iter()
            .any(|(_, turn, actual)| *turn && actual == text));
    }

    flush(&module).await;
    send(&module, "r3", None).await;
    let log = records(&module).await;
    let dispatches: Vec<_> = log
        .iter()
        .filter_map(|record| match record {
            Record::ToolIntent(intent) => Some(intent.run_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(dispatches, ["r3"]);
    assert!(log
        .iter()
        .any(|record| matches!(record, Record::ToolReply(reply) if !reply.result.is_error)));
    assert!(log
        .iter()
        .any(|record| matches!(record, Record::RefreshApplied(apply)
        if apply.generation == 2 && apply.removals.is_empty())));
}

#[tokio::test]
async fn program_removal_run_start_full_apply_writes_a_new_rollback_snapshot() {
    snapshot_at_run_start(false).await;
}

#[tokio::test]
async fn program_removal_late_route_full_apply_writes_a_new_rollback_snapshot() {
    snapshot_at_run_start(true).await;
}

async fn snapshot_at_run_start(late_route: bool) {
    let first = program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"],"direct":["read"]}),
    );
    let (module, executor) = module_with_executor(
        writer::claude(vec![
            writer::confirmed(text_step("seed", "ready")),
            read_step("removed"),
            text_step("done", "done"),
        ]),
        true,
        false,
    )
    .await;
    writer::send_claude(&module, "r1", Some(&first)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    import_moved(&module, "anthropic:claude-opus-5-5").await;
    if late_route {
        let frozen = broca_provider::families::openai_chat_frozen_config("gpt-5");
        // The route change is discovered after the actor first decided to keep the notes.
        *executor.next_render_config.lock().unwrap() = Some(serde_json::to_value(frozen).unwrap());
    } else {
        flush(&module).await;
    }
    writer::send_claude(&module, "r2", None).await;
    let log = records(&module).await;
    let expected = [ToolRemoval {
        name: "read".into(),
        provider: Some("fixture".into()),
        preset: Some("s".into()),
        moved: true,
    }];
    assert!(log
        .iter()
        .any(|record| matches!(record, Record::RefreshApplied(apply)
        if apply.at_step.is_none() && apply.generation == 1 && apply.removals == expected)));
    assert!(!log
        .iter()
        .any(|record| matches!(record, Record::ToolIntent(_))));
    assert!(log.iter().any(|record| matches!(record,
        Record::ToolReply(reply) if reply.result.is_error
            && matches!(&reply.result.output, ToolOutput::Error { message, .. } if message == MOVED)
    )));
}
