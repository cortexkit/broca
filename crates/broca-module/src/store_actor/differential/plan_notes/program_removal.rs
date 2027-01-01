use super::*;
use broca_protocol::{session_change::ToolRemoval, ToolOutput};
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_store::record::{PlanNoteKind, PlanNotes};
use serde_json::{json, Value};

mod boundary;
mod live_apply;
mod mid_run;
mod selection;
mod transitions;

const MOVED: &str = "Tool \"read\" is now available only inside code programs. \
                     Call it as tools.read from codemode, not directly.";
const PLAIN: &str = "Tool \"read\" is no longer available. Do not call it.";
const AVAILABLE: &str = "Tool \"read\" is now available.";

pub(super) fn program_surface(id: &str, offered: &[&str], params: Value) -> PlanManifest {
    let value = plan("Same instructions.", offered, None, None);
    let mut surface = manifest(&value, id);
    set_program_selection(&mut surface, "fixture", params);
    surface
}

pub(super) fn set_program_selection(surface: &mut PlanManifest, provider: &str, params: Value) {
    set_tool_items(
        surface,
        vec![json!({"provider":provider, "preset":"s", "params":params})],
    );
    surface.fetches = serde_json::from_value(json!([{
        "provider":provider, "catalog_digest":"answered", "tools":surface.tools,
    }]))
    .unwrap();
}

fn set_tool_items(surface: &mut PlanManifest, items: Vec<Value>) {
    let mut definition: Value = serde_json::from_str(surface.plan.as_json_text()).unwrap();
    definition["tool_items"] = json!(items);
    let mut providers = std::collections::BTreeMap::<_, Vec<Value>>::new();
    for item in items
        .iter()
        .chain(definition["system_text_items"].as_array().unwrap())
        .chain(definition.get("compaction_item"))
    {
        providers
            .entry(item["provider"].as_str().unwrap())
            .or_default();
    }
    let mut tools = surface.tools.iter().collect::<Vec<_>>();
    tools.sort_by(|left, right| left.name.cmp(&right.name));
    for tool in tools {
        providers
            .entry(tool.module.as_deref().unwrap())
            .or_default()
            .push(json!({
                "name":tool.name, "capabilities":[],
            }));
    }
    definition["composition"]["providers"] = json!(providers
        .into_iter()
        .map(|(provider, tools)| { json!({"provider":provider, "tools":tools}) })
        .collect::<Vec<_>>());
    let digest =
        cortexkit_role_tool_provider::catalog::composition_digest(&definition["composition"])
            .unwrap();
    definition["composition_digest"] = json!(digest);
    surface.composition_digest = digest;
    surface.plan = OpaqueJson::from_json_text(definition.to_string()).unwrap();
}

fn moved_surface() -> PlanManifest {
    program_surface(
        "program-only",
        &["codemode"],
        json!({"tools":["read", "codemode"],"direct":["codemode"]}),
    )
}

fn direct_with_code() -> PlanManifest {
    program_surface(
        "plan-1",
        &["read", "codemode"],
        json!({"tools":["read", "codemode"],"direct":["read", "codemode"]}),
    )
}

/// `surface` with the same tools, from a provider that is called in another way. A tool that comes
/// back like this stays refused until the whole plan is applied.
fn called_otherwise(mut surface: PlanManifest) -> PlanManifest {
    let mut fetch = serde_json::to_value(&surface.fetches[0]).unwrap();
    fetch["declarations_frozen"] = json!({"call_keepalive":true});
    surface.fetches[0] = serde_json::from_value(fetch).unwrap();
    surface.plan_identity = "returning-transport".into();
    surface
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
    let direct = direct_with_code();
    let (module, executor) = module_with_executor(
        writer::claude(vec![
            text_step("seed", "ready"),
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
    writer::send_claude(&module, "seed", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    writer::send_claude(&module, "r1", None).await;
    writer::refresh(&module, 2, called_otherwise(direct), None).await;
    // The correction at r2 is legal until the next user message follows it without an
    // intervening assistant reply. The earlier move at r1 is still visible.
    for id in ["r2", "r3", "r4"] {
        writer::send_claude(&module, id, None).await;
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 6);
    for request in [&calls[2], &calls[3], &calls[5]] {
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
    let direct = direct_with_code();
    let (module, executor) = module_with_executor(
        writer::responses(vec![
            text_step("seed", "ready"),
            text_step("a1", "ready"),
            writer::failed_without_reply(),
            text_step("a3", "done"),
        ]),
        true,
        true,
    )
    .await;
    writer::send_on_same_model(&module, "seed", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    writer::send_on_same_model(&module, "r1", None).await;
    writer::refresh(&module, 2, called_otherwise(direct), None).await;
    for id in ["r2", "r3"] {
        writer::send_on_same_model(&module, id, None).await;
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 4);
    let previous = shown(&calls[2]);
    let next = shown(&calls[3]);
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
async fn a_program_tool_that_comes_back_unchanged_can_be_called_at_once() {
    let direct = program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"],"direct":["read"]}),
    );
    let mut exec = executor(
        vec![
            text_step("seed", "ready"),
            text_step("noted", "noted"),
            transitions::attempted("pending", "read"),
            text_step("pending-done", "done"),
        ],
        None,
    );
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let (module, executor) = module_with_executor(exec, true, false).await;
    send(&module, "r1", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    send(&module, "noted", None).await;
    assert_accepts(note_refresh(&module, 2, &direct, None).await, false);
    send(&module, "r2", None).await;
    assert_eq!(*dispatches.lock().unwrap(), ["pending"]);
    let notes: Vec<_> = shown(&executor.provider.inner.calls()[2])
        .into_iter()
        .filter_map(|(_, turn, text)| turn.then_some(text))
        .collect();
    assert_eq!(notes, [MOVED, AVAILABLE]);
    let log = records(&module).await;
    assert!(log
        .iter()
        .any(|record| matches!(record, Record::ToolReply(reply) if !reply.result.is_error)));
    assert!(log.iter().any(|record| matches!(record,
        Record::PlanNotes(delivery) if delivery.generation == 2
            && delivery.refused_tools.is_empty() && delivery.moved_tools.is_empty()
    )));
    assert!(!log
        .iter()
        .any(|record| matches!(record, Record::RefreshApplied(_))));
}

#[tokio::test]
async fn program_removal_changed_transport_does_not_restore_pending_dispatch() {
    pending_direct_return(true, false).await;
}

#[tokio::test]
async fn program_removal_changed_schema_does_not_restore_pending_dispatch() {
    pending_direct_return(false, true).await;
    pending_direct_return(true, true).await;
}

async fn pending_direct_return(changed_transport: bool, changed_schema: bool) {
    let direct = program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"],"direct":["read"]}),
    );
    let mut exec = executor(
        vec![
            text_step("seed", "ready"),
            text_step("noted", "noted"),
            transitions::attempted("pending", "read"),
            text_step("pending-done", "done"),
            transitions::attempted("applied", "read"),
            text_step("applied-done", "done"),
        ],
        None,
    );
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let (module, executor) = module_with_executor(exec, true, false).await;
    send(&module, "r1", Some(&direct)).await;
    assert_accepts(
        note_refresh(&module, 1, &moved_surface(), None).await,
        false,
    );
    send(&module, "noted", None).await;
    assert!(records(&module).await.iter().any(|record| matches!(record,
        Record::PlanNotes(delivery) if delivery.generation == 1 && delivery.moved_tools == ["read"]
    )));

    let mut returning = direct.clone();
    if changed_schema {
        Arc::make_mut(&mut returning.tools)[0].input_schema = json!({
            "type":"object", "properties":{"path":{"type":"string"}}
        })
        .into();
    }
    if changed_transport || changed_schema {
        let mut fetch = serde_json::to_value(&returning.fetches[0]).unwrap();
        if changed_transport {
            fetch["declarations_frozen"] = json!({"call_keepalive":true});
        }
        fetch["tools"] = json!(returning.tools);
        returning.fetches[0] = serde_json::from_value(fetch).unwrap();
        returning.plan_identity = "returning-transport".into();
    }
    assert_accepts(note_refresh(&module, 2, &returning, None).await, false);
    send(&module, "r2", None).await;
    assert!(dispatches.lock().unwrap().is_empty());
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
    let shown = shown(&executor.provider.inner.calls()[2]);
    for text in [MOVED, PLAIN] {
        assert!(shown
            .iter()
            .any(|(_, turn, actual)| *turn && actual == text));
    }

    flush(&module).await;
    send(&module, "r3", None).await;
    let log = records(&module).await;
    assert_eq!(*dispatches.lock().unwrap(), ["applied"]);
    assert_eq!(executor.provider.inner.calls()[4].tools, returning.tools);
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
async fn program_removal_run_start_full_apply_originates_a_snapshot() {
    snapshot_at_run_start(false).await;
}

#[tokio::test]
async fn program_removal_late_route_full_apply_originates_a_snapshot() {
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
