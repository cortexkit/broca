use super::*;

fn direct() -> PlanManifest {
    program_surface(
        "plan-1",
        &["read", "reader"],
        json!({"tools":["read", "reader"], "direct":["read", "reader"]}),
    )
}

fn selected(id: &str, params: Value) -> PlanManifest {
    program_surface(id, &["reader", "codemode"], params)
}

fn selected_moved(id: &str) -> PlanManifest {
    selected(id, json!({"tools":["read", "reader"], "direct":["reader"]}))
}

pub(super) fn attempted(id: &str, name: &str) -> Vec<broca_protocol::NormalizedEvent> {
    let mut step = read_step(id);
    let broca_protocol::NormalizedEvent::Control(
        broca_protocol::ProviderControl::AssistantMessage { message },
    ) = &mut step[0]
    else {
        unreachable!()
    };
    let broca_protocol::ContentBlock::ToolCall(call) = &mut message.content[0] else {
        unreachable!()
    };
    call.tool_call_id.0 = id.into();
    call.tool_name = name.into();
    step
}

pub(super) fn assert_reply(log: &[Record], id: &str, wording: Option<&str>) {
    let replies: Vec<_> = log
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == id => Some(&reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1, "{id}: one recorded reply");
    match wording {
        Some(expected) => {
            assert!(replies[0].is_error, "{id}: {replies:?}");
            assert!(
                matches!(&replies[0].output, ToolOutput::Error { message, .. }
                if message.as_bytes() == expected.as_bytes()),
                "{id}: {replies:?}"
            );
        }
        None => assert!(!replies[0].is_error, "{id}: {replies:?}"),
    }
}

pub(super) fn intents(log: &[Record]) -> Vec<&str> {
    log.iter()
        .filter_map(|record| match record {
            Record::ToolIntent(intent) => Some(intent.run_id.as_str()),
            _ => None,
        })
        .collect()
}

fn deliveries(log: &[Record]) -> Vec<&PlanNotes> {
    log.iter()
        .filter_map(|record| match record {
            Record::PlanNotes(notes) => Some(notes),
            _ => None,
        })
        .collect()
}

fn capture(log: &[Record]) {
    use std::fmt::Write as _;
    let Some(path) = std::env::var_os("BROCA_PROGRAM_REMOVAL_FIXTURE") else {
        return;
    };
    let wanted = log.iter().filter(|record| match record {
        Record::PlanNotes(notes) => notes.generation == 1,
        Record::RefreshApplied(apply) => apply.generation == 4,
        _ => false,
    });
    let records = wanted
        .map(|record| {
            let mut hex = String::new();
            for byte in record.encode_body() {
                write!(hex, "{byte:02x}").unwrap();
            }
            json!({"kind":record.kind(), "body":hex})
        })
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 2);
    let mut bytes = serde_json::to_string_pretty(&json!({"records":records})).unwrap();
    bytes.push('\n');
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn program_removal_direct_moved_unchanged_gone_moved_direct() {
    let first = direct();
    let mut steps = Vec::new();
    for (id, name) in [
        ("seed", "read"),
        ("moved", "read"),
        ("similar", "reader"),
        ("unchanged", "read"),
        ("gone", "read"),
        ("moved-again", "read"),
        ("full-move", "read"),
        ("direct-again", "read"),
    ] {
        steps.push(attempted(id, name));
        steps.push(text_step(&format!("{id}-done"), "done"));
    }
    let mut exec = executor(steps, None);
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let (module, executor) = module_with_executor(exec, true, false).await;
    send(&module, "initial", Some(&first)).await;
    let moved = selected_moved("moved-plan");
    assert_accepts(note_refresh(&module, 1, &moved, None).await, false);
    send(&module, "notes", None).await;
    let log = records(&module).await;
    assert_reply(&log, "moved", Some(MOVED));
    assert_eq!(deliveries(&log)[0].moved_tools, ["read"]);
    send(&module, "similar", None).await;
    assert_accepts(note_refresh(&module, 2, &moved, None).await, false);
    send(&module, "same", None).await;
    assert_eq!(deliveries(&records(&module).await).len(), 1);

    let gone = selected(
        "gone-plan",
        json!({"tools":["reader"], "direct":["reader"]}),
    );
    assert_accepts(note_refresh(&module, 3, &gone, None).await, false);
    send(&module, "gone", None).await;
    assert_accepts(note_refresh(&module, 4, &moved, None).await, false);
    send(&module, "moved-again", None).await;
    flush(&module).await;
    send(&module, "folded", None).await;
    capture(&records(&module).await);
    let mut returning = first.clone();
    returning.plan_identity = "direct-again-plan".into();
    let accepted = module
        .registry
        .route_session_refresh(
            &module.key,
            5,
            "immediately".into(),
            Box::new(returning.clone()),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert_accepts(accepted, true);
    send(&module, "return", Some(&returning)).await;

    let log = records(&module).await;
    for id in ["seed", "similar", "direct-again"] {
        assert_reply(&log, id, None);
    }
    assert!(log.iter().any(|record| matches!(record,
        Record::RefreshApplied(apply) if apply.generation == 5
            && apply.removals.iter().all(|removal| removal.name != "read")
    )));
    assert_eq!(intents(&log), ["initial", "similar", "return"]);
    assert_eq!(
        *dispatches.lock().unwrap(),
        ["seed", "similar", "direct-again"]
    );
    for id in ["unchanged", "moved-again", "full-move"] {
        assert_reply(&log, id, Some(MOVED));
    }
    assert_reply(&log, "gone", Some(PLAIN));
    assert_eq!(
        deliveries(&log)
            .iter()
            .map(|delivery| {
                assert_eq!(delivery.refused_tools, ["read"]);
                assert_eq!(delivery.notes.len(), 1);
                assert_eq!(delivery.notes[0].kind, PlanNoteKind::ToolRemoval);
                (delivery.generation, delivery.notes[0].text.as_str())
            })
            .collect::<Vec<_>>(),
        [(1, MOVED), (3, PLAIN), (4, MOVED)]
    );
    let calls = executor.provider.inner.calls();
    let previous = &calls[1].prompt;
    assert_eq!(
        serde_json::to_vec(previous).unwrap(),
        serde_json::to_vec(&calls[2].prompt[..previous.len()]).unwrap()
    );
    assert!(shown(&calls[2])
        .iter()
        .any(|(role, turn, text)| *role == Role::System
            && *turn
            && text.as_bytes() == MOVED.as_bytes()));
}
