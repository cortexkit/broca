use super::{transitions::*, *};

fn direct() -> PlanManifest {
    program_surface(
        "plan-1",
        &["read"],
        json!({"tools":["read"],"direct":["read"]}),
    )
}

fn read_item(preset: &str, params: Value) -> Value {
    json!({"provider":"fixture", "preset":preset, "params":params})
}

fn catalog(items: Vec<Value>, fetch: Value, code_name: Option<&str>) -> PlanManifest {
    let names = code_name.into_iter().collect::<Vec<_>>();
    let mut surface = program_surface("pending", &names, json!({}));
    let mut items = items;
    let mut fetches = vec![fetch];
    if let Some(code) = Arc::make_mut(&mut surface.tools).first_mut() {
        code.module = Some("code-provider".into());
        items.push(json!({"provider":"code-provider", "params":{}}));
        fetches.push(json!({"provider":"code-provider", "catalog_digest":"code", "tools":[code]}));
    }
    set_tool_items(&mut surface, items);
    surface.fetches = serde_json::from_value(json!(fetches)).unwrap();
    surface
}

fn answered() -> Value {
    json!({"provider":"fixture", "catalog_digest":"empty-direct", "tools":[]})
}

#[tokio::test]
async fn program_removal_positive_answered_empty_direct_with_existing_codemode() {
    let mut first = program_surface(
        "plan-1",
        &["read", "codemode"],
        json!({"tools":["read"], "direct":["read"]}),
    );
    let code = Arc::make_mut(&mut first.tools).last_mut().unwrap();
    code.module = Some("code-provider".into());
    set_tool_items(
        &mut first,
        vec![
            read_item("s", json!({"tools":["read"], "direct":["read"]})),
            json!({"provider":"code-provider", "params":{}}),
        ],
    );
    let pending = catalog(
        vec![read_item("s", json!({"tools":["read"],"direct":[]}))],
        answered(),
        Some("codemode"),
    );
    exercise("empty direct", &first, &pending, MOVED).await;
}

#[tokio::test]
async fn program_removal_positive_codemode_added_by_the_same_refresh() {
    let pending = catalog(
        vec![read_item("s", json!({"tools":["read"],"direct":[]}))],
        answered(),
        Some("codemode"),
    );
    exercise("simultaneous codemode", &direct(), &pending, MOVED).await;
}

#[tokio::test]
async fn program_removal_negative_incomplete_or_changed_surfaces_are_plain() {
    let params = json!({"tools":["read"],"direct":[]});
    let item = read_item("s", params.clone());
    let mut unknown_origin = direct();
    unknown_origin.fetches.clear();
    let cases = [
        (
            "missing direct",
            direct(),
            catalog(
                vec![read_item("s", json!({"tools":["read"]}))],
                answered(),
                Some("codemode"),
            ),
        ),
        (
            "missing name",
            direct(),
            catalog(
                vec![read_item("s", json!({"tools":["reader"],"direct":[]}))],
                answered(),
                Some("codemode"),
            ),
        ),
        (
            "missing codemode",
            direct(),
            catalog(vec![item.clone()], answered(), Some("some.codemode")),
        ),
        (
            "absent fetch",
            direct(),
            catalog(
                vec![item.clone()],
                json!({"provider":"fixture", "absent":"timeout"}),
                Some("codemode"),
            ),
        ),
        (
            "missing item",
            direct(),
            catalog(vec![], answered(), Some("codemode")),
        ),
        (
            "changed preset",
            direct(),
            catalog(
                vec![read_item("t", params.clone())],
                answered(),
                Some("codemode"),
            ),
        ),
        (
            "changed provider",
            direct(),
            catalog(
                vec![json!({"provider":"other", "preset":"s", "params":params})],
                json!({"provider":"other", "catalog_digest":"other", "tools":[]}),
                Some("codemode"),
            ),
        ),
        (
            "unknown origin",
            unknown_origin,
            catalog(vec![item], answered(), Some("codemode")),
        ),
    ];
    for (case, first, pending) in cases {
        exercise(case, &first, &pending, PLAIN).await;
    }
}

async fn exercise(case: &str, first: &PlanManifest, pending: &PlanManifest, wording: &str) {
    let mut exec = executor(
        vec![
            text_step("seed", "ready"),
            attempted("pending", "read"),
            text_step("pending-done", "done"),
            attempted("applied", "read"),
            text_step("applied-done", "done"),
        ],
        None,
    );
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let (module, executor) = module_with_executor(exec, true, false).await;
    send(&module, "initial", Some(first)).await;
    assert_accepts(note_refresh(&module, 1, pending, None).await, false);
    send(&module, "noted", None).await;
    flush(&module).await;
    send(&module, "folded", None).await;
    let log = records(&module).await;
    assert_reply(&log, "pending", Some(wording));
    assert_reply(&log, "applied", Some(wording));
    assert!(dispatches.lock().unwrap().is_empty(), "{case}");
    assert!(intents(&log).is_empty(), "{case}");
    let moved = wording == MOVED;
    assert!(
        log.iter().any(|record| matches!(record,
            Record::PlanNotes(notes) if notes.refused_tools == ["read"]
                && notes.moved_tools == if moved { &["read"][..] } else { &[] }
                && notes.notes.len() == 1 && notes.notes[0].text.as_bytes() == wording.as_bytes()
        )),
        "{case}"
    );
    assert!(
        log.iter().any(|record| matches!(record,
            Record::RefreshApplied(apply) if apply.at_step.is_none() && apply.removals.len() == 1
                && apply.removals[0].name == "read" && apply.removals[0].moved == moved
        )),
        "{case}"
    );
    let calls = executor.provider.inner.calls();
    assert!(
        shown(&calls[1])
            .iter()
            .any(|(role, turn, text)| *role == Role::System
                && *turn
                && text.as_bytes() == wording.as_bytes()),
        "{case}"
    );
}

#[tokio::test]
async fn program_removal_positive_inline_addition_preserves_frozen_origin() {
    let mut first = program_surface("plan-1", &["codemode"], json!({}));
    Arc::make_mut(&mut first.tools)[0].module = Some("code-provider".into());
    set_program_selection(&mut first, "code-provider", json!({}));
    let mut added = direct();
    added.plan_identity = "inline".into();
    Arc::make_mut(&mut added.tools).extend_from_slice(&first.tools);
    added.fetches.extend(first.fetches.clone());
    set_tool_items(
        &mut added,
        vec![
            read_item("s", json!({"tools":["read"], "direct":["read"]})),
            json!({"provider":"code-provider", "preset":"s", "params":{}}),
        ],
    );
    let pending = catalog(
        vec![read_item("s", json!({"tools":["read"], "direct":[]}))],
        answered(),
        Some("codemode"),
    );
    let mut exec = writer::claude(vec![
        writer::confirmed(text_step("seed", "ready")),
        attempted("inline-call", "read"),
        writer::confirmed(text_step("inline-done", "done")),
        attempted("removed-inline", "read"),
        writer::confirmed(text_step("removed-done", "done")),
        attempted("applied-inline", "read"),
        text_step("applied-done", "done"),
    ]);
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let (module, executor) = module_with_executor(exec, true, true).await;
    writer::send_claude(&module, "first", Some(&first)).await;
    assert_accepts(note_refresh(&module, 1, &added, None).await, false);
    writer::send_claude(&module, "inline", None).await;
    assert_accepts(note_refresh(&module, 2, &pending, None).await, false);
    writer::send_claude(&module, "removed", None).await;
    flush(&module).await;
    writer::send_claude(&module, "applied", None).await;
    let log = records(&module).await;
    assert_eq!(*dispatches.lock().unwrap(), ["inline-call"]);
    assert_reply(&log, "inline-call", None);
    assert_reply(&log, "removed-inline", Some(MOVED));
    assert_reply(&log, "applied-inline", Some(MOVED));
    assert!(log.iter().any(|record| matches!(record, Record::PlanNotes(notes)
        if notes.generation == 1 && notes.notes.iter().any(|note| note.kind == PlanNoteKind::ToolAddition
            && note.tool.as_ref().is_some_and(|tool| tool.name == "read") && note.tool_dispatch.is_some())
    )));
    assert!(log.iter().any(|record| matches!(record, Record::RefreshApplied(apply)
        if apply.generation == 2 && apply.removals == [ToolRemoval {
            name: "read".into(), provider: Some("fixture".into()), preset: Some("s".into()), moved: true,
        }]
    )));
    let calls = executor.provider.inner.calls();
    assert!(calls[1].tools.iter().all(|tool| tool.name != "read"));
    assert!(shown(&calls[3])
        .iter()
        .any(|(_, turn, text)| *turn && text == MOVED));
}
