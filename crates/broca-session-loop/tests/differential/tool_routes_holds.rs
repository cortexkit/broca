use super::*;

/// `name` is a tool of the held-call provider ([`HeldScript`]).
pub(super) fn routed_hold_and_duplicate(name: &str) -> Scenario {
    let mut hold = tool(name, ExecutionMode::Sequential);
    hold.module = Some("owner".into());
    let tools = vec![hold];
    let mut manifest = planned_manifest(&tools);
    let frozen = Arc::make_mut(&mut manifest);
    frozen.route_providers.push("owner".into());
    frozen.plan = broca_records::record::OpaqueJson::from_json_text(
        json!({"tool_items":[{
            "provider":"owner","routes":{"argument":"machine","description":"Paired computer",
            "values":[{"value":"laptop","provider":"provider"}]}
        }]})
        .to_string(),
    )
    .unwrap();
    frozen.fetches[0].provider = "owner".into();
    if let broca_records::record::FetchOutcome::Answered {
        declarations_frozen,
        ..
    } = &mut frozen.fetches[0].outcome
    {
        *declarations_frozen = Some(Box::new(
            broca_records::record::FrozenProviderDeclarations {
                routed_tools: Some([name.to_owned()].into()),
                ..Default::default()
            },
        ));
    }
    Scenario {
        input: vec![user("hold once")],
        manifest: Some(manifest),
        tools,
        stop_when: Vec::new(),
        steps: vec![
            answer(
                "a1",
                vec![
                    call("h", name, json!({"job":1,"machine":"laptop"})),
                    call("h", name, json!({"job":2})),
                ],
                FinishReason::ToolCalls,
            ),
            text_step("a2", "done"),
        ],
    }
}

#[tokio::test]
async fn tool_routes_duplicate_held_id_has_one_owner_across_a_crash_cut() {
    let scenario = routed_hold_and_duplicate("hold_brief");
    let original = new_source(&scenario, None, scenario.steps.clone()).await;
    let before_answer = original
        .batch_ends
        .iter()
        .copied()
        .find(|&end| {
            let records = &original.records[..end];
            records.iter().any(|r| matches!(r, Record::ToolHeld(_)))
                && !records.iter().any(|r| matches!(r, Record::ToolOutcome(_)))
        })
        .expect("cut after the held marker, before its answer");
    let cut = original.cut(before_answer);
    assert!(cut.snapshot.is_some(), "reopen the actual committed log");
    let mut operations = Operations::default();
    for record in &cut.records {
        if record.stream() == broca_session_store::record::Stream::Ledger {
            operations.apply(record).unwrap();
        }
    }
    let batch = operations
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap();
    assert!(batch.calls[0].routed);
    assert!(batch.held_reply(0).is_some());
    assert!(
        batch.held_reply(1).is_none(),
        "the duplicate must not inherit the owner's hold"
    );
    assert_eq!(
        original
            .outcome
            .calls
            .iter()
            .filter(|line| line.contains("dispatch_guarded h "))
            .count(),
        1
    );
    let resumed = new_source(&scenario, Some(cut), scenario.steps[1..].to_vec()).await;
    assert!(resumed
        .outcome
        .calls
        .iter()
        .any(|line| line.contains("held_wait h")));
    assert!(!resumed
        .outcome
        .calls
        .iter()
        .any(|line| line.contains("dispatch_guarded h ")));
    assert_eq!(run_end_of(&resumed).reason, RunFinishReason::Completed);
}
