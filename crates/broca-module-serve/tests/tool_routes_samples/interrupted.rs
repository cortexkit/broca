use super::*;
use broca_core::tool_plane::ProviderHeldLifecycle;
use broca_session_store::record::CallOutcome;

#[async_trait]
impl ProviderHeldLifecycle for FedFixture {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        std::future::pending().await
    }
}

#[tokio::test]
async fn tool_routes_interrupted_reader_clears_attribution() {
    read_interrupted_successor().await;
}

pub(super) async fn read_interrupted_successor() -> [Vec<u8>; 4] {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-interrupted-samples").await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    *rig.script.held_lifecycle.lock().unwrap() = Some(transport.clone());
    let args = vectors()["model_arguments"].clone();
    rig.script.push(&[Step::Stream(vec![
        call("held-for-sample", "read", args.clone()),
        call("unsent-successor", "read", args),
    ])]);
    let plan = entries_samples::compacting_plan(&rig);
    let run = send_with_catalog(&mut rig, plan, true, Catalog { sequential: true }).await;
    let parked = rig.wait_for_finished(1).await;
    assert!(parked.iter().any(|record| matches!(record, Record::ToolHeld(held) if held.sequential && held.module == REMOTE)));
    assert!(parked
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));
    let intent = parked
        .iter()
        .find_map(|record| match record {
            Record::ToolIntent(intent) if intent.tool_call_id.0 == "unsent-successor" => {
                Some(intent)
            }
            _ => None,
        })
        .expect("successor intent was durable before the hold");
    assert_eq!(intent.module_id.as_deref(), Some(REMOTE));
    assert!(intent.tool_route.is_some());

    let cancelled = rig
        .request(7, json!({"method":"run.cancel","params":{"run_id":run}}))
        .await;
    result(&cancelled);
    let ended = rig.wait_for_finished(2).await;
    let terminal = ended
        .iter()
        .find_map(|record| match record {
            Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "unsent-successor" => {
                Some(outcome)
            }
            _ => None,
        })
        .expect("cancel closed the successor");
    assert_eq!(terminal.outcome, CallOutcome::Interrupted);
    assert_eq!(terminal.unsent_intent_key, intent.call_key);
    assert!(terminal.unsent_intent_key.is_some());
    assert_eq!(
        transport.dispatched.lock().unwrap().len(),
        1,
        "the successor never left broca"
    );

    let read = rig
        .request(
            7,
            json!({"method":"session.read","params":{"include_display_facts":true}}),
        )
        .await;
    let calls = rig
        .request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run}}),
        )
        .await;
    let listed = result(&calls);
    let successor = listed["calls"]
        .as_array()
        .unwrap()
        .iter()
        .find(|call| call["tool_call_id"] == "unsent-successor")
        .unwrap();
    assert_eq!(successor["outcome"], "not_executed");
    assert!(successor["result_bytes"]
        .as_u64()
        .is_some_and(|bytes| bytes > 0));
    assert_eq!(successor["call_key"], json!(terminal.unsent_intent_key));
    assert!(successor.get("dispatched_to").is_none());
    assert!(successor.get("tool_route").is_none());

    let displayed = result(&read);
    let successor = displayed["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["tool_calls"].as_array())
        .flatten()
        .find(|call| call["tool_call_id"] == "unsent-successor")
        .unwrap();
    assert!(successor.get("dispatched_to").is_none());
    assert!(successor.get("tool_route").is_none());
    let terminal = serde_json::to_vec(terminal).unwrap();
    let entries = entries_samples::read_entries(
        &mut rig,
        "unsent-successor",
        "error",
        "tool not run: the run was interrupted before this call was dispatched",
    )
    .await;
    rig.finish().await;
    [read.body.to_vec(), calls.body.to_vec(), terminal, entries]
}
