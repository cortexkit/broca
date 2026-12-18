use super::*;

fn completed(answer: DispatchResult) -> ToolResult {
    let DispatchResult::Completed(result) = answer else {
        panic!("the tool call did not complete: {answer:?}");
    };
    result
}

#[tokio::test]
async fn tool_result_cut_reads_the_switch_at_intake_and_preserves_a_fenced_result() {
    let kept = "ab\r\n".repeat(2_000);
    let body = serde_json::Value::String(format!("{kept}ab\r\n"));
    let conn = ScriptedToolPlaneConnection::new(
        vec![vec![catalog_entry("aft", &["read"])]; 2],
        vec![Ok(body)],
    );
    let send_gate = RouteOpenGate::new();
    *conn.send_gate.lock().unwrap() = Some(send_gate.clone());
    let cut_policy = crate::content_v1::ToolResultCutPolicy::default();
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft")
        .with_tool_result_cut_policy(cut_policy.clone());
    let ctx = batch_ctx("cut-intake");
    let call = call("read");
    let manifest = ToolManifest::from_tools(vec![request_tool("read", Some("aft"))]);
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    let (answer, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(plane.dispatch(&ctx, &call), async {
            send_gate.entered.notified().await;
            cut_policy.set(true);
            send_gate.release.notify_one();
        })
    })
    .await
    .expect("the scripted provider returned its result");
    let answer = completed(answer);
    assert_eq!(
        answer.cut,
        Some(broca_protocol::content::ResultCut::new(1, 4))
    );
    assert_eq!(
        answer.output.model_text().strip_prefix(&kept),
        Some("[The runner cut this result: 1 more lines (4 bytes) were left out.]")
    );

    cut_policy.set(false);
    assert_eq!(completed(plane.dispatch(&ctx, &call).await), answer);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
}
