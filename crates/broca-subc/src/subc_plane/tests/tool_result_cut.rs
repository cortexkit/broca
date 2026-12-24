use super::*;
use cortexkit_role_llm_runner::tool_result_limit::{cut_note, ResultCut};

fn completed(answer: DispatchResult) -> ToolResult {
    let DispatchResult::Completed(result) = answer else {
        panic!("the tool call did not complete: {answer:?}");
    };
    crate::content_v1::stored(result)
}

#[tokio::test]
async fn tool_result_cut_runs_at_intake_and_preserves_a_fenced_result() {
    let kept = "ab\r\n".repeat(2_000);
    let body = serde_json::Value::String(format!("{kept}ab\r\n"));
    let conn = ScriptedToolPlaneConnection::new(
        vec![vec![catalog_entry("aft", &["read"])]; 2],
        vec![Ok(body)],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
    let ctx = batch_ctx("cut-intake");
    let call = call("read");
    let manifest = ToolManifest::from_tools(vec![request_tool("read", Some("aft"))]);
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    let answer = completed(plane.dispatch(&ctx, &call).await);
    let expected = ResultCut::new(1, 4);
    assert_eq!(answer.cut, Some(expected));
    assert_eq!(
        answer.output.model_text().strip_prefix(&kept),
        Some(cut_note(&expected).as_str())
    );

    assert_eq!(completed(plane.dispatch(&ctx, &call).await), answer);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
}
