use super::*;

#[cfg(test)]
mod tests;

pub(super) async fn post_assistant(
    runtime: &broca_core::hooks::HookRuntime<'_>,
    step_id: u64,
    message: &mut broca_protocol::content::AssistantMessage,
) -> Option<Value> {
    use broca_protocol::content::ContentBlock;
    let original = serde_json::to_value(&*message).expect("an answer serializes");
    let subject = broca_core::hooks::Subject::PostAssistant {
        step_id: step_id.to_string(),
        blocks: message
            .content
            .iter()
            .filter_map(|part| match part {
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    Some(text.to_string())
                }
                _ => None,
            })
            .collect(),
    };
    let output = runtime
        .chain(subject, broca_core::hooks::Trace::default(), |_| true)
        .await;
    broca_core::hooks::apply_message_ops(&mut message.content, &output.operations)
        .expect("checked ops");
    output
        .trace
        .metadata(
            original,
            serde_json::to_value(&*message).expect("an answer serializes"),
            false,
        )
        .map(|hooks| serde_json::to_value(hooks).expect("hook metadata serializes"))
}

/// A provider's result through the post-tool hooks subscribed for its tool: a JSON result stays
/// hookless, and a hook may edit the text or, when it was required and unavailable, withhold the
/// result.
pub(super) async fn post_tool(
    hooks: Option<&broca_core::hooks::HookRuntime<'_>>,
    step_id: u64,
    call: &ToolCall,
    call_key: &str,
    result: ToolResult,
) -> Resolved {
    let subscribed = !matches!(result.output, ToolOutput::Json { .. })
        && hooks.is_some_and(|runtime| runtime.plan.post_tool(&call.tool_name));
    let Some(runtime) = hooks.filter(|_| subscribed) else {
        return (result, CallOutcome::Completed).into();
    };
    let output = runtime
        .chain(
            broca_core::hooks::Subject::PostTool {
                step_id: step_id.to_string(),
                tool: call.tool_name.clone(),
                tool_call_id: result.tool_call_id.0.clone(),
                call_key: Some(call_key.to_owned()),
                blocks: vec![broca_core::tool_results::post_tool_text(&result)],
                is_error: result.is_error,
            },
            broca_core::hooks::Trace::default(),
            |_| true,
        )
        .await;
    let (result, reason, hooks) =
        broca_core::tool_results::transformed_tool_result(&result, &output);
    Resolved {
        result,
        outcome: CallOutcome::Completed,
        reason,
        scope_end: None,
        detail: None,
        hooks: hooks.map(|hooks| serde_json::to_value(hooks).expect("hook metadata serializes")),
        yielded_by: None,
    }
}
