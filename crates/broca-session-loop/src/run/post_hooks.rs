use super::*;

#[cfg(test)]
mod tests;

pub(super) async fn post_assistant(
    runtime: &broca_core::hooks::HookRuntime<'_>,
    run_id: &str,
    step_id: u64,
    message: &mut broca_protocol::content::AssistantMessage,
) -> Option<Value> {
    use broca_protocol::content::ContentBlock;
    let original = serde_json::to_value(&*message).expect("an answer serializes");
    let subject = broca_core::hooks::Subject::PostAssistant {
        step_id: broca_core::hooks::step_name(run_id, step_id),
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

/// What a call's provider answered, as the call's record keeps it: through the post-tool hooks
/// subscribed for its tool, then cut to the model's limits. A hook may edit the text or, when it
/// was required and unavailable, withhold the result. With `saver`, the whole text of a result that
/// is cut goes into a file.
pub(super) async fn post_tool(
    hooks: Option<&broca_core::hooks::HookRuntime<'_>>,
    saver: Option<&broca_core::saved_output::OutputSaver>,
    run_id: &str,
    step_id: u64,
    call: &ToolCall,
    call_key: &str,
    result: UncutResult,
) -> Resolved {
    let settled = result
        .settle(
            hooks,
            saver,
            broca_core::PostToolCall {
                run_id,
                step_id,
                tool: &call.tool_name,
                call_key,
            },
        )
        .await;
    Resolved {
        result: settled.result,
        saved_media: Vec::new(),
        outcome: CallOutcome::Completed,
        reason: settled.reason,
        scope_end: None,
        detail: None,
        hooks: settled
            .hooks
            .map(|hooks| serde_json::to_value(hooks).expect("hook metadata serializes")),
        taken_out: settled.taken_out,
        yielded_by: None,
    }
}

/// Where the whole text of this run's cut results goes, for a run whose plan offers a tool that
/// opens it. A session whose starter asked for nothing to be kept gets no such files.
pub(super) async fn output_saver<W: Writer, P, T: ToolPlane>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    manifest: &ToolManifest,
) -> Option<broca_core::saved_output::OutputSaver> {
    if !broca_core::saved_output::may_save(writer.operations().retention_policy.as_ref()) {
        return None;
    }
    seams.tools.output_saver(&seams.bind, manifest).await
}
