use super::*;

/// The digest a call's outcome records of its result. It leaves out the `refused` mark, which only
/// repetition guidance reads, so a refused call's outcome has the digest it always had.
pub(super) fn result_digest(result: &ToolResult) -> Digest {
    let bytes = if result.refused {
        ToolResult {
            refused: false,
            ..result.clone()
        }
        .encode()
    } else {
        result.encode()
    };
    Digest(Sha256::digest(bytes).into())
}

/// A call's reply in the transcript and its outcome in the ledger.
pub(super) fn terminal(
    records: &mut Vec<Record>,
    run_id: &str,
    batch_id: &str,
    result: ToolResult,
    outcome: CallOutcome,
    now: u64,
) {
    terminal_with_reason(records, run_id, batch_id, result, outcome, None, Some(now));
}

/// `terminal`, with the reason code the outcome records, such as why a held call was closed.
/// A terminal written without a time, such as a synthesized one, has none here.
pub(super) fn terminal_with_reason(
    records: &mut Vec<Record>,
    run_id: &str,
    batch_id: &str,
    result: ToolResult,
    outcome: CallOutcome,
    reason: Option<String>,
    now: Option<u64>,
) {
    let digest = result_digest(&result);
    let tool_call_id = result.tool_call_id.clone();
    let is_error = result.is_error;
    records.push(Record::ToolReply(ToolReply {
        run_id: run_id.into(),
        batch_id: Some(batch_id.into()),
        result,
        finished_at_ms: now,
        tags_v1: None,
        media: Vec::new(),
    }));
    records.push(Record::ToolOutcome(ToolOutcome {
        yielded_by: None,
        display_fact: None,
        activity_watermark_ms: None,
        unsent_intent_key: None,
        run_id: run_id.into(),
        batch_id: batch_id.into(),
        tool_call_id,
        outcome,
        result_digest: digest,
        is_error,
        reason,
        finished_at_ms: now,
        detail: None,
        hooks: None,
        // Minted by the entry-facts writer for a call without a dispatch intent.
        call_key: None,
    }));
}
