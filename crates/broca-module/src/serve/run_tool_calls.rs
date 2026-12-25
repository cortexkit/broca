//! The pages of `run.tool_calls`: which call the next page begins with, and the signed cursor that
//! names it.

use cortexkit_role_llm_runner::errors::{ReplyTooLargeDetail, ReplyTooLargeSubject};
use serde::{Deserialize, Serialize};

use super::ServeError;

/// A continuation resumes at the next call's assistant record, not at the session's newest
/// record. The record numbers (`seq`) are the session store's own, and `lineage_id` names this
/// copy of the session's log: a log deleted and created again gets a new one, so a cursor from
/// the old log is refused.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunToolCallsCursor {
    version: u8,
    run_id: String,
    pub(crate) lineage_id: Option<String>,
    pub(crate) run_start_seq: u64,
    pub(crate) run_end_seq: u64,
    pub(crate) step_seq: u64,
    call_index: usize,
    pub(crate) batch_end_seq: u64,
    ordinal: u64,
    after_batch: Vec<RunToolCallsPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authentication: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct RunToolCallsPosition {
    step_seq: u64,
    call_index: usize,
    batch_end_seq: u64,
    ordinal: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct IndexedRunToolCall {
    pub(crate) call: cortexkit_role_llm_runner::tool_calls::RunToolCall,
    /// The seq of the record holding the assistant message that made the call.
    pub(crate) step_seq: u64,
    /// The call's position among the calls its step's batch lists.
    pub(crate) call_index: usize,
    /// The seq of the record that ended the call's batch, or of the run's last record while the
    /// batch is open.
    pub(crate) batch_end_seq: u64,
    pub(crate) ordinal: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct RunToolCallsPageContext<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) lineage_id: Option<&'a str>,
    pub(crate) run_start_seq: u64,
    pub(crate) run_end_seq: u64,
    pub(crate) seed: Option<&'a RunToolCallsCursor>,
}

#[cfg(test)]
#[path = "../store_tool_calls/page_tests.rs"]
mod tool_calls_tests;

pub(crate) fn run_tool_call_outcome(
    outcome: broca_records::record::DispatchOutcome,
    has_intent: bool,
    reason: Option<&str>,
    is_error: bool,
) -> &'static str {
    use broca_records::record::DispatchOutcome;
    use cortexkit_role_llm_runner::tool_calls::outcomes;

    match outcome {
        DispatchOutcome::Unknown => outcomes::INDETERMINATE,
        DispatchOutcome::MaxSteps | DispatchOutcome::Interrupted => outcomes::NOT_EXECUTED,
        DispatchOutcome::Completed if reason.is_some() || (!has_intent && is_error) => {
            outcomes::REFUSED
        }
        DispatchOutcome::Completed if is_error => outcomes::FAILED,
        DispatchOutcome::Completed => outcomes::SUCCEEDED,
    }
}

pub(crate) fn invalid_tool_call_cursor(message: &str) -> ServeError {
    ServeError::InvalidParams {
        field: cortexkit_role_llm_runner::tool_calls::AFTER_FIELD.into(),
        message: message.into(),
    }
}

/// Sign a cursor so callers can resume only from positions broca actually returned.
fn run_tool_calls_cursor_authentication(cursor: &RunToolCallsCursor) -> Result<String, ServeError> {
    use sha2::{Digest, Sha256};

    static KEY: std::sync::OnceLock<Result<[u8; 32], String>> = std::sync::OnceLock::new();
    let key = KEY.get_or_init(|| {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).map_err(|error| error.to_string())?;
        Ok(key)
    });
    let key = key.as_ref().map_err(|error| {
        ServeError::Open(
            format!("could not initialize run.tool_calls cursor authentication: {error}"),
            Some(broca_protocol::ErrorClass::Transient),
        )
    })?;
    let mut unsigned = cursor.clone();
    unsigned.authentication = None;
    let payload = serde_json::to_vec(&unsigned).map_err(|error| {
        ServeError::Open(format!("encode run.tool_calls cursor: {error}"), None)
    })?;

    let mut padded_key = [0u8; 64];
    padded_key[..key.len()].copy_from_slice(key);
    let mut inner_pad = padded_key;
    for byte in &mut inner_pad {
        *byte ^= 0x36;
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(b"broca run.tool_calls cursor v1\0");
    inner.update(payload);
    let inner_digest = inner.finalize();

    let mut outer_pad = padded_key;
    for byte in &mut outer_pad {
        *byte ^= 0x5c;
    }
    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_digest);
    Ok(format!("{:x}", outer.finalize()))
}

fn run_tool_calls_cursor_is_authentic(cursor: &RunToolCallsCursor) -> Result<bool, ServeError> {
    let Some(provided) = cursor.authentication.as_deref() else {
        return Ok(false);
    };
    let expected = run_tool_calls_cursor_authentication(cursor)?;
    let mut difference = 0u8;
    for (left, right) in provided.as_bytes().iter().zip(expected.as_bytes()) {
        difference |= left ^ right;
    }
    Ok(provided.len() == expected.len() && difference == 0)
}

fn indexed_run_tool_call_position(entry: &IndexedRunToolCall) -> RunToolCallsPosition {
    RunToolCallsPosition {
        step_seq: entry.step_seq,
        call_index: entry.call_index,
        batch_end_seq: entry.batch_end_seq,
        ordinal: entry.ordinal,
    }
}

fn run_tool_calls_cursor_token(
    position: &RunToolCallsPosition,
    after_batch: &[RunToolCallsPosition],
    run_id: &str,
    lineage_id: Option<&str>,
    run_start_seq: u64,
    run_end_seq: u64,
) -> Result<String, ServeError> {
    #[cfg(test)]
    tool_calls_tests::TOKENS.set(tool_calls_tests::TOKENS.get() + 1);
    let mut cursor = RunToolCallsCursor {
        version: 1,
        run_id: run_id.to_owned(),
        lineage_id: lineage_id.map(str::to_owned),
        run_start_seq,
        run_end_seq,
        step_seq: position.step_seq,
        call_index: position.call_index,
        batch_end_seq: position.batch_end_seq,
        ordinal: position.ordinal,
        after_batch: after_batch.to_vec(),
        authentication: None,
    };
    cursor.authentication = Some(run_tool_calls_cursor_authentication(&cursor)?);
    serde_json::to_string(&cursor)
        .map_err(|error| ServeError::Open(format!("encode run.tool_calls cursor: {error}"), None))
}

fn next_run_tool_calls_cursor(
    entries: &[IndexedRunToolCall],
    index: usize,
    after_batch: &[RunToolCallsPosition],
    context: &RunToolCallsPageContext<'_>,
) -> Result<Option<String>, ServeError> {
    if let Some(entry) = entries.get(index) {
        let position = indexed_run_tool_call_position(entry);
        return run_tool_calls_cursor_token(
            &position,
            after_batch,
            context.run_id,
            context.lineage_id,
            context.run_start_seq,
            context.run_end_seq,
        )
        .map(Some);
    }
    let Some(cursor) = context.seed else {
        return Ok(None);
    };
    let Some((position, after_batch)) = cursor.after_batch.split_first() else {
        return Ok(None);
    };
    run_tool_calls_cursor_token(
        position,
        after_batch,
        context.run_id,
        context.lineage_id,
        context.run_start_seq,
        context.run_end_seq,
    )
    .map(Some)
}

/// The most calls a `run.tool_calls` page of `request` holds.
pub(crate) fn tool_calls_limit(
    request: &cortexkit_role_llm_runner::tool_calls::ToolCallsRequest,
) -> usize {
    request
        .limit
        .unwrap_or(broca_core::SESSION_READ_DEFAULT_LIMIT)
        .min(broca_core::SESSION_READ_MAX_LIMIT) as usize
}

/// The cursor `token` names, refused unless it is one this process returned for the run
/// `run_id`.
pub(crate) fn checked_tool_calls_cursor(
    token: &str,
    run_id: &str,
) -> Result<RunToolCallsCursor, ServeError> {
    let cursor: RunToolCallsCursor = serde_json::from_str(token).map_err(|_| {
        invalid_tool_call_cursor("run.tool_calls.after is not a cursor returned for this run")
    })?;
    if cursor.version != 1
        || cursor.run_id != run_id
        || cursor.run_start_seq == 0
        || cursor.run_end_seq < cursor.step_seq
        || cursor.batch_end_seq < cursor.step_seq
        || cursor.batch_end_seq > cursor.run_end_seq
        || cursor.step_seq <= cursor.run_start_seq
    {
        return Err(invalid_tool_call_cursor(
            "run.tool_calls.after is not a cursor returned for this run",
        ));
    }
    if !run_tool_calls_cursor_is_authentic(&cursor)? {
        return Err(invalid_tool_call_cursor(
            "run.tool_calls.after was not returned for this run",
        ));
    }
    Ok(cursor)
}

/// The `run.tool_calls` page of the run's calls `entries`: from the call the context's cursor
/// names when it has one, else from the run's first call, at most `limit` calls and the page
/// byte target, with the cursor of the next call when more follow.
pub(crate) fn run_tool_calls_answer(
    mut entries: Vec<IndexedRunToolCall>,
    limit: usize,
    context: &RunToolCallsPageContext<'_>,
) -> Result<cortexkit_role_llm_runner::tool_calls::ToolCallsPage, ServeError> {
    use broca_protocol::serialized_json_bytes;
    use cortexkit_role_llm_runner::tool_calls::ToolCallsPage;

    // The first call of each batch, in order. A cursor names the ones after its own batch, which
    // are the end of this list, so no call needs a list of its own.
    let mut firsts: Vec<RunToolCallsPosition> = Vec::new();
    if let Some(cursor) = context.seed {
        let Some(index) = entries.iter().position(|entry| {
            entry.step_seq == cursor.step_seq && entry.call_index == cursor.call_index
        }) else {
            return Err(invalid_tool_call_cursor(
                "run.tool_calls.after does not name a call in this run",
            ));
        };
        entries.drain(..index);
    } else {
        for entry in &entries {
            if firsts
                .last()
                .is_none_or(|position| position.step_seq != entry.step_seq)
            {
                firsts.push(indexed_run_tool_call_position(entry));
            }
        }
    }
    let next_cursor = |index: usize| {
        let after_batch = match (context.seed, entries.get(index)) {
            // A page that goes on from a cursor lists calls of the cursor's batch alone.
            (Some(cursor), _) => &cursor.after_batch[..],
            (None, Some(entry)) => {
                &firsts[firsts.partition_point(|first| first.step_seq <= entry.step_seq)..]
            }
            (None, None) => &[],
        };
        next_run_tool_calls_cursor(&entries, index, after_batch, context)
    };

    let run_id = context.run_id.to_owned();
    let max_bytes = broca_wire::role::READ_DEFAULT_MAX_BYTES;
    let empty_bytes = serialized_json_bytes(&ToolCallsPage::new(run_id.clone(), Vec::new()));
    let next_bytes = |index: usize| -> Result<u64, ServeError> {
        Ok(next_cursor(index)?.map_or(0, |next| {
            let page = ToolCallsPage::new(run_id.clone(), Vec::new()).with_next(next);
            serialized_json_bytes(&page) - empty_bytes
        }))
    };
    // A long run's cursor is long, so its size is worked out only for a page that may be too
    // large. No cursor is longer than the first call's, which names the most batches, but for the
    // digits of its own position's four numbers.
    let longest_next = if entries.is_empty() {
        0
    } else {
        next_bytes(0)? + 4 * 20
    };
    let mut calls_bytes = 0;
    let mut consumed = 0usize;
    while consumed < entries.len() && consumed < limit {
        let call_bytes = serialized_json_bytes(&entries[consumed].call) + u64::from(consumed > 0);
        let mut encoded_bytes = empty_bytes + calls_bytes + call_bytes;
        if encoded_bytes + longest_next > max_bytes {
            encoded_bytes += next_bytes(consumed + 1)?;
        }
        if consumed > 0 && encoded_bytes > max_bytes {
            break;
        }
        calls_bytes += call_bytes;
        consumed += 1;
        if encoded_bytes > max_bytes {
            break;
        }
    }
    let next = next_cursor(consumed)?;
    entries.truncate(consumed);
    let calls = entries.into_iter().map(|entry| entry.call).collect();
    let mut page = ToolCallsPage::new(run_id.clone(), calls);
    if let Some(next) = next {
        page = page.with_next(next);
    }

    let frame_bytes = broca_wire::serialized_result_frame_bytes(&page);
    if frame_bytes > broca_wire::SUBC_MAX_FRAME_BYTES {
        let call = page
            .calls
            .first()
            .expect("a too-large run.tool_calls page contains a call");
        return Err(ServeError::ReplyTooLarge(ReplyTooLargeDetail::new(
            frame_bytes,
            broca_wire::SUBC_MAX_FRAME_BYTES,
            ReplyTooLargeSubject::ToolCall {
                run_id,
                tool_call_id: call.tool_call_id.clone(),
                call_key: call.call_key.clone(),
            },
        )));
    }
    Ok(page)
}
