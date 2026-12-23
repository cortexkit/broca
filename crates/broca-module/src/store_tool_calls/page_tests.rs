//! A page of a run's tool calls costs what the page holds, not the square of the run's length.

use std::time::Instant;

use cortexkit_role_llm_runner::tool_calls::{RunToolCall, ToolCallsPage};

use super::*;

thread_local! {
    /// How many cursors this thread encoded.
    pub(super) static TOKENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

const LAST: u64 = 1 << 40;

fn context(seed: Option<&RunToolCallsCursor>) -> RunToolCallsPageContext<'_> {
    RunToolCallsPageContext {
        run_id: "run \"quoted\" π",
        lineage_id: Some("0123456789abcdef"),
        run_start_seq: 1,
        run_end_seq: LAST,
        seed,
    }
}

/// The calls of batches of `sizes` calls each, every call with arguments of about `bytes` bytes.
fn calls(sizes: impl IntoIterator<Item = usize>, bytes: usize) -> Vec<IndexedRunToolCall> {
    let mut entries = Vec::new();
    for (batch, size) in sizes.into_iter().enumerate() {
        let step_seq = 10 + 9 * batch as u64;
        for call_index in 0..size {
            let args = serde_json::json!({"command": "\"x\n".repeat(bytes / 3)});
            let id = format!("call-{batch}-{call_index}");
            let mut call = RunToolCall::new(id, "shell".to_owned(), args, "succeeded", 7);
            call.call_key = Some(format!("key-{batch}-{call_index}"));
            entries.push(IndexedRunToolCall {
                call,
                step_seq,
                call_index,
                batch_end_seq: step_seq + 6,
                ordinal: 2 * batch as u64,
            });
        }
    }
    entries
}

/// A page as it was built before: a list of the later batches for every call, and the whole page
/// encoded again for each call added to it.
fn answer_before(
    entries: &[IndexedRunToolCall],
    limit: usize,
    context: &RunToolCallsPageContext<'_>,
) -> Result<cortexkit_role_llm_runner::tool_calls::ToolCallsPage, ServeError> {
    let mut entries: Vec<_> = entries
        .iter()
        .map(|entry| (entry.clone(), Vec::new()))
        .collect();
    if let Some(cursor) = context.seed {
        let Some(index) = entries.iter().position(|(entry, _)| {
            entry.step_seq == cursor.step_seq && entry.call_index == cursor.call_index
        }) else {
            return Err(invalid_tool_call_cursor(
                "run.tool_calls.after does not name a call in this run",
            ));
        };
        entries.drain(..index);
        for (_, after_batch) in &mut entries {
            *after_batch = cursor.after_batch.clone();
        }
    } else {
        let mut future_batches = Vec::new();
        for (entry, _) in &entries {
            if future_batches
                .last()
                .is_none_or(|position: &RunToolCallsPosition| position.step_seq != entry.step_seq)
            {
                future_batches.push(indexed_run_tool_call_position(entry));
            }
        }
        for (entry, after_batch) in &mut entries {
            *after_batch = future_batches
                .iter()
                .filter(|position| position.step_seq > entry.step_seq)
                .cloned()
                .collect();
        }
    }

    let calls: Vec<_> = entries.iter().map(|(entry, _)| entry.clone()).collect();
    let next_cursor = |index: usize| {
        let after_batch = entries.get(index).map_or(&[][..], |(_, after)| &after[..]);
        next_run_tool_calls_cursor(&calls, index, after_batch, context)
    };
    let run_id = context.run_id.to_owned();
    let max_bytes = broca_wire::role::READ_DEFAULT_MAX_BYTES;
    let mut page_calls = Vec::new();
    let mut consumed = 0usize;
    while consumed < entries.len() && page_calls.len() < limit {
        let (entry, _) = &entries[consumed];
        let mut candidate_calls = page_calls.clone();
        candidate_calls.push(entry.call.clone());
        let mut candidate = ToolCallsPage::new(run_id.clone(), candidate_calls);
        if let Some(next) = next_cursor(consumed + 1)? {
            candidate = candidate.with_next(next);
        }
        let encoded_bytes = serde_json::to_vec(&candidate)
            .map_err(|error| ServeError::Open(error.to_string(), None))?
            .len() as u64;
        if !page_calls.is_empty() && encoded_bytes > max_bytes {
            break;
        }
        page_calls.push(entry.call.clone());
        consumed += 1;
        if encoded_bytes > max_bytes {
            break;
        }
    }
    let mut page = ToolCallsPage::new(run_id.clone(), page_calls);
    if let Some(next) = next_cursor(consumed)? {
        page = page.with_next(next);
    }
    Ok(page)
}

/// Over generated runs, page after page from first to last: every page and every cursor is the one
/// the earlier way gave, whether the page ends at its limit, at its size or with the run.
#[test]
fn every_page_and_cursor_is_unchanged() {
    let mut state = 11u64;
    let mut below = |end: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % end
    };
    let (mut pages, mut cut_by_size) = (0, 0);
    for run in 0..120 {
        // One run in eight has calls so large that a page ends at its size.
        let large = run % 8 == 0;
        let (batches, bytes, limit) = if large {
            (12, [200_000, 700_000][below(2)], 100)
        } else {
            (30, [3, 300][below(2)], [1, 2, 7, 100][below(4)])
        };
        let sizes: Vec<_> = (0..below(batches)).map(|_| 1 + below(4)).collect();
        let all = calls(sizes, bytes);
        let mut cursor: Option<RunToolCallsCursor> = None;
        loop {
            // A page after the first reads the records of its cursor's batch alone.
            let entries: Vec<_> = match &cursor {
                Some(cursor) => all
                    .iter()
                    .filter(|entry| entry.step_seq == cursor.step_seq)
                    .cloned()
                    .collect(),
                None => all.clone(),
            };
            let context = context(cursor.as_ref());
            let before: ToolCallsPage = answer_before(&entries, limit, &context).unwrap();
            let page = match run_tool_calls_answer(entries.clone(), limit, &context) {
                Ok(page) => page,
                Err(ServeError::ReplyTooLarge(_)) => {
                    assert!(
                        broca_wire::serialized_result_frame_bytes(&before)
                            > broca_wire::SUBC_MAX_FRAME_BYTES
                    );
                    break;
                }
                Err(error) => panic!("{error:?}"),
            };
            assert_eq!(
                serde_json::to_string(&page).unwrap(),
                serde_json::to_string(&before).unwrap()
            );
            pages += 1;
            cut_by_size += usize::from(page.calls.len() < limit.min(entries.len()));
            let Some(next) = &page.next else {
                break;
            };
            cursor = Some(checked_tool_calls_cursor(next, context.run_id).unwrap());
        }
    }
    assert!(pages > 300 && cut_by_size > 20, "{pages} {cut_by_size}");
}

/// The page's own cursor, and one more to know that no cursor makes the page too large.
#[test]
fn a_page_of_a_long_run_encodes_two_cursors() {
    for batches in [10, 1_000, 5_000] {
        let entries = calls(std::iter::repeat_n(2, batches), 30);
        TOKENS.set(0);
        let page = run_tool_calls_answer(entries, 100, &context(None)).unwrap();
        assert_eq!(page.calls.len(), 100.min(2 * batches));
        assert!(TOKENS.get() <= 2, "{} cursors", TOKENS.get());
    }
}

/// What the first page of a run's calls costs as the run grows. The earlier way is measured only
/// where its lists still fit in memory. Run it built optimized. The test-only features of the
/// dependencies refuse a build without debug assertions:
///
/// ```text
/// CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo nextest run --cargo-profile release \
///     -p broca-module --lib --run-ignored only \
///     -E 'test(tool_calls_page_cost)' --no-capture
/// ```
#[test]
#[ignore = "a measurement: run it built optimized, see its docs"]
fn tool_calls_page_cost() {
    println!("messages in the run | before | after");
    for messages in [1_000, 10_000, 100_000, 500_000] {
        let entries = calls(std::iter::repeat_n(1, messages / 2), 90);
        let before = (messages <= 10_000).then(|| {
            let began = Instant::now();
            answer_before(&entries, 100, &context(None)).unwrap();
            began.elapsed()
        });
        let began = Instant::now();
        let page = run_tool_calls_answer(entries, 100, &context(None));
        let after = began.elapsed();
        println!(
            "{messages} | {before:?} | {after:?}, served {}",
            page.is_ok()
        );
    }
}
