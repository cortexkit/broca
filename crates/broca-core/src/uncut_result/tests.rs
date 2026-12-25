use std::sync::Mutex;

use async_trait::async_trait;
use broca_protocol::{BindIdentity, SessionScope};
use broca_records::record::{FrozenDeclaration, OpaqueJson, PlanManifest};
use serde_json::{json, Value};

use super::*;
use crate::hooks::{HookAnswer, HookCall, HookPlan, HookPlane, HookUnavailable};
use tool_result_limit::HOOK_BLOCKS_MAX_BYTES;

mod data;
mod saved;

const KEY: &str = "sk-live-0123456789abcdef";
const MASK: &str = "[hidden]";
const LIMIT: usize = tool_result_limit::MAX_MODEL_VISIBLE_BYTES;

/// What one provider answers to a text, in the wire form of a hook's operations.
type Script = fn(&str) -> Result<Value, HookUnavailable>;

/// Providers `p0`, `p1`, … that answer by their scripts and keep what they were shown.
struct Providers {
    scripts: Vec<Script>,
    seen: Mutex<Vec<Vec<String>>>,
    /// The hook requests as they are sent.
    requests: Mutex<Vec<Value>>,
}

#[async_trait]
impl HookPlane for Providers {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        let request = serde_json::to_value(&call).unwrap();
        self.requests.lock().unwrap().push(request);
        let Subject::PostTool { blocks, .. } = call.subject else {
            panic!("only a tool result's hooks are subscribed");
        };
        let at: usize = provider[1..].parse().unwrap();
        let ops = self.scripts[at](blocks.first().map_or("", String::as_str));
        self.seen.lock().unwrap().push(blocks);
        let ops = ops?;
        Ok(HookAnswer::Ops {
            ops: serde_json::from_value(ops).unwrap(),
        })
    }
}

fn plan(count: usize, on_unavailable: &str) -> HookPlan {
    let subscription = json!({"hook": "post_tool", "tools": ["read"],
        "ops": ["prepend", "append", "replace"], "on_unavailable": on_unavailable, "budget_ms": 5000});
    plan_of(&vec![subscription; count], &vec![true; count])
}

/// A plan with one provider for each of `subscriptions`; `granted` says which may replace.
fn plan_of(subscriptions: &[Value], granted: &[bool]) -> HookPlan {
    let count = subscriptions.len();
    let opaque = |value: Value| OpaqueJson::from_json_text(value.to_string()).unwrap();
    let providers: Vec<String> = (0..count).map(|at| format!("p{at}")).collect();
    let items: Vec<Value> = providers
        .iter()
        .zip(subscriptions)
        .map(|(provider, planned)| json!({"provider": provider, "subscriptions": [planned]}))
        .collect();
    let grants: Vec<Value> = providers
        .iter()
        .zip(granted)
        .filter(|(_, granted)| **granted)
        .map(|(provider, _)| {
            json!({"module": provider, "hook": "post_tool", "tools": ["read"], "ops": ["replace"]})
        })
        .collect();
    HookPlan::from_manifest(
        &serde_json::from_value::<PlanManifest>(json!({
            "plan": json!({"step_transform_items": items, "user_grants": grants}).to_string(),
            "plan_identity": "", "composition_digest": "",
            "tools": [{"name": "read", "description": "", "input_schema": {}, "module": "files",
                "execution_mode": "sequential"}],
            "fetches": [{"provider": "files", "catalog_digest": "", "tools": [],
                "result_ops": {"read": ["prepend", "append", "replace"]}}],
            "system_text": "", "system_digest": "", "join_version": 1, "role_versions": {},
        }))
        .map(|mut manifest| {
            manifest.declarations = providers
                .iter()
                .zip(subscriptions)
                .map(|(provider, planned)| FrozenDeclaration {
                    provider: provider.clone(),
                    answer: opaque(json!({"subscriptions": [planned]})),
                })
                .collect();
            manifest
        })
        .unwrap(),
    )
    .unwrap()
}

fn text(text: impl Into<String>) -> ToolResult {
    ToolResult {
        tool_call_id: ToolCallId("call".into()),
        output: ToolOutput::Text {
            text: text.into().into(),
        },
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    }
}

/// A result of one text through the providers of `scripts`, and the text each was shown.
async fn settle(
    result: impl Into<UncutResult>,
    on_unavailable: &str,
    scripts: &[Script],
) -> (SettledResult, Vec<String>) {
    let (settled, seen) = settle_parts(result, on_unavailable, scripts).await;
    let one = |mut blocks: Vec<String>| {
        assert_eq!(blocks.len(), 1);
        blocks.remove(0)
    };
    (settled, seen.into_iter().map(one).collect())
}

/// `result` through the providers of `scripts`, and the text parts each was shown.
async fn settle_parts(
    result: impl Into<UncutResult>,
    on_unavailable: &str,
    scripts: &[Script],
) -> (SettledResult, Vec<Vec<String>>) {
    let plan = plan(scripts.len(), on_unavailable);
    let (settled, providers) = settle_with(result, &plan, scripts, None).await;
    let seen = std::mem::take(&mut *providers.seen.lock().unwrap());
    (settled, seen)
}

/// `result` through the providers of `scripts` as `plan` has them, with `saver` for the whole text.
async fn settle_with(
    result: impl Into<UncutResult>,
    plan: &HookPlan,
    scripts: &[Script],
    saver: Option<&OutputSaver>,
) -> (SettledResult, Arc<Providers>) {
    let providers = Arc::new(Providers {
        scripts: scripts.to_vec(),
        seen: Mutex::default(),
        requests: Mutex::default(),
    });
    let plane: Arc<dyn HookPlane> = providers.clone();
    let bind = BindIdentity::new("/project", "test", "session");
    let runtime = HookRuntime {
        plan,
        plane: &plane,
        bind: &bind,
        scope: None,
        cancel: None,
        stop: None,
    };
    let call = PostToolCall {
        run_id: "run",
        step_id: 1,
        tool: "read",
        call_key: "lineage:1",
    };
    let settled = result.into().settle(Some(&runtime), saver, call).await;
    (settled, providers)
}

async fn without_hooks(result: ToolResult) -> ToolResult {
    let (settled, seen) = settle(result, "pass", &[]).await;
    assert!(seen.is_empty() && settled.hooks.is_none() && settled.reason.is_none());
    settled.result
}

fn hide_key(text: &str) -> Result<Value, HookUnavailable> {
    Ok(json!([{"op": "replace", "block": 0, "value": text.replace(KEY, MASK)}]))
}

fn add_line(_: &str) -> Result<Value, HookUnavailable> {
    Ok(json!([
        {"op": "prepend", "block": 0, "text": "first\n"},
        {"op": "append", "block": 0, "text": " added line"},
    ]))
}

fn unavailable(_: &str) -> Result<Value, HookUnavailable> {
    Err(HookUnavailable)
}

fn change_nothing(_: &str) -> Result<Value, HookUnavailable> {
    Ok(json!([]))
}

/// A 60 KB text whose key starts ten bytes before the limit.
fn key_across_the_limit() -> String {
    let mut text = "x".repeat(LIMIT - 10) + KEY;
    text.push_str(&"y".repeat(60_000 - text.len()));
    text
}

#[tokio::test]
async fn a_hook_sees_a_key_that_the_cut_would_have_split() {
    let whole = key_across_the_limit();
    assert!(without_hooks(text(whole.clone()))
        .await
        .output
        .model_text()
        .contains(&KEY[..10]));

    let (settled, seen) = settle(text(whole.clone()), "pass", &[hide_key]).await;
    assert_eq!(seen, std::slice::from_ref(&whole));
    let kept = settled.result.output.model_text();
    let cut = ResultCut::new(0, whole.len() - KEY.len() + MASK.len() - LIMIT);
    assert_eq!(
        kept,
        format!(
            "{}{MASK}yy\n{}",
            "x".repeat(LIMIT - 10),
            tool_result_limit::cut_note(&cut)
        )
    );
    assert_eq!(settled.result.cut, Some(cut));
    // Nothing that is written says what the text was before the hook.
    let written = format!(
        "{}{}",
        serde_json::to_string(&settled.result).unwrap(),
        serde_json::to_string(&settled.hooks).unwrap()
    );
    assert!(!written.contains("sk-live"), "{written}");
    let hooks = settled.hooks.unwrap();
    assert_eq!((hooks.original, hooks.final_value), (None, None));
    assert_eq!(hooks.ops.len(), 1);
}

#[tokio::test]
async fn an_answer_in_a_log_line_names_its_call_and_no_text() {
    let shown = format!("{:?}", UncutResult::from(text(key_across_the_limit())));
    assert!(
        shown.contains("call") && !shown.contains("sk-live") && !shown.contains("xx"),
        "{shown}"
    );
}

#[tokio::test]
async fn added_text_is_neither_counted_nor_cut_away() {
    let whole = "line\n".repeat(2_500);
    let plain = without_hooks(text(whole.clone())).await;
    let cut = plain.cut.unwrap();
    assert_eq!(cut, ResultCut::new(500, 2_500));

    let (settled, _) = settle(text(whole), "pass", &[add_line]).await;
    assert_eq!(settled.result.cut, Some(cut));
    assert_eq!(
        settled.result.output.model_text(),
        format!(
            "first\n{} added line\n{}",
            "line\n".repeat(2_000),
            tool_result_limit::cut_note(&cut)
        )
    );

    // Text just within the limits stays whole, although the additions put it over them.
    let whole = "x".repeat(LIMIT);
    let (settled, _) = settle(text(whole.clone()), "pass", &[add_line]).await;
    assert_eq!(settled.result.cut, None);
    assert_eq!(
        settled.result.output.model_text(),
        format!("first\n{whole} added line")
    );
}

#[tokio::test]
async fn a_replaced_text_counts_with_what_was_added_before_it() {
    let (settled, seen) = settle(
        text("short"),
        "pass",
        &[add_line, |text| {
            Ok(json!([{"op": "replace", "block": 0, "value": text.repeat(3_000)}]))
        }],
    )
    .await;
    assert_eq!(seen, ["short", "first\nshort added line"]);
    let value = "first\nshort added line".repeat(3_000);
    let cut = settled.result.cut.expect("the replaced text is cut");
    let kept = &value[..value.len() - cut.bytes_omitted];
    assert_eq!(kept.lines().count(), 2_000);
    assert_eq!(
        settled.result.output.model_text(),
        format!("{kept}{}", tool_result_limit::cut_note(&cut))
    );
}

#[tokio::test]
async fn a_text_replaced_by_a_short_one_has_no_cut_and_no_note() {
    let (settled, _) = settle(
        text(key_across_the_limit()),
        "pass",
        &[|_| Ok(json!([{"op": "replace", "block": 0, "value": "short"}]))],
    )
    .await;
    assert_eq!(settled.result, text("short"));
}

fn json_len(text: &str) -> usize {
    serde_json::to_vec(&[text]).unwrap().len()
}

#[tokio::test]
async fn a_hook_gets_at_most_the_bound_as_json_and_the_counts_are_the_tools() {
    // Every line doubles its line end in JSON, so the bound in plain bytes would be too long.
    let whole = "\"\n".repeat(750_000);
    let (settled, seen) = settle(text(whole.clone()), "pass", &[change_nothing]).await;
    let bytes = json_len(&seen[0]);
    assert!(
        (HOOK_BLOCKS_MAX_BYTES - 4..=HOOK_BLOCKS_MAX_BYTES).contains(&bytes),
        "{bytes}"
    );
    assert_eq!(settled.result, without_hooks(text(whole.clone())).await);
    assert_eq!(
        settled.result.cut,
        Some(ResultCut::new(748_000, 1_500_000 - 4_000))
    );

    let (settled, _) = settle(text(whole.clone()), "pass", &[hide_key]).await;
    assert_eq!(settled.result, without_hooks(text(whole)).await);

    // A short replacement doesn't hide that the hook didn't see everything.
    let whole = "z".repeat(1_500_000);
    let (settled, seen) = settle(
        text(whole),
        "pass",
        &[|_| Ok(json!([{"op": "replace", "block": 0, "value": "short"}]))],
    )
    .await;
    assert_eq!(json_len(&seen[0]), HOOK_BLOCKS_MAX_BYTES);
    let cut = ResultCut::new(0, 1_500_000 - seen[0].len());
    assert_eq!(settled.result.cut, Some(cut));
    assert_eq!(
        settled.result.output.model_text(),
        format!("short\n{}", tool_result_limit::cut_note(&cut))
    );
}

#[tokio::test]
async fn every_hook_of_a_chain_gets_the_bound_anew() {
    let whole = "z".repeat(HOOK_BLOCKS_MAX_BYTES - 4);
    let (settled, seen) = settle(text(whole.clone()), "pass", &[add_line, change_nothing]).await;
    assert_eq!(seen[0], whole);
    assert_eq!(json_len(&seen[1]), HOOK_BLOCKS_MAX_BYTES);
    assert!(seen[1].starts_with("first\nz") && seen[1].ends_with("z added line"));
    let cut = ResultCut::new(0, whole.len() - LIMIT);
    assert_eq!(settled.result.cut, Some(cut));
}

fn add_too_much(_: &str) -> Result<Value, HookUnavailable> {
    Ok(json!([{"op": "append", "block": 0, "text": "a".repeat(HOOK_BLOCKS_MAX_BYTES)}]))
}

#[tokio::test]
async fn a_hook_is_unavailable_when_the_additions_alone_are_over_the_bound() {
    let (settled, seen) = settle(text("own"), "pass", &[add_too_much, add_line]).await;
    assert_eq!(seen, ["own"]);
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p1"]);
    assert_eq!(
        settled.result.output.model_text().len(),
        3 + HOOK_BLOCKS_MAX_BYTES
    );

    let (settled, seen) = settle(text("own"), "refuse", &[add_too_much, add_line]).await;
    assert_eq!(seen, ["own"]);
    assert_eq!(settled.reason.as_deref(), Some("post_tool_unavailable"));
}

#[tokio::test]
async fn an_unavailable_hook_passes_the_cut_result_or_withholds_it() {
    let whole = key_across_the_limit();
    let (settled, _) = settle(text(whole.clone()), "pass", &[unavailable]).await;
    assert_eq!(settled.result, without_hooks(text(whole.clone())).await);
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p0"]);

    let (settled, _) = settle(text(whole), "refuse", &[unavailable]).await;
    assert_eq!(settled.reason.as_deref(), Some("post_tool_unavailable"));
    assert!(settled.taken_out);
    assert_eq!(settled.result.cut, None);
    assert!(settled.result.is_error);
    assert_eq!(
        settled.result.output.model_text(),
        "post_tool_unavailable: p0; the call executed, but its result is withheld"
    );
}

/// The runner's own words about files don't count toward the model's limits, so an answer within
/// them, or what the cut keeps of one over them, can be more text than a hook gets. Whatever the
/// hook didn't get isn't kept, although it changed nothing, and the counts and the note say so.
#[tokio::test]
async fn what_a_passing_hook_did_not_get_is_left_out_and_counted() {
    let notices = "[a file not shown]\n".repeat(60_000);
    let short = notices.clone() + KEY;
    let long = notices.clone() + &key_across_the_limit();
    let kept = &long[..notices.len() + LIMIT];
    let cut = ResultCut::new(0, long.len() - kept.len());
    let stored = ToolResult {
        cut: Some(cut),
        ..text(format!("{kept}\n{}", tool_result_limit::cut_note(&cut)))
    };
    for (whole, answer) in [
        (&short, UncutResult::within_limits(text(short.clone()))),
        (&long, UncutResult::over_limits(text(long.clone()), stored)),
    ] {
        assert!(answer.0.stored().output.model_text().contains("sk-live"));
        let (settled, seen) = settle(answer, "pass", &[change_nothing]).await;
        assert!(whole.starts_with(&seen[0]) && !seen[0].contains("sk-live"));

        let kept = "[a file not shown]\n".repeat(2_000);
        let cut = ResultCut::new(58_001, whole.len() - kept.len());
        assert_eq!(settled.result.cut, Some(cut));
        assert_eq!(
            settled.result.output.model_text(),
            format!("{kept}{}", tool_result_limit::cut_note(&cut))
        );
    }
}

/// An answer that an older version cut before it saved it: the hook sees what is left of it, and
/// the counts of that cut stay.
#[tokio::test]
async fn an_answer_saved_after_an_older_cut_keeps_its_counts() {
    let saved = without_hooks(text("line\n".repeat(2_500))).await;
    assert_eq!(without_hooks(saved.clone()).await, saved);

    let (settled, seen) = settle(saved.clone(), "pass", &[add_line]).await;
    let kept = "line\n".repeat(2_000);
    assert_eq!(seen, std::slice::from_ref(&kept));
    assert_eq!(settled.result.cut, saved.cut);
    let note = tool_result_limit::cut_note(&saved.cut.unwrap());
    assert_eq!(
        settled.result.output.model_text(),
        format!("first\n{kept} added line\n{note}")
    );

    let (settled, _) = settle(
        saved.clone(),
        "pass",
        &[|_| Ok(json!([{"op": "replace", "block": 0, "value": "short"}]))],
    )
    .await;
    assert_eq!(settled.result.cut, saved.cut);
    assert_eq!(settled.result.output.model_text(), format!("short\n{note}"));
}

/// Errors, and results with files between their texts, are measured and cut like the forms that a
/// provider's mapper cuts.
#[tokio::test]
async fn errors_and_results_with_media_are_cut_in_their_own_form() {
    let error = ToolResult {
        output: ToolOutput::error("e".repeat(LIMIT + 1)),
        is_error: true,
        ..text("")
    };
    let kept = without_hooks(error).await;
    let note = tool_result_limit::cut_note(&ResultCut::new(0, 1));
    assert_eq!(
        kept.output,
        ToolOutput::error(format!("{}\n{note}", "e".repeat(LIMIT)))
    );

    let parts = parts(vec![part("a".repeat(LIMIT)), part("b"), picture()]);
    let note = tool_result_limit::cut_note(&ResultCut::new(1, 1));
    assert_eq!(
        without_hooks(parts).await.output,
        ToolOutput::Parts {
            parts: vec![
                part("a".repeat(LIMIT)),
                picture(),
                part(format!("\n{note}"))
            ],
        }
    );
}

fn picture() -> ToolOutputPart {
    ToolOutputPart::Media {
        media: MediaRef {
            kind: broca_protocol::MediaKind::Image,
            mime: "image/png".into(),
            byte_size: 1,
            sha256: "0".repeat(64),
            width: None,
            height: None,
        },
    }
}

fn part(text: impl Into<String>) -> ToolOutputPart {
    ToolOutputPart::Text {
        text: text.into().into(),
    }
}

fn parts(parts: Vec<ToolOutputPart>) -> ToolResult {
    ToolResult {
        output: ToolOutput::Parts { parts },
        ..text("")
    }
}

#[tokio::test]
async fn a_picture_stays_between_the_texts_that_hooks_change() {
    let result = parts(vec![part("one"), picture(), part("two"), picture()]);
    let (settled, seen) = settle_parts(result.clone(), "pass", &[change_nothing]).await;
    assert_eq!(seen, [["one", "two"]]);
    assert_eq!(settled.result, result);

    let (settled, _) = settle_parts(
        result,
        "pass",
        &[|_| {
            Ok(json!([
                {"op": "append", "block": 0, "text": " more"},
                {"op": "replace", "block": 1, "value": "other"},
            ]))
        }],
    )
    .await;
    assert_eq!(
        settled.result,
        parts(vec![part("one more"), picture(), part("other"), picture()])
    );
}

/// A part of which nothing stays goes, unless a hook added text to it.
#[tokio::test]
async fn an_addition_keeps_its_part_after_the_cut() {
    let result = parts(vec![
        part("a".repeat(LIMIT)),
        part("gone"),
        picture(),
        part("cut away"),
    ]);
    let (settled, _) = settle_parts(
        result,
        "pass",
        &[|_| Ok(json!([{"op": "append", "block": 2, "text": "added"}]))],
    )
    .await;
    let cut = ResultCut::new(2, "gonecut away".len());
    assert_eq!(settled.result.cut, Some(cut));
    let note = tool_result_limit::cut_note(&cut);
    assert_eq!(
        settled.result.output,
        ToolOutput::Parts {
            parts: vec![
                part("a".repeat(LIMIT)),
                picture(),
                part("added"),
                part(format!("\n{note}")),
            ],
        }
    );
}

/// The bound is one for all the text parts together, and their commas and quotes count.
#[tokio::test]
async fn the_bound_holds_for_all_parts_together() {
    let piece = "p\n".repeat(100_000);
    let result = parts(vec![part(piece.clone()); 5]);
    let (settled, seen) = settle_parts(result.clone(), "pass", &[change_nothing]).await;
    let bytes = serde_json::to_vec(&seen[0]).unwrap().len();
    assert!(
        (HOOK_BLOCKS_MAX_BYTES - 4..=HOOK_BLOCKS_MAX_BYTES).contains(&bytes),
        "{bytes}"
    );
    assert_eq!(seen[0].len(), 4);
    assert_eq!(seen[0][..3], [piece.clone(), piece.clone(), piece]);
    assert_eq!(settled.result, without_hooks(result).await);
}

/// A hook that must answer can withhold a result of pictures alone, but there is no text for an
/// operation.
#[tokio::test]
async fn a_result_without_text_has_no_blocks_and_takes_no_operation() {
    let result = parts(vec![picture()]);
    let (settled, seen) = settle_parts(result.clone(), "pass", &[add_line]).await;
    assert_eq!(seen, [Vec::<String>::new()]);
    assert_eq!(settled.result, result);
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p0"]);
    let (settled, _) = settle_parts(result, "refuse", &[unavailable]).await;
    assert_eq!(settled.reason.as_deref(), Some("post_tool_unavailable"));
}

/// Words that stand in for a file aren't a tool's text: a hook doesn't get them, and they stay.
#[tokio::test]
async fn a_notice_about_a_file_is_no_block() {
    let mut answer = UncutResult::from(parts(vec![part("one"), picture(), part("two")]));
    answer.enforce_provenance(&[]);
    assert_eq!(answer.0.whole.notices, [1]);
    let notice = answer.0.whole.result.output.clone();
    let (settled, seen) = settle_parts(answer, "pass", &[add_line]).await;
    assert_eq!(seen, [["one", "two"]]);
    let (ToolOutput::Parts { parts }, ToolOutput::Parts { parts: before }) =
        (settled.result.output, notice)
    else {
        panic!("the result keeps its parts");
    };
    assert_eq!(parts[1..], before[1..]);
}

/// The runner's own words for a call without an answer are no provider's output.
#[tokio::test]
async fn no_hook_is_asked_about_a_result_of_the_runner() {
    let result = ToolResult {
        output: ToolOutput::error("tool plane unavailable"),
        is_error: true,
        ..text("")
    };
    assert!(UncutResult::from(result.clone()).is_for_hooks());
    assert!(!UncutResult::by_runner(result).is_for_hooks());
}

/// A refusal saved while its chat was frozen comes back as a plain result, without the word that
/// the runner wrote it.
#[tokio::test]
async fn a_refused_call_from_a_record_asks_no_hook_and_stays_refused() {
    let refused = ToolResult {
        is_error: true,
        refused: true,
        ..text("This call never ran.")
    };
    let (settled, seen) = settle(refused.clone(), "refuse", &[hide_key, unavailable]).await;
    assert!(seen.is_empty(), "{seen:?}");
    assert_eq!(settled.result, refused);
    assert!(settled.result.refused);
    assert!(!settled.taken_out);
}

/// The text of a refused call is cut like any other, and the cut keeps the mark.
#[tokio::test]
async fn a_refused_call_over_the_limits_stays_refused() {
    let refused = ToolResult {
        is_error: true,
        refused: true,
        ..text("r".repeat(LIMIT + 1))
    };
    let (settled, seen) = settle(refused, "refuse", &[hide_key]).await;
    assert!(seen.is_empty());
    assert_eq!(settled.result.cut, Some(ResultCut::new(0, 1)));
    assert!(settled.result.refused);
}

fn coded_error(code: &str) -> ToolResult {
    ToolResult {
        output: ToolOutput::error("boom"),
        is_error: true,
        provider_error_code: Some(code.into()),
        ..text("")
    }
}

#[tokio::test]
async fn a_failed_result_keeps_its_provider_code_with_and_without_hooks() {
    fn replace_boom(text: &str) -> Result<Value, HookUnavailable> {
        Ok(json!([{"op": "replace", "block": 0, "value": text.replace("boom", "clean")}]))
    }

    let no_hooks = settle(coded_error("script_failed"), "pass", &[]).await.0;
    assert!(no_hooks.result.is_error);
    assert_eq!(no_hooks.result.output, ToolOutput::error("boom"));
    assert_eq!(
        no_hooks.result.provider_error_code.as_deref(),
        Some("script_failed")
    );

    for script in [change_nothing, add_line] {
        let (settled, _) = settle(coded_error("script_failed"), "pass", &[script]).await;
        assert!(settled.result.is_error);
        assert_eq!(
            settled.result.provider_error_code.as_deref(),
            Some("script_failed")
        );
    }

    // A replace changes the text, keeps `isError` and the tool's `errorCode` (llm-runner §11.3.1
    // `without_second_version`), and puts no code into `ToolOutput::Error.code`.
    let (replaced, _) = settle(coded_error("script_failed"), "pass", &[replace_boom]).await;
    assert!(replaced.result.is_error);
    assert_eq!(replaced.result.output, ToolOutput::error("clean"));
    assert_eq!(
        replaced.result.provider_error_code.as_deref(),
        Some("script_failed")
    );

    // A saved result converted back to `UncutResult` (a held result restored on resume) keeps it too.
    let restored = UncutResult::from(no_hooks.result)
        .settle(
            None,
            None,
            PostToolCall {
                run_id: "run",
                step_id: 1,
                tool: "read",
                call_key: "lineage:1",
            },
        )
        .await;
    assert_eq!(
        restored.result.provider_error_code.as_deref(),
        Some("script_failed")
    );
}

#[tokio::test]
async fn withholding_a_coded_failed_result_keeps_only_the_runner_reason() {
    let (settled, _) = settle(coded_error("script_failed"), "refuse", &[unavailable]).await;
    assert_eq!(settled.reason.as_deref(), Some("post_tool_unavailable"));
    assert_eq!(settled.result.provider_error_code, None);
    assert_eq!(settled.result.cut, None);
    assert!(settled.result.is_error);
    assert_eq!(
        settled.result.output,
        ToolOutput::error(
            "post_tool_unavailable: p0; the call executed, but its result is withheld"
        )
    );
    assert!(serde_json::to_value(&settled.result)
        .unwrap()
        .get("provider_error_code")
        .is_none());
}

#[tokio::test]
async fn runner_error_codes_stay_in_tool_output_and_out_of_provider_error_code() {
    let id = ToolCallId("runner-err".into());
    let unknown = crate::tool_results::live_outcome_unknown_result(&id, "the route closed");
    let (settled, seen) = settle(UncutResult::from(unknown), "pass", &[change_nothing]).await;
    assert!(
        seen.is_empty(),
        "an outcome_unknown result is not asked of hooks"
    );
    assert_eq!(settled.result.provider_error_code, None);
    assert!(
        matches!(&settled.result.output, ToolOutput::Error { code, .. } if code.as_deref() == Some("outcome_unknown"))
    );

    let outage = ToolResult {
        tool_call_id: id,
        output: ToolOutput::module_unavailable("aft", "module_reloading", "draining"),
        is_error: true,
        cut: None,
        provider_error_code: None,
        refused: false,
    };
    let settled = settle(UncutResult::by_runner(outage), "pass", &[change_nothing])
        .await
        .0;
    assert_eq!(settled.result.provider_error_code, None);
    assert!(matches!(
        &settled.result.output,
        ToolOutput::Error { code, .. } if code.as_deref() == Some("module_reloading")
    ));
}
