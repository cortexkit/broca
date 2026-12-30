use std::collections::{BTreeSet, HashMap, HashSet};

use serde_json::Value;

use super::journal::id;

pub(super) const NOTEBOOK: &str = "experimental_context_notes";

pub(super) struct Selected<'a> {
    pub entry: &'a Value,
    pub index: usize,
    pub summary: bool,
}

impl<'a> Selected<'a> {
    pub fn message(&self) -> &'a Value {
        if self.entry["type"] == "custom_message" {
            self.entry
        } else {
            &self.entry["message"]
        }
    }

    fn role(&self) -> Option<&str> {
        match self.entry["type"].as_str() {
            Some("message") => self.message()["role"].as_str(),
            Some("custom_message") => Some("custom"),
            _ => None,
        }
    }

    fn call_id(&self) -> Option<&'a str> {
        if self.role() == Some("toolResult") {
            self.message()["toolCallId"].as_str()
        } else {
            None
        }
    }
}

pub(super) struct Context<'a> {
    rows: Vec<Selected<'a>>,
    result_ids: HashSet<&'a str>,
}

impl<'a> Context<'a> {
    pub fn rows(&self) -> &[Selected<'a>] {
        &self.rows
    }

    pub fn keeps_call(&self, block: &Value) -> bool {
        block["id"]
            .as_str()
            .is_some_and(|id| self.result_ids.contains(id))
    }
}

fn enabled_custom_type(kind: &Value) -> bool {
    !matches!(
        kind.as_str(),
        Some("prewalk-plan" | "vibe-mode-context" | "plan-mode-context")
    )
}

pub(super) fn select<'a>(path: &[&'a Value]) -> Context<'a> {
    // The `magic-context` extension summarizes history for the model; import keeps the originals.
    let compaction = path.iter().rposition(|row| {
        row["type"] == "compaction"
            && !(row["fromExtension"].as_bool() == Some(true)
                && row["details"]["source"].as_str() == Some("magic-context"))
    });
    let reset = path.iter().rposition(|row| row["type"] == "reset_boundary");
    let mut rows = Vec::new();
    let mut add = |index: usize, summary: bool| {
        if summary || candidate(path, index) {
            rows.push(Selected {
                entry: path[index],
                index,
                summary,
            });
        }
    };
    if let Some(reset) = reset.filter(|_| reset > compaction) {
        for index in reset + 1..path.len() {
            add(index, false);
        }
    } else if let Some(compaction) = compaction {
        add(compaction, true);
        if let Some(first) = path[compaction]["firstKeptEntryId"]
            .as_str()
            .and_then(|keep| {
                path[..compaction]
                    .iter()
                    .position(|row| id(row) == Some(keep))
            })
        {
            for index in first..compaction {
                add(index, false);
            }
        }
        for index in compaction + 1..path.len() {
            add(index, false);
        }
    } else {
        for index in 0..path.len() {
            add(index, false);
        }
    }

    // The builder collects results once, before it drops aborted turns and their results.
    let mut results: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, row) in rows.iter().enumerate() {
        if let Some(call) = row.call_id() {
            results.entry(call).or_default().push(index);
        }
    }
    let mut live: BTreeSet<_> = (0..rows.len()).collect();
    for (index, row) in rows.iter().enumerate() {
        if row.role() != Some("assistant") {
            continue;
        }
        let Some(blocks) = row.message()["content"].as_array() else {
            continue;
        };
        let dangling = blocks.iter().any(|block| {
            block["type"] == "toolCall"
                && !block["id"]
                    .as_str()
                    .is_some_and(|id| results.contains_key(id))
        });
        if dangling
            && blocks.iter().all(|block| {
                block["type"] == "redactedThinking"
                    || (block["type"] == "toolCall"
                        && !block["id"]
                            .as_str()
                            .is_some_and(|id| results.contains_key(id)))
            })
        {
            live.remove(&index);
        }
    }
    for (index, row) in rows.iter().enumerate().rev() {
        if row.role() != Some("assistant")
            || !live.contains(&index)
            || !matches!(
                row.message()["stopReason"].as_str(),
                Some("aborted" | "error")
            )
        {
            continue;
        }
        if live.range(index + 1..).next().is_some_and(|&next| {
            rows[next].role() == Some("custom")
                && rows[next].message()["customType"] == "interrupted-thinking"
        }) {
            continue;
        }
        live.remove(&index);
        if let Some(blocks) = row.message()["content"].as_array() {
            for call in blocks
                .iter()
                .filter(|block| block["type"] == "toolCall")
                .filter_map(|block| block["id"].as_str())
            {
                if let Some(positions) = results.get_mut(call) {
                    while positions.last().is_some_and(|position| *position > index) {
                        if let Some(position) = positions.pop() {
                            live.remove(&position);
                        }
                    }
                }
            }
        }
    }
    // Keep the original result IDs for the dangling-call decision, even if a failed
    // turn consumed a result later in cleanup.
    let result_ids = results.into_keys().collect();
    let rows = rows
        .into_iter()
        .enumerate()
        .filter_map(|(index, row)| live.contains(&index).then_some(row))
        .collect();
    Context { rows, result_ids }
}

fn candidate(path: &[&Value], index: usize) -> bool {
    let row = path[index];
    match row["type"].as_str() {
        Some("message") => {
            let message = &row["message"];
            message["role"] != "assistant"
                || !(truthy(&message["retryRecovery"]) || empty_error(message))
        }
        Some("custom_message") => enabled_custom_type(&row["customType"]),
        Some("branch_summary") => {
            row["summary"].as_str().is_some_and(|text| !text.is_empty())
                && !path.get(index + 1).is_some_and(|next| {
                    next["type"] == "custom_message" && next["customType"] == "rewind-report"
                })
        }
        Some(
            "model_usage"
            | "thinking_level_change"
            | "model_change"
            | "sampling_change"
            | "service_tier_change"
            | "compaction"
            | "reset_boundary"
            | "custom"
            | "label"
            | "title_change"
            | "ttsr_injection"
            | "credential_pin"
            | "session_init"
            | "mode_change",
        ) => false,
        // Keep unfamiliar entries until after the boundary has selected the range to check.
        _ => true,
    }
}

pub(super) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64() != Some(0.0),
        Value::String(value) => !value.is_empty(),
        _ => true,
    }
}

fn nonblank(value: &Value) -> bool {
    value.as_str().is_some_and(|text| !text.trim().is_empty())
}

fn empty_error(message: &Value) -> bool {
    message["stopReason"] == "error"
        && message["content"].as_array().is_some_and(|blocks| {
            !blocks.iter().any(|block| match block["type"].as_str() {
                Some("text") => nonblank(&block["text"]),
                Some("thinking") => {
                    nonblank(&block["thinking"]) || nonblank(&block["thinkingSignature"])
                }
                Some("redactedThinking") => nonblank(&block["data"]),
                Some("fallback") => false,
                _ => true,
            })
        })
}
