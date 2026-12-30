//! Recover which numbered parts a model request actually showed, and where
//! their stored payloads live. Output-reference snapshots freeze that payload
//! mapping so later compaction cannot silently retarget an earlier reference.
//! Wire adapters own descriptors; this module owns applied-view visibility.

use cortexkit_compaction_view::render::{self, PlanItem, RenderPlan};
use std::collections::HashMap;

use super::protocol::view::{EditOp, View};
use super::protocol::{notice::Conditions, read::Entry};

/// The numbers the session's next request shows, keyed by `(mid, part id)`. That request
/// renders the newest accepted view when it still passes the boundary check, else the applied
/// view: the same choice `State::apply` makes at the next step boundary. A part the view drops,
/// or one that shows no number, is absent. `plan_version` is the version the run's views plan at.
pub fn next_request(
    state: &super::state::State,
    entries: &[Entry],
    conditions: &Conditions,
    plan_version: super::conditions::ViewPlanVersion,
) -> Result<HashMap<(String, String), u64>, String> {
    let mut numbers = HashMap::new();
    for item in next_render_plan(state, entries, conditions, plan_version, None)?.items {
        let PlanItem::Entry { mid, parts, .. } = item else {
            continue;
        };
        for part in parts {
            if let Some(tag) = part.tag.filter(|_| part.prefix) {
                numbers.insert((mid.clone(), part.id), tag);
            }
        }
    }
    Ok(numbers)
}

/// The view the next request would use with the transcript and conditions currently held.
/// `plan_version` is the version the run's views plan at.
pub fn next_request_view<'a>(
    state: &'a super::state::State,
    entries: &[Entry],
    conditions: &Conditions,
    plan_version: super::conditions::ViewPlanVersion,
    step: Option<u64>,
) -> Option<&'a super::protocol::view::View> {
    let next_boundary = || {
        state
            .latest()
            .filter(|view| {
                super::views::check_boundary(
                    entries,
                    view,
                    &conditions.rules,
                    super::host::view_floor(conditions),
                    plan_version,
                )
                .is_ok()
            })
            .or_else(|| state.applied())
    };
    match step.filter(|step| state.step_is_frozen(*step)) {
        Some(step) => state.view_for_step(step),
        None => next_boundary(),
    }
}

fn next_render_plan(
    state: &super::state::State,
    entries: &[Entry],
    conditions: &Conditions,
    plan_version: super::conditions::ViewPlanVersion,
    step: Option<u64>,
) -> Result<RenderPlan, String> {
    let view = next_request_view(state, entries, conditions, plan_version, step);
    let edits = view.map_or(&[][..], |view| view.edits.as_slice());
    let edits = render::edits_for_transcript(entries, edits);
    render::plan_at(plan_version.transcript(), entries, &edits)
        .expect("a run's view plan version is supported")
        .map_err(|error| format!("next request render plan refused: {error:?}"))
}

/// Whether a request under `view` showed part number `tag` of `entry`, which stands after the
/// view's cut: not when the view leaves the part or its message out, and not when it writes the
/// part's text itself, because such a text has no number before it.
pub fn shows(view: &View, entry: &Entry, tag: u64) -> bool {
    let Some(numbered) = entry.parts.iter().find(|part| part.tag == Some(tag)) else {
        return false;
    };
    !view.edits.iter().any(|edit| match &edit.op {
        EditOp::Drop { mid, part } => {
            *mid == entry.mid && part.as_ref().is_none_or(|part| *part == numbered.id)
        }
        EditOp::Replace {
            mid, part, field, ..
        } => {
            *mid == entry.mid && *part == numbered.id && matches!(field.as_str(), "text" | "output")
        }
        _ => false,
    })
}

/// The number `numbers` holds for a template `part_tag` reference. `part` is either the part id
/// `session.entries` serves or the part key `<mid>#<id>` `session.read` serves; a key naming
/// another message matches nothing.
pub fn lookup(numbers: &HashMap<(String, String), u64>, mid: &str, part: &str) -> Option<u64> {
    let id = match part.split_once('#') {
        Some((key_mid, id)) if key_mid == mid => id,
        Some(_) => return None,
        None => part,
    };
    numbers.get(&(mid.to_owned(), id.to_owned())).copied()
}

#[cfg(test)]
mod tests {
    use cortexkit_role_compaction::part::{Part, PartBody};
    use cortexkit_role_compaction::read::Role;
    use serde_json::{json, Value};

    use super::*;

    /// A message with a text and two calls, whose parts have the numbers `first` to `first + 2`.
    fn message(ordinal: u64, mid: &str, first: u64) -> Entry {
        let part = |at: u64, body: Value| {
            let body: PartBody = serde_json::from_value(body).unwrap();
            Part::new(at.to_string(), body).with_tag(first + at)
        };
        let call = |at: u64| {
            let body = json!({"kind": "tool", "call_id": format!("{mid}/{at}"), "name": "read",
                "input": {"path": "a"}, "status": "completed", "output": "file contents", "output_bytes": 13});
            part(at, body)
        };
        let words = part(0, json!({"kind": "text", "text": "I look."}));
        Entry::new(
            ordinal,
            mid,
            Role::Assistant,
            0,
            vec![words, call(1), call(2)],
        )
    }

    /// The numbers of a message that a request shows are those that the renderer writes under the
    /// same view. An edit takes a number away only from the part it names, and only when it leaves
    /// that part out or writes its text.
    #[test]
    fn a_view_hides_the_numbers_of_what_it_leaves_out_or_rewrites() {
        let transcript = [message(1, "one", 4), message(2, "two", 7)];
        let replaced = |mid: &str, at: usize, field: &str, value: Value| {
            let entry = transcript.iter().find(|entry| entry.mid == mid).unwrap();
            json!({"op": "replace", "mid": mid, "part": at.to_string(), "field": field,
                "value": value, "expect": entry.parts[at].digest})
        };
        let cases = [
            ("no edit", None, vec![4, 5, 6]),
            (
                "the message",
                Some(json!({"op": "drop", "mid": "one"})),
                vec![],
            ),
            (
                "one part",
                Some(json!({"op": "drop", "mid": "one", "part": "1"})),
                vec![4, 6],
            ),
            (
                "the same part of another message",
                Some(json!({"op": "drop", "mid": "two", "part": "1"})),
                vec![4, 5, 6],
            ),
            (
                "a text",
                Some(replaced("one", 0, "text", json!("short"))),
                vec![5, 6],
            ),
            (
                "an output",
                Some(replaced("one", 1, "output", json!("short"))),
                vec![4, 6],
            ),
            (
                "an output of another message",
                Some(replaced("two", 1, "output", json!("short"))),
                vec![4, 5, 6],
            ),
            (
                "what a call was asked",
                Some(replaced("one", 1, "input.path", json!("b"))),
                vec![4, 5, 6],
            ),
        ];
        for (what, edit, expected) in cases {
            let edits = edit.into_iter().map(|mut edit| {
                edit["since"] = json!(1);
                serde_json::from_value(edit).unwrap()
            });
            let view = View::seal(1, edits.collect());
            let shown: Vec<u64> = (4..=9)
                .filter(|tag| shows(&view, &transcript[0], *tag))
                .collect();
            assert_eq!(shown, expected, "{what}");
            let plan = render::plan(&transcript, &view.edits).unwrap();
            let rendered = plan.items.iter().filter_map(|item| match item {
                PlanItem::Entry { mid, parts, .. } if mid == "one" => Some(parts),
                _ => None,
            });
            let rendered = rendered.flatten().filter(|part| part.prefix);
            let rendered: Vec<u64> = rendered.filter_map(|part| part.tag).collect();
            assert_eq!(shown, rendered, "{what}, as it is rendered");
        }
    }
}
