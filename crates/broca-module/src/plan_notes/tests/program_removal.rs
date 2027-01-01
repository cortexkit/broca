use super::*;
use broca_core::capability::AddedToolDispatch;
use broca_protocol::session_change::ToolRemoval;
use broca_session_store::record::{PlanNoteTool, PlanNotes};
use serde_json::json;

const MOVED: &str = "Tool \"read\" is now available only inside code programs. \
                     Call it as tools.read from codemode, not directly.";
const PLAIN: &str = "Tool \"read\" is no longer available. Do not call it.";
const AVAILABLE: &str = "Tool \"read\" is now available.";

fn surface(
    offered: &[&str],
    params: serde_json::Value,
    mut fetch: serde_json::Value,
) -> PlanManifest {
    let mut surface = manifest(offered, "old");
    let mut items = vec![json!({"provider":"m", "preset":"s", "params":params})];
    let code = std::sync::Arc::make_mut(&mut surface.tools)
        .iter_mut()
        .find(|tool| tool.name == "codemode");
    let code_fetch = code.map(|tool| {
        tool.module = Some("code-provider".into());
        items.push(json!({"provider":"code-provider"}));
        json!({"provider":"code-provider", "catalog_digest":"code", "tools":[tool]})
    });
    if fetch["catalog_digest"].is_string() {
        fetch["tools"] = json!(surface
            .tools
            .iter()
            .filter(|tool| tool.module.as_deref() == Some("m"))
            .collect::<Vec<_>>());
    }
    surface.plan =
        broca_records::record::OpaqueJson::from_json_text(json!({"tool_items":items}).to_string())
            .unwrap();
    surface.fetches = serde_json::from_value(json!(std::iter::once(fetch)
        .chain(code_fetch)
        .collect::<Vec<_>>()))
    .unwrap();
    surface
}

fn answered() -> serde_json::Value {
    serde_json::json!({"provider":"m", "catalog_digest":"ok", "tools":[]})
}

/// The same answer from a provider that is called in another way.
fn answered_otherwise() -> serde_json::Value {
    let mut fetch = answered();
    fetch["declarations_frozen"] = json!({"call_keepalive": true});
    fetch
}

fn moved_surface() -> PlanManifest {
    surface(
        &["codemode"],
        serde_json::json!({"tools":["read"], "direct":[]}),
        answered(),
    )
}

fn prior_move() -> PlanNotes {
    let mut note = delivered(4, &[(PlanNoteKind::ToolRemoval, MOVED)], &["read"]);
    note.moved_tools = vec!["read".into()];
    note
}

fn waiting(input: &Facts<'_>) -> NotesDelivery {
    match at_start(input) {
        AtStart::Wait(Some(delivery)) => delivery,
        other => panic!("expected a pending delivery, got {other:?}"),
    }
}

fn assert_moved(input: &Facts<'_>) {
    let delivery = waiting(input);
    assert_eq!(delivery.refused_tools, ["read"]);
    assert_eq!(delivery.moved_tools, ["read"]);
    assert_eq!(delivery.notes.len(), 1);
    assert_eq!(delivery.notes[0].text, MOVED);
}

#[test]
fn program_removal_rollback_preserves_the_marker_after_an_unrelated_generation() {
    let current = surface(&["read"], serde_json::json!({}), answered());
    let mut pending = moved_surface();
    let history = [prior_move()];

    let mut input = facts(&current, &pending);
    input.delivered = &history;
    input.generation = 10;
    assert_eq!(at_start(&input), AtStart::Wait(None));

    pending.system_text = "new".into();
    let mut input = facts(&current, &pending);
    input.delivered = &history;
    input.generation = 11;
    let AtStart::Wait(Some(delivery)) = at_start(&input) else {
        panic!("the system note must be delivered");
    };
    assert_eq!(delivery.refused_tools, ["read"]);
    assert_eq!(delivery.moved_tools, ["read"]);
    assert_eq!(delivery.notes.len(), 1);
    assert_eq!(delivery.notes[0].kind, NoteKind::System);
}

#[test]
fn program_removal_positive_answered_empty_direct_is_program_only() {
    let current = surface(&["read", "codemode"], json!({}), answered());
    let pending = moved_surface();
    assert_moved(&Facts {
        delivered: &[prior_move()],
        window_start: 5,
        ..facts(&current, &pending)
    });
}

#[test]
fn program_removal_positive_codemode_first_offered_by_the_new_plan() {
    let current = surface(&["read"], json!({}), answered());
    let pending = moved_surface();
    assert_moved(&Facts {
        delivered: &[prior_move()],
        rendering_anchors: Some(&BTreeSet::new()),
        redelivery_enabled: false,
        ..facts(&current, &pending)
    });
}

#[test]
fn program_removal_positive_inline_origin_has_a_matching_frozen_dispatch() {
    let current = surface(&["codemode"], json!({}), answered());
    let inline = surface(&["read"], json!({}), answered());
    let tool = &inline.tools[0];
    let mut addition = delivered(1, &[(PlanNoteKind::ToolAddition, "")], &[]);
    let note = &mut addition.notes[0];
    note.form = "anthropic_tool_addition".into();
    note.tool = Some(PlanNoteTool {
        name: tool.name.clone(),
        description: tool.description.clone(),
        input_schema: tool.input_schema.text().into(),
    });
    note.tool_dispatch =
        Some(serde_json::to_string(&AddedToolDispatch::from_plan(tool, &inline)).unwrap());
    let pending = moved_surface();
    let history = [addition, prior_move()];
    assert_moved(&Facts {
        delivered: &history,
        window_start: 5,
        ..facts(&current, &pending)
    });
    assert_eq!(
        removal_snapshot(Some(&current), &pending, &history, &[]),
        [origin(true)]
    );
}

fn origin(moved: bool) -> ToolRemoval {
    ToolRemoval {
        name: "read".into(),
        provider: Some("m".into()),
        preset: Some("s".into()),
        moved,
    }
}

#[test]
fn program_removal_negative_cases_make_a_plain_correction() {
    let current = surface(&["read"], json!({}), answered());
    let apply = |current: &PlanManifest, pending: &PlanManifest, case| {
        let delivery = waiting(&Facts {
            delivered: &[prior_move()],
            ..facts(current, pending)
        });
        assert_eq!(delivery.refused_tools, ["read"], "{case}");
        assert!(delivery.moved_tools.is_empty(), "{case}");
        assert_eq!(delivery.notes.len(), 1, "{case}");
        assert_eq!(delivery.notes[0].text, PLAIN, "{case}");
    };
    for (case, offered, params, fetch) in [
        (
            "missing direct",
            &["codemode"][..],
            json!({"tools":["read"]}),
            answered(),
        ),
        (
            "missing name",
            &["codemode"],
            json!({"tools":["reader"], "direct":[]}),
            answered(),
        ),
        (
            "no bare codemode",
            &["some.codemode"],
            json!({"tools":["read"], "direct":[]}),
            answered(),
        ),
        (
            "failed fetch",
            &["codemode"],
            json!({"tools":["read"], "direct":[]}),
            json!({"provider":"m", "absent":"timeout"}),
        ),
    ] {
        apply(&current, &surface(offered, params, fetch), case);
    }
    for (provider, preset, case) in [("m", "t", "new preset"), ("other", "s", "new provider")] {
        let mut pending = moved_surface();
        pending.fetches[0].provider = provider.into();
        pending.plan = broca_records::record::OpaqueJson::from_json_text(
            json!({"tool_items":[
                {"provider":provider,"preset":preset,"params":{"tools":["read"],"direct":[]}}
            ]})
            .to_string(),
        )
        .unwrap();
        apply(&current, &pending, case);
    }
    apply(
        &manifest(&["read"], "old"),
        &moved_surface(),
        "unknown origin",
    );
}

#[test]
fn program_removal_gate_only_plain_correction_reanchors_without_reviving_the_moved_gate() {
    let current = surface(&["read"], json!({}), answered());
    let absent = surface(&["codemode"], json!({"tools":[],"direct":[]}), answered());
    let history = [prior_move()];
    let gate_only = waiting(&Facts {
        delivered: &history,
        turn_system: false,
        ..facts(&current, &absent)
    });
    assert!(gate_only.notes.is_empty());
    assert_eq!(gate_only.refused_tools, ["read"]);
    assert!(gate_only.moved_tools.is_empty());
    let mut correction = delivered(5, &[], &["read"]);
    correction.generation = gate_only.generation;
    correction.refused_tools = gate_only.refused_tools;
    let history = [history[0].clone(), correction];
    let plain = waiting(&Facts {
        delivered: &history,
        window_start: 5,
        ..facts(&current, &absent)
    });
    assert_eq!(plain.refused_tools, ["read"]);
    assert!(plain.moved_tools.is_empty());
    assert_eq!(plain.notes[0].text, PLAIN);
}

#[test]
fn a_program_tool_that_comes_back_unchanged_is_available_again() {
    let direct = surface(&["read"], json!({}), answered());
    let moved = [prior_move()];
    let corrected = [
        prior_move(),
        delivered(6, &[(PlanNoteKind::ToolRemoval, PLAIN)], &["read"]),
    ];
    for (history, turn_system) in [(&moved[..], true), (&corrected[..], true)] {
        let input = Facts {
            delivered: history,
            turn_system,
            ..facts(&direct, &direct)
        };
        let delivery = waiting(&input);
        assert_eq!(texts(&at_start(&input)), [AVAILABLE]);
        assert!(delivery.refused_tools.is_empty() && delivery.moved_tools.is_empty());
        // Without a form for the note, the model can't be told, so the tool stays refused.
        let AtStart::Wait(untold) = at_start(&Facts {
            turn_system: false,
            ..input
        }) else {
            panic!("the change waits");
        };
        assert!(
            untold.is_none_or(
                |delivery| delivery.notes.is_empty() && delivery.refused_tools == ["read"]
            )
        );
    }
}

/// Without a form for the note, the model can't hear that the tool is back. The tool stays refused,
/// but no longer as one that programs still have.
#[test]
fn a_returned_tool_stays_refused_where_the_model_cant_be_told() {
    let direct = surface(&["read"], json!({}), answered());
    let history = [prior_move()];
    let delivery = waiting(&Facts {
        delivered: &history,
        turn_system: false,
        ..facts(&direct, &direct)
    });
    assert!(delivery.notes.is_empty());
    assert_eq!(delivery.refused_tools, ["read"]);
    assert!(delivery.moved_tools.is_empty());
}

/// A view that covers the note takes it from the model, which would then read only that the tool
/// is gone. The note comes again at the next start, and only then.
#[test]
fn a_returned_tools_note_is_repeated_once_a_view_covers_it() {
    let direct = surface(&["read"], json!({}), answered());
    let history = [
        prior_move(),
        delivered(6, &[(PlanNoteKind::ToolRestored, AVAILABLE)], &[]),
    ];
    for (visible, notes) in [(vec![4, 6], &[][..]), (vec![4], &[AVAILABLE][..])] {
        let anchors = visible.into_iter().collect();
        let input = Facts {
            delivered: &history,
            rendering_anchors: Some(&anchors),
            ..facts(&direct, &direct)
        };
        if notes.is_empty() {
            assert_eq!(at_start(&input), AtStart::Wait(None), "{anchors:?}");
        } else {
            let delivery = waiting(&input);
            assert_eq!(texts(&at_start(&input)), notes, "{anchors:?}");
            assert!(delivery.refused_tools.is_empty() && delivery.moved_tools.is_empty());
        }
    }
}

#[test]
fn program_removal_direct_return_repeats_a_hidden_correction_when_the_move_is_visible() {
    let direct = surface(&["read"], json!({}), answered());
    let returning = surface(&["read"], json!({}), answered_otherwise());
    let history = [
        prior_move(),
        delivered(6, &[(PlanNoteKind::ToolRemoval, PLAIN)], &["read"]),
    ];
    for (visible, correction) in [
        (vec![4, 6], false),
        (vec![6], false),
        (vec![], false),
        (vec![4], true),
    ] {
        let anchors = visible.into_iter().collect();
        let input = Facts {
            delivered: &history,
            rendering_anchors: Some(&anchors),
            ..facts(&direct, &returning)
        };
        if correction {
            let delivery = waiting(&input);
            assert_eq!(delivery.refused_tools, ["read"]);
            assert!(delivery.moved_tools.is_empty());
            assert_eq!(delivery.notes.len(), 1);
            assert_eq!(delivery.notes[0].text, PLAIN);
        } else {
            assert_eq!(at_start(&input), AtStart::Wait(None), "{anchors:?}");
        }
    }
}

#[test]
fn program_removal_direct_return_does_not_correct_an_invisible_move_twice() {
    let direct = surface(&["read"], json!({}), answered());
    let returning = surface(&["read"], json!({}), answered_otherwise());
    let history = [prior_move(), delivered(6, &[], &["read"])];
    let input = Facts {
        delivered: &history,
        window_start: 5,
        ..facts(&direct, &returning)
    };
    assert_eq!(at_start(&input), AtStart::Wait(None));
    assert_eq!(
        texts(&at_start(&Facts {
            window_start: 1,
            ..input
        })),
        [PLAIN]
    );
}

#[test]
fn program_removal_full_apply_selects_the_new_surface_not_past_refusal_wording() {
    let current = surface(&["read"], json!({}), answered());
    let pending = moved_surface();
    let plain = delivered(5, &[(PlanNoteKind::ToolRemoval, PLAIN)], &["read"]);
    let restored = delivered(
        6,
        &[(
            PlanNoteKind::ToolRestored,
            "Tool \"read\" is now available.",
        )],
        &[],
    );
    assert_eq!(
        removal_snapshot(Some(&current), &pending, &[prior_move()], &[]),
        [origin(true)]
    );
    assert_eq!(
        removal_snapshot(
            Some(&current),
            &pending,
            &[prior_move(), plain.clone()],
            &[]
        ),
        [origin(true)]
    );
    assert_eq!(
        removal_snapshot(Some(&current), &pending, std::slice::from_ref(&plain), &[]),
        [origin(true)]
    );
    assert_eq!(
        removal_snapshot(
            Some(&current),
            &pending,
            &[prior_move(), restored, plain],
            &[]
        ),
        [origin(true)]
    );
    assert!(removal_snapshot(Some(&current), &current, &[prior_move()], &[]).is_empty());
}
