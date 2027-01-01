use serde_json::json;

use super::*;
use crate::record::tests::one_of_each;
use crate::record::{ModelChange, ModelChangePhase, RunSettings, SessionAdopted, SessionOpening};
use broca_protocol::request::ModelHandle;

fn part(kind: PartKind, digest: u8) -> PartRef {
    PartRef {
        kind,
        digest: Digest([digest; 32]),
    }
}

/// `parts` as a receipt or a run's choices keep a plan manifest.
fn kept(parts: &[PartRef]) -> serde_json::Value {
    json!({"parts": parts, "rest": null})
}

/// Every field of a record that is typed as a reference to a setup part. A new one belongs into
/// `Record::setup_parts` first and then into this list.
#[test]
fn every_typed_reference_to_a_part_is_known() {
    assert_eq!(
        Record::places("PartRef"),
        [
            "SetupStub.parts",
            "RunStart.setup",
            "QueuedSend.setup",
            "SessionRefresh.setup",
            "SessionAdopted.opening.setup",
            "ModelChange.settings.setup",
        ]
    );
}

/// Every field of a record that holds JSON of some other component, which can name a part without
/// its type telling. Two of them do: a queued send's receipt and a run's choices, each with a plan
/// manifest. For a new field, look at what its owner writes there. If that names a part, let
/// `Record::setup_parts` read it, and then add the field here.
#[test]
fn every_field_that_could_hide_a_reference_was_looked_at() {
    let looked_at = [
        "Input.tags_v1",
        "Assistant.tags_v1",
        "ToolReply.tags_v1",
        "ResultAppend.ride.speaks_for",
        "Compaction.body",
        "EntryFacts.marks",
        "EntryFacts.notices.speaks_for",
        "EntryFacts.imported_display",
        "TurnFacts.calls.schema_pin",
        "TurnFacts.calls.tool_route",
        "RunStart.auth_selection",
        "RunStart.run_choices",
        "RunStart.origin",
        "RunStart.principal",
        "RunStart.scope",
        "RunStart.hooks",
        "RunStart.keep_warm",
        "RunStart.on_restart",
        "RunStart.refusal_schedule",
        "RunStart.message_marks",
        "RunStart.render_identity",
        "RunEnd.error",
        "StepEnd.fallback",
        "StepEnd.hooks",
        "Attempt.billing",
        "Attempt.telemetry",
        // The refusal must round-trip as a ProviderError, which has no setup manifest.
        "Attempt.prepaid_refusal.error",
        "ToolIntent.args",
        "ToolIntent.schema_pin",
        "ToolIntent.hooks",
        "ToolIntent.tool_route",
        "ToolOutcome.detail",
        "ToolOutcome.hooks",
        "QueuedSend.request",
        "QueuedSend.receipt",
        "QueuedSend.message_marks",
        "SessionRefresh.manifest",
        "SessionRefresh.selection",
        "StructuredResult.result",
        "Event.body",
        "Pause.error",
        "Pause.account_limit",
        "BudgetFire.tags_v1",
        "Steer.tags_v1",
        "Steer.receipt",
        "Steer.message_marks",
        "Delivery.tags_v1",
        "Retraction.failure",
        "Retraction.ended.reason",
        "SendEnded.reason",
        "DeliveryOrdered.order",
        "DeliveryOrdered.sent_by",
        "View.edits",
        "CeilingDecided.detail",
        "Warmed.billing",
        "Warmed.ratelimit_headers",
        "ConfigRefrozen.render_config",
        "AuthRefrozen.auth_selection",
        "StepRefused.usage_iterations",
        "StepRefused.schedule",
        "RefreshApplied.absent_items",
        "Fork.usage",
        "Fork.base",
        "Fork.detail",
        "Retention.policy",
        "SessionAdopted.opening.principal",
        "SessionAdopted.opening.scope",
        "SessionAdopted.opening.manifest",
        "SessionAdopted.retention_policy",
        "HarnessHeldResult.hooked.hooks",
        // Only a count and an optional reset time and window. None can name a stored part.
        "AccountWait.pool_reset",
        // Request identity, account selection and refusal state carry no setup part names.
        "ModelChange.settings.render_identity",
        "ModelChange.settings.auth_selection",
        "ModelChange.settings.refusal_schedule",
        // Only model config and transport choices are allowed, not the run's hooks manifest.
        "ModelChange.settings.choices",
        // Diagnostic causes, not inputs to the request or routing replay.
        "ModelChange.causes",
        // What the spending and routing owners answered about a key. None names a setup part.
        "KeySearch.limited.limit",
        "KeySearch.grant.auth_selection",
        "KeySearch.outcome.limit",
    ];
    assert_eq!(
        Record::places(<serde_json::Value as crate::codec::Value>::NAME),
        looked_at
    );
}

#[test]
fn a_sending_model_change_keeps_its_ordered_setup_parts() {
    let parts = vec![part(PartKind::RenderConfig, 51), part(PartKind::Tools, 52)];
    let change = Record::ModelChange(Box::new(ModelChange {
        run_id: "r".into(),
        generation: 1,
        phase: ModelChangePhase::Sending,
        step_id: 2,
        attempt: 0,
        at_ms: 10,
        question: None,
        settings: Some(Box::new(RunSettings {
            model: ModelHandle::new("provider", "model"),
            setup: parts.clone(),
            renderer_version: 1,
            render_identity: None,
            context_limit: None,
            service_tier: None,
            auth_selection: None,
            refusal_schedule: None,
            choices: None,
            admission_id: None,
            render_key: Digest([53; 32]),
        })),
        causes: Vec::new(),
    }));
    let stored = Record::decode(change.kind(), &change.encode_body()).unwrap();
    assert_eq!(
        stored.setup_parts(),
        SetupParts::Kept(Cow::Borrowed(&parts))
    );
}

/// Each place a record can name a part at gets its own part, and the record names them all.
#[test]
fn a_record_names_the_parts_at_all_of_its_places() {
    let (first, second) = (part(PartKind::Tools, 1), part(PartKind::RoutedPlan, 2));
    let mut named = Vec::new();
    let adopted = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "adopt".into(),
        plan_identity: "plan".into(),
        last_ordinal: None,
        opening: None,
        retention_policy: None,
        at_ms: None,
        request_plan_digest: None,
    }));
    for mut record in one_of_each().into_iter().chain([adopted]) {
        let expected = match &mut record {
            Record::SetupStub(stub) => {
                stub.parts = vec![first.clone()];
                vec![first.clone()]
            }
            Record::RunStart(start) => {
                start.setup = vec![first.clone()];
                start.run_choices =
                    Some(json!({HOOKS_MANIFEST: kept(std::slice::from_ref(&second))}));
                vec![first.clone(), second.clone()]
            }
            Record::SessionRefresh(refresh) => {
                refresh.setup = vec![first.clone()];
                vec![first.clone()]
            }
            Record::SessionAdopted(adopted) => {
                adopted.opening = Some(SessionOpening {
                    import_generation: None,
                    principal: json!({}),
                    scope: json!({}),
                    setup: vec![first.clone()],
                    manifest: json!({}),
                });
                vec![first.clone()]
            }
            Record::QueuedSend(send) => {
                send.setup = vec![first.clone()];
                send.receipt =
                    Some(json!({"manifest": kept(std::slice::from_ref(&second))}).into());
                let parts = vec![first.clone(), second.clone()];
                assert_eq!(
                    record.setup_parts(),
                    SetupParts::WhileQueued {
                        submission_id: "sub",
                        parts: parts.clone(),
                    }
                );
                parts
            }
            _ => Vec::new(),
        };
        assert_eq!(record.setup_parts().refs(), expected, "{}", record.name());
        if !expected.is_empty() {
            named.push(record.name());
        }
    }
    named.sort_unstable();
    named.dedup();
    assert_eq!(
        named,
        [
            "QueuedSend",
            "RunStart",
            "SessionAdopted",
            "SessionRefresh",
            "SetupStub"
        ]
    );
}

#[test]
fn a_kept_manifest_reads_every_kind_of_part_and_refuses_what_it_cannot_name() {
    for kind in [
        PartKind::Tools,
        PartKind::ProviderAnswer,
        PartKind::SystemText,
        PartKind::Plan,
        PartKind::Declarations,
        PartKind::ResponseFormat,
        PartKind::GlobalSystem,
        PartKind::RenderConfig,
        PartKind::RoutedPlan,
    ] {
        let parts = [part(kind, 171)];
        assert_eq!(ManifestRef::of_kept(&kept(&parts)).unwrap().parts, parts);
    }
    let digest = "ab".repeat(32);
    for unnamed in [
        json!({"kind": "Tools"}),
        json!({"kind": "Tools", "digest": "ab"}),
        json!({"kind": "Tools", "digest": "+b".repeat(32)}),
        json!({"kind": "Tomorrow", "digest": digest}),
        json!({"digest": digest}),
    ] {
        assert!(ManifestRef::of_kept(&json!({"parts": [unnamed]})).is_err());
    }
    assert!(ManifestRef::of_kept(&json!({"rest": {}})).is_err());
}
