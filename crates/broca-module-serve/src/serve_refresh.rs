//! The request checks `session.refresh` makes before anything reaches the session.

use broca_module::model_change::RefreshChoice;
use broca_session_store::record::ModelMoment;
use cortexkit_role_llm_runner::{
    capabilities,
    plan_notes::{self, PlanNotesRefreshRequest},
};
use std::collections::BTreeSet;

/// `params` decoded as a `session.refresh` request, or its first `invalid_params` refusal: the
/// field it names, when it names one, and the message. `output_refs_advertised` is whether this
/// runner declares the `output_refs` group. broca declares `plan_notes` and not
/// `refresh_relaunch`, so the request is llm-runner's plan-notes view of the body. Nothing is
/// written for a refused request.
pub(super) fn decode(
    params: &serde_json::Value,
    output_refs_advertised: bool,
) -> Result<(PlanNotesRefreshRequest, RefreshChoice), (Option<String>, String)> {
    decode_with_model_choice(
        params,
        output_refs_advertised,
        broca_module::model_change::changes_model_in_a_run(),
    )
}

fn decode_with_model_choice(
    params: &serde_json::Value,
    output_refs_advertised: bool,
    model_choice_enabled: bool,
) -> Result<(PlanNotesRefreshRequest, RefreshChoice), (Option<String>, String)> {
    if !model_choice_enabled {
        for field in ["model_from", "model_basis"] {
            if params.get(field).is_some() {
                return Err((
                    Some(field.into()),
                    format!("{field} needs the mid_run_model group"),
                ));
            }
        }
    }
    let mut params = params.clone();
    let mut choice = RefreshChoice::default();
    if model_choice_enabled {
        if let Some(params) = params.as_object_mut() {
            let invalid = |field: &str, message: &str| (Some(field.to_owned()), message.to_owned());
            if let Some(from) = params.remove("model_from") {
                choice.from = Some(match from.as_str() {
                    Some("next_step") => ModelMoment::NextStep,
                    Some("next_run") => ModelMoment::NextRun,
                    _ => {
                        return Err(invalid(
                            "model_from",
                            "model_from must be next_step or next_run",
                        ))
                    }
                });
                if params
                    .get("plan")
                    .and_then(|plan| plan.get("model"))
                    .is_none()
                {
                    return Err(invalid("model_from", "model_from requires plan.model"));
                }
            }
            if let Some(basis) = params.remove("model_basis") {
                let basis = basis
                    .as_str()
                    .filter(|basis| !basis.is_empty() && basis.chars().nth(200).is_none());
                match basis {
                    Some(basis) if choice.from == Some(ModelMoment::NextStep) => {
                        choice.basis = Some(basis.into())
                    }
                    _ => {
                        return Err(invalid(
                            "model_basis",
                            "model_basis must be 1 to 200 characters and requires next_step",
                        ))
                    }
                }
            }
        }
    }
    let request: PlanNotesRefreshRequest =
        serde_json::from_value(params.clone()).map_err(|error| {
            (
                broca_wire::failing_field::<PlanNotesRefreshRequest>(&params, &error),
                error.to_string(),
            )
        })?;
    match params_refusal(&request, output_refs_advertised) {
        Some((field, message)) => Err((Some(field.into()), message)),
        None => Ok((request, choice)),
    }
}

/// The `invalid_params` refusal of a `session.refresh_policy` asking for `policy`, as the field
/// it names and the message, or `None` for a policy this runner serves. broca declares
/// `plan_notes`, so `notes_until_rebuild` is served beside the rungs.
pub(super) fn policy_refusal(policy: &str) -> Option<(&'static str, String)> {
    plan_notes::check_policy(policy, &[capabilities::PLAN_NOTES])
        .err()
        .map(|field| {
            let rungs = cortexkit_role_llm_runner::rungs::ALL.join(", ");
            let notes = plan_notes::NOTES_UNTIL_REBUILD;
            (field, format!("policy must be one of {rungs}, or {notes}"))
        })
}

/// The first refusal a decoded `request` earns, as the field it names and the message, or
/// `None` when the request may go to the session.
fn params_refusal(
    request: &PlanNotesRefreshRequest,
    output_refs_advertised: bool,
) -> Option<(&'static str, String)> {
    if request.required.is_some() {
        return Some((
            "required",
            "required needs the refresh_relaunch group".into(),
        ));
    }
    if let Some(refusal) = policy_refusal(&request.policy) {
        return Some(refusal);
    }
    // Whether a note is required depends on the fetched system text, which the session checks
    // where it writes; its policy and size don't.
    if let Some(note) = &request.system_note {
        if request.policy != plan_notes::NOTES_UNTIL_REBUILD {
            return Some((
                "system_note",
                format!(
                    "system_note needs policy {}",
                    plan_notes::NOTES_UNTIL_REBUILD
                ),
            ));
        }
        if note.len() > plan_notes::SYSTEM_NOTE_MAX {
            return Some((
                "system_note",
                format!("system_note is over {} bytes", plan_notes::SYSTEM_NOTE_MAX),
            ));
        }
    }
    // broca declares `tool_versions` (`broca_wire::role`), so `refetch` is served once its list
    // names the plan's own providers.
    if let Some(refetch) = &request.refetch {
        if let Err(message) = check_refetch_providers(&request.plan, refetch) {
            return Some(("refetch", message));
        }
    }
    if let Err(field) = cortexkit_role_llm_runner::output_refs::check_plan(
        &serde_json::Value::Object(request.plan.clone()),
        output_refs_advertised,
    ) {
        return Some((
            field,
            "a plan item carries output_refs on a runner without the group".into(),
        ));
    }
    None
}

/// `refetch` must name at least one provider, each once, and each a provider of one of the
/// plan's tool or system-text items: those are the catalogs a refresh reads.
fn check_refetch_providers(
    plan: &serde_json::Map<String, serde_json::Value>,
    refetch: &[String],
) -> Result<(), String> {
    if refetch.is_empty() {
        return Err("refetch names no provider".into());
    }
    let read: BTreeSet<&str> = ["tool_items", "system_text_items"]
        .into_iter()
        .filter_map(|items| plan.get(items).and_then(serde_json::Value::as_array))
        .flatten()
        .filter_map(|item| item.get("provider").and_then(serde_json::Value::as_str))
        .collect();
    let mut named = BTreeSet::new();
    for provider in refetch {
        if !named.insert(provider.as_str()) {
            return Err(format!("refetch names {provider} twice"));
        }
        if !read.contains(provider.as_str()) {
            return Err(format!(
                "refetch names {provider}, which no tool or system-text item of the plan names"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::params_refusal;
    use cortexkit_role_llm_runner::plan_notes::PlanNotesRefreshRequest;
    use serde_json::json;

    #[test]
    fn model_choice_wire_members_are_strict_and_off_by_default() {
        use super::{decode_with_model_choice, ModelMoment};
        let body = json!({
            "plan": {"model": {"provider": "stub", "model": "new"}},
            "policy": "immediately", "generation": 1,
        });
        let with = |key: &str, value| {
            let mut out = body.clone();
            out[key] = value;
            out
        };
        let next = with("model_from", json!("next_step"));
        let decode = |body: &serde_json::Value| decode_with_model_choice(body, false, true);
        let field = |body: &serde_json::Value| decode(body).expect_err("invalid params").0.unwrap();
        for params in [&next, &with("model_basis", json!("opaque"))] {
            let refusal = decode_with_model_choice(params, false, false).unwrap_err();
            let field = if params.get("model_from").is_some() {
                "model_from"
            } else {
                "model_basis"
            };
            assert_eq!(refusal.0.as_deref(), Some(field));
        }
        assert_eq!(decode(&next).unwrap().1.from, Some(ModelMoment::NextStep));
        for from in [json!(null), json!(false), json!("soon")] {
            assert_eq!(field(&with("model_from", from)), "model_from");
        }
        let mut no_model = next.clone();
        no_model["plan"] = json!({});
        assert_eq!(field(&no_model), "model_from");
        assert_eq!(field(&with("model_basis", json!("opaque"))), "model_basis");
        for basis in [json!(null), json!(0), json!(""), json!("é".repeat(201))] {
            let mut invalid = next.clone();
            invalid["model_basis"] = basis;
            assert_eq!(field(&invalid), "model_basis");
        }
        let mut valid = next;
        valid["model_basis"] = json!("é".repeat(200));
        assert_eq!(
            decode(&valid).unwrap().1.basis.as_deref(),
            Some("é".repeat(200).as_str())
        );
    }

    fn request(extra: serde_json::Value) -> PlanNotesRefreshRequest {
        let mut body = json!({
            "plan": {
                "tool_items": [{"provider": "aft"}],
                "system_text_items": [{"provider": "prefrontal"}],
            },
            "policy": "immediately",
            "generation": 1,
        });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(body).unwrap()
    }

    fn refused_field(extra: serde_json::Value) -> Option<&'static str> {
        params_refusal(&request(extra), false).map(|(field, _)| field)
    }

    #[test]
    fn a_plain_refresh_passes() {
        assert_eq!(refused_field(json!({})), None);
    }

    #[test]
    fn refetch_may_name_the_plans_tool_and_system_text_providers() {
        assert_eq!(refused_field(json!({"refetch": ["aft"]})), None);
        assert_eq!(
            refused_field(json!({"refetch": ["prefrontal", "aft"]})),
            None
        );
    }

    #[test]
    fn refetch_is_refused_by_field_when_its_list_is_not_the_plans() {
        for refetch in [
            json!([]),
            json!(["cerebellum"]),
            json!(["aft", "aft"]),
            json!(["aft", "other"]),
        ] {
            assert_eq!(
                refused_field(json!({"refetch": refetch})),
                Some("refetch"),
                "{refetch}"
            );
        }
    }

    /// broca declares `plan_notes`: its policy is accepted, and a system note only with it and
    /// within llm-runner's size. `required` belongs to `refresh_relaunch`, which broca doesn't
    /// declare.
    #[test]
    fn notes_until_rebuild_and_its_system_note_pass_and_misuse_is_refused_by_field() {
        assert_eq!(
            refused_field(json!({"policy": "notes_until_rebuild"})),
            None
        );
        assert_eq!(
            refused_field(json!({"policy": "notes_until_rebuild", "system_note": "Be brief."})),
            None
        );
        assert_eq!(
            refused_field(json!({"system_note": "Be brief."})),
            Some("system_note")
        );
        assert_eq!(
            refused_field(json!({
                "policy": "notes_until_rebuild",
                "system_note": "x".repeat(8_193),
            })),
            Some("system_note")
        );
        assert_eq!(refused_field(json!({"required": true})), Some("required"));
    }

    #[test]
    fn an_unknown_policy_is_refused_before_refetch() {
        assert_eq!(
            refused_field(json!({"policy": "whenever", "refetch": ["cerebellum"]})),
            Some("policy")
        );
    }
}
