//! The `reasoning_mode` member of `session.send` (llm-runner 0.10.23, §9.3.7): a run that
//! reasons against a time budget instead of at an effort level.
//!
//! The mode, its refusal code and its capability group are the contract crate's
//! (`cortexkit_role_llm_runner`); this module re-exports them beside broca's own part of the
//! contract: which `session.send` members broca counts as an effort, and the check of the raw
//! params the serve layer runs before anything is decoded or written.
//!
//! Today one mode exists, `"persistent"`: OpenAI's persistent reasoning for GPT-6.3 Astra. A
//! value broca does not know still decodes (`ReasoningMode::Other`), so a newer caller's mode is
//! refused by name at admission (`reasoning_mode_unsupported`) rather than failing the whole
//! send's decode.

pub use cortexkit_role_llm_runner::send::{ReasoningMode, ReasoningModeProblem};

/// The `session.send` member that names a reasoning mode, and the `detail.field` of an
/// `invalid_params` refusal about it.
pub const FIELD: &str = "reasoning_mode";

/// The `session.send` refusal for a mode the served model and its plane don't offer: the
/// catalog doesn't state `capability.persistent_reasoning: true` for the model, the route
/// (wire family) can't carry the mode, or the mode is one broca doesn't know. Class
/// `permanent`; nothing is recorded.
pub const UNSUPPORTED_CODE: &str = cortexkit_role_llm_runner::errors::REASONING_MODE_UNSUPPORTED;

/// The runner capability group a runner declares in `role.describe` when it admits
/// `reasoning_mode: "persistent"`.
pub const CAPABILITY: &str = cortexkit_role_llm_runner::capabilities::PERSISTENT_REASONING;

/// The `session.send` members that ask for a reasoning effort, which a run in a reasoning mode
/// can't have: the mode replaces the effort. A send naming a mode together with any of them is
/// refused `invalid_params` with `detail.field: "reasoning_mode"`, before anything is recorded.
///
/// `model.variant` is the only effort parameter broca reads. The other spellings are ones
/// callers of other runners and providers use for the same thing; broca otherwise ignores them
/// as unknown keys, so they are refused here rather than silently dropped beside a mode.
pub const EFFORT_PARAMS: [&str; 6] = [
    "model.variant",
    "model.effort",
    "model.reasoning_effort",
    "effort",
    "reasoning_effort",
    "reasoning",
];

/// Why a send naming a reasoning mode is refused `invalid_params` (always naming [`FIELD`]), or
/// `Ok` when it isn't. `params` is the raw `session.send` params: the check runs before they are
/// decoded, so a member broca otherwise ignores is still seen. It refuses what the contract
/// refuses first, whatever the model: a mode that isn't a string, or a mode beside an effort
/// ([`ReasoningModeProblem::WithEffort`]). Whether the model takes the mode, and then whether
/// the send leaves the run no tools, is decided at admission. A send without a mode (absent or
/// null) is never refused here.
pub fn check_send(params: &serde_json::Value) -> Result<(), String> {
    let Some(mode) = params.get(FIELD).filter(|mode| !mode.is_null()) else {
        return Ok(());
    };
    let Some(mode) = mode.as_str() else {
        return Err(format!("{FIELD} must be a string"));
    };
    let model = params.get("model");
    for path in EFFORT_PARAMS {
        let value = match path.strip_prefix("model.") {
            Some(member) => model.and_then(|model| model.get(member)),
            None => params.get(path),
        };
        if value.is_some_and(|value| !value.is_null()) {
            return Err(format!(
                "{FIELD} \"{mode}\" replaces the reasoning effort, so the send can't also set \
                 {path}; remove one of them"
            ));
        }
    }
    Ok(())
}

/// The message of the `invalid_params` refusal for a persistent send that leaves its run no
/// tools, when the model takes the mode ([`ReasoningModeProblem::ToolsDisabled`]).
pub fn tools_disabled_message(mode: &ReasoningMode) -> String {
    format!(
        "{FIELD} \"{}\" runs with its clock tools, so the send can't leave the run no tools \
         (tools: []); omit tools or list the run's tools",
        mode.as_str()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_string_decodes_and_round_trips() {
        for (wire, mode) in [
            ("persistent", ReasoningMode::Persistent),
            ("quantum", ReasoningMode::Other("quantum".into())),
        ] {
            let decoded: ReasoningMode = serde_json::from_value(json!(wire)).unwrap();
            assert_eq!(decoded, mode);
            assert_eq!(serde_json::to_value(&decoded).unwrap(), json!(wire));
        }
        assert!(serde_json::from_value::<ReasoningMode>(json!(1)).is_err());
        assert_eq!(UNSUPPORTED_CODE, "reasoning_mode_unsupported");
        assert_eq!(CAPABILITY, "persistent_reasoning");
    }

    #[test]
    fn a_mode_with_an_effort_is_refused_whatever_the_tools() {
        let base = json!({"prompt": "hi", "reasoning_mode": "persistent",
            "model": {"provider": "openai", "model": "gpt-6.3-astra"}});
        assert_eq!(check_send(&base), Ok(()));
        for path in EFFORT_PARAMS {
            let mut send = base.clone();
            match path.strip_prefix("model.") {
                Some(member) => send["model"][member] = json!("high"),
                None => send[path] = json!("high"),
            }
            let refusal = check_send(&send).unwrap_err();
            assert!(refusal.contains(path), "{path}: {refusal}");
        }
        // No tools is decided at admission, after whether the model takes the mode.
        let mut no_tools = base.clone();
        no_tools["tools"] = json!([]);
        assert_eq!(check_send(&no_tools), Ok(()));
        let mut not_a_string = base.clone();
        not_a_string[FIELD] = json!(true);
        assert!(check_send(&not_a_string).is_err());
    }

    #[test]
    fn a_send_without_a_mode_is_never_refused_here() {
        for send in [
            json!({"model": {"variant": "high"}, "tools": []}),
            json!({"reasoning_mode": null, "model": {"variant": "high"}, "tools": []}),
        ] {
            assert_eq!(check_send(&send), Ok(()));
        }
    }
}
