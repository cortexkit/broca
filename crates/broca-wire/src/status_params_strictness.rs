use super::*;

#[test]
fn input_cap_budget_and_nudges_are_closed_and_cap_is_positive() {
    for (budget, field) in [
        (
            serde_json::json!({"max_input_tokens":0}),
            "budget.max_input_tokens",
        ),
        (
            serde_json::json!({"max_input_tokens":1,"extra":true}),
            "budget.extra",
        ),
        (
            serde_json::json!({"nudges":[{"at_tool_calls":1,"text":"stop","extra":true}]}),
            "budget.nudges[0].extra",
        ),
    ] {
        let error =
            serde_json::from_value::<SendParams>(serde_json::json!({"input":[],"budget":budget}))
                .unwrap_err()
                .to_string();
        assert!(error.contains(field), "{error}");
    }
    let send: SendParams =
        serde_json::from_value(serde_json::json!({"input":[],"budget":{"max_input_tokens":1}}))
            .unwrap();
    assert_eq!(send.budget.unwrap().max_input_tokens, Some(1));
}

/// THE COUNTER-ARM: the growing structs must stay lenient, or a rolling upgrade breaks.
///
/// `work_class` landed on SendParams hours ago. A caller built against the current wire,
/// talking to a daemon that predates it, must have the field IGNORED rather than fail the call.
/// This asserts the split is deliberate -- someone applying `deny_unknown_fields` uniformly
/// across this file reddens here and reads why.
#[test]
fn send_params_stay_lenient_so_a_newer_caller_degrades_rather_than_fails() {
    let body = serde_json::json!({
        "prompt": "hi",
        "model": {"provider": "p", "model": "m"},
        "a_field_a_future_broca_adds": 1
    });
    let parsed: SendParams = serde_json::from_value(body)
        .expect("a growing params struct must ignore a field it does not know");
    assert_eq!(parsed.prompt, "hi");
}

/// Lenient on unknown fields, strict on this field's value: the two rules coexist.
#[test]
fn send_params_context_management_is_strict_while_the_struct_stays_lenient() {
    use broca_protocol::request::ContextManagement;
    let send = |value: Option<serde_json::Value>| {
        let mut body = serde_json::json!({
            "prompt": "hi",
            "model": {"provider": "p", "model": "m"},
            "a_field_a_future_broca_adds": 1
        });
        if let Some(value) = value {
            body["context_management"] = value;
        }
        serde_json::from_value::<SendParams>(body)
    };
    assert_eq!(send(None).unwrap().context_management, None);
    assert_eq!(
        send(Some(serde_json::json!(null)))
            .unwrap()
            .context_management,
        None
    );
    assert_eq!(
        send(Some(serde_json::json!("none")))
            .unwrap()
            .context_management,
        Some(ContextManagement::None)
    );
    assert_eq!(
        send(Some(serde_json::json!({"transform": "magic-context"})))
            .unwrap()
            .context_management,
        Some(ContextManagement::Transform("magic-context".into()))
    );
    let error = send(Some(serde_json::json!("summarize")))
        .unwrap_err()
        .to_string();
    assert!(error.contains("context_management must be"), "{error}");
    // An omitted value adds no bytes to what a caller sends.
    let omitted = send(None).unwrap();
    assert!(serde_json::to_value(&omitted)
        .unwrap()
        .get("context_management")
        .is_none());
}
