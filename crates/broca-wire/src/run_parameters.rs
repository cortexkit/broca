//! The shared run parameters of `session.send`, checked before the legacy decoder runs.

/// Check the shared run parameters before broca's legacy parameter decoder can lose a
/// nested field name. Legacy stop-condition lists remain accepted beside the role object.
pub fn check_run_parameters(params: &serde_json::Value) -> Result<(), String> {
    if params.get("yield").is_some_and(|value| !value.is_boolean()) {
        return Err("yield".into());
    }
    if let Some(route) = params.get("account_route") {
        serde_json::from_value::<cortexkit_role_llm_runner::send::AccountRoute>(route.clone())
            .map_err(|_| "account_route".to_owned())?;
        if params
            .pointer("/auth/method")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|method| broca_protocol::AuthMethod::from_token(method).is_none())
        {
            return Err("account_route".into());
        }
    }
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    for field in ["stop_when", "generation", "tools", "directives"] {
        if let Some(value) = params.get(field) {
            if field == "stop_when" && value.is_array() || field == "tools" && value.is_null() {
                continue;
            }
            request.runner_params.insert(field.into(), value.clone());
        }
    }
    request.max_steps()?;
    request.max_output_tokens()?;
    request.temperature()?;
    request.no_tools()?;
    request.directives()?;
    Ok(())
}
