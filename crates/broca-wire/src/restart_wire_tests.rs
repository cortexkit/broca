use super::*;

#[test]
fn restart_pause_status_and_invalid_policy_match_goldens() {
    scope_refusal_golden::assert_golden(
        RunStatusResponse::Paused {
            awaits: None,
            model_change: None,
            resume_not_before_ms: None,
            held_calls: Vec::new(),
            auth_selection: None,
            title: None,
            pause_reason: Some(broca_protocol::PauseReason::Restart.into()),
            spend_limit: None,
            usage: None,
            retries_used: 0,
            reason: Some("restart".into()),
            error: None,
            auth: None,
        },
        "run_status.paused_restart.json",
        "772ecd026752bc3e58e27e7ac300abef5408455a4ead4a8cfb7cf591c5bae3f8",
    );
    use sha2::{Digest, Sha256};
    let refusal = include_bytes!("../tests/golden/invalid_params.on_restart.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(refusal)),
        "5ac94e184f148b0fc204e6647ec87c9a2bffbbeff864efd4fef582d17bfc7316"
    );
}

#[test]
fn restart_policy_is_strict_and_defaults_to_interrupt() {
    for value in [
        serde_json::json!("always"),
        serde_json::json!(true),
        serde_json::json!(null),
        serde_json::json!(1),
    ] {
        let params = serde_json::json!({"prompt":"hi", "on_restart":value});
        let error = serde_json::from_value::<SendParams>(params.clone()).unwrap_err();
        assert_eq!(
            failing_field::<SendParams>(&params, &error).as_deref(),
            Some("on_restart")
        );
    }
    let absent: SendParams = serde_json::from_value(serde_json::json!({"prompt":"hi"})).unwrap();
    assert_eq!(
        absent.on_restart.unwrap_or_default(),
        broca_protocol::request::OnRestart::Interrupt
    );
    assert!(send_params_keys().contains(&"on_restart"));
}
