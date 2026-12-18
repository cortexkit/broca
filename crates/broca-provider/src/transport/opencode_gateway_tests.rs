use super::*;

const WIRE: &str = "muse-spark-1.3-contributor";
const RETIRED: &str = r#"{"error":{"type":"ModelDeprecated","message":"Model muse-spark-1.3-contributor has been deprecated. Use muse-ember-1.1 instead."}}"#;
const AT: u64 = 1_790_683_200_000;

fn go(model: &str) -> ModelHandle {
    ModelHandle::new("opencode-go", model)
}

fn retired(target: Option<&ModelHandle>, status: u16, body: &str) -> Option<AttemptModelRetired> {
    model_retired(target, Some(WIRE), status, body, AT)
}

fn with_message(message: &str) -> String {
    serde_json::json!({"error": {"type": "ModelDeprecated", "message": message}}).to_string()
}

/// The refusal OpenCode Go sent for a retired model names the run's model, the status, the code
/// as received, the receipt time and the suggested model.
#[test]
fn the_observed_go_refusal_is_a_retirement_with_its_replacement() {
    let target = go("muse-spark");
    assert_eq!(
        retired(Some(&target), 410, RETIRED),
        Some(AttemptModelRetired {
            target: go("muse-spark"),
            status: 410,
            provider_code: "ModelDeprecated",
            observed_at_ms: AT,
            replacement: Some("muse-ember-1.1".into()),
        })
    );
}

/// The code alone is enough: a missing, free-text or unusable suggestion leaves the replacement
/// out without dropping the retirement.
#[test]
fn a_retirement_without_a_usable_suggestion_has_no_replacement() {
    let target = go(WIRE);
    let bodies = [
        r#"{"error":{"type":"ModelDeprecated"}}"#.to_owned(),
        r#"{"type":"error","error":{"type":"ModelDeprecated","code":"ModelDeprecated"}}"#.to_owned(),
        with_message("This model is no longer available. Use muse-ember-1.1 instead."),
        with_message("Model muse-spark-1.3-contributor has been deprecated."),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use muse ember instead."),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use muse-ember-1.1; drop instead."),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use muse-ember-1.1 instead. Thanks"),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use muse-ember-1.1 instead.\n"),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use -ember instead."),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use mus\u{e9}-ember instead."),
        with_message(&format!(
            "Model muse-spark-1.3-contributor has been deprecated. Use {} instead.",
            "m".repeat(129)
        )),
        with_message("Model muse-spark-1.3-contributor has been deprecated. Use muse-spark-1.3-contributor instead."),
        serde_json::json!({"error": {"type": "ModelDeprecated", "message": 7}}).to_string(),
    ];
    for body in &bodies {
        let observed = retired(Some(&target), 410, body).unwrap_or_else(|| panic!("{body}"));
        assert_eq!(observed.replacement, None, "{body}");
        assert_eq!(observed.provider_code, "ModelDeprecated");
    }
    let longest = "m".repeat(128);
    let body = with_message(&format!(
        "Model muse-spark-1.3-contributor has been deprecated. Use {longest} instead."
    ));
    assert_eq!(
        retired(Some(&target), 410, &body).and_then(|observed| observed.replacement),
        Some(longest)
    );
}

/// A message naming another model in the provider's wording is about that model, not the one
/// attempted, so nothing is observed. Without a known wire model no named model can match.
#[test]
fn a_refusal_naming_another_model_is_not_this_attempts_retirement() {
    let target = go(WIRE);
    for message in [
        "Model muse-ember-1.1 has been deprecated. Use muse-ember-1.2 instead.",
        "Model muse-spark-1.3 has been deprecated.",
        "Model  muse-spark-1.3-contributor has been deprecated.",
        "Model MUSE-SPARK-1.3-CONTRIBUTOR has been deprecated. Use muse-ember-1.1 instead.",
    ] {
        assert_eq!(
            retired(Some(&target), 410, &with_message(message)),
            None,
            "{message}"
        );
    }
    assert_eq!(model_retired(Some(&target), None, 410, RETIRED, AT), None);
    assert!(model_retired(
        Some(&target),
        None,
        410,
        r#"{"error":{"type":"ModelDeprecated"}}"#,
        AT
    )
    .is_some());
}

/// Only HTTP 410 with the exact structured code counts. A generic or empty 404/410, a
/// model-not-found or other Go code, a differently spelled code, and a body whose other fields
/// disagree with the code are all left alone.
#[test]
fn only_the_exact_status_and_code_are_a_retirement() {
    let target = go(WIRE);
    for status in [400, 403, 404, 409, 422, 429, 500, 503] {
        assert_eq!(retired(Some(&target), status, RETIRED), None, "{status}");
    }
    for body in [
        "",
        "Gone",
        "null",
        "[]",
        "{}",
        r#"{"error":"ModelDeprecated"}"#,
        r#"{"error":{"message":"Model muse-spark-1.3-contributor has been deprecated."}}"#,
        r#"{"error":{"code":"ModelDeprecated"}}"#,
        r#"{"error":{"type":"ModelError","message":"Model not found"}}"#,
        r#"{"error":{"type":"model_not_found"}}"#,
        r#"{"error":{"type":"modeldeprecated"}}"#,
        r#"{"error":{"type":"MODELDEPRECATED"}}"#,
        r#"{"error":{"type":" ModelDeprecated"}}"#,
        r#"{"error":{"type":"ModelDeprecated "}}"#,
        r#"{"error":{"type":"RegionError"}}"#,
        r#"{"error":{"type":"ModelDeprecated","code":"RegionError"}}"#,
        r#"{"error":{"type":"ModelDeprecated","code":null}}"#,
        r#"{"type":"ok","error":{"type":"ModelDeprecated"}}"#,
        r#"{"type":null,"error":{"type":"ModelDeprecated"}}"#,
        r#"{"detail":{"type":"ModelDeprecated"}}"#,
    ] {
        assert_eq!(retired(Some(&target), 410, body), None, "{body}");
    }
}

/// The refusal is OpenCode Go's: the same body on a request to any other provider's model, or a
/// request with no known target, is not read as a retirement.
#[test]
fn another_providers_refusal_is_never_a_retirement() {
    for provider in [
        "opencode",
        "opencode-zen",
        "openai",
        "anthropic",
        "OpenCode-Go",
        "",
    ] {
        let target = ModelHandle::new(provider, WIRE);
        assert_eq!(retired(Some(&target), 410, RETIRED), None, "{provider}");
        assert_eq!(retirement_target(Some(&target)), None, "{provider}");
    }
    assert_eq!(retired(None, 410, RETIRED), None);
    assert_eq!(retirement_target(None), None);
    assert_eq!(retirement_target(Some(&go(WIRE))), Some(go(WIRE)));
}
