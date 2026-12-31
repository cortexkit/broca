use broca_protocol::canonical_json_bytes;
use cortexkit_role_llm_runner::{delivery_order::EXPIRES_AT_FIELD, selected_turn::Request};
use serde_json::{json, Number, Value};

const DOMAIN: &str = "broca.selected-turn.v1";

/// A selected-turn v1 payload fingerprint, separate from ordinary send identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedTurnIdentityDigest(String);

impl SelectedTurnIdentityDigest {
    /// The versioned digest string to store in a selected send's receipt record.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Check the format of a stored selected-turn v1 digest, not whether it matches a request.
    pub fn is_valid(stored: &str) -> bool {
        stored
            .strip_prefix(DOMAIN)
            .and_then(|suffix| suffix.strip_prefix(':'))
            .is_some_and(|hex| {
                hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
    }
}

/// Fingerprint the original, validated selected-turn wire params before transforming any content.
///
/// As in the shared selected-turn check, compare the parsed model (with omitted tier equivalent
/// to standard), keep all other payload members except expiry, and leave the attested sender to
/// the caller to compare separately. The fingerprint retains no input text or raw params.
pub fn selected_turn_identity_digest(request: &Request) -> SelectedTurnIdentityDigest {
    let mut params = request.params().clone();
    params.remove(EXPIRES_AT_FIELD);
    let model = request.model();
    params.insert(
        "model".into(),
        json!({"provider": model.provider, "model": model.model, "variant": model.variant}),
    );
    params.insert(
        "service_tier".into(),
        json!(model.service_tier.unwrap_or_default().as_str()),
    );

    let mut payload = Value::Object(params);
    let float_zero = Number::from_f64(0.0).expect("zero is finite");
    normalize_float_zero(&mut payload, &float_zero);
    // Keep the domain and exact payload encoding fixed for v1. A byte change needs a new version.
    let canonical = canonical_json_bytes(&payload);
    let framed = [DOMAIN.as_bytes(), b"\0", &canonical].concat();
    let hex = crate::request_digest_hex(&framed);
    SelectedTurnIdentityDigest(format!("{DOMAIN}:{hex}"))
}

fn normalize_float_zero(value: &mut Value, float_zero: &Number) {
    match value {
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| normalize_float_zero(value, float_zero)),
        Value::Object(members) => members
            .values_mut()
            .for_each(|value| normalize_float_zero(value, float_zero)),
        // JSON Value equality treats the two floating zeros as equal, but keeps integer zero
        // distinct. Compare the JSON numbers without converting them to floats.
        Value::Number(number) if *number == *float_zero => *number = float_zero.clone(),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use broca_protocol::{request::SubmissionRequest, Delivery, ModelHandle};
    use cortexkit_role_llm_runner::selected_turn::{
        check, decode, Decision, KnownRequest, Refusal,
    };

    use super::*;

    const SESSION: &str = "test-session";
    const SENDER: &str = "test-sender";
    const WIRE_PARAMS: &str = r#"{
        "delivery": "selected_turn",
        "send_id": "guarded-retry",
        "model": {"provider": "fake", "model": "fake"},
        "replaces": {"send_id": "prior-send"},
        "prompt": "synthetic selected retry"
    }"#;

    fn wire_params() -> Value {
        serde_json::from_str(WIRE_PARAMS).unwrap()
    }

    fn selected(params: &Value) -> Request {
        decode(params.as_object().unwrap(), true).unwrap().unwrap()
    }

    fn assert_equivalence(case: &str, before: &Value, after: &Value, expected: bool) {
        let accepted = selected(before);
        let retry = selected(after);
        let shared_match = match check(
            &retry,
            SESSION,
            SENDER,
            Some(KnownRequest::Selected {
                request: &accepted,
                sender: SENDER,
            }),
            None,
            None,
        ) {
            Ok(Decision::KnownSend) => true,
            Err(Refusal::SendIdReuse { .. }) => false,
            other => panic!("{case}: unexpected known-request decision: {other:?}"),
        };
        assert_eq!(shared_match, expected, "{case}: the shared check");
        assert_eq!(
            selected_turn_identity_digest(&accepted) == selected_turn_identity_digest(&retry),
            shared_match,
            "{case}: digest equality disagrees with the shared check"
        );
    }

    #[test]
    fn selected_identity_matches_shared_model_and_wire_member_comparison() {
        let base = wire_params();
        assert_equivalence("identical", &base, &base, true);
        let reordered = serde_json::from_str(
            r#"{
                "model": {"model": "fake", "provider": "fake"},
                "prompt": "synthetic selected retry",
                "replaces": {"send_id": "prior-send"},
                "send_id": "guarded-retry",
                "delivery": "selected_turn"
            }"#,
        )
        .unwrap();
        assert_equivalence("reordered object keys", &base, &reordered, true);

        for (case, field, value, expected) in [
            (
                "omitted vs standard",
                "service_tier",
                json!("standard"),
                true,
            ),
            ("changed tier", "service_tier", json!("fast"), false),
            ("new send id", "send_id", json!("another-retry"), false),
            (
                "predecessor",
                "replaces",
                json!({"send_id": "another-old-send"}),
                false,
            ),
            ("expiry", EXPIRES_AT_FIELD, json!(42_000), true),
            ("unknown extra member", "test_extension", json!(true), false),
        ] {
            let mut changed = base.clone();
            changed[field] = value;
            assert_equivalence(case, &base, &changed, expected);
        }

        for (case, field, value, expected) in [
            ("absent vs present variant", "variant", json!("low"), false),
            ("absent vs null model variant", "variant", Value::Null, true),
            ("provider alone", "provider", json!("other-provider"), false),
            ("model name alone", "model", json!("other-model"), false),
        ] {
            let mut changed = base.clone();
            changed["model"][field] = value;
            assert_equivalence(case, &base, &changed, expected);
        }
    }

    #[test]
    fn selected_identity_matches_shared_content_and_metadata_comparison() {
        let mut base = wire_params();
        base["content"] = json!([
            {"type": "text", "text": "first"},
            {"type": "upload", "upload_id": "upload-1"},
            {"type": "text", "text": "last"},
        ]);
        base["client_message_id"] = json!("client-1");
        base["conversation_key"] = json!("test-conversation");
        base["title"] = json!("Test title");

        let mut reordered = base.clone();
        reordered["content"].as_array_mut().unwrap().swap(0, 1);
        assert_equivalence("ordered mixed inputs", &base, &reordered, false);

        let mut changed = base.clone();
        changed["content"][1]["upload_id"] = json!("upload-2");
        assert_equivalence("original upload id", &base, &changed, false);

        for (field, value) in [
            ("client_message_id", "client-2"),
            ("conversation_key", "another-test-conversation"),
            ("title", "Another test title"),
        ] {
            let mut changed = base.clone();
            changed[field] = json!(value);
            assert_equivalence(field, &base, &changed, false);
        }
    }

    #[test]
    fn selected_identity_matches_shared_json_equality() {
        let mut base = wire_params();
        base["test_extension"] = json!({"nested": [{"keep": true}]});
        let mut added_null = base.clone();
        added_null["test_extension"]["nested"][0]["extra"] = Value::Null;
        assert_equivalence("null vs absent member", &base, &added_null, false);

        for (case, left, right, expected) in [
            ("1 vs 1.0", json!(1), json!(1.0), false),
            ("0 vs 0.0", json!(0), json!(0.0), false),
            ("0.0 vs -0.0", json!(0.0), json!(-0.0), true),
        ] {
            let mut before = base.clone();
            before["test_extension"]["nested"][0]["number"] = left;
            let mut after = base.clone();
            after["test_extension"]["nested"][0]["number"] = right;
            assert_equivalence(case, &before, &after, expected);
        }
    }

    #[test]
    fn selected_identity_v1_is_pinned() {
        let digest = selected_turn_identity_digest(&selected(&wire_params()));
        assert_eq!(
            digest.as_str(),
            "broca.selected-turn.v1:1bd87b63b5a66158a7de77fd3219f0db0e99b4a7349190ec6b9859b442ad06f4"
        );
        assert!(SelectedTurnIdentityDigest::is_valid(digest.as_str()));
    }

    #[test]
    fn selected_identity_rejects_malformed_stored_digests() {
        let digest = selected_turn_identity_digest(&selected(&wire_params()));
        let stored = digest.as_str();
        let (_, hex) = stored.split_once(':').unwrap();
        for (case, candidate) in [
            ("wrong prefix", format!("broca.ordinary-send.v1:{hex}")),
            ("wrong version", format!("broca.selected-turn.v2:{hex}")),
            ("truncated", stored[..stored.len() - 1].to_owned()),
            ("non-hex", format!("broca.selected-turn.v1:g{}", &hex[1..])),
            (
                "uppercase",
                format!("broca.selected-turn.v1:{}", hex.to_ascii_uppercase()),
            ),
            ("trailing data", format!("{stored}:extra")),
        ] {
            assert!(!SelectedTurnIdentityDigest::is_valid(&candidate), "{case}");
            assert_ne!(candidate, stored, "{case}");
        }
    }

    #[test]
    fn selected_identity_conflicts_with_an_ordinary_send_at_the_same_key() {
        let request = selected(&wire_params());
        assert_eq!(
            check(
                &request,
                SESSION,
                SENDER,
                Some(KnownRequest::Ordinary),
                None,
                None
            ),
            Err(Refusal::SendIdReuse {
                field: "delivery".into()
            })
        );

        let ordinary: SubmissionRequest = serde_json::from_value(json!({
            "model": ModelHandle::new("fake", "fake"),
            "input": [{"role": "user", "content": [{"type": "text", "text": "synthetic selected retry"}]}]
        }))
        .unwrap();
        let stored = crate::admission::send_identity_digest(&ordinary, Delivery::Queue);
        assert!(!SelectedTurnIdentityDigest::is_valid(&stored));
        assert_ne!(stored, selected_turn_identity_digest(&request).as_str());
    }
}
