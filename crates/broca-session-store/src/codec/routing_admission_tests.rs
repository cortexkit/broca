use super::{put_one, skip_unknown, DecodeErrorKind, Fields, Raw};
use crate::held::HeldBytes;
use crate::record::{Pause, Record, RoutingAdmission, SpendLimitQuestion};
use broca_protocol::{AuthMethod, PauseReason};
use broca_records::{floor, record::ConversationKeySource};
use serde_json::{json, Value};

const PAUSE_KIND: u32 = 77;
const PRIVATE: &str = "private-conversation-sentinel";

pub(crate) fn golden_bytes() -> Vec<u8> {
    include_str!("fixtures/routing-admission-pause.hex")
        .lines()
        .flat_map(|line| {
            let (pairs, remainder) = line.as_bytes().as_chunks::<2>();
            assert!(remainder.is_empty());
            pairs
        })
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn golden_fields() -> (Vec<u8>, Value) {
    let bytes = golden_bytes();
    let mut fields = Fields::new(&bytes, "golden");
    let field = fields.by_ref().nth(3).unwrap().unwrap();
    assert_eq!(field.number, 7);
    assert!(field.must);
    assert!(fields.next().is_none());
    let Raw::Len(saved) = field.raw else {
        panic!("expected a length-delimited value")
    };
    assert_eq!(bytes[bytes.len() - saved.len() - 3], 0x7a);
    (
        bytes[..bytes.len() - saved.len() - 3].to_vec(),
        serde_json::from_slice(saved).unwrap(),
    )
}

fn pause(body: &[u8]) -> Pause {
    let Record::Pause(pause) = Record::decode(PAUSE_KIND, body).unwrap() else {
        unreachable!()
    };
    pause
}

#[test]
fn routing_admission_golden_is_exact_and_private() {
    let feature = floor::ROUTING_ADMISSION_FEATURE;
    assert_eq!(feature, "record-fields/v13");
    assert!(floor::KNOWN_FEATURES.contains(&feature));
    assert!(!floor::WRITTEN_RECORD_FIELDS_FEATURES.contains(&feature));
    let (legacy, saved) = golden_fields();
    let bytes = golden_bytes();
    let marked = pause(&bytes);
    let old = pause(&legacy);
    assert!(old.validated_routing_admission(false).unwrap().is_none());
    let view = marked.validated_routing_admission(true).unwrap().unwrap();
    assert_eq!(view.auth_method, AuthMethod::ApiKey);
    assert_eq!(view.conversation_key_source, ConversationKeySource::Caller);
    assert_eq!(
        view.base_wire_model_id.as_deref(),
        Some("synthetic-wire-base")
    );
    assert_eq!(view.params.conversation_key, PRIVATE);
    assert_eq!(view.params.candidates.accounts[0].account_id, "account-z");
    assert_eq!(view.params.candidates.accounts[1].account_id, "account-a");
    assert_eq!(view.params_json(), saved["params"]);
    assert!(marked.validated_routing_admission(false).is_err());

    let mut constructed = old.clone();
    constructed.routing_admission = Some(Box::new(
        RoutingAdmission::from_json(saved, "run", true).unwrap(),
    ));
    assert_eq!(Record::Pause(constructed).encode_body(), bytes);
    assert_eq!(Record::Pause(marked.clone()).encode_body(), bytes);
    assert_eq!(Record::Pause(old.clone()).encode_body(), legacy);
    assert_eq!(
        serde_json::to_value(&marked).unwrap(),
        serde_json::to_value(&old).unwrap()
    );
    assert_eq!(
        marked.heap_bytes() - old.heap_bytes(),
        std::mem::size_of::<RoutingAdmission>() + 2 * std::mem::size_of::<usize>() + bytes.len()
            - legacy.len()
            - 3
    );
    assert_eq!(
        format!("{:?}", marked.routing_admission.as_ref().unwrap()),
        "RoutingAdmission([redacted])"
    );
    let log_argument = format!("{:?}", Record::Pause(marked));
    assert_eq!(log_argument, format!("{:?}", Record::Pause(old)));
    for private in [PRIVATE, "credit-a", "synthetic-wire-base", "synthetic-view"] {
        assert!(!log_argument.contains(private));
    }
    // A prior decoder knows field 6 and cannot skip the private request.
    let field = Fields::new(&bytes, "previous Pause")
        .nth(3)
        .unwrap()
        .unwrap();
    assert_eq!(
        skip_unknown(field, "previous Pause").unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 7 }
    );
}

#[test]
fn routing_admission_optional_and_negotiation_stripped_members_stay_absent() {
    let (legacy, mut saved) = golden_fields();
    let mut unmarked = pause(&legacy);
    for key in ["service_tier", "head_turn", "warm_credential"] {
        saved["params"]
            .as_object_mut()
            .unwrap()
            .remove(key)
            .unwrap();
    }
    for strip_local in [false, true] {
        if strip_local {
            saved
                .as_object_mut()
                .unwrap()
                .remove("base_wire_model_id")
                .unwrap();
            for key in ["decision_id", "pool", "requested_account"] {
                saved["params"]
                    .as_object_mut()
                    .unwrap()
                    .remove(key)
                    .unwrap();
            }
            saved["params"]["candidates"]["accounts"]
                .as_array_mut()
                .unwrap()
                .truncate(1);
            saved["pinned_credential_id"] = json!("credit-a");
        }
        let wire_mode = !strip_local;
        unmarked.routing_admission = Some(Box::new(
            RoutingAdmission::from_json(saved.clone(), "run", wire_mode).unwrap(),
        ));
        let bytes = Record::Pause(unmarked.clone()).encode_body();
        let decoded = pause(&bytes);
        let validated = decoded
            .validated_routing_admission(wire_mode)
            .unwrap()
            .unwrap();
        assert_eq!(validated.params_json(), saved["params"]);
        assert_eq!(
            validated.pinned_credential_id.as_deref(),
            strip_local.then_some("credit-a")
        );
        assert_eq!(Record::Pause(decoded).encode_body(), bytes);
    }
}

#[test]
fn routing_admission_schema_errors_remain_readable_with_no_fallback() {
    let logs = broca_test_support::LogCapture::new();
    let (legacy, saved) = golden_fields();
    let mut bad = vec![
        ("null envelope", Value::Null),
        (
            "array envelope",
            json!([saved["params"], "apikey", "caller"]),
        ),
    ];
    for (pointer, replacement) in [
        ("/params/admission_id", json!("wrong-run")),
        ("/params/conversation_key", json!("")),
        ("/params/candidates/view_digest", json!("")),
        ("/params/candidates/accounts/0/account_id", json!("")),
        ("/params/candidates/accounts/0/credential_id", Value::Null),
        ("/params/affinity_model", json!("other")),
        ("/params/mode", json!("continue")),
        ("/params/mode", json!({"admit":null})),
        (
            "/params/caller",
            json!({"runner":"broca", "project":"private"}),
        ),
        ("/params/caller", json!(["broca"])),
        ("/params/caller", json!({"runner":{"broca":null}})),
        (
            "/params/candidates",
            json!(["synthetic-view", saved["params"]["candidates"]["accounts"]]),
        ),
        (
            "/params/candidates/accounts/0",
            json!(["account-z", "credit-a"]),
        ),
        ("/params/initial_input_bytes", json!(123.0)),
        ("/params/initial_input_estimated", json!(false)),
        ("/params/hold_wait_max_s", json!(-1)),
        ("/params/head_turn", json!(false)),
        ("/params/warm_credential", Value::Null),
        ("/params/requested_account", Value::Null),
        ("/params/requested_account", json!(["credit-z"])),
        ("/params/service_tier", Value::Null),
        ("/params/service_tier", json!("Priority")),
        ("/params/service_tier", json!("default")),
        ("/params/service_tier", json!("future-level")),
        ("/auth_method", json!(PRIVATE)),
        ("/conversation_key_source", json!("unknown")),
        ("/base_wire_model_id", Value::Null),
    ] {
        let mut malformed = saved.clone();
        *malformed.pointer_mut(pointer).unwrap() = replacement;
        bad.push((pointer, malformed));
    }
    for field in [
        "pinned",
        "method",
        "transport",
        "response",
        "token",
        "tools",
        "prompt",
    ] {
        let mut extra = saved.clone();
        extra[field] = json!(PRIVATE);
        bad.push((field, extra));
    }
    let mut unpinned = saved.clone();
    unpinned["pinned_credential_id"] = json!("credit-a");
    bad.push(("pin conflicts with candidate list", unpinned));
    let count = bad.len();
    logs.in_scope(|| {
        for (case, bad) in bad {
            assert!(
                RoutingAdmission::from_json(bad.clone(), "run", true).is_err(),
                "constructed invalid evidence: {case}"
            );
            let mut bytes = legacy.clone();
            put_one(&mut bytes, 7, true, &bad);
            let read = pause(&bytes);
            let error = read
                .validated_routing_admission(true)
                .err()
                .unwrap_or_else(|| panic!("validated invalid evidence: {case}"));
            assert_eq!(error.to_string(), "invalid saved routing admission");
            assert_eq!(Record::Pause(read).encode_body(), bytes);
        }
    });
    let events = logs.events();
    assert_eq!(events.len(), count);
    for event in events {
        assert_eq!(event.level, tracing::Level::WARN);
        assert_eq!(
            event.message(),
            "saved routing admission could not be validated"
        );
        assert_eq!(event.fields.len(), 1);
    }
}

#[test]
fn saved_exact_levels_reopen_but_are_not_written_yet() {
    let (legacy, mut saved) = golden_fields();
    for level in ["priority", "flex", "spot"] {
        saved["params"]["service_tier"] = json!(level);
        let mut bytes = legacy.clone();
        put_one(&mut bytes, 7, true, &saved);
        let read = pause(&bytes);
        assert!(RoutingAdmission::from_json(saved.clone(), &read.run_id, true).is_err());
        let admission = read.validated_routing_admission(true).unwrap().unwrap();
        assert_eq!(admission.params_json(), saved["params"]);
        assert_eq!(Record::Pause(read).encode_body(), bytes);
    }
}

#[test]
fn routing_admission_uses_routing_character_limits_and_tiers() {
    let (legacy, saved) = golden_fields();
    for (run_len, key_len, tier, valid) in [
        (128, 256, "standard", true),
        (128, 256, "fast", true),
        (128, 256, "ultrafast", true),
        (129, 256, "ultrafast", false),
        (128, 257, "ultrafast", false),
    ] {
        // Use multibyte characters and keep all three ids identical. The limit is on characters,
        // and a failure must be caused by the limit rather than mismatched ids.
        let run_id = "界".repeat(run_len);
        let mut value = saved.clone();
        value["params"]["admission_id"] = json!(run_id);
        value["params"]["conversation_key"] = json!("界".repeat(key_len));
        value["params"]["service_tier"] = json!(tier);
        let mut boundary = pause(&legacy);
        boundary.run_id.clone_from(&run_id);
        boundary
            .spend_limit
            .as_mut()
            .unwrap()
            .request_id
            .clone_from(&run_id);
        let mut bytes = Record::Pause(boundary).encode_body();
        put_one(&mut bytes, 7, true, &value);
        let read = pause(&bytes);

        let constructed = RoutingAdmission::from_json(value.clone(), &run_id, true);
        let replay = read.validated_routing_admission(true);
        if valid {
            assert_eq!(
                &constructed.unwrap(),
                read.routing_admission.as_deref().unwrap()
            );
            assert_eq!(replay.unwrap().unwrap().params_json(), value["params"]);
        } else {
            assert!(
                constructed.is_err(),
                "constructed an oversized routing id or key"
            );
            assert!(replay.is_err(), "validated an oversized routing id or key");
        }
        assert_eq!(Record::Pause(read).encode_body(), bytes);
    }
}

#[test]
fn routing_admission_bad_framing_and_bad_json_are_value_free_codec_errors() {
    let (legacy, _) = golden_fields();
    let mut truncated = golden_bytes();
    truncated.pop();
    assert_eq!(
        Record::decode(PAUSE_KIND, &truncated).unwrap_err().kind,
        DecodeErrorKind::Truncated
    );
    let mut wrong_wire = legacy.clone();
    put_one(&mut wrong_wire, 7, true, &1_u64);
    assert!(matches!(
        Record::decode(PAUSE_KIND, &wrong_wire).unwrap_err().kind,
        DecodeErrorKind::WrongWire { .. }
    ));
    let mut bad_json = legacy;
    put_one(&mut bad_json, 7, true, &format!("{{\"{PRIVATE}\":"));
    let error = Record::decode(PAUSE_KIND, &bad_json).unwrap_err();
    assert_eq!(error.kind, DecodeErrorKind::BadJson("invalid JSON".into()));
    assert!(!format!("{error:?}").contains(PRIVATE));
}

#[test]
fn routing_admission_wrong_pause_remains_readable_but_is_never_legacy() {
    let mut budget = pause(&golden_bytes());
    budget.spend_limit.as_mut().unwrap().question = SpendLimitQuestion::BudgetOwner;
    let mut wrong_id = pause(&golden_bytes());
    wrong_id.spend_limit.as_mut().unwrap().request_id = "other".into();
    let mut restart = pause(&golden_bytes());
    restart.reason = PauseReason::Restart;
    restart.spend_limit = None;
    for wrong in [budget, wrong_id, restart] {
        let body = Record::Pause(wrong).encode_body();
        let decoded = pause(&body);
        assert!(decoded.validated_routing_admission(true).is_err());
        assert_eq!(Record::Pause(decoded).encode_body(), body);
    }
}
