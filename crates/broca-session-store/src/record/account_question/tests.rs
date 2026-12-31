use super::*;
use crate::codec::{put_one, Fields};
use serde_json::json;

const SUBMISSION: &str = "sub-fixture-run";
const GOLDEN: &str = include_str!("account_question.golden.json");

fn golden() -> JsonValue {
    serde_json::from_str(GOLDEN).unwrap()
}

fn input(value: &JsonValue) -> AccountQuestionInput {
    let admission = &value["admission"];
    AccountQuestionInput {
        params: AdmissionParams::deserialize(&admission["params"]).unwrap(),
        auth_method: AuthMethod::from_token(admission["auth_method"].as_str().unwrap()).unwrap(),
        conversation_key_source: ConversationKeySource::deserialize(
            &admission["conversation_key_source"],
        )
        .unwrap(),
        pinned_credential_id: admission["pinned_credential_id"]
            .as_str()
            .map(str::to_owned),
        base_wire_model_id: admission["base_wire_model_id"].as_str().map(str::to_owned),
        provider: value["provider"].as_str().unwrap().to_owned(),
        model: value["model"].as_str().unwrap().to_owned(),
        scope: value
            .get("scope")
            .map(|scope| SessionScope::deserialize(scope).unwrap()),
    }
}

fn read(value: &JsonValue) -> Result<AccountQuestion, DecodeError> {
    AccountQuestion::read(Raw::Len(value.to_string().as_bytes()))
}

fn remove(value: &mut JsonValue, member: &str) {
    value.as_object_mut().unwrap().remove(member).unwrap();
}

fn plain_scope() -> JsonValue {
    json!({"owner": {"kind": "direct"}, "ref": "fixture-plain", "scope_epoch": 2})
}

fn run_scope() -> JsonValue {
    json!({
        "owner": {"kind": "reserved", "module_id": "fixture-owner"},
        "ref": "fixture-agent-run", "scope_epoch": 5,
        "agent_id": "fixture-agent", "run_id": "fixture-scope-run",
        "sender": {"kind": "direct"},
    })
}

fn assert_shape_error(value: &JsonValue) {
    assert_eq!(
        read(value).unwrap_err(),
        DecodeError::new(
            "AccountQuestion",
            DecodeErrorKind::BadValue("invalid account question shape")
        ),
    );
}

#[test]
fn golden_is_one_compact_value_and_keeps_the_exact_request() {
    let value = golden();
    let golden = GOLDEN.strip_suffix('\n').unwrap().as_bytes();
    let question = AccountQuestion::new(SUBMISSION, input(&value)).unwrap();
    let mut field = Vec::new();
    put_one(&mut field, 3, false, &question);
    let mut fields = Fields::new(&field, "fixture question");
    let encoded = fields.next().unwrap().unwrap();
    assert_eq!(encoded.number, 3);
    let Raw::Len(bytes) = encoded.raw else {
        panic!("expected one length-delimited value")
    };
    assert_eq!(bytes, golden);
    assert!(fields.next().is_none());

    let recovered = AccountQuestion::read(Raw::Len(golden)).unwrap();
    assert_eq!(question, recovered);
    let checked = recovered.validated(SUBMISSION, true).unwrap();
    assert_eq!(checked.provider, " catalog-provider ");
    assert_eq!(checked.model, " catalog-model ");
    assert_eq!(
        serde_json::to_value(checked.scope.unwrap()).unwrap(),
        value["scope"]
    );
    let routing = checked.admission;
    assert_eq!(routing.auth_method, AuthMethod::ApiKey);
    assert_eq!(
        routing.conversation_key_source,
        ConversationKeySource::Caller
    );
    assert_eq!(
        routing.pinned_credential_id.as_deref(),
        Some("fixture-credential")
    );
    assert_eq!(
        routing.base_wire_model_id.as_deref(),
        Some("fixture-wire-model")
    );
    assert_eq!(routing.params.initial_input_bytes, 0);
    assert_eq!(routing.params.hold_wait_max_s, 0);
    assert_eq!(
        routing.params.candidates.accounts[0].account_id,
        "fixture-z"
    );
    assert_eq!(
        routing.params.candidates.accounts[1].account_id,
        "fixture-a"
    );
    assert_eq!(routing.params_json(), value["admission"]["params"]);

    let shared = recovered.clone();
    assert!(recovered.0.is_shared());
    assert_eq!(
        shared.heap_bytes(),
        golden.len() + 2 * std::mem::size_of::<usize>()
    );
    assert_eq!(format!("{recovered:?}"), "AccountQuestion([redacted])");
}

#[test]
fn typed_unknown_key_sources_cannot_disguise_themselves_as_known() {
    let value = golden();
    let losses = ["caller", "session", "inherited"].map(|token| {
        let mut input = input(&value);
        input.conversation_key_source = ConversationKeySource::Other(token.to_owned());
        AccountQuestion::new(SUBMISSION, input).is_ok()
    });
    assert_eq!(
        losses, [false; 3],
        "unknown source was serialized as a known source"
    );
}

#[test]
fn binding_is_checked_without_assuming_a_wire_mode() {
    let value = golden();
    let recovered = read(&value).unwrap();
    let bound = recovered.validate_submission(SUBMISSION).unwrap();
    assert_eq!(bound.admission_id, "fixture-run:0123456789abcdef");
    assert_eq!(
        serde_json::to_value(bound.scope.unwrap()).unwrap(),
        value["scope"]
    );
    assert!(recovered.validated(SUBMISSION, false).is_err());
    assert!(recovered.validated(SUBMISSION, true).is_ok());
    for submission in ["sub-another-run", "sub-", "fixture-run", ""] {
        assert!(AccountQuestion::new(submission, input(&value)).is_err());
        assert!(recovered.validate_submission(submission).is_err());
        assert!(recovered.validated(submission, true).is_err());
    }
    for id in [
        "fixture-run:0123456789abcdeF",
        "fixture-run:0123456789abcde",
        "foreign-run",
    ] {
        let mut bad = value.clone();
        bad["admission"]["params"]["admission_id"] = json!(id);
        assert!(AccountQuestion::new(SUBMISSION, input(&bad)).is_err());
        assert!(read(&bad).unwrap().validate_submission(SUBMISSION).is_err());
    }
}

#[test]
fn unscoped_and_unpinned_keep_omissions_and_uncapped_catalog_names() {
    let mut value = golden();
    remove(&mut value, "scope");
    for key in ["pinned_credential_id", "base_wire_model_id"] {
        remove(&mut value["admission"], key);
    }
    let params = &mut value["admission"]["params"];
    params["admission_id"] = json!("fixture-run");
    for key in [
        "card",
        "service_tier",
        "decision_id",
        "head_turn",
        "requested_account",
        "pool",
        "warm_credential",
    ] {
        remove(params, key);
    }
    value["provider"] = json!(" ".repeat(8192));
    value["model"] = json!("a".repeat(8192));
    let question = AccountQuestion::new(SUBMISSION, input(&value)).unwrap();
    assert_eq!(question, read(&value).unwrap());
    let mut body = Vec::new();
    question.write(&mut body);
    assert_eq!(body, value.to_string().as_bytes());
    let checked = question.validated(SUBMISSION, false).unwrap();
    assert!(checked.scope.is_none());
    assert!(checked.admission.base_wire_model_id.is_none());
    assert!(checked.admission.pinned_credential_id.is_none());
    assert_eq!(
        checked.admission.params_json(),
        value["admission"]["params"]
    );
}

#[test]
fn accepted_scope_forms_round_trip_without_normalizing() {
    let mut value = golden();
    let historical = value["scope"].clone();
    let mut frozen = historical.clone();
    frozen["agent_id_frozen"] = json!(true);
    let mut frozen_without_agent = frozen.clone();
    remove(&mut frozen_without_agent, "agent_id");
    let mut historical_without_agent = frozen_without_agent.clone();
    remove(&mut historical_without_agent, "agent_id_frozen");
    let mut with_untrimmed_names = frozen.clone();
    with_untrimmed_names["owner"] = json!({"kind": "reserved", "module_id": " fixture-module "});
    with_untrimmed_names["flow_id"] = json!(" ");
    with_untrimmed_names["agent_id"] = json!(" fixture-agent ");
    for scope in [
        plain_scope(),
        historical,
        historical_without_agent,
        frozen,
        frozen_without_agent,
        run_scope(),
        with_untrimmed_names,
    ] {
        value["scope"] = scope;
        let question = AccountQuestion::new(SUBMISSION, input(&value)).unwrap();
        let decoded = read(&value).unwrap();
        assert_eq!(question, decoded);
        let checked = decoded.validated(SUBMISSION, true).unwrap();
        assert_eq!(
            serde_json::to_value(checked.scope.unwrap()).unwrap(),
            value["scope"]
        );
    }
}

#[test]
fn invalid_scope_values_refuse_construction_and_decode() {
    let mut value = golden();
    let flow = value["scope"].clone();
    for (base, member, bad) in [
        (&flow, "owner", json!({"kind": "fixture-unknown"})),
        (&flow, "sender", json!({"kind": "fixture-unknown"})),
        (&flow, "ref", json!("")),
        (&flow, "owner", json!({"kind": "reserved", "module_id": ""})),
        (
            &flow,
            "sender",
            json!({"kind": "reserved", "module_id": ""}),
        ),
        (&flow, "flow_id", json!("")),
        (&flow, "agent_id", json!("")),
        (&run_scope(), "run_id", json!("")),
    ] {
        value["scope"] = base.clone();
        value["scope"][member] = bad;
        assert_eq!(
            AccountQuestion::new(SUBMISSION, input(&value)),
            Err(InvalidAccountQuestion),
            "{member}"
        );
        assert_shape_error(&value);
    }

    let mut typed = input(&golden());
    typed.scope.as_mut().unwrap().owner = BindPrincipal::Unknown(json!({"kind": "direct"}));
    assert_eq!(
        AccountQuestion::new(SUBMISSION, typed),
        Err(InvalidAccountQuestion)
    );
}

#[test]
fn invalid_scope_combinations_refuse_construction_and_decode() {
    let mut value = golden();
    let flow = value["scope"].clone();
    let run = run_scope();
    for (base, member, changed) in [
        (&flow, "run_id", Some(json!("fixture-run"))),
        (&plain_scope(), "sender", Some(json!({"kind": "direct"}))),
        (&plain_scope(), "agent_id", Some(json!("fixture-agent"))),
        (&plain_scope(), "agent_id_frozen", Some(json!(true))),
        (&flow, "sender", None),
        (&run, "agent_id", None),
        (&run, "sender", None),
        (&run, "agent_id_frozen", Some(json!(true))),
    ] {
        value["scope"] = base.clone();
        if let Some(changed) = changed {
            value["scope"][member] = changed;
        } else {
            remove(&mut value["scope"], member);
        }
        assert_eq!(
            AccountQuestion::new(SUBMISSION, input(&value)),
            Err(InvalidAccountQuestion),
            "{member}"
        );
        assert_shape_error(&value);
    }
}

#[test]
fn decode_rejects_lossy_scope_shapes() {
    for (member, bad) in [
        ("fixture-future-member", json!(true)),
        ("agent_id_frozen", json!(false)),
        ("agent_id_frozen", JsonValue::Null),
        ("agent_id", JsonValue::Null),
        ("sender", JsonValue::Null),
        ("flow_id", JsonValue::Null),
        ("run_id", JsonValue::Null),
    ] {
        let mut value = golden();
        value["scope"][member] = bad;
        assert_shape_error(&value);
    }
    let mut value = golden();
    value["scope"] = JsonValue::Null;
    assert_shape_error(&value);
    value["scope"] = json!([{"kind": "direct"}, "fixture-ref", 0, null, null, null, null, false]);
    assert_shape_error(&value);
}

#[test]
fn catalog_names_are_independently_required_and_nonempty() {
    for member in ["provider", "model"] {
        let mut value = golden();
        value[member] = json!("");
        assert_eq!(
            AccountQuestion::new(SUBMISSION, input(&value)),
            Err(InvalidAccountQuestion)
        );
        assert_shape_error(&value);
        value[member] = JsonValue::Null;
        assert_shape_error(&value);
        value[member] = json!(1);
        assert_shape_error(&value);
        remove(&mut value, member);
        assert_shape_error(&value);
    }
}

#[test]
fn decode_refuses_extra_members_and_invalid_admission_shapes() {
    for (pointer, member, bad) in [
        ("", "fixture-private-extra", json!("fixture-private-value")),
        ("", "admission", JsonValue::Null),
        ("/admission", "base_wire_model_id", JsonValue::Null),
        (
            "/admission",
            "pinned_credential_id",
            json!("fixture-other-credential"),
        ),
        ("/admission/params", "admission_id", json!("")),
        ("/admission/params", "card", JsonValue::Null),
        ("/admission/params", "card", json!("always")),
        ("/admission/params", "service_tier", json!("turbo")),
        ("/admission/params", "parent", json!("fixture-parent")),
    ] {
        let mut value = golden();
        value.pointer_mut(pointer).unwrap()[member] = bad;
        assert_shape_error(&value);
    }
    for key in ["initial_input_bytes", "hold_wait_max_s"] {
        let mut value = golden();
        remove(&mut value["admission"]["params"], key);
        assert_shape_error(&value);
    }
}

#[test]
fn decode_refuses_noncanonical_and_malformed_text_without_echoing_it() {
    for text in [
        GOLDEN.to_owned(),
        GOLDEN.trim_end().replacen(
            "{\"admission\":",
            "{\"model\":\"fixture-duplicate\",\"admission\":",
            1,
        ),
        GOLDEN
            .trim_end()
            .replacen("fixture-flow", "\\u0066ixture-flow", 1),
    ] {
        let error = AccountQuestion::read(Raw::Len(text.as_bytes())).unwrap_err();
        assert_eq!(
            error,
            DecodeError::new(
                "AccountQuestion",
                DecodeErrorKind::BadValue("JSON text other than its compact form")
            )
        );
    }
    for bytes in [b"{\"fixture-private-value\":".as_slice(), b"\xff"] {
        let error = AccountQuestion::read(Raw::Len(bytes)).unwrap_err();
        assert_eq!(
            error,
            DecodeError::new(
                "AccountQuestion",
                DecodeErrorKind::BadJson("invalid JSON".into())
            )
        );
    }
}
