use super::*;
use serde_json::json;

fn part() -> Value {
    json!({"store": "broca", "locator": "p1.a.b", "incarnation": "c"})
}

/// The operations aren't released yet, so they are answered as any unknown method is.
#[test]
fn the_operations_are_unknown_until_they_are_served() {
    const { assert!(!SERVED) }
    for (method, params) in [
        (
            ops::SEALED_HISTORY_LEAVE,
            json!({"move_id": "m", "request_key": "k"}),
        ),
        (
            ops::SEALED_HISTORY_RELEASE_PART,
            json!({"part": part(), "request_key": "k"}),
        ),
        (ops::SEALED_HISTORY_LEAVE, json!({"wrong": true})),
    ] {
        assert!(decode(method, &params, false).is_none(), "{method}");
        assert!(decode(method, &params, true).is_some(), "{method}");
    }
    assert!(decode("sealed_history.other", &json!({}), true).is_none());
}

#[test]
fn requests_decode_strictly_and_a_refusal_names_the_member() {
    assert_eq!(
        decode(
            ops::SEALED_HISTORY_LEAVE,
            &json!({"move_id": "m", "request_key": "k"}),
            true
        )
        .unwrap()
        .unwrap(),
        Operation::Leave(LeaveRequest::new("m", "k"))
    );
    assert_eq!(
        decode(
            ops::SEALED_HISTORY_RELEASE_PART,
            &json!({"part": part(), "request_key": "k"}),
            true
        )
        .unwrap()
        .unwrap(),
        Operation::ReleasePart(ReleasePartRequest::new(
            cortexkit_role_llm_runner::sealed::PartRef::new("broca", "p1.a.b", "c"),
            "k"
        ))
    );
    for (method, params, field) in [
        (
            ops::SEALED_HISTORY_LEAVE,
            json!({"move_id": "m", "request_key": "k", "later": 1}),
            "later",
        ),
        (
            ops::SEALED_HISTORY_RELEASE_PART,
            json!({"part": part()}),
            "request_key",
        ),
    ] {
        let error = decode(method, &params, true).unwrap().unwrap_err();
        assert_eq!(error.code(), "invalid_params");
        assert_eq!(error.detail(), Some(json!({"field": field})), "{params}");
    }
}
