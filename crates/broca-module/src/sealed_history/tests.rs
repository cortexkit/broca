use super::*;
use serde_json::json;

fn part() -> Value {
    json!({"store": "broca", "locator": "p1.a.b", "incarnation": "c"})
}

fn import() -> Value {
    json!({
        "package": {
            "runner_module": "example-runner", "package_id": "p-1", "bytes": 3, "sha256": "d"
        },
        "move_id": "m", "to": "broca", "model": {"provider": "example", "model": "m-1"},
        "request_key": "k"
    })
}

/// The operations aren't released yet, so they are answered as any unknown method is.
#[test]
fn the_operations_are_unknown_until_they_are_served() {
    const { assert!(!SERVED) }
    for (method, params) in [
        (ops::HARNESS_MOVE_IMPORT, import()),
        (
            ops::SEALED_HISTORY_LEAVE,
            json!({"move_id": "m", "request_key": "k"}),
        ),
        (
            ops::SEALED_HISTORY_RELEASE_PART,
            json!({"part": part(), "request_key": "k"}),
        ),
        (ops::SEALED_HISTORY_LEAVE, json!({"wrong": true})),
        (
            ops::HARNESS_MOVE_FREEZE,
            json!({"move_id": "m", "request_key": "k"}),
        ),
        (
            ops::HARNESS_MOVE_ABORT,
            json!({"move_id": "m", "request_key": "k"}),
        ),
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
    let abort = json!({"move_id": "m", "request_key": "k"});
    assert_eq!(
        decode(ops::HARNESS_MOVE_ABORT, &abort, true)
            .unwrap()
            .unwrap(),
        Operation::Abort(AbortRequest {
            move_id: "m".into(),
            request_key: "k".into(),
        })
    );
    let freeze = json!({"move_id": "m", "request_key": "k", "sealed": {
        "to": {"harness": "opencode2", "model": {"provider": "p", "model": "m"}},
        "input_limit": 5,
    }});
    let Operation::Freeze(request) = decode(ops::HARNESS_MOVE_FREEZE, &freeze, true)
        .unwrap()
        .unwrap()
    else {
        panic!("a freeze decodes as one")
    };
    assert_eq!(serde_json::to_value(request).unwrap(), freeze);
    let Operation::Import(request) = decode(ops::HARNESS_MOVE_IMPORT, &import(), true)
        .unwrap()
        .unwrap()
    else {
        panic!("another operation");
    };
    assert_eq!(serde_json::to_value(&request).unwrap(), import());
    let mut later = import();
    later["package"]["later"] = json!(1);
    for (method, params, field) in [
        (ops::HARNESS_MOVE_IMPORT, later, "later"),
        (
            ops::HARNESS_MOVE_FREEZE,
            json!({"move_id": "m", "request_key": "k", "later": 1}),
            "later",
        ),
        (
            ops::HARNESS_MOVE_ABORT,
            json!({"move_id": "m"}),
            "request_key",
        ),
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

/// A refused freeze or abort answers with the contract's code and the detail that goes with it.
#[test]
fn a_refused_freeze_or_abort_names_its_code() {
    use crate::harness_move::MoveRefusal;
    let reason = "calls_unanswered";
    for (refusal, code, detail) in [
        (
            MoveRefusal::NotPermitted,
            "harness_move_not_permitted",
            None,
        ),
        (MoveRefusal::KeyReused, "harness_move_key_reused", None),
        (MoveRefusal::Conflict, "harness_move_conflict", None),
        (
            MoveRefusal::SealedHistoryRequired,
            "sealed_history_required",
            None,
        ),
        (
            MoveRefusal::SealedHistoryUnavailable { reason },
            "sealed_history_unavailable",
            Some(json!({ "reason": reason })),
        ),
        (MoveRefusal::Left, "session_left", None),
        (MoveRefusal::UnknownSession, "unknown_session", None),
        (
            MoveRefusal::InvalidParams { field: "move_id" },
            "invalid_params",
            Some(json!({"field": "move_id"})),
        ),
        (MoveRefusal::Unavailable("later".into()), "transient", None),
    ] {
        let error = SealedHistoryError::Move(refusal);
        assert_eq!((error.code(), error.detail()), (code, detail));
        assert!(!error.message().is_empty());
    }
}
