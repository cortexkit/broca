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

/// Every operation that the module declares is one it decodes, and checks the caller of itself.
#[test]
fn every_declared_operation_is_answered() {
    let declared: Vec<_> = offer::operations().collect();
    assert_eq!(declared.len(), 9, "{declared:?}");
    for method in declared {
        assert!(decode(method, &json!({})).is_some(), "{method}");
        assert!(checks_its_caller(method), "{method}");
    }
    for method in [
        "sealed_history.other",
        "harness_move.list_page",
        "session.send",
    ] {
        assert!(decode(method, &json!({})).is_none(), "{method}");
        assert!(!checks_its_caller(method), "{method}");
    }
}

#[test]
fn requests_decode_strictly_and_a_refusal_names_the_member() {
    assert_eq!(
        decode(
            ops::SEALED_HISTORY_LEAVE,
            &json!({"move_id": "m", "request_key": "k"})
        )
        .unwrap()
        .unwrap(),
        Operation::Leave(LeaveRequest::new("m", "k"))
    );
    assert_eq!(
        decode(
            ops::SEALED_HISTORY_RELEASE_PART,
            &json!({"part": part(), "request_key": "k"})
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
        decode(ops::HARNESS_MOVE_ABORT, &abort).unwrap().unwrap(),
        Operation::Abort(AbortRequest {
            move_id: "m".into(),
            request_key: "k".into(),
        })
    );
    let freeze = json!({"move_id": "m", "request_key": "k", "sealed": {
        "to": {"harness": "opencode2", "model": {"provider": "p", "model": "m"}},
        "input_limit": 5,
    }});
    let Operation::Freeze(request) = decode(ops::HARNESS_MOVE_FREEZE, &freeze).unwrap().unwrap()
    else {
        panic!("a freeze decodes as one")
    };
    assert_eq!(serde_json::to_value(request).unwrap(), freeze);
    let Operation::Import(request) = decode(ops::HARNESS_MOVE_IMPORT, &import())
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
        let error = decode(method, &params).unwrap().unwrap_err();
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
