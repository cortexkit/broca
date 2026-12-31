use super::*;
use broca_session_store::record::{CancelPoint, CancelRequest};

#[test]
fn missing_calls_are_displaced_only_from_an_older_writer_generation() {
    use broca_session_store::codec::Id128;

    let namespace = (Id128([0x12; 16]), Id128([0x34; 16]));
    assert!(!displaced_key(
        "12121212121212121212121212121212:g3434343434343434.1",
        namespace,
    ));
    assert!(displaced_key(
        "12121212121212121212121212121212:g5656565656565656.1",
        namespace,
    ));
}

fn fixture(held: bool) -> (StoredLineage, RegistrationRow, LateEntry) {
    let intent = Record::ToolIntent(ToolIntent {
        run_id: "run".into(),
        batch_id: "run-b1".into(),
        tool_call_id: ToolCallId("call".into()),
        tool_name: Some("test".into()),
        module_id: Some("tools".into()),
        args_digest: broca_session_store::codec::Digest([0; 32]),
        args: None,
        call_key: Some("lineage:1".into()),
        approval_digest: None,
        dispatched_at_ms: Some(1),
        schema_pin: None,
        hooks: None,
        key_derived: None,
        tool_route: None,
        wake_at_ms: None,
    });
    let mut records = vec![(1, intent)];
    if held {
        records.push((
            2,
            Record::ToolHeld(ToolHeld {
                batch_id: "run-b1".into(),
                tool_call_id: ToolCallId("call".into()),
                call_key: "lineage:1".into(),
                module: "tools".into(),
                reason: "running".into(),
                detail_digest: None,
                held_at_ms: 2,
                sequential: false,
            }),
        ));
    }
    (
        StoredLineage::from(HeldCallRecords {
            records,
            run_scopes: Vec::new(),
            run: None,
            foreign: Vec::new(),
            confirmed_through: u64::MAX,
            frozen: false,
            session_hold_on: false,
            replaced_namespace: None,
        }),
        RegistrationRow {
            call: LateResultRegistration {
                lineage: "lineage".into(),
                call_key: "lineage:1".into(),
                module: "tools".into(),
                bind: BindIdentity::new("/project", "h", "s"),
                scope: None,
                routed: false,
            },
            state: RegistrationState::Registered,
        },
        LateEntry::new(
            "result",
            "reserved:broca",
            "ref",
            1,
            "reserved:broca",
            "lineage:1",
            "event",
            1,
        ),
    )
}

#[test]
fn an_intent_waits_until_its_store_held_record_is_durable() {
    let (view, row, entry) = fixture(false);
    assert_eq!(view.classify("tools", &entry, &row), Classified::Pending);
    assert_eq!(view.retirement_reason(&row.call.call_key), None);
    assert!(
        !view.needs_intake(&row.call.call_key),
        "an ordinary dispatch starts no puller"
    );
}

#[test]
fn a_store_cancel_settles_without_delivery_before_the_run_ends() {
    let (mut view, row, entry) = fixture(true);
    let StoredLineage::Readable(held) = &mut view else {
        unreachable!()
    };
    Arc::get_mut(held).unwrap().records.push((
        3,
        Record::CancelRequest(CancelRequest {
            run_id: "run".into(),
            at: CancelPoint::Now,
            reason: None,
        }),
    ));
    assert_eq!(view.classify("tools", &entry, &row), Classified::NoOp);
    assert_eq!(
        view.retirement_reason(&row.call.call_key),
        None,
        "cancelling is not a committed terminal"
    );
}

#[test]
fn a_store_cancel_intent_does_not_settle_the_feed_of_a_frozen_chat() {
    let (mut view, row, entry) = fixture(true);
    let StoredLineage::Readable(held) = &mut view else {
        unreachable!()
    };
    let held = Arc::get_mut(held).unwrap();
    held.frozen = true;
    held.records.push((
        3,
        Record::CancelRequest(CancelRequest {
            run_id: "run".into(),
            at: CancelPoint::Now,
            reason: None,
        }),
    ));
    assert!(matches!(
        view.classify("tools", &entry, &row),
        Classified::Blocked(_)
    ));
    assert_eq!(
        view.retirement_reason(&row.call.call_key),
        None,
        "cancelling is not a committed terminal"
    );
}

/// A call's end can stand in the log without being synced, after a crash or a failed write. A
/// chat that isn't frozen settles the result by it at once, without opening the session. In a
/// frozen chat the session's writer has to confirm the end first.
#[test]
fn only_a_frozen_chat_asks_its_writer_to_confirm_a_calls_end() {
    for frozen in [false, true] {
        let (mut view, row, entry) = fixture(true);
        let StoredLineage::Readable(held) = &mut view else {
            unreachable!()
        };
        let held = Arc::get_mut(held).unwrap();
        held.frozen = frozen;
        held.confirmed_through = 2;
        held.records.push((
            3,
            Record::ToolOutcome(broca_session_store::record::ToolOutcome {
                run_id: "run".into(),
                batch_id: "run-b1".into(),
                tool_call_id: ToolCallId("call".into()),
                outcome: CallOutcome::Completed,
                result_digest: broca_session_store::codec::Digest([0; 32]),
                is_error: false,
                reason: None,
                finished_at_ms: Some(3),
                detail: None,
                hooks: None,
                call_key: None,
                yielded_by: None,
                display_fact: None,
                activity_watermark_ms: None,
                unsent_intent_key: None,
            }),
        ));
        let expected = if frozen {
            Classified::Delivered
        } else {
            Classified::NoOp
        };
        assert_eq!(view.classify("tools", &entry, &row), expected);

        let StoredLineage::Readable(held) = &mut view else {
            unreachable!()
        };
        Arc::get_mut(held).unwrap().confirmed_through = 3;
        assert_eq!(view.classify("tools", &entry, &row), Classified::NoOp);
    }
}
