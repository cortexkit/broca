use super::{start, step_start, Operations, Pause, PauseReason, Record, RunEnd, RunFinishReason};
use crate::codec::{hex, DecodeErrorKind, Fields, Message as _};
use crate::fold::operations::SessionHoldState;
use crate::record::{Resumed, SessionHold, SpendLimitPause, SpendLimitQuestion, Stream};

fn hold(on: bool, rev: u64, reason: Option<&str>, at_ms: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: reason.map(str::to_owned),
        at_ms,
    })
}

fn pause(at: Option<u64>, reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: "r".into(),
        reason,
        ts_ms: at,
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn restart(at: Option<u64>) -> Record {
    pause(at, PauseReason::Restart)
}

fn spend(card: &str) -> Record {
    use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
    let Record::Pause(mut pause) = pause(Some(100), PauseReason::SpendLimit) else {
        unreachable!()
    };
    let mut detail = broca_protocol::SpendLimitReached::new(SpendLimit::new(
        Scope::Overall,
        Period::Day,
        20,
        21,
        5,
    ));
    detail.card_id = Some(card.to_owned());
    pause.spend_limit = Some(Box::new(SpendLimitPause {
        detail,
        request_id: "r".into(),
        question: SpendLimitQuestion::BudgetOwner,
    }));
    Record::Pause(pause)
}

fn resumed() -> Record {
    Record::Resumed(Resumed {
        run_id: "r".into(),
        resumed_from_seq: 0,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

#[test]
fn session_hold_record_and_state_have_pinned_fields() {
    let hold = hold(true, 7, Some("a_1"), 42);
    assert_eq!(hold.kind(), 118);
    assert_eq!(hold.stream(), Stream::Ledger);
    assert_eq!(hold.activity_ms(), None);
    assert_eq!(hex(&hold.encode_body()), "100120073203615f31402a");
    assert_eq!(Record::decode(118, &hold.encode_body()).unwrap(), hold);
    let state = SessionHoldState {
        on: true,
        rev: 7,
        reason: Some("a_1".into()),
        changed_at_ms: 42,
        since_ms: Some(50), // Wall time stepped back after the hold began.
        credit_ms: 3,
        credit_since_ms: Some(55),
    };
    assert_eq!(hex(&state.encode()), "100120073203615f31402a503260037037");
    assert_eq!(SessionHoldState::decode(&state.encode()).unwrap(), state);
    let mut ops = Operations::default();
    assert!(!Fields::new(&ops.encode(), "Operations").any(|field| field.unwrap().number == 40));
    ops.hold = Some(Box::new(state));
    assert!(Fields::new(&ops.encode(), "Operations").any(|field| {
        let field = field.unwrap();
        field.number == 40 && field.must
    }));
}

#[test]
fn session_hold_malformed_shapes_refuse_decode_but_not_record_revision_zero() {
    let mut ops = Operations::default();
    let on = SessionHoldState {
        on: true,
        rev: 1,
        reason: None,
        changed_at_ms: 12,
        since_ms: Some(10),
        credit_ms: 0,
        credit_since_ms: Some(11),
    };
    for (state, at) in [
        (
            SessionHoldState {
                rev: 0,
                ..on.clone()
            },
            "SessionHoldState.rev",
        ),
        (
            SessionHoldState {
                since_ms: None,
                ..on.clone()
            },
            "SessionHoldState.since_ms",
        ),
        (
            SessionHoldState {
                on: false,
                ..on.clone()
            },
            "SessionHoldState.since_ms",
        ),
        (
            SessionHoldState {
                on: false,
                since_ms: None,
                ..on.clone()
            },
            "SessionHoldState.credit_since_ms",
        ),
    ] {
        ops.hold = Some(Box::new(state));
        assert_eq!(Operations::decode(&ops.encode()).unwrap_err().at, at);
    }
    for reason in [
        "".to_owned(),
        "Upper".into(),
        "a-b".into(),
        "é".into(),
        "a".repeat(65),
    ] {
        ops.hold = Some(Box::new(SessionHoldState {
            reason: Some(reason.clone()),
            ..on.clone()
        }));
        assert_eq!(
            Operations::decode(&ops.encode()).unwrap_err().at,
            "SessionHoldState.reason"
        );
        assert_eq!(
            Record::decode(118, &hold(true, 1, Some(&reason), 10).encode_body())
                .unwrap_err()
                .at,
            "SessionHold.reason"
        );
    }
    ops.hold = Some(Box::new(on));
    ops.released_at_ms = Some(20);
    let error = Operations::decode(&ops.encode()).unwrap_err();
    assert_eq!(error.at, "Operations.hold");
    assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));

    for on in [true, false] {
        let zero = hold(on, 0, Some(&"a".repeat(64)), 10);
        let parsed = Record::decode(118, &zero.encode_body()).unwrap();
        let mut untouched = Operations::default();
        untouched.apply(&parsed).unwrap();
        assert!(untouched.session_hold().is_none());
    }
}

fn credit_cases(cases: Vec<(Vec<Record>, u64, u64)>) {
    for (records, now, expected) in cases {
        let mut baseline = Operations::default();
        let mut reading = Operations::default();
        for record in std::iter::once(start()).chain(records.clone()) {
            baseline.apply(&record).unwrap();
            reading.apply(&record).unwrap();
            for time in [0, now, u64::MAX] {
                reading.hold_credit_ms(time);
            }
            reading = Operations::decode(&reading.encode()).unwrap();
        }
        assert_eq!(baseline.hold_credit_ms(now), expected, "{records:?}");
        assert_eq!(reading.hold_credit_ms(now), expected, "{records:?}");
        assert_eq!(reading.session_hold(), baseline.session_hold());

        let rev = reading.session_hold().unwrap().rev;
        for state in [&mut reading, &mut baseline] {
            state.apply(&hold(false, rev + 1, None, now)).unwrap();
            state
                .apply(&pause(Some(now), PauseReason::ToolHeld))
                .unwrap();
            assert_eq!(state.hold_credit_ms(now), 0);
        }
    }
}

#[test]
fn session_hold_credit_is_saturating_and_independent_of_reads_and_checkpoints() {
    let on = |rev, ts| hold(true, rev, None, ts);
    let off = |rev, ts| hold(false, rev, None, ts);
    let p = |ts| restart(Some(ts));
    let untimed = vec![on(1, 10), restart(None), on(2, 30), off(3, 50)];
    let saturating = vec![p(0), on(1, 0), off(2, u64::MAX - 1), on(3, 0)];
    credit_cases(vec![
        (vec![on(1, 10), p(100), on(2, 150), off(3, 200)], 200, 100),
        (vec![p(100), on(1, 120), off(2, 150), on(3, 170)], 200, 60),
        (untimed.clone(), 50, 0),
        ([untimed, vec![on(4, 60), off(5, 75)]].concat(), 75, 15),
        (vec![p(100), on(1, 120), off(2, 110)], 110, 0),
        (vec![p(100), on(1, 50), off(2, 200)], 200, 150),
        (vec![p(100), resumed(), on(1, 170), p(100)], 200, 30),
        (saturating.clone(), 2, u64::MAX),
        ([saturating, vec![off(4, 2)]].concat(), 2, u64::MAX),
    ]);
}

#[test]
fn session_hold_credit_survives_updates_to_the_same_pause_but_resets_for_a_new_pause() {
    let on = |rev, ts| hold(true, rev, None, ts);
    let off = |rev, ts| hold(false, rev, None, ts);
    let interval = vec![spend("first"), on(1, 120), off(2, 150)];
    let resumed_interval = [interval.clone(), vec![resumed(), on(3, 170)]].concat();
    credit_cases(vec![
        (
            [
                interval.clone(),
                vec![spend("second"), on(3, 170), spend("third")],
            ]
            .concat(),
            200,
            60,
        ),
        (
            [
                interval.clone(),
                vec![resumed(), spend("second"), on(3, 170)],
            ]
            .concat(),
            200,
            30,
        ),
        (
            [interval, vec![restart(Some(160)), on(3, 170)]].concat(),
            200,
            30,
        ),
        (resumed_interval.clone(), 175, 0),
        (
            [
                resumed_interval,
                vec![{
                    let Record::Pause(mut pause) = spend("second") else {
                        unreachable!()
                    };
                    pause.ts_ms = Some(180);
                    Record::Pause(pause)
                }],
            ]
            .concat(),
            200,
            20,
        ),
    ]);
}

#[test]
fn session_hold_survives_boundaries_that_reset_credit() {
    let end = Record::RunEnd(RunEnd {
        run_id: "r".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    });
    for reset in [resumed(), step_start(), start(), end] {
        let mut ops = Operations::default();
        for record in [start(), restart(Some(100)), hold(true, 7, Some("a"), 120)] {
            ops.apply(&record).unwrap();
        }
        assert_eq!(ops.hold_credit_ms(200), 80);
        let mut expected = ops.session_hold().unwrap().clone();
        expected.credit_since_ms = None;
        ops.apply(&reset).unwrap();
        assert_eq!(ops.session_hold(), Some(&expected));
        assert_eq!(ops.hold_credit_ms(200), 0);
    }
}

#[test]
fn session_hold_keeps_no_history_of_revisions() {
    use crate::held::HeldBytes;
    let counting = broca_test_support::alloc::Counting::start();
    let mut ops = std::hint::black_box(Operations::default());
    assert!(ops.session_hold().is_none());
    assert_eq!(ops.hold_credit_ms(100), 0);
    assert_eq!(counting.read().peak, 0);
    drop(counting);

    let baseline = ops.encode().len();
    let reason = "a".repeat(64);
    for rev in 1..=10_000 {
        ops.apply(&hold(rev % 2 == 0, rev, Some(&reason), rev))
            .unwrap();
    }
    assert_eq!(ops.session_hold().unwrap().rev, 10_000);
    assert!(ops.heap_bytes() <= std::mem::size_of::<SessionHoldState>() + 64);
    assert!(ops.encode().len() <= baseline + 110);
}
