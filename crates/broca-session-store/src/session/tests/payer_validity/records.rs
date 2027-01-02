use broca_protocol::caller::PauseReason;
use broca_protocol::ids::ToolCallId;
use serde_json::{json, Value};

use super::super::restore_boundary::{run_end, run_start};
use super::{block_on, event, hold, issue, linked, named_link, queued, Cipher, MemoryBackend};
use crate::codec::{Digest, Id128};
use crate::fold::operations::Operations;
use crate::record::{
    BatchEnd, BatchStart, CallOutcome, CancelPoint, CancelRequest, ChangeIntent, ChangeKind,
    HarnessFrozen, Moved, PartKind, PartRef, Pause, Record, RestoreBoundary, Resumed, Retention,
    RetentionEvent, SessionAdopted, SessionOpening, StepStart, ToolOutcome, View,
};
use crate::session::payer_validity::revokes_payer;

cipher_tests!(
    payer_validity_record_transitions,
    payer_validity_resume_never_revalidates_old_tokens,
);

fn eligible(ops: &Operations) -> bool {
    ops.run_going
        && ops.open_change.is_none()
        && ops.harness_freeze.is_none()
        && ops.released_at_ms.is_none()
        && !ops.session_hold().is_some_and(|hold| hold.on)
        && ops.run.as_ref().is_some_and(|run| {
            run.run_id == "r"
                && !run.seeded
                && run.finished.is_none()
                && run.paused.is_none()
                && run.cancel.is_none()
                && run.hard_stopped.is_none()
        })
}

fn scoped_start(run_id: &str, epoch: u64) -> Record {
    let Record::RunStart(mut start) = run_start(run_id) else {
        unreachable!()
    };
    let owner = owner();
    start.scope = Some(scope(&owner, epoch));
    start.principal = Some(owner);
    Record::RunStart(start)
}

fn owner() -> Value {
    json!(broca_protocol::BindPrincipal::Reserved {
        module_id: "synthetic-owner".into(),
    })
}

fn scope(owner: &Value, epoch: u64) -> Value {
    json!({"owner": owner, "ref": "synthetic", "scope_epoch": epoch})
}

fn adoption() -> Record {
    let owner = owner();
    Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "apply".into(),
        plan_identity: "plan".into(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            import_generation: None,
            scope: scope(&owner, 1),
            principal: owner,
            setup: vec![PartRef {
                kind: PartKind::Plan,
                digest: Digest([1; 32]),
            }],
            manifest: json!({"plan_identity":"plan"}),
        }),
        at_ms: Some(10),
        request_plan_digest: None,
        retention_policy: None,
    }))
}

fn pause() -> Record {
    Record::Pause(Pause {
        run_id: "r".into(),
        reason: PauseReason::ToolHeld,
        ts_ms: Some(2),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn retention(event: RetentionEvent) -> Record {
    Record::Retention(Retention {
        event,
        at_ms: 10,
        policy: None,
    })
}

fn batch_start() -> Record {
    Record::BatchStart(BatchStart {
        run_id: "r".into(),
        batch_id: "b".into(),
        step_id: 1,
        planned: vec![ToolCallId("call".into())],
        mid: None,
        shown_tags: Vec::new(),
    })
}

fn stopped_outcome() -> Record {
    Record::ToolOutcome(ToolOutcome {
        run_id: "r".into(),
        batch_id: "b".into(),
        tool_call_id: ToolCallId("call".into()),
        outcome: CallOutcome::MaxSteps,
        result_digest: Digest([4; 32]),
        is_error: true,
        reason: None,
        finished_at_ms: None,
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: None,
        activity_watermark_ms: None,
    })
}

fn payer_validity_record_transitions(cipher: Cipher) {
    enum Before {
        Active,
        Ended,
        Empty,
        OpenBatch,
    }
    use Before::*;

    // Eligibility here is for run "r". The store can issue a token even without a current run;
    // only the actor decides whether the run is eligible to use it.
    let cases = [
        (Active, named_link(true), true, true, false),
        (Active, scoped_start("other", 2), true, false, true),
        (Active, run_end("r"), true, false, false),
        (Active, pause(), true, false, false),
        (
            Active,
            Record::CancelRequest(CancelRequest {
                run_id: "r".into(),
                at: CancelPoint::Now,
                reason: None,
            }),
            true,
            false,
            false,
        ),
        (Empty, adoption(), true, false, true),
        (
            Active,
            Record::HarnessFrozen(HarnessFrozen {
                move_id: "move-1".into(),
                request_key: "freeze-1".into(),
            }),
            true,
            false,
            false,
        ),
        (Active, hold(true, 1, None, 2), true, false, false),
        (
            Ended,
            Record::RestoreBoundary(RestoreBoundary { at_ms: 10 }),
            true,
            false,
            false,
        ),
        (
            Active,
            Record::Moved(Moved {
                move_id: "store-move:test".into(),
                source_activity_ms: 2,
                source_lineage: None,
            }),
            true,
            true,
            false,
        ),
        (
            Active,
            retention(RetentionEvent::Released),
            true,
            false,
            false,
        ),
        (
            Active,
            Record::ChangeIntent(ChangeIntent {
                change: Id128([14; 16]),
                kind: ChangeKind::LedgerSeal,
                cut: None,
            }),
            true,
            false,
            false,
        ),
        (
            OpenBatch,
            Record::BatchEnd(BatchEnd {
                run_id: "r".into(),
                batch_id: "b".into(),
            }),
            true,
            false,
            false,
        ),
        (Active, retention(RetentionEvent::Set), false, true, false),
        (Active, queued("another input"), false, true, false),
        (
            Active,
            Record::View(View {
                version: 1,
                checksum: "test view".into(),
                edits: json!([]).into(),
                built_through: None,
                new_signed: None,
                applied_by: None,
            }),
            false,
            true,
            false,
        ),
        (Active, event("unrelated"), false, true, false),
    ];
    block_on(async {
        for (before, record, revokes, eligible_after, scope_changes) in cases {
            let backend = MemoryBackend::default();
            let mut session = linked(&backend, cipher).await;
            let records = match before {
                Empty => Vec::new(),
                Active => vec![scoped_start("r", 1)],
                Ended => vec![scoped_start("r", 1), run_end("r")],
                OpenBatch => vec![scoped_start("r", 1), batch_start()],
            };
            if !records.is_empty() {
                session.append(&records, true).await.unwrap();
            }
            let token = issue(&mut session);
            let name = record.name();
            let before_scope = session.operations.owner.scope.clone();
            let eligible_before = eligible(&session.operations);
            assert_eq!(
                eligible_before,
                matches!(before, Active | OpenBatch),
                "{name}"
            );
            assert_eq!(revokes_payer(&record), revokes, "{name}");

            // End the tool batch using an outcome in the same append, not state visible before it.
            let first = if matches!(before, OpenBatch) {
                stopped_outcome()
            } else {
                event("first, unrelated")
            };
            assert!(!revokes_payer(&first));
            session.append(&[first, record], false).await.unwrap();
            let after = eligible(&session.operations);
            let changed_scope = before_scope != session.operations.owner.scope;
            assert_eq!(after, eligible_after, "{name}");
            assert_eq!(changed_scope, scope_changes, "{name}");
            if (eligible_before && !after) || changed_scope {
                assert!(
                    !token.is_valid(),
                    "{name} lost eligibility or changed scope"
                );
            }
            assert_eq!(token.is_valid(), !revokes, "{name}");
        }
    });
}

fn payer_validity_resume_never_revalidates_old_tokens(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = linked(&backend, cipher).await;
        session.append(&[scoped_start("r", 1)], true).await.unwrap();
        let token = issue(&mut session);
        session.append(&[pause()], true).await.unwrap();
        assert!(!eligible(&session.operations));
        assert!(!token.is_valid());
        let resumed = Record::Resumed(Resumed {
            run_id: "r".into(),
            resumed_from_seq: session.next_seq() - 1,
            messages: 0,
            model_steps: 0,
            tool_results: 0,
            redone: Vec::new(),
            indeterminate: Vec::new(),
            terminal_batch: None,
        });
        let step = Record::StepStart(StepStart {
            answer_check: None,
            run_id: "r".into(),
            step_id: 1,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        });
        session.append(&[resumed, step], true).await.unwrap();
        assert!(eligible(&session.operations));
        let fresh = issue(&mut session);
        assert!(!token.is_valid());
        session.seal(None, 3).await.unwrap();
        issue(&mut session);
        assert!(!fresh.is_valid());
        assert!(!token.is_valid());
    });
}
