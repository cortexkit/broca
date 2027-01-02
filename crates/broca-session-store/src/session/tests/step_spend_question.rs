use broca_protocol::{PauseReason, RunFinishReason};
use broca_records::floor::STEP_SPEND_QUESTION_FEATURE;
use futures::executor::block_on;
use serde_json::{json, Value};

use super::restore_boundary::{log_bytes, run_start, step_end};
use super::session_hold::{raw_append, Root};
use super::{addr, deployment, event, triple};
use crate::backend::{LocalBackend, SessionBackend};
use crate::codec::Message as _;
use crate::fold::operations::{FoldError, Operations, Run};
use crate::keys::Cipher;
use crate::record::{
    AuthRefrozen, CancelPoint, CancelRequest, ConfigRefrozen, Pause, Record, Resumed, RunEnd,
    StepSpendPhase::{self, Extension, Lookup, Placement},
    StepSpendQuestion, StepSpendQuestionInput, StepStart, WriterOpened,
};
use crate::session::{Carry, Session, SessionError};

mod publication;
mod replaced_placement;
mod transitions;

cipher_tests!(
    step_spend_question_append_and_import_refuse_without_publication,
    step_spend_question_carry_uses_the_fold_in_carry_order,
    step_spend_question_mismatched_closers_refuse_before_append_and_carry,
    step_spend_question_cancel_retains_until_each_matching_closer,
    step_spend_question_refrozen_payer_starts_a_question_of_its_own,
    step_spend_question_stopped_completion_does_not_consume_the_step,
    step_spend_question_well_encoded_contradictions_are_typed_on_load,
    step_spend_question_carry_count_precedes_queue_validation,
);

const RUN: &str = "fixture-provider-step";
const PAYER: &str = "fixture-sign-in-a";
const NEXT_PAYER: &str = "fixture-sign-in-b";
const SENTINEL: &str = "private-fixture-sentinel";

fn selection(id: &str) -> Value {
    json!({"credential_id": id})
}

fn start(run_id: &str) -> Record {
    let Record::RunStart(mut start) = run_start(run_id) else {
        unreachable!()
    };
    start.auth_selection = Some(selection(PAYER));
    Record::RunStart(start)
}

fn started(run_id: &str, step_id: u64) -> Record {
    Record::StepStart(StepStart {
        run_id: run_id.into(),
        step_id,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
        answer_check: None,
    })
}

fn ended(run_id: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run_id.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn pause() -> Record {
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendCheck,
        ts_ms: Some(50),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn cancel() -> Record {
    Record::CancelRequest(CancelRequest {
        run_id: RUN.into(),
        at: CancelPoint::Now,
        reason: None,
    })
}

fn auth(value: Value) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: RUN.into(),
        ts_ms: None,
        auth_selection: value,
    })
}

fn input(phase: StepSpendPhase) -> StepSpendQuestionInput {
    StepSpendQuestionInput {
        run_id: RUN.into(),
        placement_id: RUN.into(),
        step_id: 1,
        issuer: SENTINEL.into(),
        credential_id: PAYER.into(),
        started_at_ms: 10,
        phase,
    }
}

fn terms(phase: StepSpendPhase) -> Value {
    let mut terms = json!({"est_cost_nanos": 0, "kind": "model"});
    if phase == Extension {
        terms["hold_id"] = json!("hold-a");
        terms["request_id"] = json!("extension-a");
    }
    terms
}

fn build(input: StepSpendQuestionInput, terms: Value) -> Record {
    Record::StepSpendQuestion(Box::new(
        StepSpendQuestion::new(input, &terms.to_string()).unwrap(),
    ))
}

fn question(phase: StepSpendPhase) -> Record {
    build(input(phase), terms(phase))
}

fn saved(operations: &Operations) -> Option<&StepSpendQuestion> {
    operations.run.as_ref().and_then(Run::step_spend_question)
}

fn body(record: &Record) -> &StepSpendQuestion {
    let Record::StepSpendQuestion(question) = record else {
        unreachable!()
    };
    question
}

fn folded(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

fn mismatch_records() -> Vec<Record> {
    let Record::StepEnd(mut wrong_step) = step_end(RUN) else {
        unreachable!()
    };
    wrong_step.step_id = 2;
    vec![
        started("other-run", 1),
        started(RUN, 2),
        step_end("other-run"),
        Record::StepEnd(wrong_step),
        ended("other-run"),
    ]
}

fn carry(records: &[Record]) -> Carry<'_> {
    Carry {
        records,
        ..Carry::default()
    }
}

type LocalSession<'a> = Session<&'a LocalBackend>;

async fn eligible_session(store: &LocalBackend, cipher: Cipher) -> LocalSession<'_> {
    let mut session = Session::create(store, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    session
        .append(&[start(RUN), started(RUN, 1)], true)
        .await
        .unwrap();
    session
}

async fn reopen<'a>(
    session: LocalSession<'a>,
    store: &'a LocalBackend,
    cipher: Cipher,
) -> LocalSession<'a> {
    session.close().await.unwrap();
    Session::load(store, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    head: (Vec<u8>, crate::backend::Version),
    log: Vec<u8>,
    features: Vec<String>,
    format: Option<Vec<u8>>,
    operations: Vec<u8>,
}

async fn snapshot(session: &LocalSession<'_>, root: &Root) -> Snapshot {
    Snapshot {
        head: session.backend.read_head(&addr()).await.unwrap().unwrap(),
        log: log_bytes(session).await,
        features: root.features(),
        format: root.format(),
        operations: session.operations.encode(),
    }
}

fn assert_refusal(error: SessionError) {
    assert!(
        matches!(error, SessionError::StepSpendQuestionRefused(_)),
        "{error:?}"
    );
    assert!(!format!("{error:?}").contains(SENTINEL));
}

async fn refused_append(
    session: &mut LocalSession<'_>,
    root: &Root,
    records: &[Record],
    sync: bool,
) {
    let before = snapshot(session, root).await;
    assert_refusal(session.append(records, sync).await.unwrap_err());
    assert_eq!(snapshot(session, root).await, before);
    assert!(!session.poisoned());
}

async fn refused_carry(session: &mut LocalSession<'_>, root: &Root, records: &[Record]) {
    let before = snapshot(session, root).await;
    assert_refusal(
        session
            .seal_carrying(None, &carry(records), 51)
            .await
            .unwrap_err(),
    );
    assert_eq!(snapshot(session, root).await, before);
    assert!(!session.poisoned());
}

fn step_spend_question_append_and_import_refuse_without_publication(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let lookup = question(Lookup);
        let one = std::slice::from_ref(&lookup);
        refused_append(&mut session, &root, one, false).await;
        let mixed = [event("unrelated"), lookup.clone()];
        refused_append(&mut session, &root, &mixed, true).await;
        let before = snapshot(&session, &root).await;
        let result = session.append_feed(&mixed, true).await;
        let Err(error) = result else {
            panic!("a media-feed append admitted a mixed batch");
        };
        assert_refusal(error);
        assert_eq!(snapshot(&session, &root).await, before);
        let oversized = build(
            StepSpendQuestionInput {
                issuer: SENTINEL.repeat(crate::segment::MAX_BLOCK / SENTINEL.len() + 1),
                ..input(Lookup)
            },
            terms(Lookup),
        );
        refused_append(&mut session, &root, std::slice::from_ref(&oversized), true).await;
        refused_carry(&mut session, &root, &[oversized]).await;
        // The queue's staging fold has no run and must not validate the step question.
        Operations::default().check_queue_record(&one[0]).unwrap();

        let prepared = session
            .prepare_import_without_receipt(&[start("import-fixture")], vec![], vec![])
            .await
            .unwrap();
        let before = snapshot(&session, &root).await;
        assert!(session.imported.lock().unwrap().is_none());
        assert_refusal(
            session
                .append_import_batch(&prepared, one)
                .await
                .unwrap_err(),
        );
        assert_refusal(
            session
                .append_from(crate::session::AppendSource::Import, one, true)
                .await
                .unwrap_err(),
        );
        assert!(session.imported.lock().unwrap().is_none());
        assert_eq!(snapshot(&session, &root).await, before);
        assert!(!session.poisoned());
        session.append(one, true).await.unwrap();
        assert_eq!(root.features(), [STEP_SPEND_QUESTION_FEATURE]);
        assert_eq!(session.head().features, [STEP_SPEND_QUESTION_FEATURE]);
        assert_eq!(saved(&session.operations), Some(body(&lookup)));

        let archive_root = Root::new();
        let archive_store = LocalBackend::new(&archive_root.0);
        let mut archive = Session::create_at_ordinal(
            &archive_store,
            addr(),
            triple(),
            &deployment(cipher),
            true,
            10,
            0,
        )
        .await
        .unwrap();
        let before = snapshot(&archive, &archive_root).await;
        // Refuse the record itself before archive-specific preparation or provenance checks.
        assert_refusal(
            archive
                .append_import_batch(&prepared, one)
                .await
                .unwrap_err(),
        );
        assert_eq!(snapshot(&archive, &archive_root).await, before);
        assert!(archive.imported.lock().unwrap().is_none());
        assert!(!archive.poisoned());
    });
}

/// A seal repeats records that are already in the log. Refusing one because this build would not
/// append it would keep a chat from a later build open for ever.
fn step_spend_question_carry_uses_the_fold_in_carry_order(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let lookup = question(Lookup);
        let extension = question(Extension);
        session
            .seal_carrying(None, &carry(&[lookup.clone(), extension.clone()]), 50)
            .await
            .unwrap();
        assert_eq!(session.head().features, [STEP_SPEND_QUESTION_FEATURE]);
        assert_eq!(root.features(), [STEP_SPEND_QUESTION_FEATURE]);
        let mut session = reopen(session, &store, cipher).await;
        assert_eq!(saved(&session.operations), Some(body(&extension)));
        session.seal(None, 52).await.unwrap();
        let backwards = [extension, lookup.clone()];
        refused_append(&mut session, &root, &backwards, true).await;
        session
            .seal_carrying(None, &carry(&backwards), 53)
            .await
            .unwrap();
        let session = reopen(session, &store, cipher).await;
        assert_eq!(saved(&session.operations), Some(body(&lookup)));
    });
}

fn step_spend_question_carry_count_precedes_queue_validation(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let too_many = usize::from(u16::MAX) + 1;
        let mut records = vec![event("quiet"); too_many];
        records[0] = question(Lookup);
        refused_carry(&mut session, &root, &records).await;
        let retry = super::spend_retry::valid_retry();
        let Record::QueuedSpendRetry(binding) = &retry else {
            unreachable!()
        };
        session
            .append(
                &[
                    super::restore_boundary::queued(binding.submission_id()),
                    retry.clone(),
                ],
                true,
            )
            .await
            .unwrap();
        refused_carry(&mut session, &root, &records).await;
        records[0] = retry;
        let before = snapshot(&session, &root).await;
        assert!(
            matches!(session.seal_carrying(None, &carry(&records), 52).await,
            Err(SessionError::Log(crate::log::LogError::BatchTooLarge(count))) if count == too_many)
        );
        assert_eq!(snapshot(&session, &root).await, before);
        assert!(!session.poisoned());
        session.append(&[question(Lookup)], true).await.unwrap();
    });
}

fn step_spend_question_mismatched_closers_refuse_before_append_and_carry(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let question = question(Placement);
        session
            .append(std::slice::from_ref(&question), true)
            .await
            .unwrap();
        for conflicting in mismatch_records() {
            let batch = [event("not published"), conflicting];
            refused_append(&mut session, &root, &batch, true).await;
            refused_carry(&mut session, &root, &batch).await;
        }
        refused_append(&mut session, &root, &[started(RUN, 2), step_end(RUN)], true).await;
        session.seal(None, 52).await.unwrap();
        let mut session = reopen(session, &store, cipher).await;
        assert_eq!(saved(&session.operations), Some(body(&question)));
        session
            .append(&[step_end(RUN), started(RUN, 2)], true)
            .await
            .unwrap();
        assert!(saved(&session.operations).is_none());

        let second = build(
            StepSpendQuestionInput {
                step_id: 2,
                ..input(Placement)
            },
            terms(Placement),
        );
        session.append(&[second], true).await.unwrap();
        session
            .append(
                &[ended(RUN), start("next-run"), started("next-run", 1)],
                true,
            )
            .await
            .unwrap();
        assert!(saved(&session.operations).is_none());

        let next = build(
            StepSpendQuestionInput {
                run_id: "next-run".into(),
                placement_id: "next-run".into(),
                ..input(Placement)
            },
            terms(Placement),
        );
        session.append(&[next], true).await.unwrap();
        session
            .append(
                &[start("replacement-run"), started("replacement-run", 1)],
                true,
            )
            .await
            .unwrap();
        assert!(saved(&session.operations).is_none());
    });
}

fn step_spend_question_cancel_retains_until_each_matching_closer(cipher: Cipher) {
    block_on(async {
        for closer in [step_end(RUN), ended(RUN), start("replacement")] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = eligible_session(&store, cipher).await;
            let lookup = question(Lookup);
            session
                .append(std::slice::from_ref(&lookup), true)
                .await
                .unwrap();
            // Sealing before the run records its spending-check pause must keep the question.
            session.seal(None, 50).await.unwrap();
            let mut session = reopen(session, &store, cipher).await;
            assert_eq!(saved(&session.operations), Some(body(&lookup)));
            let retained = [
                pause(),
                Record::Resumed(Resumed {
                    run_id: RUN.into(),
                    resumed_from_seq: session.next_seq() - 1,
                    messages: 0,
                    model_steps: 0,
                    tool_results: 0,
                    redone: vec![],
                    indeterminate: vec![],
                    terminal_batch: None,
                }),
                Record::WriterOpened(WriterOpened {
                    opening_agent_id: None,
                    generation: session.head().generation,
                }),
                started(RUN, 1),
                Record::ConfigRefrozen(ConfigRefrozen {
                    run_id: RUN.into(),
                    ts_ms: None,
                    renderer_version: 1,
                    render_config: json!({"fixture": true}),
                    context_limit: None,
                }),
                auth(selection(PAYER)),
                cancel(),
            ];
            for record in retained {
                session.append(&[record], true).await.unwrap();
                assert_eq!(saved(&session.operations), Some(body(&lookup)));
            }
            let extension = question(Extension);
            refused_append(&mut session, &root, std::slice::from_ref(&lookup), true).await;
            refused_append(&mut session, &root, std::slice::from_ref(&extension), true).await;
            session.seal(None, 52).await.unwrap();
            let mut session = reopen(session, &store, cipher).await;
            assert_eq!(saved(&session.operations), Some(body(&lookup)));
            assert_eq!(
                session.operations.run.as_ref().unwrap().cancel,
                Some(CancelPoint::Now)
            );
            refused_append(&mut session, &root, &[extension], true).await;
            session.append(&[closer], true).await.unwrap();
            assert!(saved(&session.operations).is_none());
        }
    });
}

fn step_spend_question_refrozen_payer_starts_a_question_of_its_own(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let lookup = question(Lookup);
        let extension = question(Extension);
        session
            .append(std::slice::from_ref(&lookup), true)
            .await
            .unwrap();
        session
            .append(&[auth(selection(NEXT_PAYER))], true)
            .await
            .unwrap();
        for record in [&lookup, &extension] {
            refused_append(&mut session, &root, std::slice::from_ref(record), true).await;
        }
        let mut session = reopen(session, &store, cipher).await;
        for record in [&lookup, &extension] {
            refused_append(&mut session, &root, std::slice::from_ref(record), true).await;
        }
        assert_eq!(saved(&session.operations), Some(body(&lookup)));

        let selection = json!({"credential_id": PAYER, "resolved_credential_id": NEXT_PAYER});
        session
            .append(&[auth(selection.clone())], true)
            .await
            .unwrap();
        let new_payer = build(
            StepSpendQuestionInput {
                credential_id: NEXT_PAYER.into(),
                ..input(Extension)
            },
            terms(Extension),
        );
        session.seal(None, 50).await.unwrap();
        let mut session = reopen(session, &store, cipher).await;
        assert_eq!(saved(&session.operations), Some(body(&lookup)));
        session
            .append(std::slice::from_ref(&new_payer), true)
            .await
            .unwrap();
        assert_eq!(saved(&session.operations), Some(body(&new_payer)));

        session
            .append(
                &[ended(RUN), start(RUN), started(RUN, 1), auth(selection)],
                true,
            )
            .await
            .unwrap();
        session
            .append(std::slice::from_ref(&new_payer), true)
            .await
            .unwrap();
        assert_eq!(saved(&session.operations), Some(body(&new_payer)));
    });
}

fn step_spend_question_stopped_completion_does_not_consume_the_step(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let question = question(Extension);
        session
            .append(std::slice::from_ref(&question), true)
            .await
            .unwrap();
        for (run_id, step_id) in [("other-run", 2), (RUN, 2), (RUN, 1)] {
            let Record::StepEnd(mut end) = step_end(run_id) else {
                unreachable!()
            };
            end.stopped = Some(true);
            end.step_id = step_id;
            end.call_count = 1;
            assert!(!end.by_model.is_empty());
            session.append(&[Record::StepEnd(end)], true).await.unwrap();
            assert!(session.operations.session_usage.is_none());
            let run = session.operations.run.as_ref().unwrap();
            assert_eq!(run.usage, broca_protocol::Usage::default());
            assert_eq!(run.completed_steps, 0);
            assert_eq!(saved(&session.operations), Some(body(&question)));
            assert_eq!(run.stop_met, run_id == RUN);
        }
        session.append(&[step_end(RUN)], true).await.unwrap();
        assert!(session.operations.session_usage.is_some());
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.usage.input_tokens, Some(10));
        assert_eq!(run.completed_steps, 1);
        assert!(saved(&session.operations).is_none());
    });
}

fn step_spend_question_well_encoded_contradictions_are_typed_on_load(cipher: Cipher) {
    block_on(async {
        for conflict in std::iter::once(question(Extension)).chain(mismatch_records()) {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            session.append(&[start(RUN)], true).await.unwrap();
            if !matches!(conflict, Record::StepSpendQuestion(_)) {
                session.append(&[started(RUN, 1)], true).await.unwrap();
                session.append(&[question(Lookup)], true).await.unwrap();
                session.seal(None, 50).await.unwrap();
            }
            raw_append(&session, &[conflict]).await;
            drop(session);
            let error = Session::load(&store, addr(), &triple(), &deployment(cipher))
                .await
                .err()
                .expect("contradictory replay");
            assert!(
                matches!(error, SessionError::StepSpendQuestionFold(_)),
                "{error:?}"
            );
            assert!(!format!("{error:?}").contains(SENTINEL));
        }
    });
}
