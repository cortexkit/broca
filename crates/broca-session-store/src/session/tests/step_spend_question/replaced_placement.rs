use super::*;
use crate::record::AuthReplaced;

const MARKER: &str = "fixture-provider-step:0123456789abcdef";
const SECOND: &str = "fixture-provider-step:aaaaaaaaaaaaaaaa";
const THIRD: &str = "fixture-provider-step:bbbbbbbbbbbbbbbb";
const THIRD_PAYER: &str = "fixture-sign-in-c";

cipher_tests!(
    step_spend_question_reads_the_replacement_placement_after_a_seal,
    step_spend_question_and_key_search_share_one_synced_append,
);

fn marked_start() -> Record {
    let Record::RunStart(mut start) = start(RUN) else {
        unreachable!()
    };
    transitions::mark(&mut start);
    Record::RunStart(start)
}

fn replaced(previous: &str, current: &str, credential: &str) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        run_id: RUN.into(),
        ts_ms: None,
        auth_selection: json!({
            "credential_id": credential,
            "account_decision": {"path": "routed", "admission_id": current},
        }),
        replaces: Some(Box::new(AuthReplaced {
            admission_id: previous.into(),
            hold_id: None,
            issuer: None,
            used: true,
        })),
    })
}

fn placed(step_id: u64, id: &str, credential: &str) -> Record {
    build(
        StepSpendQuestionInput {
            step_id,
            placement_id: id.into(),
            credential_id: credential.into(),
            ..input(Placement)
        },
        terms(Placement),
    )
}

#[test]
fn step_spend_question_checks_a_replacement_in_its_batch_and_refuses_a_former_key() {
    let mut state = folded(&[marked_start(), auth(selection(PAYER)), started(RUN, 1)]);
    let original = placed(1, MARKER, PAYER);
    let second = placed(1, SECOND, NEXT_PAYER);
    assert!(state
        .check_step_spend_records(std::slice::from_ref(&second), false)
        .is_err());
    let batch = [original, replaced(MARKER, SECOND, NEXT_PAYER), second];
    state.check_step_spend_records(&batch, false).unwrap();
    for row in &batch {
        state.apply(row).unwrap();
    }
    state.apply(&step_end(RUN)).unwrap();
    state.apply(&started(RUN, 2)).unwrap();
    state.apply(&replaced(SECOND, THIRD, THIRD_PAYER)).unwrap();
    for id in [SECOND, "another-run:bbbbbbbbbbbbbbbb"] {
        let earlier = placed(2, id, THIRD_PAYER);
        assert!(state
            .check_step_spend_records(std::slice::from_ref(&earlier), false)
            .is_err());
        assert!(matches!(
            state.clone().apply(&earlier),
            Err(FoldError::StepSpendQuestion(_))
        ));
    }
    for id in [MARKER, THIRD] {
        let current = placed(2, id, THIRD_PAYER);
        state
            .check_step_spend_records(std::slice::from_ref(&current), false)
            .unwrap();
        state.clone().apply(&current).unwrap();
    }
}

fn step_spend_question_reads_the_replacement_placement_after_a_seal(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut empty = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        empty
            .require_record_feature(broca_records::floor::QUEUED_ADMISSION_FEATURE)
            .await
            .unwrap();
        // The marked opening normally comes from a queued send and its pause. The question
        // reader only needs the stored marker and the subsequent refreezes.
        raw_append(&empty, &[marked_start()]).await;
        drop(empty);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let question = placed(1, THIRD, THIRD_PAYER);
        session
            .append(
                &[
                    auth(selection(PAYER)),
                    started(RUN, 1),
                    replaced(MARKER, SECOND, NEXT_PAYER),
                ],
                true,
            )
            .await
            .unwrap();
        let pair = [replaced(SECOND, THIRD, THIRD_PAYER), question.clone()];
        assert!(session.append(&pair, false).await.is_err());
        session.append(&pair, true).await.unwrap();
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(saved(&reopened.operations), Some(body(&question)));
        assert!(reopened
            .head()
            .names(broca_records::floor::STEP_SPEND_QUESTION_FEATURE));
        assert!(!reopened
            .head()
            .names(broca_records::floor::KEY_SEARCH_FEATURE));
    });
}

fn step_spend_question_and_key_search_share_one_synced_append(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    start(RUN),
                    started(RUN, 1),
                    super::super::restore_boundary::attempt(RUN, 1, 10),
                ],
                true,
            )
            .await
            .unwrap();
        let mut terms = terms(Placement);
        terms["card"] = json!("never");
        let question = build(input(Placement), terms);
        let stage = crate::record::KeySearchStage::Asking;
        let mut search = crate::record::key_search::tests::fixture(RUN, stage);
        assert!(session
            .append(
                &[
                    question.clone(),
                    Record::KeySearch(Box::new(search.clone()))
                ],
                true
            )
            .await
            .is_err());
        search.terms = body(&question).terms().clone();
        let records = [question, Record::KeySearch(Box::new(search.clone()))];
        assert!(session.append(&records, false).await.is_err());
        session.append(&records, true).await.unwrap();
        assert!(saved(&session.operations).is_none());
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(saved(&reopened.operations).is_none());
        assert_eq!(
            reopened.operations.run.as_ref().and_then(Run::key_search),
            Some(&search)
        );
    });
}
