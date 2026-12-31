use broca_session_store::backend::MemoryBackend;
use broca_session_store::session::Reverted;

use super::super::ReadError;
use super::*;

#[tokio::test]
async fn revert_replaces_the_source_and_requires_the_resends_run_stamp() {
    for cipher in Cipher::ALL {
        for contract in [false, true] {
            for stamp in [None, Some(RUN)] {
                check_revert(cipher, contract, stamp).await;
            }
        }
    }
}

async fn check_revert(cipher: Cipher, contract: bool, stamp: Option<&str>) {
    let fixture = Fixture::new(cipher);
    let backend = MemoryBackend::default();
    let mut writer = fixture.create(&backend).await;
    let plan = people(&[PERSON]);
    let marks = json!({"notice": false});
    let mut old = opening(PREVIOUS, contract);
    old.submission_id = Some("abandoned-submission".into());
    writer
        .append(
            &[queued(
                "abandoned-submission",
                json!({"sent_by": principal(PERSON)}),
                Some(marks.clone()),
            )],
            true,
        )
        .await
        .unwrap();
    let target = writer.message_id(2);
    writer
        .append(
            &[
                Record::RunStart(old),
                input(PREVIOUS, Role::User, Placement::RunInput),
                entry_facts(
                    1,
                    &target,
                    Some(PREVIOUS),
                    Some(PERSON),
                    Some(marks.clone()),
                ),
                end(PREVIOUS),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        candidates(&writer, PREVIOUS, "answer", &plan)
            .await
            .unwrap(),
        proven(&target, 1, vec![])
    );

    let mut resend = opening(RUN, contract);
    resend.send_id = Some("edited-send".into());
    resend.principal = Some(principal(PERSON));
    resend.message_marks = Some(marks.clone());
    let Record::Input(mut edited) = input(RUN, Role::User, Placement::RunInput) else {
        unreachable!()
    };
    edited.message = Message::new(Role::User, vec![text("edited words")]).into();
    // The compaction layout requires a part-number high-water mark on revert. This fixture
    // has no numbered parts.
    let tag_high = contract.then_some(0);
    let Reverted::Applied { mid, ordinal, .. } = writer
        .revert(
            &target,
            vec![
                Record::RunStart(resend),
                Record::Input(edited),
                entry_facts(0, "", stamp, Some(PERSON), Some(marks)),
            ],
            tag_high,
            100,
        )
        .await
        .unwrap()
    else {
        panic!("expected a committed revert")
    };
    assert_eq!(ordinal, 1);
    assert_ne!(mid, target);

    // The revert replaces the open log without restoring the writer's kept records.
    let committed = writer.position();
    let view = fixture.view(backend.snapshot()).await;
    assert_eq!(view.position(), committed);
    let expected = if stamp.is_some() {
        proven(&mid, ordinal, vec![])
    } else {
        Outcome::Unproven {
            reason: Reason::PlacementFacts,
        }
    };
    check_reverted_view(&view, &plan, expected.clone()).await;
    for view in fixture.sealed_and_cold(&backend, writer).await {
        check_reverted_view(&view, &plan, expected.clone()).await;
    }
}

async fn check_reverted_view<B: SessionBackend>(
    view: &Session<B>,
    plan: &[PlanSender],
    expected: Outcome,
) {
    assert_query(view, "answer", plan, expected).await;
    assert!(matches!(
        candidates(view, PREVIOUS, "answer", plan).await,
        Err(ReadError::WrongRun)
    ));
}
