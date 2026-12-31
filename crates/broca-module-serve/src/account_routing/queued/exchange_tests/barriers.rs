use super::*;
use broca_session_store::record::Retraction;
use std::{future::Future, pin::Pin};

#[path = "state.rs"]
mod state;

fn replacement(h: &Harness) -> QueuedQuestionInput<'_> {
    let mut fresh = unedited();
    fresh.model = "changed-model".into();
    let mut input = inputs(&h.bind, fresh);
    input.indications.person_changed_choice = true;
    input
}

async fn next_request(
    link: &mut RunLink,
    run: Pin<&mut impl Future<Output = QueuedExchangeResult>>,
) -> Request {
    broca_test_support::wait_for(
        "queued exchange writer request",
        async {
            tokio::select! {
                biased;
                result = run => panic!("the exchange finished before its writer request: {result:?}"),
                request = link.next() => request.unwrap(),
            }
        },
        || "the exchange returned neither a writer request nor a result".into(),
    )
    .await
}

async fn hold_replacement(
    session: &mut Session<&MemoryBackend>,
    link: &mut RunLink,
    mut run: Pin<&mut impl Future<Output = QueuedExchangeResult>>,
) -> Request {
    let read = next_request(link, run.as_mut()).await;
    assert!(matches!(read, Request::CaughtUp { .. }));
    serve(session, link, read).await;
    let append = next_request(link, run).await;
    assert!(
        matches!(&append, Request::Append { records, barrier: true, .. }
        if matches!(records.as_slice(), [Record::QueuedAdmission(record)]
            if record.previous_id.as_deref() == Some(RUN)))
    );
    append
}

async fn finish(
    session: &mut Session<&MemoryBackend>,
    link: &mut RunLink,
    run: Pin<&mut impl Future<Output = QueuedExchangeResult>>,
) -> QueuedExchangeResult {
    let actor = async {
        while let Some(request) = link.next().await {
            assert!(
                matches!(request, Request::CaughtUp { .. }),
                "no second append"
            );
            serve(session, link, request).await;
        }
    };
    broca_test_support::wait_for(
        "queued exchange result",
        async {
            tokio::select! {
                result = run => result,
                () = actor => unreachable!("the writer should still be attached"),
            }
        },
        || "the exchange did not finish while the actor served refreshes".into(),
    )
    .await
}

#[tokio::test]
async fn a_held_barrier_outlasts_the_routing_deadline_without_dispatch_or_release() {
    let h = Harness::new(Cipher::XChaCha20Poly1305, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let original = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let seq = session.next_seq();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let deadline = Instant::now() + Duration::from_millis(100);
    let mut run = std::pin::pin!(h.invoke(&mut writer, replacement(&h), deadline));
    let append = hold_replacement(&mut session, &mut link, run.as_mut()).await;
    assert_eq!(h.router.ask_bodies().len(), 1);
    assert!(h.router.released_ids().is_empty());

    tokio::time::advance(Duration::from_millis(101)).await;
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(h.router.ask_bodies().len(), 1);
    assert!(h.router.released_ids().is_empty());
    assert_eq!(stored(&session.operations), &original);
    assert_eq!(session.next_seq(), seq);

    serve(&mut session, &mut link, append).await;
    let release_at = Instant::now();
    let read = next_request(&mut link, run.as_mut()).await;
    assert!(matches!(read, Request::CaughtUp { .. }));
    // The following read is still held; predecessor cleanup must already be independent of it.
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [RUN]);
    serve(&mut session, &mut link, read).await;
    let answer = finish(&mut session, &mut link, run.as_mut()).await;
    assert_refusal(
        &answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(100)),
    );
    assert_eq!(answer.question.as_ref(), Some(stored(&session.operations)));
    assert_ne!(id(answer.question.as_ref().unwrap()), RUN);
    assert_eq!(session.next_seq(), seq + 1);
    assert_eq!(h.router.ask_bodies().len(), 1);

    tokio::time::advance(
        (release_at + ADMISSION_BUDGET - Duration::from_millis(1))
            .saturating_duration_since(Instant::now()),
    )
    .await;
    assert_eq!(h.router.released_ids(), [RUN]);
    tokio::time::advance(Duration::from_millis(2)).await;
    h.router.wait_for_releases(2).await;
    assert_eq!(h.router.released_ids(), [RUN, RUN]);
    assert!(h.router.releases.lock().unwrap()[1].1 >= release_at + ADMISSION_BUDGET);
}

#[tokio::test]
async fn failed_and_unacknowledged_barriers_do_not_ask_or_release() {
    for (cipher, acknowledge) in [(Cipher::None, true), (Cipher::XChaCha20Poly1305, false)] {
        let h = Harness::new(cipher, None).await;
        let mut session = h.store.create().await;
        let original = assert_routed(
            h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
                .await,
        );
        let before = session.next_seq();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run = std::pin::pin!(h.invoke(
            &mut writer,
            replacement(&h),
            Instant::now() + ADMISSION_BUDGET
        ));
        let append = hold_replacement(&mut session, &mut link, run.as_mut()).await;
        if acknowledge {
            h.store.backend.fail_once(0);
            serve(&mut session, &mut link, append).await;
        } else {
            let Request::Append {
                records,
                barrier,
                queued_start: None,
                reply,
            } = append
            else {
                unreachable!()
            };
            session.append(&records, barrier).await.unwrap();
            // Routing cannot infer the commit from a writer whose durable reply never arrived.
            drop(reply);
        }
        let answer = tokio::select! {
            outcome = run.as_mut() => outcome,
            _ = link.next() => panic!("the exchange retried a failed barrier"),
        };
        assert!(
            matches!(answer.outcome, QueuedExchangeOutcome::AppendFailed),
            "{answer:?}"
        );
        assert_eq!(h.router.ask_bodies().len(), 1);
        tokio::task::yield_now().await;
        assert!(h.router.released_ids().is_empty());
        drop(session);
        let mut reopened = h.store.reopen().await;
        // Opening a writer adds its own record. Inspect the entire suffix to distinguish it
        // from the exchange's append, rather than translating a record count into durability.
        let suffix: Vec<_> = reopened
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|(seq, _)| *seq >= before)
            .map(|(_, record)| record)
            .collect();
        if acknowledge {
            assert!(matches!(suffix.as_slice(), [Record::WriterOpened(_)]));
            assert_eq!(stored(&reopened.operations), &original);
        } else {
            assert!(
                matches!(suffix.as_slice(), [Record::QueuedAdmission(record), Record::WriterOpened(_)]
                if Some(record.question.as_ref()) == answer.question.as_ref())
            );
            assert_eq!(Some(stored(&reopened.operations)), answer.question.as_ref());
            let after_reopen = reopened.next_seq();
            let replayed = assert_routed(
                h.run(&mut reopened, replacement(&h), ADMISSION_BUDGET)
                    .await,
            );
            assert_eq!(Some(&replayed), answer.question.as_ref());
            assert_eq!(reopened.next_seq(), after_reopen);
            assert_eq!(h.router.ask_bodies().len(), 2);
        }
    }
}

#[tokio::test]
async fn the_actor_can_replace_or_remove_the_queue_entry_before_the_barrier() {
    for replace in [false, true] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        assert_routed(
            h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
                .await,
        );
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run = std::pin::pin!(h.invoke(
            &mut writer,
            replacement(&h),
            Instant::now() + ADMISSION_BUDGET
        ));
        let append = hold_replacement(&mut session, &mut link, run.as_mut()).await;
        let external = if replace {
            let fresh = proposal(|p| p["admission_id"] = json!(SECOND));
            Record::QueuedAdmission(QueuedAdmission {
                submission_id: SUBMISSION.into(),
                previous_id: Some(RUN.into()),
                question: Box::new(AccountQuestion::new(SUBMISSION, fresh).unwrap()),
            })
        } else {
            Record::Retraction(Retraction {
                submission_id: SUBMISSION.into(),
                failure: None,
                ended: None,
            })
        };
        let first = session
            .append(std::slice::from_ref(&external), true)
            .await
            .unwrap();
        link.note_own(first, std::slice::from_ref(&external));
        let before = session.next_seq();
        serve(&mut session, &mut link, append).await;
        let answer = tokio::select! {
            outcome = run.as_mut() => outcome,
            _ = link.next() => panic!("the exchange retried a refused conditional append"),
        };
        assert!(
            matches!(answer.outcome, QueuedExchangeOutcome::AppendFailed),
            "{answer:?}"
        );
        assert_eq!(h.router.ask_bodies().len(), 1);
        tokio::task::yield_now().await;
        assert!(h.router.released_ids().is_empty());
        session.close().await.unwrap();
        let reopened = h.store.reopen().await;
        let ledger = reopened.open_log_records().await.unwrap();
        let suffix = &ledger[ledger.partition_point(|(seq, _)| *seq < first)..];
        assert!(
            matches!(suffix, [(actor_seq, record), (open_seq, Record::WriterOpened(_))]
            if *actor_seq == first && record == &external && *open_seq == before)
        );
        if replace {
            assert_eq!(id(stored(&reopened.operations)), SECOND);
        } else {
            assert!(reopened.operations.queue.is_empty());
        }
    }
}

#[tokio::test]
async fn an_elapsed_entry_deadline_leaves_even_an_invalid_input_unread() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    for (has_question, valid_binding) in [(false, true), (true, true), (true, false)] {
        if has_question && session.operations.queue[0].account_question.is_none() {
            assert_routed(
                h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
                    .await,
            );
        }
        let before = session.next_seq();
        let mut input = inputs(&h.bind, unedited());
        if !valid_binding {
            input.run_id = "foreign-run";
        }
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let answer = tokio::select! {
            answer = h.invoke(&mut writer, input, Instant::now()) => answer,
            _ = link.next() => panic!("the exchange queried the writer after its entry deadline"),
        };
        assert_refusal(
            &answer,
            ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(0)),
        );
        assert!(answer.question.is_none());
        assert_eq!(session.next_seq(), before);
        assert_eq!(h.router.ask_bodies().len(), usize::from(has_question));
        assert!(h.router.released_ids().is_empty());
    }
}
