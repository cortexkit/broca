use super::*;
use std::sync::atomic::AtomicU64;

fn retraction() -> Record {
    Record::Retraction(Retraction {
        submission_id: SUBMISSION.into(),
        failure: None,
        ended: None,
    })
}

async fn append_from_actor(
    session: &mut Session<&MemoryBackend>,
    link: &mut RunLink,
    record: Record,
) {
    let records = [record];
    let first = session.append(&records, true).await.unwrap();
    link.note_own(first, &records);
}

async fn next_read(
    link: &mut RunLink,
    run: Pin<&mut impl Future<Output = QueuedExchangeResult>>,
) -> Request {
    let request = next_request(link, run).await;
    assert!(matches!(request, Request::CaughtUp { .. }));
    request
}

async fn wait_for_transport(
    arrived: oneshot::Receiver<()>,
    run: Pin<&mut impl Future<Output = QueuedExchangeResult>>,
) {
    broca_test_support::wait_for(
        "held routing call",
        async {
            tokio::select! {
                biased;
                result = run => panic!("the exchange finished before the routing call: {result:?}"),
                result = arrived => result.unwrap(),
            }
        },
        || "routing did not reach the held call".into(),
    )
    .await;
}

fn assert_refresh(answer: &QueuedExchangeResult, expected: RefreshFailure) {
    assert!(
        matches!(&answer.outcome, QueuedExchangeOutcome::Refresh(failure) if *failure == expected),
        "{answer:?}"
    );
}

#[tokio::test]
async fn removal_or_replacement_while_routing_is_held_discards_the_reply() {
    // After a changed placement an earlier approval may still pay for something, so the question's
    // admission isn't given back.
    let changed = json!({
        "code": "account_unservable", "detail": {"reason": "spending_placement_changed"}
    });
    for (actor_replaces, reply, gives_back) in [
        (false, AskReply::Grant, true),
        (true, AskReply::SpendingRefused, true),
        (false, AskReply::Refusal(changed), false),
    ] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        tokio::time::pause();
        let (arrived, send) = h.router.ask_reply.hold_next();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let reads = AtomicUsize::new(0);
        let clock = || {
            reads.fetch_add(1, Ordering::SeqCst);
            100
        };
        let mut input = inputs(
            &h.bind,
            proposal(|p| {
                p.as_object_mut().unwrap().remove("card");
            }),
        );
        input.now_ms = &clock;
        let mut run =
            std::pin::pin!(h.invoke(&mut writer, input, Instant::now() + ADMISSION_BUDGET));
        let entry = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, entry).await;
        let append = next_request(&mut link, run.as_mut()).await;
        assert!(matches!(append, Request::Append { .. }));
        serve(&mut session, &mut link, append).await;
        let saved = stored(&session.operations).clone();
        let pre_ask = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, pre_ask).await;
        wait_for_transport(arrived, run.as_mut()).await;
        assert!(h.router.released_ids().is_empty());

        let new = actor_replaces.then(|| {
            AccountQuestion::new(SUBMISSION, proposal(|p| p["admission_id"] = json!(SECOND)))
                .unwrap()
        });
        let record = new.as_ref().map_or_else(retraction, |question| {
            Record::QueuedAdmission(QueuedAdmission {
                submission_id: SUBMISSION.into(),
                previous_id: Some(RUN.into()),
                question: Box::new(question.clone()),
            })
        });
        append_from_actor(&mut session, &mut link, record).await;
        assert!(send.send(reply).is_ok());
        let post_ask = next_read(&mut link, run.as_mut()).await;
        assert!(h.router.released_ids().is_empty());
        serve(&mut session, &mut link, post_ask).await;
        let answer = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refresh(&answer, RefreshFailure::NoLongerCurrent);
        assert_eq!(answer.question.as_ref(), Some(&saved));
        assert_eq!(h.client.counters().get("routed"), 0);
        assert_eq!(h.client.counters().get("refused"), 0);
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        assert_eq!(h.router.ask_bodies().len(), 1);
        if gives_back {
            h.router.wait_for_releases(1).await;
            assert_eq!(h.router.released_ids(), [RUN]);
        } else {
            tokio::time::sleep(ADMISSION_BUDGET * 2).await;
            assert!(h.router.released_ids().is_empty());
        }
        let current = session
            .operations
            .queue
            .first()
            .and_then(|p| p.account_question.as_deref());
        assert_eq!(current, new.as_ref());
        tokio::time::resume();
    }
}

#[tokio::test]
async fn a_spending_refusal_is_discarded_when_the_final_refresh_is_unconfirmed() {
    for read_fails in [false, true] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        let (arrived, send) = h.router.ask_reply.hold_next();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let input = inputs(
            &h.bind,
            proposal(|p| {
                p.as_object_mut().unwrap().remove("card");
            }),
        );
        let mut run =
            std::pin::pin!(h.invoke(&mut writer, input, Instant::now() + ADMISSION_BUDGET));
        for _ in 0..3 {
            let request = next_request(&mut link, run.as_mut()).await;
            serve(&mut session, &mut link, request).await;
        }
        wait_for_transport(arrived, run.as_mut()).await;
        assert!(send.send(AskReply::SpendingRefused).is_ok());
        let final_read = next_read(&mut link, run.as_mut()).await;
        let expected = if read_fails {
            drop(final_read);
            RefreshFailure::ReadFailed
        } else {
            append_from_actor(&mut session, &mut link, queued(SUBMISSION)).await;
            serve(&mut session, &mut link, final_read).await;
            RefreshFailure::Unconfirmed(QuestionRefusal::AmbiguousPending)
        };
        let answer = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refresh(&answer, expected);
        assert_eq!(h.client.counters().get("refused"), 0);
        assert_eq!(h.router.ask_bodies().len(), 1);
        tokio::task::yield_now().await;
        assert!(h.router.released_ids().is_empty());
    }
}

#[tokio::test]
async fn grant_expiry_during_the_final_refresh_returns_no_start_authority() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    let saved = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let seq = session.next_seq();
    let now = AtomicU64::new(99);
    let reads = AtomicUsize::new(0);
    let clock = || {
        reads.fetch_add(1, Ordering::SeqCst);
        now.load(Ordering::SeqCst)
    };
    let mut input = inputs(&h.bind, unedited());
    input.now_ms = &clock;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut run = std::pin::pin!(h.invoke(&mut writer, input, Instant::now() + ADMISSION_BUDGET));
    for _ in 0..2 {
        let read = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, read).await;
    }
    let final_read = next_read(&mut link, run.as_mut()).await;
    assert_eq!(h.router.ask_bodies().len(), 2);
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    now.store(100, Ordering::SeqCst);
    serve(&mut session, &mut link, final_read).await;
    let result = finish(&mut session, &mut link, run.as_mut()).await;

    assert!(matches!(
        result.outcome,
        QueuedExchangeOutcome::Unusable(UnusableGrant::AdmissionExpired {
            admission_valid_until_ms: 100,
            proof,
        }) if proof.recheck(100) == GrantValidity::AdmissionExpired
    ));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(result.question.as_ref(), Some(&saved));
    assert_eq!(stored(&session.operations), &saved);
    assert_eq!(session.next_seq(), seq);
    assert_eq!(h.router.ask_bodies().len(), 2);
    assert_eq!(h.client.counters().get("routed"), 1);
    tokio::task::yield_now().await;
    assert!(h.router.released_ids().is_empty());
}

#[tokio::test]
async fn removal_before_the_ask_releases_only_the_selected_question() {
    for had_question in [false, true] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        if had_question {
            assert_routed(
                h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
                    .await,
            );
        }
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run = std::pin::pin!(h.invoke(
            &mut writer,
            inputs(&h.bind, unedited()),
            Instant::now() + ADMISSION_BUDGET
        ));
        let entry = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, entry).await;
        if !had_question {
            let append = next_request(&mut link, run.as_mut()).await;
            assert!(matches!(append, Request::Append { .. }));
            serve(&mut session, &mut link, append).await;
        }
        let saved = stored(&session.operations).clone();
        let pre_ask = next_read(&mut link, run.as_mut()).await;
        append_from_actor(&mut session, &mut link, retraction()).await;
        assert!(h.router.released_ids().is_empty());
        serve(&mut session, &mut link, pre_ask).await;
        let answer = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refresh(&answer, RefreshFailure::NoLongerCurrent);
        assert_eq!(answer.question.as_ref(), Some(&saved));
        assert_eq!(h.router.ask_bodies().len(), usize::from(had_question));
        h.router.wait_for_releases(1).await;
        assert_eq!(h.router.released_ids(), [RUN]);
        assert!(session.operations.queue.is_empty());
    }
}

#[tokio::test]
async fn removal_during_the_level_gate_wins_over_either_declaration() {
    for declared in [true, false] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        let tiered = || proposal(|p| p["service_tier"] = json!("standard"));
        let saved = assert_routed(
            h.run(&mut session, inputs(&h.bind, tiered()), ADMISSION_BUDGET)
                .await,
        );
        let (arrived, send) = h.router.tier_reply.hold_next();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run = std::pin::pin!(h.invoke(
            &mut writer,
            inputs(&h.bind, tiered()),
            Instant::now() + ADMISSION_BUDGET
        ));
        let entry = next_read(&mut link, run.as_mut()).await;
        assert_eq!(h.router.tier_calls.load(Ordering::SeqCst), 1);
        serve(&mut session, &mut link, entry).await;
        wait_for_transport(arrived, run.as_mut()).await;
        append_from_actor(&mut session, &mut link, retraction()).await;
        assert!(h.router.released_ids().is_empty());
        assert!(send.send(declared).is_ok());
        let after_gate = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, after_gate).await;
        let answer = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refresh(&answer, RefreshFailure::NoLongerCurrent);
        assert_eq!(answer.question.as_ref(), Some(&saved));
        assert_eq!(h.router.ask_bodies().len(), 1);
        assert_eq!(h.router.card_calls.load(Ordering::SeqCst), 1);
        assert_eq!(h.client.counters().get("tier_refused"), 0);
        h.router.wait_for_releases(1).await;
        assert_eq!(h.router.released_ids(), [RUN]);
    }
}

#[tokio::test]
async fn a_failed_refresh_does_not_prove_removal_or_cancel_predecessor_cleanup() {
    for (replace, after_ask) in [(false, false), (false, true), (true, false), (true, true)] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        if replace {
            assert_routed(
                h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
                    .await,
            );
        }
        tokio::time::pause();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let input = if replace {
            replacement(&h)
        } else {
            inputs(&h.bind, unedited())
        };
        let mut run =
            std::pin::pin!(h.invoke(&mut writer, input, Instant::now() + ADMISSION_BUDGET));
        let entry = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, entry).await;
        let append = next_request(&mut link, run.as_mut()).await;
        assert!(matches!(append, Request::Append { .. }));
        serve(&mut session, &mut link, append).await;
        let pre_ask = next_read(&mut link, run.as_mut()).await;
        let failed_read = if after_ask {
            serve(&mut session, &mut link, pre_ask).await;
            next_read(&mut link, run.as_mut()).await
        } else {
            pre_ask
        };
        drop(failed_read);
        let answer = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refresh(&answer, RefreshFailure::ReadFailed);
        assert_eq!(answer.question.as_ref(), Some(stored(&session.operations)));
        assert_eq!(
            h.router.ask_bodies().len(),
            usize::from(replace) + usize::from(after_ask)
        );
        assert_eq!(h.client.counters().get("routed"), u64::from(replace));
        tokio::task::yield_now().await;
        if replace {
            assert_ne!(id(stored(&session.operations)), RUN);
            h.router.wait_for_releases(1).await;
            assert_eq!(h.router.released_ids(), [RUN]);
            h.router.wait_for_releases(2).await;
            assert_eq!(h.router.released_ids(), [RUN, RUN]);
        } else {
            assert!(h.router.released_ids().is_empty());
        }
        tokio::time::resume();
    }
}

#[tokio::test]
async fn invalid_ambiguous_and_unreadable_entry_state_never_releases_the_old_id() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    let saved = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let mut invalid = replacement(&h);
    invalid.run_id = "foreign-run";
    let rejected = h.run(&mut session, invalid, ADMISSION_BUDGET).await;
    assert!(matches!(
        rejected.outcome,
        QueuedExchangeOutcome::QuestionRefused(QuestionRefusal::RunBinding)
    ));

    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut run = std::pin::pin!(h.invoke(
        &mut writer,
        replacement(&h),
        Instant::now() + ADMISSION_BUDGET
    ));
    drop(next_read(&mut link, run.as_mut()).await);
    let unreadable = finish(&mut session, &mut link, run.as_mut()).await;
    assert_refresh(&unreadable, RefreshFailure::ReadFailed);
    assert!(unreadable.question.is_none());
    assert_eq!(stored(&session.operations), &saved);

    session.append(&[queued(SUBMISSION)], true).await.unwrap();
    assert_eq!(session.operations.queue.len(), 2);
    let before = session.next_seq();
    let rejected = h.run(&mut session, replacement(&h), ADMISSION_BUDGET).await;
    assert!(matches!(
        rejected.outcome,
        QueuedExchangeOutcome::QuestionRefused(QuestionRefusal::AmbiguousPending)
    ));
    assert_eq!(stored(&session.operations), &saved);
    assert_eq!(session.next_seq(), before);
    assert_eq!(h.router.ask_bodies().len(), 1);
    tokio::task::yield_now().await;
    assert!(h.router.released_ids().is_empty());
}

#[tokio::test]
async fn expiry_during_the_pre_ask_refresh_keeps_the_replacement_and_never_asks() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let deadline = Instant::now() + Duration::from_millis(100);
    let mut run = std::pin::pin!(h.invoke(&mut writer, replacement(&h), deadline));
    let append = hold_replacement(&mut session, &mut link, run.as_mut()).await;
    serve(&mut session, &mut link, append).await;
    let saved = stored(&session.operations).clone();
    assert_ne!(id(&saved), RUN);
    let pre_ask = next_read(&mut link, run.as_mut()).await;
    assert!(Instant::now() < deadline);
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [RUN]);

    tokio::time::advance(Duration::from_millis(101)).await;
    assert!(futures::poll!(run.as_mut()).is_pending());
    serve(&mut session, &mut link, pre_ask).await;
    let answer = finish(&mut session, &mut link, run.as_mut()).await;
    assert_refusal(
        &answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(100)),
    );
    assert_eq!(answer.question.as_ref(), Some(&saved));
    assert_eq!(stored(&session.operations), &saved);
    assert_eq!(h.router.ask_bodies().len(), 1);
    assert_eq!(h.router.card_calls.load(Ordering::SeqCst), 1);
    assert_eq!(h.router.released_ids(), [RUN]);
}

#[tokio::test]
async fn blocked_unscoped_release_does_not_delay_the_scoped_replacement_ask() {
    let authorized = scope();
    let h = Harness::new(Cipher::None, Some(&authorized)).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    assert_routed(
        h.run(
            &mut session,
            scoped_input(&h, &authorized, unedited()),
            ADMISSION_BUDGET,
        )
        .await,
    );
    let scoped = &h.router.scoped.as_ref().unwrap().router;
    let (arrived, send) = h.router.release_reply.hold_next();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut fresh = unedited();
    fresh.model = "changed-model".into();
    let mut input = scoped_input(&h, &authorized, fresh);
    input.indications.person_changed_choice = true;
    let mut run = std::pin::pin!(h.invoke(&mut writer, input, Instant::now() + ADMISSION_BUDGET));
    let append = hold_replacement(&mut session, &mut link, run.as_mut()).await;
    serve(&mut session, &mut link, append).await;
    let pre_ask = next_read(&mut link, run.as_mut()).await;
    wait_for_transport(arrived, run.as_mut()).await;
    serve(&mut session, &mut link, pre_ask).await;
    let saved = assert_routed(finish(&mut session, &mut link, run.as_mut()).await);
    // Completing the exchange did not require a reply or time out the held release.
    assert!(send.send(()).is_ok());
    assert_eq!(stored(&session.operations), &saved);
    assert_ne!(id(&saved), RUN);
    assert!(h.router.ask_bodies().is_empty());
    assert!(scoped.released_ids().is_empty());
    let released = h.router.released_ids();
    assert!(!released.is_empty());
    assert!(released.iter().all(|id| id == RUN));
}

#[tokio::test]
async fn removal_after_lost_reply_and_short_repeat_releases_again_after_the_first_deadline() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let first_deadline = Instant::now() + ADMISSION_BUDGET;
    let saved = {
        let (arrived, send) = h.router.ask_reply.hold_next();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run =
            std::pin::pin!(h.invoke(&mut writer, inputs(&h.bind, unedited()), first_deadline));
        let entry = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, entry).await;
        let append = next_request(&mut link, run.as_mut()).await;
        assert!(matches!(append, Request::Append { .. }));
        serve(&mut session, &mut link, append).await;
        let pre_ask = next_read(&mut link, run.as_mut()).await;
        serve(&mut session, &mut link, pre_ask).await;
        wait_for_transport(arrived, run.as_mut()).await;
        assert!(send.send(AskReply::Lost).is_ok());
        let outcome = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refusal(
            &outcome,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
        );
        let saved = outcome.question.unwrap();
        assert_eq!(stored(&session.operations), &saved);
        saved
    };
    let short = Duration::from_millis(125);
    {
        let (arrived, send) = h.router.ask_reply.hold_next();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut run = std::pin::pin!(h.invoke(
            &mut writer,
            inputs(&h.bind, unedited()),
            Instant::now() + short
        ));
        for _ in 0..2 {
            let read = next_read(&mut link, run.as_mut()).await;
            serve(&mut session, &mut link, read).await;
        }
        wait_for_transport(arrived, run.as_mut()).await;
        let outcome = finish(&mut session, &mut link, run.as_mut()).await;
        assert_refusal(
            &outcome,
            ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(125)),
        );
        assert_eq!(outcome.question.as_ref(), Some(&saved));
        assert_eq!(stored(&session.operations), &saved);
        assert!(send.send(AskReply::Grant).is_err());
        tokio::task::yield_now().await;
        assert!(h.router.released_ids().is_empty());
    }
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut run = std::pin::pin!(h.invoke(
        &mut writer,
        inputs(&h.bind, unedited()),
        Instant::now() + short
    ));
    let entry = next_read(&mut link, run.as_mut()).await;
    serve(&mut session, &mut link, entry).await;
    let pre_ask = next_read(&mut link, run.as_mut()).await;
    append_from_actor(&mut session, &mut link, retraction()).await;
    let removal = Instant::now();
    assert!(removal < first_deadline);
    serve(&mut session, &mut link, pre_ask).await;
    let outcome = finish(&mut session, &mut link, run.as_mut()).await;
    assert_refresh(&outcome, RefreshFailure::NoLongerCurrent);
    assert_eq!(outcome.question.as_ref(), Some(&saved));
    let asks = h.router.ask_bodies();
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[0], asks[1]);
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [RUN]);

    tokio::time::sleep_until(first_deadline).await;
    assert_eq!(h.router.released_ids(), [RUN]);
    h.router.wait_for_releases(2).await;
    let releases = h.router.releases.lock().unwrap();
    assert_eq!(releases[1].0, RUN);
    assert!(releases[1].1 >= removal + ADMISSION_BUDGET);
}
