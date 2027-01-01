use super::tests::{
    bind, deployment, executor, idle, reopen, send, text_step, texts, triple, untooled, ADDR,
};
use super::*;
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::codec::{Raw, Value};
use broca_session_store::fold::operations::Pending;
use broca_session_store::record::{
    AccountQuestion, AccountWait, AccountWaitReason, DeliveryOrdered, PromoteOutcome,
    QueuedSpendRetry, SendPromoted, SendWaitReason, SendWaiting,
};
use serde_json::json;

pub(super) mod admission;
mod promotion_and_retraction;
mod refusal_orders;
mod repeat;

const FRONT: &str = "sub-front";
const NEXT: &str = "sub-following";
type Stored = Session<&'static MemoryBackend>;

async fn fresh() -> (Stored, &'static MemoryBackend, SharedParts) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(backend, addr(), triple(), &deployment(), false)
        .await
        .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    (session, backend, parts)
}

fn addr() -> SessionAddr {
    SessionAddr(ADDR.into())
}

fn send_record(parts: &mut SharedParts, id: &str, text: &str, guarded: bool) -> Record {
    let mut queued = queue::queued_send(
        id,
        Some(&format!("key-{id}")),
        &untooled(text),
        &Default::default(),
        Default::default(),
        None,
        parts,
    )
    .unwrap();
    if guarded {
        let mut request = queued.request.as_ref().unwrap().parse();
        request["service_tier_level"] = serde_json::Value::Null;
        queued.request = Some(request.into());
        queued.delivery = Some("selected_turn".into());
        queued.replaces_send_id = Some("prior-send".into());
    }
    Record::QueuedSend(queued)
}

fn retract_record(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

async fn select_reader(session: &mut Session<impl SessionBackend>, parts: &mut SharedParts) {
    let id = "sub-removed-guard";
    session
        .append(
            &[
                send_record(parts, id, "removed fixture", true),
                retract_record(id),
            ],
            true,
        )
        .await
        .unwrap();
}

fn vault_wait(id: &str, first_ms: u64) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: first_ms,
        waiting: true,
        at_ms: first_ms,
    })
}

fn spend_retry(id: &str) -> Box<QueuedSpendRetry> {
    const QUESTION: &str = include_str!(
        "../../../broca-session-store/src/record/account_question/account_question.golden.json"
    );
    let question = QUESTION.trim_end().replace(
        "fixture-run:",
        &format!("{}:", id.strip_prefix("sub-").unwrap()),
    );
    let question = AccountQuestion::read(Raw::Len(question.as_bytes())).unwrap();
    Box::new(QueuedSpendRetry::new(id.into(), question, "choice".into(), 1, 100, 2).unwrap())
}

async fn assert_no_dispatch(
    backend: &'static MemoryBackend,
    parts: &SharedParts,
    send_another: bool,
) -> Stored {
    let runner = Arc::new(executor(vec![text_step("a1", "answer")], None));
    let (commands, actor) = reopen(backend, runner.clone(), parts).await;
    idle(&commands).await;
    if send_another {
        let outcome = send(&commands, "r-new", "a later message").await;
        assert!(
            matches!(outcome, SendOutcome::Pending { .. }),
            "{outcome:?}"
        );
        idle(&commands).await;
    }
    drop(commands);
    let session = actor.await.unwrap();
    assert!(runner.rebuild_points.lock().unwrap().is_empty());
    assert!(runner.provider.inner.calls().is_empty());
    assert!(session.operations().run.is_none());
    session
}

#[tokio::test]
async fn selected_turn_holds_stored_waits_and_later_commands_on_each_open() {
    let (mut session, backend, mut parts) = fresh().await;
    let mut account = send_record(&mut parts, "sub-account", "account wait", true);
    if let Record::QueuedSend(send) = &mut account {
        send.wait_for_account = Some(true);
    }
    session
        .append(
            &[
                send_record(&mut parts, FRONT, "vault wait", true),
                vault_wait(FRONT, 1),
                account,
                Record::AccountWait(AccountWait {
                    submission_id: "sub-account".into(),
                    pool_reset: None,
                    since_ms: 1,
                    cause_since_ms: 1,
                    reason: AccountWaitReason::AccountLimit,
                    next_ms: Some(2),
                }),
                send_record(&mut parts, "sub-spending", "spending retry", true),
                send_record(&mut parts, NEXT, "following message", false),
            ],
            true,
        )
        .await
        .unwrap();
    session.operations.queue[2].spend_retry = Some(spend_retry("sub-spending"));
    for pending in &mut session.operations.queue[..3] {
        pending.selected_turn = None;
    }
    session.seal(None, 3).await.unwrap();
    let expected = session.operations().queue.clone();
    assert!(expected[0].vault_wait().is_some());
    assert!(expected[1].account_wait.is_some());
    assert!(expected[2].spend_retry.is_some());
    let seq = session.next_seq();
    session.close().await.unwrap();

    let session = assert_no_dispatch(backend, &parts, false).await;
    let tail: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(at, _)| *at >= seq)
        .collect();
    assert!(
        matches!(tail.as_slice(), [(at, Record::WriterOpened(_))] if *at == seq),
        "{tail:?}"
    );
    assert_eq!(session.operations().queue, expected);
    drop(session);

    let session = assert_no_dispatch(backend, &parts, true).await;
    assert_eq!(&session.operations().queue[..expected.len()], &expected);
    let tail = session.open_log_records().await.unwrap();
    assert!(!tail
        .iter()
        .any(|(_, record)| matches!(record, Record::Retraction(_) | Record::SendEnded(_))));
    assert_eq!(session.operations().queue.len(), expected.len() + 1);
}

async fn seed_ordered_front(
    guarded: bool,
    bound: bool,
    with_follower: bool,
) -> (&'static MemoryBackend, SharedParts, Pending) {
    const FUTURE: u64 = 4_102_444_800_000;
    let (mut session, backend, mut parts) = fresh().await;
    select_reader(&mut session, &mut parts).await;
    let mut records = Vec::new();
    if !guarded {
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: FRONT.into(),
            order: json!({"modes":["tool_result"], "expires_at_ms": FUTURE}),
            sent_by: None,
        }));
    }
    records.push(send_record(&mut parts, FRONT, "ordered front", guarded));
    if with_follower {
        records.push(send_record(&mut parts, NEXT, "plain follower", false));
    }
    session.append(&records, true).await.unwrap();
    // The order can disagree with the ledger in a checkpoint whose queue lost the marker.
    let pending = &mut session.operations.queue[0];
    pending.selected_turn = None;
    pending.ordered = true;
    pending.waits_for_run = Some(true);
    pending.expires_at_ms = Some(FUTURE);
    pending.spend_retry = bound.then(|| spend_retry(FRONT));
    session.seal(None, 1).await.unwrap();
    let front = session.operations().queue[0].clone();
    session.close().await.unwrap();
    (backend, parts, front)
}

#[tokio::test]
async fn selected_turn_resolves_a_missing_marker_before_passing_an_order() {
    for (guarded, bound) in [(true, true), (true, false), (false, true), (false, false)] {
        let (backend, parts, front) = seed_ordered_front(guarded, bound, true).await;
        if guarded {
            let session = assert_no_dispatch(backend, &parts, true).await;
            assert_eq!(session.operations().queue[0], front);
            assert_eq!(session.operations().queue[1].submission_id, NEXT);
            assert_eq!(session.operations().queue.len(), 3);
        } else {
            let runner = Arc::new(executor(vec![text_step("a1", "answer")], None));
            let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
            idle(&commands).await;
            drop(commands);
            let session = actor.await.unwrap();
            assert_eq!(session.operations().queue, [front]);
            let run = session.operations().run.as_ref().unwrap();
            assert_eq!(
                run.start.as_ref().unwrap().submission_id.as_deref(),
                Some(NEXT)
            );
            assert_eq!(runner.provider.inner.calls().len(), 1);
        }
    }
}

#[tokio::test]
async fn selected_turn_idle_admission_does_not_use_an_earlier_orders_cached_answer() {
    for (guarded, bound) in [(true, true), (true, false), (false, true), (false, false)] {
        let (backend, parts, front) = seed_ordered_front(guarded, bound, false).await;
        let session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let runner = Arc::new(executor(vec![text_step("a1", "answer")], None));
        let actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
        // An earlier occurrence answered the opposite way for the same ID.
        actor.ordered_starts.lock().unwrap().insert(
            FRONT.into(),
            (actor.session.operations().queue_occurrences, !guarded),
        );
        let (sender, receiver) = mpsc::unbounded_channel();
        let commands = tests::Commands::over(sender, backend);
        let served = tokio::spawn(actor.serve(receiver));
        let outcome = send(&commands, "r-new", "a later message").await;
        if guarded {
            assert!(
                matches!(outcome, SendOutcome::Pending { .. }),
                "{outcome:?}"
            );
        } else {
            assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        }
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        assert_eq!(
            session.operations().queue.len(),
            if guarded { 2 } else { 1 }
        );
        assert_eq!(session.operations().queue[0], front);
        assert_eq!(runner.provider.inner.calls().len(), usize::from(!guarded));
    }
}

fn refusal(id: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: "promotion-refusal".into(),
        caller: "direct".into(),
        send_id: format!("key-{id}"),
        submission_id: Some(id.into()),
        outcome: PromoteOutcome::NotPromoted,
        reason: Some("selected_turn".into()),
        run_id: None,
        at_ms: 1,
    })
}

#[tokio::test]
async fn selected_turn_holds_checkpoint_disagreements_and_missing_current_records() {
    for (name, marked, history) in [
        ("unmarked guard", false, vec![]),
        ("marked ordinary", true, vec![]),
        ("marked absent", true, vec![retract_record(FRONT)]),
        ("unmarked older use", false, vec![retract_record(FRONT)]),
        (
            "unmarked nonempty suffix",
            false,
            vec![retract_record(FRONT), refusal(FRONT)],
        ),
    ] {
        let (mut session, backend, mut parts) = fresh().await;
        select_reader(&mut session, &mut parts).await;
        let mut records = vec![send_record(
            &mut parts,
            FRONT,
            "front",
            name == "unmarked guard",
        )];
        let absent = !history.is_empty();
        records.extend(history);
        if absent {
            records.push(send_record(
                &mut parts,
                "sub-placeholder",
                "placeholder",
                false,
            ));
        }
        records.push(send_record(&mut parts, NEXT, "follower", false));
        session.append(&records, true).await.unwrap();
        session.operations.queue[0].submission_id = FRONT.into();
        session.operations.queue[0].selected_turn = marked.then_some(true);
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();

        let mut session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        if name == "unmarked guard" {
            let error = session
                .append(&[send_record(&mut parts, FRONT, "duplicate", false)], true)
                .await
                .unwrap_err();
            assert!(
                matches!(error, SessionError::Fold(ref detail) if detail.contains("cannot share")),
                "{error:?}"
            );
        }
        let expected = session.operations().queue.clone();
        if absent {
            let actor = StoreActor::new(
                bind(),
                session,
                Arc::new(executor(vec![], None)),
                Box::new(parts.clone()),
            );
            assert_eq!(
                actor.queued(FRONT).await.unwrap_err().to_string(),
                queued::missing_queued_record(FRONT).to_string()
            );
            session = actor.into_session();
        }
        drop(session);

        let session = assert_no_dispatch(backend, &parts, true).await;
        assert_eq!(
            &session.operations().queue[..expected.len()],
            &expected,
            "{name}"
        );
        assert_eq!(session.operations().queue.len(), 3, "{name}");
        let records = session.open_log_records().await.unwrap();
        assert!(
            !records
                .iter()
                .any(|(_, record)| matches!(record, Record::Retraction(_) | Record::SendEnded(_))),
            "{name}"
        );
    }
}

#[tokio::test]
async fn selected_turn_holds_an_unmarked_send_when_its_index_is_damaged_after_open() {
    let (mut session, backend, mut parts) = fresh().await;
    select_reader(&mut session, &mut parts).await;
    session
        .append(
            &[
                send_record(&mut parts, FRONT, "front", false),
                send_record(&mut parts, NEXT, "following", false),
            ],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let index = session.head().id_index.as_ref().unwrap();
    backend.set_object(&addr(), index, b"damaged index".to_vec());
    let runner = Arc::new(executor(vec![], None));
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
    let before = actor.session.next_seq();
    assert!(matches!(
        actor.queued(FRONT).await,
        Err(PartReadError::Damaged(_))
    ));
    actor.recover().await;
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(actor.session.operations().queue.len(), 2);
    assert!(runner.rebuild_points.lock().unwrap().is_empty());
    assert!(runner.provider.inner.calls().is_empty());
}

#[tokio::test]
async fn selected_turn_does_not_change_ordinary_duplicate_or_damaged_setup_handling() {
    let (mut session, backend, mut parts) = fresh().await;
    let Record::QueuedSend(mut bad) = send_record(&mut parts, "sub-bad", "bad setup", false) else {
        unreachable!()
    };
    bad.message_marks = Some(json!(42));
    session
        .append(
            &[
                send_record(&mut parts, FRONT, "old guard", true),
                retract_record(FRONT),
                Record::QueuedSend(bad),
                send_record(&mut parts, FRONT, "first ordinary", false),
                send_record(&mut parts, FRONT, "last ordinary", false),
            ],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let runner = Arc::new(executor(vec![text_step("a1", "answer")], None));
    let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
    idle(&commands).await;
    drop(commands);
    let session = actor.await.unwrap();
    assert!(session.operations().queue.is_empty());
    assert_eq!(runner.provider.inner.calls().len(), 1);
    assert_eq!(texts(&session).await, ["last ordinary", "answer"]);
    let records = session
        .find_id(IdKind::SubmissionId, "sub-bad")
        .await
        .unwrap();
    assert!(records.iter().any(|(_, record)| matches!(record, Record::Retraction(retraction) if retraction.failure.is_some())));
}

#[tokio::test]
async fn selected_turn_recorded_start_or_refusal_does_not_dispatch_on_open() {
    use broca_session_store::synthetic::{Runs, Shape};
    for started in [false, true] {
        let (mut session, backend, mut parts) = fresh().await;
        session
            .append(&[send_record(&mut parts, FRONT, "old guard", true)], true)
            .await
            .unwrap();
        if started {
            let mut runs = Runs::new(&Shape::production(2), 0);
            let mut opening = runs.start("front");
            let Record::RunStart(start) = &mut opening[0][0] else {
                unreachable!("the first opening record is a run start");
            };
            start.submission_id = Some(FRONT.into());
            start.send_id = Some(format!("key-{FRONT}"));
            for batch in opening.into_iter().chain(runs.finish("front", 1)) {
                session.append(&batch, true).await.unwrap();
            }
        } else {
            session
                .append(
                    &[Record::Retraction(Retraction {
                        submission_id: FRONT.into(),
                        failure: Some(json!({"class":"refused"})),
                        ended: None,
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        assert!(session.operations().queue.is_empty());
        session.close().await.unwrap();
        let runner = Arc::new(executor(vec![], None));
        let (commands, actor) = reopen(backend, runner.clone(), &parts).await;
        idle(&commands).await;
        drop(commands);
        let session = actor.await.unwrap();
        assert!(session.operations().queue.is_empty());
        assert!(runner.rebuild_points.lock().unwrap().is_empty());
        assert!(runner.provider.inner.calls().is_empty());
    }
}

#[tokio::test]
async fn selected_turn_vault_deadlines_do_not_arm_when_the_original_disagrees() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    for marked in [false, true] {
        let (mut session, backend, mut parts) = fresh().await;
        select_reader(&mut session, &mut parts).await;
        let first = 10;
        let deadline = first + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
        session
            .append(
                &[
                    send_record(&mut parts, FRONT, "held vault wait", !marked),
                    vault_wait(FRONT, first),
                    Record::DeliveryOrdered(DeliveryOrdered {
                        submission_id: NEXT.into(),
                        order: json!({"modes":["tool_result"], "expires_at_ms": 1}),
                        sent_by: None,
                    }),
                    send_record(&mut parts, NEXT, "expired follower", false),
                ],
                true,
            )
            .await
            .unwrap();
        session.operations.queue[0].selected_turn = marked.then_some(true);
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let front = session.operations().queue[0].clone();
        let runner = Arc::new(executor(vec![], None));
        let now = Arc::new(AtomicU64::new(first));
        let clock = now.clone();
        let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts))
            .with_clock(Arc::new(move || clock.load(Relaxed)));
        actor.recover().await;
        actor.check_vault_wait_timers().await;
        assert_eq!(actor.vault_wait_deadline(), None);
        assert_eq!(
            actor.session.operations().queue.as_slice(),
            std::slice::from_ref(&front)
        );
        let records = actor
            .session
            .find_id(IdKind::SubmissionId, NEXT)
            .await
            .unwrap();
        assert_eq!(
            records
                .iter()
                .filter(|(_, record)| matches!(record, Record::SendEnded(_)))
                .count(),
            1
        );
        let before = backend.object_reads();
        for at in [deadline, deadline + 60_000] {
            now.store(at, Relaxed);
            actor.check_vault_wait_timers().await;
            assert_eq!(actor.vault_wait_deadline(), None);
            assert_eq!(actor.queued_send_deadline(), None);
            assert_eq!(backend.object_reads(), before);
        }
        assert_eq!(actor.session.operations().queue, [front]);
        assert!(runner.rebuild_points.lock().unwrap().is_empty());
        assert!(runner.provider.inner.calls().is_empty());
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn selected_turn_mailbox_wakes_for_the_ordinary_vault_wait_only() {
    use super::saved_reset_wait_tests::{Fixture, START};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    for marked in [false, true] {
        let mut fixture = Fixture::new("selected-vault-timers");
        let backend = fixture.backend;
        let mut session = Session::create(backend, addr(), triple(), &deployment(), false)
            .await
            .unwrap();
        select_reader(&mut session, &mut fixture.parts).await;
        let deadline = START + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
        let follower_wait = START + 1_000;
        let follower_deadline = deadline + 1_000;
        fixture.time(follower_wait);
        session
            .append(
                &[
                    send_record(&mut fixture.parts, FRONT, "held vault wait", !marked),
                    vault_wait(FRONT, START),
                    send_record(&mut fixture.parts, NEXT, "waiting follower", false),
                    vault_wait(NEXT, follower_wait),
                ],
                true,
            )
            .await
            .unwrap();
        session.operations.queue[0].selected_turn = marked.then_some(true);
        session.seal(None, 1).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let front = session.operations().queue[0].clone();
        let runner = Arc::new(executor(vec![], None));
        let wakes = Arc::new(AtomicUsize::new(0));
        let mut actor = StoreActor::new(
            bind(),
            session,
            runner.clone(),
            Box::new(fixture.parts.clone()),
        )
        .with_retention_clock(fixture.clock.clone());
        actor.queue_timer_wakes = Some(wakes.clone());
        let (commands, receiver) = mpsc::unbounded_channel();
        let mut serving = Box::pin(tokio::task::unconstrained(actor.serve(receiver)));
        assert!(futures::poll!(&mut serving).is_pending());

        let before = backend.object_reads();
        fixture.time(deadline + 1);
        assert!(futures::poll!(&mut serving).is_pending());
        assert_eq!(wakes.load(Relaxed), 0);
        assert_eq!(backend.object_reads(), before);

        // The follower's own vault deadline ends it without starting either send.
        fixture.time(follower_deadline + 1);
        assert!(futures::poll!(&mut serving).is_pending());
        assert_eq!(wakes.load(Relaxed), 1);
        let before = backend.object_reads();
        fixture.time(follower_deadline + 60_000);
        assert!(futures::poll!(&mut serving).is_pending());
        assert_eq!(wakes.load(Relaxed), 1);
        assert_eq!(backend.object_reads(), before);

        drop(commands);
        let session = serving.await;
        assert_eq!(session.operations().queue, [front]);
        let records = session.find_id(IdKind::SubmissionId, NEXT).await.unwrap();
        let reasons: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Retraction(retraction) => Some(&retraction.ended.as_ref().unwrap().reason),
                _ => None,
            })
            .collect();
        assert_eq!(reasons, [&json!({"kind": "credential_vault_unavailable"})]);
        assert!(runner.rebuild_points.lock().unwrap().is_empty());
        assert!(runner.provider.inner.calls().is_empty());
        drop(session);
        broca_test_support::remove_rig_dir(&fixture.root);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn selected_turn_retries_an_unreadable_original_until_its_time_limit_without_ending_it() {
    check_original_read_retry(true).await;
    check_original_read_retry(false).await;
}

#[cfg(feature = "test-clock")]
async fn check_original_read_retry(fault_index: bool) {
    use super::saved_reset_wait_tests::{Fixture, START};
    use super::tests::status;
    use broca_session_store::backend::LocalBackend;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

    let mut fixture = Fixture::new(if fault_index {
        "selected-index-timers"
    } else {
        "selected-segment-timers"
    });
    let root = &fixture.root;
    let reads = Arc::new(AtomicUsize::new(0));
    let backend = LocalBackend::for_state_root(root.join("sessions"), root)
        .with_object_reads_for_test(reads.clone());
    let mut session = Session::create(&backend, addr(), triple(), &deployment(), false)
        .await
        .unwrap();
    select_reader(&mut session, &mut fixture.parts).await;
    session
        .append(
            &[send_record(
                &mut fixture.parts,
                FRONT,
                "read after retry",
                false,
            )],
            true,
        )
        .await
        .unwrap();
    let sealed = session.seal(None, START).await.unwrap();
    // The test clock opens earlier than this stored wait, so its independent timer fires after
    // the front's retry window. Only the front needs the sealed segment; both need the index.
    let follower_wait = START + 360_000;
    let follower_deadline =
        follower_wait + cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;
    session
        .append(
            &[
                send_record(&mut fixture.parts, NEXT, "waiting follower", false),
                vault_wait(NEXT, follower_wait),
            ],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let objects = root.join("sessions/objects").join(ADDR);
    let unreadable = if fault_index {
        objects.join(session.head().id_index.as_ref().unwrap())
    } else {
        objects
            .join(broca_session_store::codec::hex(&sealed.change.0))
            .join("l")
    };
    let saved = unreadable.with_extension("saved");
    std::fs::rename(&unreadable, &saved).unwrap();
    std::fs::create_dir(&unreadable).unwrap();
    let runner = Arc::new(executor(vec![text_step("a1", "answer")], None));
    let wakes = Arc::new(AtomicUsize::new(0));
    let mut actor = StoreActor::new(
        bind(),
        session,
        runner.clone(),
        Box::new(fixture.parts.clone()),
    )
    .with_retention_clock(fixture.clock.clone());
    actor.queue_timer_wakes = Some(wakes.clone());
    assert!(matches!(
        actor.queued(FRONT).await,
        Err(PartReadError::Transient(_))
    ));
    let (commands, receiver) = mpsc::unbounded_channel();
    let mut receiver = Commands::from(receiver);
    let active = Arc::new(AtomicU64::new(0));
    let mut serving = Box::pin(tokio::task::unconstrained(actor.serve_until_exit(
        &mut receiver,
        None,
        None,
        Some(&active),
        None,
    )));
    assert!(futures::poll!(&mut serving).is_pending());
    let retries = [
        2, 6, 14, 30, 62, 122, 182, 242, 302, 362, 422, 482, 542, 602,
    ];
    for (count, seconds) in retries.into_iter().enumerate() {
        let before = reads.load(Relaxed);
        fixture.time(START + seconds * 1_000);
        assert!(futures::poll!(&mut serving).is_pending());
        assert_eq!(wakes.load(Relaxed), count + 1);
        assert!(reads.load(Relaxed) > before);
        assert!(runner.provider.inner.calls().is_empty());
    }
    let count = reads.load(Relaxed);
    fixture.time(follower_deadline - 1);
    assert!(futures::poll!(&mut serving).is_pending());
    assert_eq!(wakes.load(Relaxed), retries.len());
    assert_eq!(reads.load(Relaxed), count);

    std::fs::remove_dir(&unreadable).unwrap();
    std::fs::rename(&saved, &unreadable).unwrap();
    fixture.time(follower_deadline + 1);
    assert!(futures::poll!(&mut serving).is_pending());
    assert_eq!(wakes.load(Relaxed), retries.len() + 1);
    assert_eq!(
        active.load(Relaxed),
        0,
        "an unrelated timer started the front"
    );
    assert!(reads.load(Relaxed) > count);

    let count = reads.load(Relaxed);
    fixture.time(follower_deadline + 60_000);
    assert!(futures::poll!(&mut serving).is_pending());
    assert_eq!(wakes.load(Relaxed), retries.len() + 1);
    assert_eq!(reads.load(Relaxed), count);

    let (exit, ()) = tokio::join!(serving, async {
        status(&commands).await;
        broca_test_support::wait_until("the retried send reaches its provider", || async {
            (runner.provider.inner.calls().len() == 1)
                .then_some(())
                .ok_or_else(|| "the actor has not retried the front".to_owned())
        })
        .await;
        idle(&commands).await;
        drop(commands);
    });
    assert!(matches!(exit, Exit::Closed));
    let session = actor.session;
    assert!(session.operations().queue.is_empty());
    let records = session.find_id(IdKind::SubmissionId, FRONT).await.unwrap();
    assert!(matches!(
        records.as_slice(),
        [(_, Record::QueuedSend(_)), (_, Record::RunStart(_))]
    ));
    let records = session.find_id(IdKind::SubmissionId, NEXT).await.unwrap();
    assert!(matches!(
        records.as_slice(),
        [
            (_, Record::QueuedSend(_)),
            (_, Record::SendWaiting(_)),
            (_, Record::Retraction(_))
        ]
    ));
    assert_eq!(runner.provider.inner.calls().len(), 1);
    drop(session);
    broca_test_support::remove_rig_dir(root);
}
