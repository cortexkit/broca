use super::*;
use broca_protocol::caller::PauseReason;
use broca_session_store::record::Pause;

#[tokio::test]
async fn linked_socket_preexisting_hold_skips_open_and_no_hold_answers_reopen_only_next_step() {
    let mut socket = Socket::new(
        "linked-existing-hold",
        [original(), original()],
        BudgetSocketReplies {
            verdicts: [Verdict::allow(), Verdict::allow()].into(),
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    budget.learn_hold(HOLD.into());
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    socket.trace(1, 1, &[(FIRST_EXTENSION, false)]);
    let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
    socket.requests(1, 1, std::slice::from_ref(&extension));
    assert!(
        budget.has_hold(),
        "an answer without a hold does not erase the old hold for release"
    );

    ready(
        drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).check(
                &selected,
                (RUN, 2),
                PRICE,
                false,
                None,
                None,
            ),
        )
        .await,
    );
    socket.trace(1, 1, &[(ADMISSION, false)]);
    socket.requests(2, 2, &[extension.clone(), opener()]);
    budget
        .release(RUN, || async {
            panic!("the previous hold remains available for cleanup")
        })
        .await;
    socket.requests(3, 2, &[extension, opener(), release()]);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_waits_on_the_actual_question_as_a_pause_moves_to_an_extension() {
    for unpriced in [false, true] {
        let id = if unpriced { UNPRICED } else { FIRST_EXTENSION };
        let caps = if unpriced { UNPRICED_CAPS } else { HOLD_CAPS };
        let mut socket = Socket::new(
            &format!("linked-moving-pause-{unpriced}"),
            std::iter::repeat_with(original).take(5),
            BudgetSocketReplies {
                capabilities: [HOLD_CAPS, HOLD_CAPS, HOLD_CAPS, caps, caps].into(),
                verdicts: [refuse(), pending(), allow(), refuse(), allow()].into(),
                ..Default::default()
            },
            true,
        )
        .await;
        let memory = MemoryBackend::default();
        let mut session = socket.bound(&memory, Cipher::None, original()).await;
        let selected = selection(CREDENTIAL);
        let changed = selection("different-caller-credential");
        let budget = socket.start(&mut session, &selected).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).check(
                &selected,
                STEP,
                PRICE,
                unpriced,
                Some(usage()),
                None,
            ),
        )
        .await;
        let original_pause = paused(result, false, ADMISSION, false);
        socket.trace(1, 1, &[(ADMISSION, false)]);
        socket.requests(1, 1, &[opener()]);
        assert!(!budget.has_hold());

        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).recheck(
                &changed,
                STEP,
                999,
                !unpriced,
                None,
                &original_pause.request_id,
            ),
        )
        .await;
        let opener_wait = paused(result, true, ADMISSION, true);
        assert_eq!(budget.latest().as_ref(), Some(&opener_wait.detail));
        assert!(!budget.has_hold());
        socket.trace(1, 1, &[(ADMISSION, false)]);
        socket.requests(2, 2, &[opener(), opener()]);

        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).recheck(
                &changed,
                STEP,
                999,
                !unpriced,
                None,
                &opener_wait.request_id,
            ),
        )
        .await;
        let step_wait = paused(result, true, id, false);
        assert!(budget.has_hold());
        assert_eq!(budget.latest().as_ref(), Some(&step_wait.detail));
        socket.trace(2, 2, &[(ADMISSION, false), (id, unpriced)]);
        let mut sent = vec![
            opener(),
            opener(),
            opener(),
            payer_request(id, (!unpriced).then_some(PRICE), Some(HOLD), true),
        ];
        socket.requests(4, 4, &sent);

        // The definitive refusal makes repricing the same counts legitimate without changing
        // the extension's form or credential. Either related pause ID can drive this repeat.
        let recorded = if unpriced {
            &step_wait.request_id
        } else {
            &original_pause.request_id
        };
        let mut reservation = socket.reservation(&budget, &mut writer);
        assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
        ready(
            drive(
                &mut session,
                &mut link,
                reservation.recheck(
                    &changed,
                    STEP,
                    PRICE + 3,
                    !unpriced,
                    Some(usage()),
                    recorded,
                ),
            )
            .await,
        );
        assert_eq!(reservation.retained_reprice_usage(STEP.1), None);
        assert!(budget.latest().is_none());
        socket.trace(1, 1, &[(id, unpriced)]);
        sent.push(payer_request(
            id,
            (!unpriced).then_some(PRICE + 3),
            Some(HOLD),
            true,
        ));
        socket.requests(5, 5, &sent);
        budget
            .release(RUN, || async {
                panic!("the repeated extension has a hold")
            })
            .await;
        sent.push(release());
        socket.requests(6, 5, &sent);
        socket.finish(true).await;
    }
}

#[derive(Clone, Copy, Debug)]
enum Recorded {
    Opener,
    Priced,
    Unpriced,
    UnpricedWithSupportLost,
    UnpricedWithRefusedRecoveryOpener,
}

async fn cold_pause(case: Recorded) {
    let opening = matches!(case, Recorded::Opener);
    let unpriced = !matches!(case, Recorded::Opener | Recorded::Priced);
    let support_lost = matches!(case, Recorded::UnpricedWithSupportLost);
    let refuse_recovery = matches!(case, Recorded::UnpricedWithRefusedRecoveryOpener);
    let (id, caps) = if unpriced {
        (UNPRICED, UNPRICED_CAPS)
    } else {
        (FIRST_EXTENSION, HOLD_CAPS)
    };
    let recorded_id = if opening { ADMISSION } else { id };
    let mut verdicts = VecDeque::from([pending()]);
    let mut capabilities = VecDeque::from([HOLD_CAPS]);
    if !opening {
        verdicts.push_front(allow());
        capabilities.push_back(caps);
    }
    if refuse_recovery {
        verdicts.push_back(refuse());
        capabilities.push_back(HOLD_CAPS);
    }
    capabilities.extend([HOLD_CAPS, if support_lost { HOLD_CAPS } else { caps }, caps]);
    let mut socket = Socket::new(
        &format!("linked-restart-{case:?}"),
        std::iter::repeat_with(original).take(6),
        BudgetSocketReplies {
            verdicts,
            capabilities,
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let result = drive(
        &mut session,
        &mut link,
        socket.check(&budget, &mut writer, &selected, PRICE, unpriced),
    )
    .await;
    let pause = paused(result, false, recorded_id, true);
    let extension = payer_request(id, (!unpriced).then_some(PRICE), Some(HOLD), true);
    let mut sent = vec![opener()];
    let mut handoffs = vec![(ADMISSION, false)];
    if !opening {
        sent.push(extension.clone());
        handoffs.push((id, unpriced));
    }
    let mut seen = sent.len();
    socket.trace(seen, seen, &handoffs);
    socket.requests(seen, seen, &sent);
    drop((writer, link, budget));

    session
        .append(
            &[Record::Pause(Pause {
                run_id: RUN.into(),
                reason: PauseReason::SpendLimit,
                ts_ms: None,
                error: None,
                account_limit: None,
                spend_limit: Some(pause.clone()),
                routing_admission: None,
            })],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let durable = memory.power_loss();
    let mut session = Session::load(&durable, addr(), &triple(&socket.identity), &key())
        .await
        .unwrap();
    let records = session.open_log_records().await.unwrap();
    let run = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) if start.run_id == RUN => Some(start),
            _ => None,
        })
        .unwrap();
    let recorded = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Pause(pause) if pause.run_id == RUN => pause.spend_limit.as_deref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(recorded, pause.as_ref());
    let budget = socket.budget(&socket.identity, run);
    assert!(!budget.has_hold());
    budget.set_latest(recorded.detail.clone());
    let (mut writer, mut link) = ActorWriter::new(&session, None);

    let mut repeat_id = recorded.request_id.clone();
    if refuse_recovery {
        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).recheck(
                &selected,
                STEP,
                PRICE,
                false,
                Some(usage()),
                &repeat_id,
            ),
        )
        .await;
        let waiting = paused(result, true, ADMISSION, false);
        repeat_id = waiting.request_id;
        socket.trace(1, 1, &[(ADMISSION, false)]);
        sent.push(opener());
        seen += 1;
        socket.requests(seen, seen, &sent);
        assert_eq!(budget.latest().as_ref(), Some(&waiting.detail));
        assert_eq!(
            socket
                .reservation(&budget, &mut writer)
                .retained_reprice_usage(STEP.1),
            Some(usage())
        );
    }
    let current_flag = if opening { false } else { !unpriced };
    let result = drive(
        &mut session,
        &mut link,
        socket.reservation(&budget, &mut writer).recheck(
            &selected,
            STEP,
            PRICE,
            current_flag,
            None,
            &repeat_id,
        ),
    )
    .await;
    assert!(budget.has_hold());
    sent.push(opener());
    seen += 2;
    if support_lost {
        assert!(
            matches!(result, Err(LinkedReservationError::LostUnpricedSupport)),
            "{result:?}"
        );
        socket.trace(2, 2, &[(ADMISSION, false)]);
        socket.requests(seen, seen, &sent);
        assert_eq!(budget.latest().as_ref(), Some(&recorded.detail));
        assert_eq!(recorded.detail.card_id, pause.detail.card_id);
        // Restoring capability lets the same pause be retried; the opener's hold and lookup
        // need not be acquired again, and the caller's priced flag does not change the form.
        ready(
            drive(
                &mut session,
                &mut link,
                socket
                    .reservation(&budget, &mut writer)
                    .recheck(&selected, STEP, PRICE, false, None, &repeat_id),
            )
            .await,
        );
        socket.trace(1, 1, &[(id, true)]);
        seen += 1;
    } else {
        ready(result);
        socket.trace(2, 2, &[(ADMISSION, false), (id, unpriced)]);
    }
    sent.push(extension);
    assert!(budget.latest().is_none());
    socket.requests(seen, seen, &sent);
    budget
        .release(RUN, || async {
            panic!("the recovery opener returned a hold")
        })
        .await;
    sent.push(release());
    socket.requests(seen + 1, seen, &sent);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_cold_recheck_uses_the_recorded_budget_owner_pause_id() {
    for case in [
        Recorded::Opener,
        Recorded::Priced,
        Recorded::Unpriced,
        Recorded::UnpricedWithRefusedRecoveryOpener,
    ] {
        cold_pause(case).await;
    }
}

#[tokio::test]
async fn linked_socket_cold_unpriced_recheck_opens_but_cannot_downgrade_after_support_is_lost() {
    cold_pause(Recorded::UnpricedWithSupportLost).await;
}
