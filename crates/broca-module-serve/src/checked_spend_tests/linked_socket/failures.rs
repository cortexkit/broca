use super::*;

async fn transient_payer_refusal(reason: PayerRefusal) {
    let declared = reason != PayerRefusal::Unverified;
    let first = match reason {
        PayerRefusal::ParentPending => {
            Some(linked_stamp(None, None).with_parent_state(Some(ParentState::Pending)))
        }
        PayerRefusal::ParentEnded => {
            Some(linked_stamp(None, None).with_parent_state(Some(ParentState::Ended)))
        }
        PayerRefusal::Uncertain | PayerRefusal::Unverified => None,
        _ => panic!("expected a transient payer refusal, got {reason:?}"),
    };
    let live_reply = || Some(scope_answer(Some(original())).0);
    let replies = if declared {
        vec![
            first.map(|stamp| scope_answer(Some(stamp)).0),
            live_reply(),
            live_reply(),
        ]
    } else {
        vec![live_reply(), live_reply()]
    };
    let mut socket = Socket::with_describer(
        &format!("linked-transient-{reason:?}"),
        Describes::new(replies),
        BudgetSocketReplies::default(),
        declared,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let run = admitted(&socket.scope, &selected);
    let mut budget = socket.start(&mut session, &selected).await;
    let seq = session.next_seq();
    let binding = session.operations.owner.billing_binding().unwrap().clone();
    let (mut writer, mut link) = ActorWriter::new(&session, None);

    if reason == PayerRefusal::Uncertain {
        tokio::time::pause();
    }
    let result = drive(
        &mut session,
        &mut link,
        socket.check(&budget, &mut writer, &selected, PRICE, false),
    )
    .await;
    if reason == PayerRefusal::Uncertain {
        tokio::time::resume();
    }
    payer_refused(result, reason);
    socket.trace(1, 0, &[]);
    let described = usize::from(declared);
    socket.requests(0, described, &[]);
    assert_eq!(session.next_seq(), seq);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert!(!budget.has_hold());
    assert!(budget.latest().is_none());

    if !declared {
        // The same daemon, bound session and original identity work when the test client
        // declares billing fields. The undeclared client never asked the describer.
        (socket.client, socket.events) =
            traced_client(&socket.conn, &socket.identity, &socket.describes, true);
        budget = socket.budget(&socket.identity, &run);
    }
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
    socket.requests(2, described + 2, &[opener(), extension.clone()]);
    assert_eq!(session.next_seq(), seq);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    budget
        .release(RUN, || async {
            panic!("the live payer's reservation has a hold")
        })
        .await;
    socket.requests(3, described + 2, &[opener(), extension, release()]);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_pending_parent_is_not_a_payer_change() {
    transient_payer_refusal(PayerRefusal::ParentPending).await;
}

#[tokio::test]
async fn linked_socket_ended_parent_is_not_a_payer_change() {
    transient_payer_refusal(PayerRefusal::ParentEnded).await;
}

#[tokio::test]
async fn linked_socket_timed_out_describe_is_not_a_payer_change() {
    transient_payer_refusal(PayerRefusal::Uncertain).await;
}

#[tokio::test]
async fn linked_socket_missing_billing_declaration_is_not_a_payer_change() {
    transient_payer_refusal(PayerRefusal::Unverified).await;
}

#[tokio::test]
async fn linked_socket_removed_and_unavailable_are_not_reservations_in_any_operation() {
    for removed in [true, false] {
        let failures = [true, false, false, true, true, false, false];
        let running = |failure: bool| (!removed || !failure).then_some("running");
        let expect_failure = |operation: &str, result: Reservation| {
            assert!(
                matches!(
                    (&result, removed),
                    (Ok(LinkedReservationResult::Removed), true)
                        | (Ok(LinkedReservationResult::Unavailable), false)
                ),
                "{operation} with removed={removed}: {result:?}"
            );
        };
        // A missing owner causes no route open, so the open script only applies to the
        // unavailable case. The live entries use the same session and checked client.
        let mut socket = Socket::new(
            &format!("linked-outage-{removed}"),
            std::iter::repeat_with(original).take(failures.len()),
            BudgetSocketReplies {
                roster_states: failures.map(running).into(),
                refuse_open_on_rosters: if removed { vec![] } else { vec![1, 4, 5] },
                verdicts: [allow(), pending(), allow(), allow()].into(),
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

        expect_failure(
            "check",
            drive(
                &mut session,
                &mut link,
                socket.check(&budget, &mut writer, &selected, PRICE, false),
            )
            .await,
        );
        assert!(!budget.has_hold());
        assert!(budget.latest().is_none());
        socket.trace(1, 1, &[]);
        socket.requests(1, 1, &[]);

        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).check(
                &selected,
                STEP,
                PRICE,
                false,
                Some(usage()),
                None,
            ),
        )
        .await;
        let pause = paused(result, false, FIRST_EXTENSION, true);
        socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
        let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
        let mut sent = vec![opener(), extension.clone()];
        socket.requests(3, 3, &sent);

        let mut reservation = socket.reservation(&budget, &mut writer);
        expect_failure(
            "recheck",
            drive(
                &mut session,
                &mut link,
                reservation.recheck(&selected, STEP, 999, true, None, &pause.request_id),
            )
            .await,
        );
        assert_eq!(budget.latest().as_ref(), Some(&pause.detail));
        assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
        socket.trace(1, 1, &[]);
        socket.requests(4, 4, &sent);

        let mut reservation = socket.reservation(&budget, &mut writer);
        expect_failure(
            "fallback",
            drive(
                &mut session,
                &mut link,
                reservation.reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
            )
            .await,
        );
        assert_eq!(budget.latest().as_ref(), Some(&pause.detail));
        assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
        assert!(budget.has_hold());
        socket.trace(1, 1, &[]);
        socket.requests(5, 5, &sent);

        let mut reservation = socket.reservation(&budget, &mut writer);
        ready(
            drive(
                &mut session,
                &mut link,
                reservation.reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
            )
            .await,
        );
        assert_eq!(budget.latest().as_ref(), Some(&pause.detail));
        assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
        sent.push(fallback_request());
        socket.trace(1, 1, &[(FALLBACK, false)]);
        socket.requests(6, 6, &sent);

        ready(
            drive(
                &mut session,
                &mut link,
                socket.reservation(&budget, &mut writer).recheck(
                    &selected,
                    STEP,
                    999,
                    true,
                    None,
                    &pause.request_id,
                ),
            )
            .await,
        );
        assert!(budget.latest().is_none());
        sent.push(extension);
        socket.trace(1, 1, &[(FIRST_EXTENSION, false)]);
        socket.requests(7, 7, &sent);
        budget
            .release(RUN, || async {
                panic!("the outage did not erase the hold")
            })
            .await;
        sent.push(release());
        socket.requests(8, 7, &sent);
        socket.finish(true).await;
    }
}

#[tokio::test]
async fn linked_socket_refused_or_pending_fallback_cannot_change_the_step_pause() {
    let mut socket = Socket::new(
        "linked-fallback-refusals",
        std::iter::repeat_with(original).take(6),
        BudgetSocketReplies {
            verdicts: [allow(), pending(), refuse(), pending(), allow(), allow()].into(),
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
        socket.reservation(&budget, &mut writer).check(
            &selected,
            STEP,
            PRICE,
            false,
            Some(usage()),
            None,
        ),
    )
    .await;
    let pause = paused(result, false, FIRST_EXTENSION, true);
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
    let mut sent = vec![opener(), extension.clone()];
    socket.requests(2, 2, &sent);

    for granted in [false, false, true] {
        let mut reservation = socket.reservation(&budget, &mut writer);
        let result = drive(
            &mut session,
            &mut link,
            reservation.reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
        )
        .await;
        if granted {
            ready(result);
        } else {
            assert!(
                matches!(result, Ok(LinkedReservationResult::Refused)),
                "{result:?}"
            );
        }
        assert!(budget.has_hold());
        assert_eq!(budget.latest().as_ref(), Some(&pause.detail));
        assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
        socket.trace(1, 1, &[(FALLBACK, false)]);
        sent.push(fallback_request());
        socket.requests(sent.len(), sent.len(), &sent);
    }

    ready(
        drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).recheck(
                &selected,
                STEP,
                999,
                true,
                None,
                &pause.request_id,
            ),
        )
        .await,
    );
    assert!(budget.latest().is_none());
    socket.trace(1, 1, &[(FIRST_EXTENSION, false)]);
    sent.push(extension);
    socket.requests(6, 6, &sent);
    budget
        .release(RUN, || async {
            panic!("the fallback kept the hold for cleanup")
        })
        .await;
    sent.push(release());
    socket.requests(7, 6, &sent);
    socket.finish(true).await;
}
