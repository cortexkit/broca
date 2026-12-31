use super::*;

const RETURNED_HOLD: &str = "returned-at-the-handoff-boundary";

async fn publish_lock(socket: &Socket, session: &mut Store<'_>, link: &mut RunLink) {
    let change = Describes::stamps([linked_stamp(Some(OTHER_AGENT), Some(PROJECT))]);
    let first = session.next_seq();
    assert!(matches!(
        observe(
            session,
            change.as_ref(),
            &socket.scope,
            Instant::now() + WINDOW
        )
        .await
        .unwrap(),
        PayerDecision::Changed
    ));
    assert_eq!(change.count(), 1);
    assert_eq!(session.next_seq(), first + 1);
    let binding = session.operations.owner.billing_binding().unwrap();
    assert!(binding.changed());
    link.note_own(first, &[Record::BillingBinding(binding.clone())]);
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    BeforeExtension,
    AfterExtension,
    AfterOpenerWithoutHold,
    AfterFallback,
}

#[tokio::test]
async fn linked_socket_lock_does_not_retract_a_question_already_handed_off() {
    for boundary in [
        Boundary::BeforeExtension,
        Boundary::AfterExtension,
        Boundary::AfterOpenerWithoutHold,
        Boundary::AfterFallback,
    ] {
        let extension = matches!(boundary, Boundary::AfterExtension);
        let fallback = matches!(boundary, Boundary::AfterFallback);
        let no_hold = matches!(boundary, Boundary::AfterOpenerWithoutHold);
        let returned = if extension || fallback {
            RETURNED_HOLD
        } else {
            HOLD
        };
        let (gate, waiter) = verdict_gate(usize::from(extension || fallback));
        let final_answer = if no_hold {
            Verdict::allow()
        } else {
            Verdict::allow_with_hold(returned, NOW + 600_000)
        };
        let mut verdicts = VecDeque::from([final_answer]);
        if extension || fallback {
            verdicts.push_front(allow());
        }
        let mut socket = Socket::new(
            &format!("linked-lock-at-{boundary:?}"),
            std::iter::repeat_with(original).take(4),
            BudgetSocketReplies {
                gate: Some(gate),
                verdicts,
                release_hold: returned,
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
        let (mut sent, mut handoffs, mut observations) = (Vec::new(), Vec::new(), 0);
        if fallback {
            // Ask a normal linked question first, so fallback uses a reservation that really
            // came from the Tracker. The fallback's answer will replace that hold.
            budget.learn_hold(HOLD.into());
            ready(
                drive(
                    &mut session,
                    &mut link,
                    socket.check(&budget, &mut writer, &selected, PRICE, false),
                )
                .await,
            );
            socket.trace(1, 1, &[(FIRST_EXTENSION, false)]);
            sent.push(payer_request(
                FIRST_EXTENSION,
                Some(PRICE),
                Some(HOLD),
                true,
            ));
            observations += 1;
        }
        let mut operation = Box::pin(async {
            if fallback {
                socket
                    .reservation(&budget, &mut writer)
                    .reserve_fallback(&selected, RUN, STEP.1, 2, PRICE)
                    .await
            } else {
                socket
                    .check(&budget, &mut writer, &selected, PRICE, false)
                    .await
            }
        });
        let reply = drive(
            &mut session,
            &mut link,
            reach_gate(waiter, operation.as_mut()),
        )
        .await;
        if !fallback {
            sent.push(opener());
            handoffs.push((ADMISSION, false));
        }
        if extension {
            sent.push(payer_request(
                FIRST_EXTENSION,
                Some(PRICE),
                Some(HOLD),
                true,
            ));
            handoffs.push((FIRST_EXTENSION, false));
        }
        if fallback {
            sent.push(fallback_request());
            handoffs.push((FALLBACK, false));
        }
        observations += handoffs.len();
        socket.requests(sent.len(), observations, &sent);
        assert_eq!(budget.has_hold(), extension || fallback);
        publish_lock(&socket, &mut session, &mut link).await;
        reply.send(()).unwrap();
        let result = drive(&mut session, &mut link, operation).await;
        if matches!(boundary, Boundary::BeforeExtension) {
            payer_refused(result, PayerRefusal::Changed);
            observations += 1;
            socket.trace(2, 1, &handoffs);
        } else {
            ready(result);
            socket.trace(handoffs.len(), handoffs.len(), &handoffs);
        }
        assert_eq!(budget.has_hold(), !no_hold);
        assert!(budget.latest().is_none());

        let result = drive(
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
        .await;
        payer_refused(result, PayerRefusal::Changed);
        socket.trace(1, 0, &[]);
        socket.requests(sent.len(), observations + 1, &sent);
        if !no_hold {
            budget
                .release(RUN, || async {
                    panic!("the answered hold is retained for cleanup")
                })
                .await;
            sent.push(json!({"method": "budget.release", "params": {"hold_id": returned}}));
            socket.requests(sent.len(), observations + 1, &sent);
        }
        drop(budget);
        socket.finish(!no_hold).await;
    }
}

#[tokio::test]
async fn linked_socket_lock_refuses_both_a_paused_repeat_and_a_fallback_on_the_old_hold() {
    let mut socket = Socket::new(
        "linked-lock-while-paused",
        std::iter::repeat_with(original).take(4),
        BudgetSocketReplies {
            verdicts: [allow(), pending()].into(),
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
    let sent = [
        opener(),
        payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true),
    ];
    socket.requests(2, 2, &sent);

    publish_lock(&socket, &mut session, &mut link).await;
    let mut reservation = socket.reservation(&budget, &mut writer);
    payer_refused(
        drive(
            &mut session,
            &mut link,
            reservation.recheck(&selected, STEP, 999, true, None, &pause.request_id),
        )
        .await,
        PayerRefusal::Changed,
    );
    socket.trace(1, 0, &[]);
    let mut reservation = socket.reservation(&budget, &mut writer);
    payer_refused(
        drive(
            &mut session,
            &mut link,
            reservation.reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
        )
        .await,
        PayerRefusal::Changed,
    );
    assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
    assert_eq!(json!(budget.latest()), json!(pause.detail));
    assert!(budget.has_hold());
    socket.trace(1, 0, &[]);
    socket.requests(2, 4, &sent);
    budget
        .release(RUN, || async {
            panic!("the locked hold is retained for cleanup")
        })
        .await;
    let [open, extension] = sent;
    socket.requests(3, 4, &[open, extension, release()]);
    socket.finish(true).await;
}

#[derive(Clone, Copy, Debug)]
enum Extension {
    Priced,
    Unpriced,
    NegotiatedPriced,
    UnpricedWithSupportLost,
    RecheckedAfterOpenerPause,
}

async fn interrupted_extension(form: Extension, drop_future: bool) {
    let negotiated = matches!(form, Extension::NegotiatedPriced);
    let support_lost = matches!(form, Extension::UnpricedWithSupportLost);
    let from_pause = matches!(form, Extension::RecheckedAfterOpenerPause);
    let unpriced = matches!(
        form,
        Extension::Unpriced | Extension::UnpricedWithSupportLost
    );
    let id = if unpriced { UNPRICED } else { FIRST_EXTENSION };
    let caps = if unpriced { UNPRICED_CAPS } else { HOLD_CAPS };
    let (gate, waiter) = verdict_gate(1 + usize::from(from_pause));
    let mut capabilities = VecDeque::from([HOLD_CAPS, caps]);
    if negotiated {
        capabilities.push_back(HOLD_CAPS);
    }
    if from_pause {
        capabilities.push_front(HOLD_CAPS);
    }
    if support_lost {
        capabilities.push_back(HOLD_CAPS);
    }
    capabilities.push_back(UNPRICED_CAPS);
    let mut verdicts = VecDeque::from([allow(), allow()]);
    if from_pause {
        verdicts.push_front(pending());
    }
    let mut socket = Socket::new(
        &format!("linked-lost-extension-{form:?}-{drop_future}"),
        std::iter::repeat_with(original).take(5),
        BudgetSocketReplies {
            gate: Some(gate),
            capabilities,
            verdicts,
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
    let mut sent = Vec::new();
    let mut prior = None;
    if from_pause {
        prior = Some(paused(
            drive(
                &mut session,
                &mut link,
                socket.check(&budget, &mut writer, &selected, PRICE, false),
            )
            .await,
            false,
            ADMISSION,
            true,
        ));
        socket.trace(1, 1, &[(ADMISSION, false)]);
        sent.push(opener());
        socket.requests(1, 1, &sent);
    }
    let mut check = Box::pin(async {
        let mut reservation = socket.reservation(&budget, &mut writer);
        if let Some(pause) = &prior {
            reservation
                .recheck(
                    &selected,
                    STEP,
                    PRICE,
                    false,
                    Some(usage()),
                    &pause.request_id,
                )
                .await
        } else {
            reservation
                .check(
                    &selected,
                    STEP,
                    PRICE,
                    unpriced || negotiated,
                    Some(usage()),
                    None,
                )
                .await
        }
    });
    let answer = drive(&mut session, &mut link, reach_gate(waiter, check.as_mut())).await;
    let extension = payer_request(id, (!unpriced).then_some(PRICE), Some(HOLD), true);
    sent.extend([opener(), extension.clone()]);
    let mut rosters = 2 + usize::from(from_pause) + usize::from(negotiated);
    let mut observations = 2 + usize::from(from_pause);
    socket.requests(rosters, observations, &sent);
    assert!(budget.has_hold());
    if drop_future {
        drop(check);
    } else {
        tokio::time::pause();
        tokio::time::advance(WINDOW).await;
        let result = check.await;
        tokio::time::resume();
        assert!(
            matches!(result, Ok(LinkedReservationResult::Unavailable)),
            "{result:?}"
        );
    }
    answer.send(()).unwrap();
    socket.trace(
        2,
        2 + usize::from(negotiated),
        &[(ADMISSION, false), (id, unpriced)],
    );
    assert_eq!(
        json!(budget.latest()),
        prior
            .as_ref()
            .map_or(Value::Null, |pause| json!(pause.detail))
    );

    // Change the current flag, credential and price but keep the same reprice counts. A
    // submitted request must not be retroactively repriced or renegotiated.
    let alternate = selection("later-caller-credential");
    if support_lost {
        let result = drive(
            &mut session,
            &mut link,
            socket.reservation(&budget, &mut writer).check(
                &alternate,
                STEP,
                999,
                false,
                Some(usage()),
                None,
            ),
        )
        .await;
        assert!(
            matches!(result, Err(LinkedReservationError::LostUnpricedSupport)),
            "{result:?}"
        );
        socket.trace(1, 1, &[]);
        rosters += 1;
        observations += 1;
        socket.requests(rosters, observations, &sent);
        assert_eq!(
            socket
                .reservation(&budget, &mut writer)
                .retained_reprice_usage(STEP.1),
            Some(usage())
        );
        assert!(budget.has_hold());
        assert!(budget.latest().is_none());
    }
    let mut reservation = socket.reservation(&budget, &mut writer);
    assert_eq!(reservation.retained_reprice_usage(STEP.1), Some(usage()));
    let recorded = prior.as_ref().map(|pause| pause.request_id.as_str());
    ready(
        drive(
            &mut session,
            &mut link,
            reservation.check(&alternate, STEP, 999, !unpriced, Some(usage()), recorded),
        )
        .await,
    );
    assert_eq!(reservation.retained_reprice_usage(STEP.1), None);
    assert!(budget.latest().is_none());
    socket.trace(1, 1, &[(id, unpriced)]);
    sent.push(extension);
    socket.requests(rosters + 1, observations + 1, &sent);
    budget
        .release(RUN, || async { panic!("the repeat retained the hold") })
        .await;
    sent.push(release());
    socket.requests(rosters + 2, observations + 1, &sent);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_lost_extension_reply_keeps_the_submitted_terms() {
    for form in [
        Extension::Priced,
        Extension::Unpriced,
        Extension::NegotiatedPriced,
        Extension::RecheckedAfterOpenerPause,
    ] {
        interrupted_extension(form, false).await;
    }
}

#[tokio::test]
async fn linked_socket_dropped_extension_future_keeps_the_submitted_terms() {
    for form in [
        Extension::Priced,
        Extension::Unpriced,
        Extension::UnpricedWithSupportLost,
    ] {
        interrupted_extension(form, true).await;
    }
}
