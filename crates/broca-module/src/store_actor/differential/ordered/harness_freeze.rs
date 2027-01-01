use super::*;
use broca_protocol::SendScope;
use broca_session_loop::writer::Writer as _;
use broca_session_store::record::HarnessFrozen;
use cortexkit_role_llm_runner::errors;

const PASSIVE: &str = "passive-user-input";

fn from_route(principal: BindPrincipal, text: &str) -> SubmissionRequest {
    let mut request = from(principal, text);
    request.scope = SendScope::Unstamped;
    request
}

async fn start_first(pair: &Pair, request: SubmissionRequest) {
    let outcome = pair
        .send("initial", request, None, Some(plan()), None)
        .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

async fn keyed(pair: &Pair, request: SubmissionRequest, order: Value, id: &str) -> SendOutcome {
    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: None,
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId(id.into()),
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: Some(Box::new(serde_json::from_value(order).unwrap())),
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

async fn seed_freeze(session: &mut Session<&'static MemoryBackend>) {
    session
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "move-one".into(),
                request_key: "freeze-one".into(),
            })],
            true,
        )
        .await
        .unwrap();
}

async fn reopen_frozen(pair: Pair) -> Pair {
    drop(pair.commands);
    let mut session = pair.served.await.unwrap();
    seed_freeze(&mut session).await;
    drop(session);
    reopen(pair.backend, pair.parts).await
}

async fn reopen(backend: &'static MemoryBackend, parts: SharedParts) -> Pair {
    let executor = Arc::new(store::executor(hello(), None));
    let (commands, served) = store::reopen(backend, executor.clone(), &parts).await;
    Pair {
        commands,
        served,
        store: executor,
        parts,
        backend,
        gate: None,
    }
}

#[tokio::test]
async fn harness_freeze_drains_startable_orders_and_keeps_unexpired_passive_input() {
    let pair = Pair::new(hello(), true, Cipher::None).await;
    start_first(&pair, from_route(core(), "first")).await;
    let expires = broca_core::clock::epoch_millis().unwrap() + EXPIRY_MS;
    for (run, who, order) in [
        (
            "stale",
            module(AFT),
            Some(json!({"modes": ["tool_result"], "expires_at_ms": expires})),
        ),
        (
            "passive",
            module(AFT),
            Some(json!({"modes": ["tool_result"]})),
        ),
        (
            "ordered",
            module(MC),
            Some(json!({"modes": ["idle_start"]})),
        ),
        ("owner", core(), None),
    ] {
        let mut request = from_route(who, run);
        request.refuse_spend_limit = matches!(run, "stale" | "passive" | "ordered");
        let outcome = pair.send(run, request, order, None, None).await;
        assert!(
            matches!(outcome, SendOutcome::Pending { .. }),
            "{outcome:?}"
        );
    }
    drop(pair.commands);
    let mut session = pair.served.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::Restart)
    );
    seed_freeze(&mut session).await;
    past(expires).await;
    drop(session);

    let pair = reopen(pair.backend, pair.parts).await;
    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Cancel {
            run_id: RunId("initial".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), crate::actor::CancelOutcome::Ack);
    pair.idle().await;
    let (records, _, queue) = snapshot(&pair).await;
    assert_eq!(queue, ["sub-passive"]);
    assert_eq!(
        records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) => Some(start.run_id.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        ["initial", "ordered", "owner"]
    );
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::SendEnded(end) if end.submission_id == "sub-stale" && end.reason == Some(json!({"kind": "expired"}))
    )));
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::RunStart(start) if start.run_id == "ordered" && start.refuse_spend_limit == Some(true)
    )));
    assert!(!records.iter().any(|(_, record)| matches!(record,
        Record::Delivery(delivered) if delivered.submission_id == "sub-stale"
    )));
    let pair = pair.restarted(hello()).await;
    pair.idle().await;
    assert_eq!(snapshot(&pair).await.2, ["sub-passive"]);
    assert!(pair.store.provider.inner.calls().is_empty());
    assert!(matches!(
        store::retract(&pair.commands, "sub-passive").await,
        crate::actor::RetractOutcome::Retracted
    ));
    assert!(snapshot(&pair).await.2.is_empty());
    assert!(pair.store.provider.inner.calls().is_empty());
}

async fn snapshot(pair: &Pair) -> (Vec<(u64, Record)>, Value, Vec<String>) {
    let backend = pair.backend.snapshot();
    let session = Session::load(
        &backend,
        SessionAddr(store::ADDR.into()),
        &store::triple(),
        &store::deployment(),
    )
    .await
    .unwrap();
    let request = crate::serve::SessionReadRequest::new(store::bind(), None, Some(50));
    let read = crate::store_read::serve_view(&session, &pair.parts, &request)
        .await
        .unwrap();
    let entries = crate::store_entries::all_entries(&session).await.unwrap();
    // Loading a snapshot can open its own writer generation. Compare all durable records
    // except that storage bookkeeping, which records neither a send nor a conversation change.
    let records = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(_, record)| !matches!(record, Record::WriterOpened(_)))
        .collect();
    (
        records,
        json!({"read": read, "entries": entries}),
        session
            .operations()
            .queue
            .iter()
            .map(|p| p.submission_id.clone())
            .collect(),
    )
}

fn assert_frozen(outcome: SendOutcome) {
    assert_eq!(outcome, SendOutcome::HarnessFrozen);
}

#[tokio::test]
async fn harness_freeze_refuses_valid_sends_and_preserves_receipts_and_history() {
    let pair = Pair::new(hello(), false, Cipher::None).await;
    start_first(&pair, from_route(core(), "first")).await;
    pair.idle().await;
    let passive = json!({"modes": ["steer"], "dedupe_key": "same-order"});
    let initial = keyed(
        &pair,
        from_route(module(AFT), "keep me"),
        passive.clone(),
        PASSIVE,
    )
    .await;
    let SendOutcome::Pending { submission_id, .. } = initial.clone() else {
        panic!("{initial:?}");
    };
    assert_eq!(
        keyed(
            &pair,
            from_route(module(AFT), "keep me"),
            passive.clone(),
            PASSIVE
        )
        .await,
        initial
    );
    assert!(matches!(
        keyed(
            &pair,
            from_route(module(AFT), "conflict"),
            passive.clone(),
            PASSIVE
        )
        .await,
        SendOutcome::SendIdReuse { .. }
    ));

    let pair = reopen_frozen(pair).await;
    pair.idle().await;
    let before = snapshot(&pair).await;
    assert_eq!(before.2, [submission_id.0.as_str()]);
    for (principal, delivery) in [
        (core(), Delivery::Queue),
        (core(), Delivery::Steer),
        (core(), Delivery::Interrupt),
        (module(MC), Delivery::Queue),
        (module(MC), Delivery::Steer),
        (module(OCCI), Delivery::Interrupt),
    ] {
        assert_frozen(
            pair.send_as(
                "test",
                from_route(principal, "stop"),
                delivery,
                None,
                None,
                None,
            )
            .await,
        );
    }
    for principal in [core(), module(MC)] {
        for modes in [json!(["steer", "idle_start"]), json!(["steer"])] {
            assert_frozen(
                pair.send(
                    "test",
                    from_route(principal.clone(), "stop"),
                    Some(json!({"modes": modes})),
                    None,
                    None,
                )
                .await,
            );
        }
    }
    for (prompt, id) in [
        ("keep me", PASSIVE),
        ("conflict", PASSIVE),
        ("supersede", "new-id"),
    ] {
        assert_frozen(keyed(&pair, from_route(module(AFT), prompt), passive.clone(), id).await);
    }
    assert_frozen(
        keyed(
            &pair,
            from_route(module(AFT), "forged notice"),
            passive,
            &crate::late_results_puller::notice_send_id("other:1"),
        )
        .await,
    );
    assert_eq!(snapshot(&pair).await, before);
    assert!(matches!(
        store::retract(&pair.commands, &submission_id.0).await,
        crate::actor::RetractOutcome::Retracted
    ));
    assert!(snapshot(&pair).await.2.is_empty());
    assert!(pair.store.provider.inner.calls().is_empty());
}

#[tokio::test]
async fn harness_freeze_preserves_authorization_and_skips_template_and_send_id_lookups() {
    use super::super::super::harness_freeze::{SEND_ID_LOOKUPS, TEMPLATE_PROJECTIONS};
    let pair = Pair::new(hello(), false, Cipher::None).await;
    start_first(&pair, scoped("first")).await;
    pair.idle().await;
    let ask_to_start = json!({"modes": ["steer", "idle_start"]});
    let other_stamp = || {
        let mut request = scoped("outside scope");
        let SendScope::Stamped(stamp) = &mut request.scope else {
            unreachable!()
        };
        stamp.scope.scope_ref = "other".into();
        request
    };
    let later_epoch = || {
        let mut request = scoped("later epoch");
        let SendScope::Stamped(stamp) = &mut request.scope else {
            unreachable!()
        };
        stamp.scope.scope_epoch += 1;
        request
    };
    let bad_yield = || {
        let mut request = scoped("no permission to yield");
        request.urgent_yield = true;
        request
    };
    let template = || {
        let (request, template) = templated(
            module(AFT),
            &pointer(),
            None,
            json!({"part": {"mid": "m-gone", "part": "m-gone#0"}}),
        );
        (request, json!({"modes": ["steer"], "template": template}))
    };
    let denied = keyed(
        &pair,
        from_route(module(AFT), "not authorized"),
        ask_to_start.clone(),
        "denied",
    )
    .await;
    assert!(matches!(
        denied,
        SendOutcome::DeliveryRefused {
            code: errors::INVALID_PARAMS,
            field: "delivery",
            ..
        }
    ));
    let wrong_scope = pair
        .send("wrong-scope", other_stamp(), None, None, None)
        .await;
    assert!(
        matches!(wrong_scope, SendOutcome::ScopeRefused(_)),
        "{wrong_scope:?}"
    );
    let invalid_yield = pair
        .send("wrong-yield", bad_yield(), None, None, None)
        .await;
    assert_eq!(
        invalid_yield,
        SendOutcome::StructuredOutputInvalid {
            field: "yield".into()
        }
    );
    let counts = || {
        (
            SEND_ID_LOOKUPS.with(std::cell::Cell::get),
            TEMPLATE_PROJECTIONS.with(std::cell::Cell::get),
        )
    };
    let before = counts();
    let (request, order) = template();
    assert_eq!(
        keyed(&pair, request, order, "template").await,
        SendOutcome::TemplatePartGone {
            slot: "part".into()
        }
    );
    assert_eq!(counts(), (before.0 + 2, before.1 + 1));

    let pair = reopen_frozen(pair).await;
    let before = counts();
    assert_eq!(
        keyed(
            &pair,
            from_route(module(AFT), "not authorized"),
            ask_to_start,
            "denied"
        )
        .await,
        denied
    );
    assert_eq!(
        pair.send("wrong-scope", other_stamp(), None, None, None)
            .await,
        wrong_scope
    );
    assert_eq!(
        pair.send("wrong-yield", bad_yield(), None, None, None)
            .await,
        invalid_yield
    );
    assert_frozen(
        keyed(
            &pair,
            later_epoch(),
            json!({"modes": ["idle_start"]}),
            "reopen",
        )
        .await,
    );
    let (request, order) = template();
    assert_frozen(keyed(&pair, request, order, "template").await);
    assert_eq!(counts(), before);
}

#[tokio::test]
async fn harness_freeze_refuses_attachments_before_staging_on_both_paths() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use broca_protocol::request::{StagedUpload, StagedUploads};
    let request = || {
        // A one-pixel PNG, already read from the upload store as first-send preflight does.
        let bytes = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==").unwrap();
        let reference = broca_core::media_validation::inspect_media(&bytes, "image/png").unwrap();
        let mut request = from_route(core(), "look at this");
        request.content =
            serde_json::from_value(json!([{"type":"upload", "upload_id":"pixel"}])).unwrap();
        request.staged_uploads = Some(Arc::new(StagedUploads {
            identity: store::bind(),
            items: vec![StagedUpload::from_verified(
                reference,
                bytes,
                "pixel".into(),
                "a".repeat(64),
                "image/png".into(),
            )],
            profile: None,
        }));
        request
    };
    let count = || crate::person_media::STAGING_ATTEMPTS.with(std::cell::Cell::get);
    let pair = Pair::new(hello(), false, Cipher::None).await;
    start_first(&pair, from_route(core(), "first")).await;
    pair.idle().await;
    let order = Some(json!({"modes": ["steer"]}));
    let before = count();
    let direct = pair.send("photo", request(), None, None, None).await;
    assert_eq!(count(), before + 1, "{direct:?}");
    let ordered = pair
        .send("ordered-photo", request(), order.clone(), None, None)
        .await;
    assert_eq!(count(), before + 2, "{ordered:?}");
    let pair = reopen_frozen(pair).await;
    let before = count();
    assert_frozen(pair.send("photo", request(), None, None, None).await);
    assert_frozen(
        pair.send("ordered-photo", request(), order, None, None)
            .await,
    );
    assert_eq!(count(), before);
}

#[tokio::test]
async fn harness_freeze_admits_genuine_late_notice_without_starting_a_run() {
    let pair = Pair::new(hello(), false, Cipher::None).await;
    start_first(&pair, from_route(core(), "first")).await;
    pair.idle().await;
    let pair = reopen_frozen(pair).await;
    // This provider would have idle_start unfrozen, so intake has to fall back to a passive list.
    let notice = marked(from(module(MC), "tool finished"), json!({"notice": true}));
    let id = crate::late_results_puller::notice_send_id("yielded:1");
    let starting = keyed(
        &pair,
        notice.clone(),
        json!({"modes":["tool_result", "steer", "idle_start"]}),
        &id,
    )
    .await;
    assert!(matches!(
        starting,
        SendOutcome::DeliveryRefused {
            code: errors::INVALID_PARAMS,
            field: "delivery",
            ..
        }
    ));
    let passive = json!({"modes":["tool_result", "steer"]});
    let pending = keyed(&pair, notice.clone(), passive.clone(), &id).await;
    let SendOutcome::Pending { submission_id, .. } = &pending else {
        panic!("{pending:?}")
    };
    assert_eq!(snapshot(&pair).await.2, [submission_id.0.as_str()]);
    let pair = pair.restarted(hello()).await;
    assert_eq!(keyed(&pair, notice, passive, &id).await, pending);
    assert_eq!(snapshot(&pair).await.2, [submission_id.0.as_str()]);
    assert!(pair.store.provider.inner.calls().is_empty());
}

#[tokio::test]
async fn harness_freeze_interrupt_cannot_cancel_draining_work_but_explicit_cancel_can() {
    let (planes, reached, _release) = tool_gated();
    let pair = Pair::with_planes(reading_then_done(), false, planes, Cipher::None).await;
    start_first(&pair, from_route(core(), "first")).await;
    broca_test_support::wait_for("the initial run's tool call", reached.notified(), || {
        "the crash must leave an unfinished tool call, not a resumable model step".into()
    })
    .await;
    assert!(matches!(
        pair.send(
            "draining",
            from_route(core(), "already accepted"),
            None,
            None,
            None
        )
        .await,
        SendOutcome::Pending { .. }
    ));
    pair.served.abort();
    let _ = pair.served.await;
    let mut session = Session::load(
        pair.backend,
        SessionAddr(store::ADDR.into()),
        &store::triple(),
        &store::deployment(),
    )
    .await
    .unwrap();
    seed_freeze(&mut session).await;
    drop(session);

    let gate = Arc::new(Notify::new());
    let executor = Arc::new(store::executor(hello(), Some(gate.clone())));
    let (commands, served) = store::reopen(pair.backend, executor.clone(), &pair.parts).await;
    let pair = Pair {
        commands,
        served,
        store: executor,
        parts: pair.parts,
        backend: pair.backend,
        gate: Some(gate),
    };
    broca_test_support::wait_until("the accepted send drains", || async {
        match store::status(&pair.commands).await {
            LineageStatus::Active { run_id, .. } if run_id.0 == "draining" => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    let (before, transcript, queue) = snapshot(&pair).await;
    assert_frozen(
        pair.send_as(
            "intruder-run",
            from_route(module(OCCI), "interrupt"),
            Delivery::Interrupt,
            None,
            None,
            None,
        )
        .await,
    );
    let (after, after_transcript, after_queue) = snapshot(&pair).await;
    let send_state = |records: Vec<(u64, Record)>| {
        records
            .into_iter()
            .filter(|(_, record)| {
                matches!(
                    record,
                    Record::RunStart(_)
                        | Record::RunEnd(_)
                        | Record::DeliveryOrdered(_)
                        | Record::QueuedSend(_)
                        | Record::CancelRequest(_)
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(send_state(after), send_state(before));
    assert_eq!((after_transcript, after_queue), (transcript, queue));

    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Cancel {
            run_id: RunId("draining".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), crate::actor::CancelOutcome::Ack);
    pair.release();
    pair.idle().await;
    assert!(snapshot(&pair).await.0.iter().any(|(_, record)| matches!(record,
        Record::RunEnd(end) if end.run_id == "draining" && end.reason == broca_protocol::RunFinishReason::Cancelled
    )));
}
