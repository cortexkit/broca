use broca_records::record::RunCancelAt;

fn attempts(rows: &[export::Row]) -> Vec<broca_core::billing::attempt::AttemptFact> {
    rows.iter()
        .filter_map(|row| match row.fact() {
            UsageExportSegment::Attempt(attempt) => {
                assert_eq!(row.id, attempt.fact_id);
                assert_eq!(row.run, attempt.run_id.0);
                assert_eq!(attempt.admission_id, None);
                assert_credits(row, attempt.paid_credits, None);
                Some(*attempt)
            }
            UsageExportSegment::Session(segment) => {
                assert!(
                    segment.usage_in_attempts,
                    "ordinary summaries do not count usage twice"
                );
                assert_credits(row, None, None);
                None
            }
            UsageExportSegment::SystemOne(_) => panic!("a turn records no classifier spend"),
        })
        .collect()
}

pub(super) async fn offer_and_back() -> RecordedCase {
    const ID: &str = "offer-and-back";
    const BASE: Admission = Admission::plan("offer-run");
    let mut recorder = Recorder::new(
        ID,
        [
            RoutingStep::Admit(&BASE),
            RoutingStep::Offer {
                run: BASE.run,
                from: A,
                to: B,
                credential: CRED_B,
                marked: true,
            },
            RoutingStep::Offer {
                run: BASE.run,
                from: B,
                to: A,
                credential: CRED_A,
                marked: false,
            },
        ],
    )
    .await;
    Arc::get_mut(&mut recorder.rig.executor)
        .unwrap()
        .max_same_account_wait = broca_core::SameAccountWait::Minutes(0);
    recorder.rig.scripted_http.lock().unwrap().extend([
        ScriptedAccountResponse::QuotaWall,
        ScriptedAccountResponse::QuotaWall,
    ]);
    let disk = export::DiskCase::new(&recorder.rig, ID);
    let mut session = disk.create().await;
    let live = export::watch_live_attempts(&mut session, &disk.index_path, 3);
    let index = Arc::new(SqliteStore::open(&disk.index_path).unwrap());
    let source = index.source_instance_id().to_owned();
    let closed = Arc::downgrade(&index);
    let (commands, actor) = disk.actor(session, Some(export::StoreBilling { index }));
    assert!(matches!(
        send_signed_out_named(&commands, false, BASE.run).await,
        broca_module::actor::SendOutcome::Active { .. }
    ));
    actor_idle(&commands).await;
    recorder.wait_for_terminal_reports(&[BASE.run]).await;
    assert_eq!(*recorder.rig.sent.lock().unwrap(), [A, B, A]);
    let counts = recorder.call_counts();
    drop(commands);
    drop(actor.await.unwrap());
    let (rows, records) = disk
        .replay(
            &source,
            &closed,
            &[BASE.run],
            &live,
            export::Replay::Ordinary,
        )
        .await;
    assert_eq!(recorder.call_counts(), counts);
    assert_eq!(live.lock().unwrap().len(), 3);
    assert_recorded_admission(&records, &BASE);
    // The step on bought credit is asked about, and its hold goes back at the turn's end.
    let releases: Vec<_> = broca_session_loop::paid_extras::enabled()
        .then(|| (BASE.run.to_owned(), super::STEP_HOLD.to_owned()))
        .into_iter()
        .collect();
    assert_eq!(*recorder.releases.0.lock().unwrap(), releases);
    assert!(recorder.routing.pending.lock().unwrap().is_empty());

    let attempts = attempts(&rows);
    assert_eq!(attempts.len(), 3);
    let refreezes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::AuthRefrozen(auth) => {
                assert_eq!(auth.run_id, BASE.run);
                Some(
                    serde_json::from_value::<broca_core::AuthSelection>(
                        auth.auth_selection.clone(),
                    )
                    .unwrap(),
                )
            }
            _ => None,
        })
        .collect();
    assert_eq!(refreezes.len(), 2);
    let exchanges = recorder.routing.exchanges.lock().unwrap();
    let [base, paid, back] = exchanges.as_slice() else {
        panic!("expected one admit and two offers")
    };
    assert_ne!(
        paid.question["params"]["selection_id"],
        back.question["params"]["selection_id"]
    );
    let mut trace = String::new();
    for (i, ((exchange, estimate), account)) in
        [(base, None), (paid, Some(PaidCredits)), (back, None)]
            .into_iter()
            .zip([A, B, A])
            .enumerate()
    {
        let attempt = &attempts[i];
        assert_eq!(&attempt.session, &disk.bind);
        assert_eq!(attempt.paid_credits, estimate);
        assert_eq!(attempt.provider_paid_credits, None);
        assert_eq!(attempt.served_account_ref.as_deref(), Some(account));
        let (decision, detail) = if i == 0 {
            assert!(base.answer["result"].get("budget_hold").is_none());
            assert_eq!(base.answer["result"]["admission"]["id"], BASE.run);
            (
                base.answer["result"]["reason"]["decision_id"]
                    .as_str()
                    .unwrap(),
                "quota wall".to_owned(),
            )
        } else {
            let result = &exchange.answer["result"];
            let selection = &refreezes[i - 1];
            let decision = selection.account_decision.as_ref().unwrap();
            assert_eq!(decision.admission_id.as_deref(), Some(BASE.run));
            assert_eq!(decision.paid_credits, estimate);
            let decision_id = result["decision_id"].as_str().unwrap();
            assert_eq!(decision.decision_id.as_deref(), Some(decision_id));
            assert_eq!(selection.account_ref.as_deref(), Some(account));
            let wall = exchange.question["params"]["selection_id"]
                .as_str()
                .unwrap();
            (
                decision_id,
                format!("used selection `{wall}` to `{account}`"),
            )
        };
        let counted = attempt.usage_by_model.as_deref();
        if i < 2 {
            assert_eq!(attempt.outcome, "http_error");
            assert!(counted.is_none());
        } else {
            let [share] = counted.unwrap() else {
                panic!("expected one measured resend")
            };
            assert_eq!(share.usage.input_tokens, Some(1));
            assert!(rows.iter().any(|row| row.id == share.segment_fact_id));
        }
        let mode = exchange.question["params"]["mode"].as_str().unwrap();
        let fixture = exchange.fixture;
        let fact = &attempt.fact_id;
        assert!(exchange.answer["result"].get("budget_hold").is_none());
        writeln!(trace, "| `{ID}` | `{mode}` | {fixture} | `{}` | `{decision}` | — | {} | `{fact}` | {detail} |", BASE.run, estimate_label(estimate)).unwrap();
    }
    RecordedCase {
        id: ID,
        rows,
        trace,
        routing_pair: None,
    }
}

pub(super) async fn resend_and_stop() -> RecordedCase {
    const ID: &str = "resend-and-stop";
    const ADMISSION: Admission = Admission::held("resend-run", "resend-hold");
    let recorder = Recorder::new(ID, [RoutingStep::Admit(&ADMISSION)]).await;
    recorder.rig.scripted_http.lock().unwrap().extend([
        ScriptedAccountResponse::Disconnect,
        ScriptedAccountResponse::Disconnect,
        ScriptedAccountResponse::Pending,
    ]);
    let disk = export::DiskCase::new(&recorder.rig, ID);
    let mut session = disk.create().await;
    let live = export::watch_before_run_end(&mut session, &disk.index_path);
    let index = Arc::new(SqliteStore::open(&disk.index_path).unwrap());
    let source = index.source_instance_id().to_owned();
    let closed = Arc::downgrade(&index);
    let (commands, actor) = disk.actor(session, Some(export::StoreBilling { index }));
    assert!(matches!(
        send_signed_out_named(&commands, false, ADMISSION.run).await,
        broca_module::actor::SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("the second transport resend is in flight", || async {
        let sends = recorder.rig.sent_bodies.lock().unwrap();
        (sends.len() == 3)
            .then_some(())
            .ok_or_else(|| format!("{} physical sends", sends.len()))
    })
    .await;
    let (reply, cancelled) = tokio::sync::oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: broca_protocol::RunId(ADMISSION.run.into()),
            at: RunCancelAt::Now,
            reply,
        })
        .unwrap();
    cancelled.await.unwrap();
    actor_idle(&commands).await;
    recorder.wait_for_terminal_reports(&[ADMISSION.run]).await;
    assert_eq!(*recorder.rig.sent.lock().unwrap(), [A, A, A]);
    let counts = recorder.call_counts();
    drop(commands);
    drop(actor.await.unwrap());
    let (rows, records) = disk
        .replay(
            &source,
            &closed,
            &[ADMISSION.run],
            &live,
            export::Replay::Ordinary,
        )
        .await;
    assert_eq!(recorder.call_counts(), counts);
    assert_recorded_admission(&records, &ADMISSION);
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::RunEnd(end) if end.reason == broca_protocol::RunFinishReason::Cancelled
    )));
    assert_eq!(
        *recorder.releases.0.lock().unwrap(),
        [(ADMISSION.run.into(), ADMISSION.hold.unwrap().into())]
    );
    assert!(recorder.routing.pending.lock().unwrap().is_empty());
    let attempts = attempts(&rows);
    assert_eq!(attempts.len(), 3);
    for (i, attempt) in attempts.iter().enumerate() {
        assert_eq!(attempt.attempt, i as u32);
        assert_eq!(attempt.step_id, attempts[0].step_id);
        assert_eq!(attempt.paid_credits, Some(PaidCredits));
        assert_eq!(attempt.provider_paid_credits, None);
        assert_eq!(
            attempt.usage_by_model, None,
            "no counted usage was returned"
        );
        if i < 2 {
            assert!(matches!(
                attempt.outcome.as_str(),
                "connect_failed" | "no_status"
            ));
        } else {
            assert_eq!(attempt.outcome, "cancelled");
        }
    }
    let mut trace = String::new();
    let fact_ids = attempts
        .iter()
        .map(|a| a.fact_id.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let exchanges = recorder.routing.exchanges.lock().unwrap();
    let [exchange] = exchanges.as_slice() else {
        panic!("expected one admission")
    };
    write_trace(
        &mut trace,
        ID,
        &ADMISSION,
        exchange,
        &fact_ids,
        "cut, resend, stop: no usage reported",
    );
    RecordedCase {
        id: ID,
        rows,
        trace,
        routing_pair: None,
    }
}
