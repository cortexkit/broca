use broca_records::PaidCreditDetails;
use broca_session_store::record::AuthRefrozen;

const ID: &str = "idle-refresh";
const BASE: Admission = Admission::held("idle-warm-run", "idle-hold");
const RECHECK: Admission = Admission::plan(BASE.run);

async fn refreeze_without_sending(
    disk: &export::DiskCase<'_>,
    session: &mut Session<broca_session_store::backend::LocalBackend>,
) {
    let parts = disk.parts();
    let (writer, mut link) = broca_session_loop::shared::ActorWriter::new(session, None);
    let (stored, ()) = tokio::join!(
        async move { store_history(&writer, &parts).await.unwrap() },
        async {
            while let Some(request) = link.next().await {
                link.serve(session, request).await;
            }
        },
    );
    let old = stored.prior_run.as_ref().unwrap().config.clone();
    let mut request = drift_request(&disk.rig.root);
    request.session = disk.bind.clone();
    request.run_id = broca_protocol::RunId(BASE.run.into());
    request.model = old.model.clone();
    let history = EpisodeHistory {
        prior_run: stored.prior_run,
        prior_folded_run: session.operations().run.as_ref(),
        last_config: Some(&old),
        head_seq: stored.head_seq,
        persona: stored.persona,
        first_step: None,
    };
    let budget = broca_session_loop::spend_limit::RunBudget::new(
        disk.rig.executor.spend_budget.clone().unwrap(),
        disk.bind.clone(),
    );
    // Ask routing again for the same run but don't execute a model call. The refresh must use
    // the earlier request's frozen decision even after this test records the new choice.
    let admitted = disk
        .rig
        .executor
        .admit_episode(
            EpisodeJob {
                payer: &Default::default(),
                model_list: &Default::default(),
                req: &request,
                kind: RunKind::FreshOrResume,
                auth: &None,
                conversation_key: &None,
                queued_service_tier: &None,
                media_profile: &None,
                compaction_media_limits: false,
                clock: None,
                continue_offer: None,
                routing_serves_continuation: false,
                probe_sign_in: false,
                spend_budget: Some(&budget),
                recheck_spend_admission: true,
                saved_admission: None,
                moved_here: false,
                send_disabled_tools: false,
                selected_turn: false,
                queued: false,
            },
            &history,
        )
        .await
        .unwrap();
    assert!(!admitted.fresh_episode);
    let before = old.auth_selection.as_ref().unwrap();
    let after = admitted.resolution.selection.unwrap();
    assert_eq!(before.credential_id, after.credential_id);
    assert_eq!(before.account_ref, after.account_ref);
    assert_eq!(
        before.account_decision.as_ref().unwrap().paid_credits,
        Some(PaidCredits)
    );
    let decision = after.account_decision.as_ref().unwrap();
    assert_eq!(decision.paid_credits, None);
    assert_eq!(decision.admission_id.as_deref(), Some(BASE.run));
    session
        .append(
            &[Record::AuthRefrozen(AuthRefrozen {
                run_id: BASE.run.into(),
                ts_ms: Some(now_ms() as u64),
                auth_selection: serde_json::to_value(after).unwrap(),
                replaces: None,
            })],
            true,
        )
        .await
        .unwrap();
}

pub(super) async fn idle_refresh() -> RecordedCase {
    let mut recorder = Recorder::new(
        ID,
        [RoutingStep::Admit(&BASE), RoutingStep::Admit(&RECHECK)],
    )
    .await;
    let clock_path = recorder.rig.root.join("test-clock");
    std::fs::write(&clock_path, json!({"now_ms": now_ms()}).to_string()).unwrap();
    let clock = broca_core::Clock::for_state_root(&recorder.rig.root).unwrap();
    Arc::get_mut(&mut recorder.rig.executor).unwrap().clock = clock.clone();
    let disk = export::DiskCase::new(&recorder.rig, ID);
    let mut session = disk.create().await;
    let live = export::watch_live_attempts(&mut session, &disk.index_path, 1);
    let index = Arc::new(SqliteStore::open(&disk.index_path).unwrap());
    let source = index.source_instance_id().to_owned();
    let closed = Arc::downgrade(&index);
    let billing = export::StoreBilling { index };
    let (commands, actor) = disk.actor(session, Some(billing.clone()));
    let sent = send_account_request(&commands, BASE.run, json!({
        "model": {"provider_module_id": "openai", "model_id": "gpt-5"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "Warm a synthetic prompt."}]}],
        "cache": {"keep_warm": "always"},
    }), None).await;
    assert!(
        matches!(sent, broca_module::actor::SendOutcome::Active { .. }),
        "{sent:?}"
    );
    actor_idle(&commands).await;
    recorder.wait_for_terminal_reports(&[BASE.run]).await;
    drop(commands);
    let mut session = actor.await.unwrap();
    refreeze_without_sending(&disk, &mut session).await;
    drop(session);
    assert_eq!(*recorder.rig.sent.lock().unwrap(), [A]);

    let leases = Arc::new(broca_core::FileLeaseStore::new(
        recorder.rig.root.join("leases"),
    ));
    let registry = broca_module::LineageRegistry::new(Arc::new(broca_module::DefaultOpener::new(
        leases.clone(),
        recorder.rig.executor.clone(),
        Arc::new(broca_module::store_open::StoreSlot::loaded(Arc::new(
            disk.runtime(billing).await,
        ))),
    )));
    registry.set_cache_declarer(Arc::new(
        broca_module_serve::cache_warm::ProviderCacheDeclarer,
    ));
    let mut retention =
        broca_module::retention::RetentionService::new(&recorder.rig.root, leases).unwrap();
    retention.clock = clock.clone();
    registry.set_retention_service(Arc::new(retention));
    drop(registry.actor_for(&disk.bind).await.unwrap());
    let decisions = recorder.rig.root.join("test-clock-warms.jsonl");
    let due = broca_test_support::wait_until("idle refresh is scheduled", || async {
        let contents = std::fs::read_to_string(&decisions).unwrap_or_default();
        contents
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find_map(|value| value["armed_due_ms"].as_u64())
            .ok_or(contents)
    })
    .await;
    std::fs::write(&clock_path, json!({"now_ms": due}).to_string()).unwrap();
    assert!(clock.refresh().unwrap());
    broca_test_support::wait_until("the idle refresh reaches SQLite", || async {
        let rows = export::rows(&disk.index_path);
        rows.iter()
            .any(|row| matches!(row.fact(), UsageExportSegment::Session(segment) if segment.warm))
            .then_some(())
            .ok_or_else(|| format!("still waiting for refresh: {rows:?}"))
    })
    .await;
    assert!(registry.stop_and_seal().await);
    drop(registry);
    assert_eq!(*recorder.rig.sent.lock().unwrap(), [A, A]);
    let counts = recorder.call_counts();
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
    assert_recorded_admission(&records, &BASE);
    assert_eq!(live.lock().unwrap().len(), 1);
    let warm_records: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::Warmed(warm) => Some((seq, warm)),
            _ => None,
        })
        .collect();
    let [(seq, warm)] = warm_records.as_slice() else {
        panic!("expected one recorded refresh")
    };
    assert_eq!(warm.run_id, BASE.run);
    assert_eq!(warm.trigger.as_deref(), Some("keep_warm"));
    assert_eq!(
        PaidCreditDetails::from_billing(warm.billing.as_ref()),
        PaidCreditDetails {
            paid_credits: Some(PaidCredits),
            provider_paid_credits: None
        }
    );
    // Bought credit pays the refresh, so it was reserved for under an id of its own. Its charge
    // names that id and not the run's, whose hold it must not use up.
    let own_id = warm.billing.as_ref().unwrap().parse()["admission_id"]
        .as_str()
        .map(str::to_owned);
    assert_eq!(
        own_id.as_deref().is_some_and(|id| id.starts_with("warm-")),
        broca_session_loop::paid_extras::enabled(),
        "{own_id:?}"
    );
    let mut turn = Vec::new();
    let mut refresh = None;
    for row in &rows {
        match row.fact() {
            UsageExportSegment::Session(segment) if segment.warm => {
                assert!(refresh.replace((row, segment)).is_none());
            }
            _ => turn.push(row.clone()),
        }
    }
    let (row, refresh) = refresh.expect("the refresh has an exported segment");
    assert_eq!(refresh.fact_id, row.id);
    assert_eq!(refresh.run_id.0, BASE.run);
    assert_eq!(refresh.session, disk.bind);
    assert_eq!(refresh.segment_ordinal, **seq);
    assert!(!refresh.usage_in_attempts);
    assert_eq!(refresh.usage.input_tokens, Some(1));
    assert_credits(row, Some(PaidCredits), None);
    assert_eq!(refresh.admission_id, own_id);
    assert_eq!(refresh.warm_outcome, None);
    let (attempt, summary) = check_attempt_and_summary(&turn, &BASE, &disk.bind, None);
    let mut trace = String::new();
    let exchanges = recorder.routing.exchanges.lock().unwrap();
    let [base, recheck] = exchanges.as_slice() else {
        panic!("expected initial admission and readmission")
    };
    write_trace(&mut trace, ID, &BASE, base, attempt, summary);
    let decision = recheck.answer["result"]["reason"]["decision_id"]
        .as_str()
        .unwrap();
    assert_eq!(recheck.answer["result"]["admission"]["id"], BASE.run);
    assert!(recheck.answer["result"].get("paid_credits").is_none());
    assert!(recheck.answer["result"].get("budget_hold").is_none());
    let mut releases = recorder.releases.0.lock().unwrap().clone();
    if broca_session_loop::paid_extras::enabled() {
        // Bought credit pays the refresh, so it has a hold of its own, returned after it.
        let (request, hold) = releases.pop().expect("the refresh returned its hold");
        assert_eq!(Some(request), own_id);
        assert_eq!(hold, STEP_HOLD);
    }
    assert_eq!(releases, [(BASE.run.into(), BASE.hold.unwrap().into())]);
    assert!(recorder.routing.pending.lock().unwrap().is_empty());
    writeln!(trace, "| `{ID}` | `admit` (readmission) | 04 | `{}` | `{decision}` | — | absent | — | refreeze without a send; refresh `{}` keeps the base request's estimate |", BASE.run, row.id).unwrap();
    RecordedCase {
        id: ID,
        rows,
        trace,
        routing_pair: None,
    }
}
