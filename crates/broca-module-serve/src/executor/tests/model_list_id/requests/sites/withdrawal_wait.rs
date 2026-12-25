use super::*;
use std::sync::atomic::AtomicBool;

#[tokio::test]
async fn warms_skip_without_waiting_for_a_stalled_withdrawal() {
    if !run_catalog_drift_child(
        "model_list_id::requests::sites::withdrawal_wait::warms_skip_without_waiting_for_a_stalled_withdrawal",
    ) {
        return;
    }
    for (index, site) in SITES
        .iter()
        .enumerate()
        .filter(|(_, s)| s.name.starts_with("a warm"))
    {
        let case = Arc::new(Case::new(site, index, When::StalledWithdrawal));
        let (staged, release) = hold_withdrawal(&case.trust);
        // A cache warm-up request must answer while its clock stands still; waiting for the save would prevent that.
        case.trust.hold_clock();
        let seen = broca_test_support::wait_for(
            "an optional warm without waiting for the withdrawal write",
            (site.run)(case.clone()),
            || site.name.to_owned(),
        )
        .await;
        broca_test_support::wait_for("the warm's stalled write", staged.notified(), String::new)
            .await;
        assert_eq!(
            seen.blocked,
            Some(Blocked::Error("catalog_withdrawn".into(), None)),
            "{}",
            site.name
        );
        assert!(seen.events.is_empty());
        assert!(seen.journal.unwrap_or_default().is_empty());
        case.trust.release_clock();
        case.trust.before_save(|_| Ok(()));
        release.send(()).unwrap();
        broca_test_support::wait_for(
            "the warm's withdrawal to reach disk",
            case.trust.saved(),
            String::new,
        )
        .await;
    }
}

#[tokio::test]
async fn system_one_returns_transient_while_the_withdrawal_write_is_stalled() {
    if !run_catalog_drift_child(
        "model_list_id::requests::sites::withdrawal_wait::system_one_returns_transient_while_the_withdrawal_write_is_stalled",
    ) {
        return;
    }
    for (index, site) in SITES.iter().enumerate().filter(|(_, s)| {
        s.name == "an OpenAI classification" || matches!(s.name, "an extraction" | "a completion")
    }) {
        let case = Arc::new(Case::new(site, index, When::StalledWithdrawal));
        let (staged, release) = hold_withdrawal(&case.trust);
        case.trust.hold_clock();
        let mut call = Box::pin((site.run)(case.clone()));
        tokio::select! {
            biased;
            seen = &mut call => panic!("the call ended before the write stalled: {seen:?}"),
            () = broca_test_support::wait_for("System One's stalled write", staged.notified(), String::new) => {},
        }
        assert!(futures::poll!(call.as_mut()).is_pending());
        case.trust.advance_past_save_budget();
        let seen =
            broca_test_support::wait_for("System One's refusal at its save budget", call, || {
                site.name.to_owned()
            })
            .await;
        assert_eq!(
            seen.blocked,
            Some(Blocked::Message(WITHDRAWN.into())),
            "{}",
            site.name
        );
        assert_eq!(seen.events, site.before, "{}", site.name);
        case.trust.release_clock();
        case.trust.before_save(|_| Ok(()));
        release.send(()).unwrap();
        broca_test_support::wait_for(
            "System One's withdrawal to reach disk",
            case.trust.saved(),
            String::new,
        )
        .await;
    }
}

async fn failed_marker_blocks_provider_sites(at_sync: bool) {
    for (index, site) in SITES.iter().enumerate().filter(|(_, s)| {
        matches!(
            s.name,
            "a first attempt"
                | "a socket connection"
                | "a fork"
                | "a warm with a journal"
                | "a read of ChatGPT's models for a frozen run"
                | "an OpenAI classification"
                | "an extraction"
                | "a completion"
        )
    }) {
        let name = format!("marker-{index}-{at_sync}");
        let root = fresh_vault_root(&format!("{name}-trust"));
        let state = root.join("trust");
        broca_owner_only::create_dir(&state).unwrap();
        let fail = Arc::new(AtomicBool::new(true));
        let trust = Arc::new(TestTrust::opening(
            &state,
            record(CatalogTrustState::Verified, A, 0),
            fail.clone(),
            at_sync,
        ));
        let case = Arc::new(Case {
            name,
            before: &[],
            when: When::Never,
            trust: trust.clone(),
            list_id: Some(A),
            remembered: false,
        });
        let seen = (site.run)(case).await;
        assert!(seen.events.is_empty(), "{}: {seen:?}", site.name);
        match seen.blocked {
            Some(Blocked::Message(message)) => assert!(
                message.contains("could not be checked"),
                "{}: {message}",
                site.name
            ),
            actual => assert_eq!(
                actual,
                Some(Blocked::Error(
                    "catalog_withdrawn".into(),
                    Some("trust_record_unreadable".into())
                )),
                "{}",
                site.name
            ),
        }
        assert!(seen.journal.unwrap_or_default().is_empty());
        assert_eq!(
            trust.reads(),
            0,
            "{} read trust before the marker was durable",
            site.name
        );
        assert!(trust.writes() > 0);
        let state_file = state.join("catalog-trust-state.json");
        assert_eq!(state_file.exists(), at_sync, "{}", site.name);
        fail.store(false, Ordering::SeqCst);
        broca_test_support::wait_for("the retried marker", trust.saved(), String::new).await;
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(state_file).unwrap()).unwrap();
        assert_eq!(persisted["process_open"], true);
    }
}

#[tokio::test]
async fn process_open_write_failure_blocks_real_provider_sites() {
    if run_catalog_drift_child(
        "model_list_id::requests::sites::withdrawal_wait::process_open_write_failure_blocks_real_provider_sites",
    ) {
        failed_marker_blocks_provider_sites(false).await;
    }
}

#[tokio::test]
async fn process_open_sync_failure_blocks_real_provider_sites() {
    if run_catalog_drift_child(
        "model_list_id::requests::sites::withdrawal_wait::process_open_sync_failure_blocks_real_provider_sites",
    ) {
        failed_marker_blocks_provider_sites(true).await;
    }
}

#[tokio::test]
async fn provider_requests_under_unchanged_trust_do_not_write_trust_state() {
    if !run_catalog_drift_child(
        "model_list_id::requests::sites::withdrawal_wait::provider_requests_under_unchanged_trust_do_not_write_trust_state",
    ) {
        return;
    }
    let case = Arc::new(Case::new(&SITES[0], 0, When::Never));
    let check = case
        .trust
        .reader
        .request_check(FrozenListId::known(Some(A)));
    check.check().await.unwrap();
    broca_test_support::wait_for(
        "the initial verified observation",
        case.trust.saved(),
        String::new,
    )
    .await;
    let before = case.trust.writes();
    assert_eq!(before, 1);
    let standin = case.provider(false, vec![]).await;
    let root = case.root();
    let (executor, _subc) = stand_in_executor(&root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let frozen = claude("claude-test", &standin.url());
    let auth = AuthMode::Secret("stand-in-token".into());
    let provider = frozen_provider(&executor, frozen, (&auth, Some(AuthMethod::ApiKey), None));
    // On each request the reader has to see the same record again, rather than reuse its cache.
    let (trust, reads) = (case.trust.clone(), case.trust.reads());
    let requests = 24;
    let each = (0..requests).map(|_| {
        trust.expire_permission();
        (StepRoute::Source, prompt("hello"))
    });
    let seen = steps(case, &standin, &root, provider.as_ref(), each).await;
    assert_eq!(seen.attempts, Some(requests));
    assert_eq!(seen.events, vec!["claude-test"; requests]);
    assert_eq!(seen.blocked, None);
    assert!(trust.reads() >= reads + requests);
    broca_test_support::wait_for(
        "any trust writes queued by the requests",
        trust.saved(),
        String::new,
    )
    .await;
    assert_eq!(trust.writes(), before);
}
