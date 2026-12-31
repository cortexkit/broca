//! The pause a refused admission writes, driven through the production executor: routing refuses
//! a fresh run at a spending limit, the run starts and pauses with the exact request routing
//! refused, and the timer's rechecks ask that request again until it is approved.

use super::*;
use broca_session_store::backend::SessionBackend;

const ADDR: &str = "0123456789abcdef";

#[path = "saved_admission_recorded_tests/exact_levels_tests.rs"]
mod exact_levels;
#[path = "moved_spending_replay_tests.rs"]
mod moved_spending_replay;

impl Rig {
    /// The session as it reopens from `backend`.
    pub(super) async fn reopened(
        backend: &'static MemoryBackend,
    ) -> Session<&'static MemoryBackend> {
        Session::load(
            backend,
            broca_session_store::backend::SessionAddr(ADDR.into()),
            &broca_session_store::head::SessionTriple {
                project_root: "/project".into(),
                harness: "test".into(),
                session: "session".into(),
            },
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap()
    }

    /// The run's start, pause and end records that survive a crash tearing the last byte of the
    /// session's open log.
    async fn torn_tail(&self) -> Vec<String> {
        let torn: &'static MemoryBackend = Box::leak(Box::new(self.session.backend().snapshot()));
        let addr = broca_session_store::backend::SessionAddr(ADDR.into());
        let (log, end) = self.session.open_log();
        let bytes = torn.read_log(&addr, &log, 0..end).await.unwrap();
        torn.set_log(&addr, &log, bytes[..bytes.len() - 1].to_vec());
        Rig::reopened(torn)
            .await
            .records_from(1)
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, record)| match record {
                Record::RunStart(start) => start.run_id == RUN,
                Record::Pause(pause) => pause.run_id == RUN,
                Record::RunEnd(end) => end.run_id == RUN,
                _ => false,
            })
            .map(|(seq, record)| format!("{seq}: {record:?}"))
            .collect()
    }

    /// The run's records, by kind, in log order.
    async fn kinds(&self) -> Vec<&'static str> {
        self.records()
            .await
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) if start.run_id == RUN => Some("start"),
                Record::Pause(pause) if pause.run_id == RUN => Some("pause"),
                Record::Resumed(_) => Some("resumed"),
                Record::RunEnd(end) if end.run_id == RUN => Some("end"),
                _ => None,
            })
            .collect()
    }
}

/// The run's start and its spending pause are one batch: a crash that tears the batch's last
/// byte loses both, never leaving a start without its pause. The pause raises the session's
/// floor to the record feature older builds don't read, and the start keeps the routed-limits
/// marker for the bounds routing approves later.
#[tokio::test]
async fn a_refused_fresh_run_starts_and_pauses_in_one_batch() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::a_refused_fresh_run_starts_and_pauses_in_one_batch",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("refused-admission-batch").await;
    rig.refused_fresh(None).await;
    assert_eq!(rig.kinds().await, ["start", "pause"]);
    assert_eq!(rig.routing.asked().len(), 1);
    let start = rig
        .records()
        .await
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    assert!(
        start.has_routed_limits(),
        "the start keeps the routed-limits marker"
    );
    assert!(
        rig.session
            .head()
            .features
            .iter()
            .any(|feature| feature == broca_records::floor::ROUTING_ADMISSION_FEATURE),
        "the pause raised the session's floor, so an older build refuses to read it"
    );

    let left = rig.torn_tail().await;
    assert!(
        left.is_empty(),
        "a torn batch leaves none of the run: {left:#?}"
    );
    rig.close().await;
}

/// A new executor must repeat the saved admission check. A repeated refusal updates the live
/// spending amount without writing another pause. Only approval permits the model call.
#[tokio::test]
async fn rechecks_ask_the_saved_request_until_it_is_approved_once() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::rechecks_ask_the_saved_request_until_it_is_approved_once",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("refused-admission-approval").await;
    rig.pool = Some(PRIVATE.into());
    let (_, logs) = broca_test_support::capture_logs(rig.refused_fresh(None)).await;
    assert!(logs.iter().any(|e| e.target == "routing"
        && e.fields
            .get("routing_code")
            .is_some_and(|s| s == "spend_limit_reached")));
    assert!(!format!("{logs:?}").contains(PRIVATE));
    let refused = rig.routing.asked()[0].1.clone();
    assert_eq!(refused["pool"], PRIVATE);
    let (pause_seq, pause) = rig.latest_pause().await;
    assert_eq!(
        pause
            .validated_routing_admission(false)
            .unwrap()
            .unwrap()
            .params_json()["pool"],
        PRIVATE
    );

    rig.restart_executor().await;
    rig.routing.answer(spend_refusal(21));
    let (end, logs) = broca_test_support::capture_logs(rig.recheck(None)).await;
    assert!(!format!("{logs:?}").contains(PRIVATE));
    assert_eq!(
        end.result.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    assert_eq!(rig.budget.latest().unwrap().limit.spent_nanos, 21);
    rig.assert_still_waiting(end, "a repeated refusal").await;
    assert_eq!(rig.latest_pause().await.0, pause_seq, "no second pause");

    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "ultrafast", None));
    let (end, logs) = broca_test_support::capture_logs(rig.recheck(None)).await;
    assert!(!format!("{logs:?}").contains(PRIVATE));
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 3);
    for (scope, params) in &asked {
        assert_eq!(scope, &None);
        assert_eq!(
            params, &refused,
            "every question is the refused request, unchanged"
        );
    }
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1, "one model call");
    assert_eq!(rig.kinds().await, ["start", "pause", "resumed", "end"]);
    rig.assert_private_stays_private().await;
    rig.close().await;
}

/// A run cancelled before its refused start was written starts and ends cancelled with no pause,
/// and a paused run cancelled later ends without asking routing or sending anything.
#[tokio::test]
async fn a_cancelled_refused_run_never_asks_again_or_sends() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::a_cancelled_refused_run_never_asks_again_or_sends",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("refused-admission-cancel-first").await;
    rig.routing.answer(spend_refusal(20));
    let end = rig
        .run(StoreRunMode::Fresh, None, Stop::BeforeStart, false)
        .await;
    let finished = end.result.unwrap();
    assert_eq!(finished.reason, RunFinishReason::Cancelled);
    assert_eq!(finished.usage, None, "the run took no step");
    assert_eq!(rig.kinds().await, ["start", "end"]);
    let usage = rig
        .records()
        .await
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end.usage),
            _ => None,
        });
    assert_eq!(usage, Some(Some(Default::default())));
    assert_eq!(rig.routing.asked().len(), 1);
    assert!(rig.http.requests.lock().unwrap().is_empty());
    let left = rig.torn_tail().await;
    assert!(
        left.is_empty(),
        "the start and its end are one batch: {left:#?}"
    );
    rig.close().await;

    let mut rig = Rig::start("refused-admission-cancel-later").await;
    rig.refused_fresh(None).await;
    let end = rig
        .run(
            StoreRunMode::RecheckSpendLimit,
            None,
            Stop::BeforeStart,
            false,
        )
        .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Cancelled);
    assert_eq!(rig.kinds().await, ["start", "pause", "end"]);
    assert_eq!(
        rig.routing.asked().len(),
        1,
        "the cancel asks routing nothing"
    );
    assert!(rig.http.requests.lock().unwrap().is_empty());
    rig.close().await;
}

/// A caller's cancel that arrives after the paused start's batch committed, while the run sets up
/// what follows it, ends the run cancelled with a durable end, not a second pause; nothing is
/// asked again or sent.
#[tokio::test]
async fn a_cancel_after_the_paused_start_commits_ends_the_run() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::a_cancel_after_the_paused_start_commits_ends_the_run",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("refused-admission-cancel-at-setup").await;
    rig.routing.answer(spend_refusal(20));
    let end = rig
        .run(StoreRunMode::Fresh, None, Stop::AfterPause, false)
        .await;
    let finished = end.result.unwrap();
    assert_eq!(finished.reason, RunFinishReason::Cancelled);
    assert_eq!(finished.paused, None);
    assert_eq!(rig.kinds().await, ["start", "pause", "end"]);
    assert_eq!(rig.routing.asked().len(), 1);
    assert!(rig.http.requests.lock().unwrap().is_empty());
    rig.close().await;
}

/// Controls: a fresh run routing admits starts with no pause, carries no saved request and sends
/// once; one it refuses, uncancelled, stays paused.
#[tokio::test]
async fn an_admitted_fresh_run_starts_without_a_pause() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::an_admitted_fresh_run_starts_without_a_pause",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("refused-admission-admitted").await;
    rig.routing
        .answer(approved(OPENAI_ALIAS_KEY, "ultrafast", None));
    let end = rig.run(StoreRunMode::Fresh, None, Stop::Never, false).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.kinds().await, ["start", "end"]);
    assert_eq!(rig.routing.asked().len(), 1);
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    assert!(
        !rig.session
            .head()
            .features
            .iter()
            .any(|feature| feature == broca_records::floor::ROUTING_ADMISSION_FEATURE),
        "an admitted run raises no floor"
    );
    rig.close().await;

    let mut rig = Rig::start("refused-admission-uncancelled").await;
    rig.refused_fresh(None).await;
    assert_eq!(rig.kinds().await, ["start", "pause"]);
    rig.close().await;
}

/// A run that waits for an approval of its spending asks routing again now and then. It ends when
/// routing's model list is withdrawn, and without asking when its own list was replaced, because
/// the approval it waits for would help neither. While its list only can't be checked, it waits on
/// and doesn't ask.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_recheck_ends_the_run_for_its_model_list_instead_of_waiting_on() {
    use broca_module_serve::catalog_trust::TestTrust;
    if !run_catalog_drift_child(
        "saved_admission::recorded::a_recheck_ends_the_run_for_its_model_list_instead_of_waiting_on",
    ) {
        return;
    }
    let record = |id: &str, since_ms: u64| {
        let record = json!({"format": "cortexkit-catalog-trust/v1", "state": "verified",
            "id": id.repeat(32), "since_ms": since_ms, "key_list_seq": 0, "reason": ""});
        serde_json::from_value(record).unwrap()
    };
    // The run's list has no trust id, so it may be used only while the record never changed.
    for (name, own, asks, cause) in [
        ("routing", Some(record("a", 0)), true, None),
        (
            "replaced",
            Some(record("b", 4)),
            false,
            Some("model_list_replaced"),
        ),
        ("unreadable", None, false, Some("still waits")),
    ] {
        let _catalog = install_queued_ultrafast_catalog();
        let mut rig = Rig::start(&format!("recheck-list-{name}")).await;
        rig.refused_fresh(None).await;
        rig.restart_executor().await;
        let state = rig.root.join("trust");
        broca_owner_only::create_dir(&state).unwrap();
        let trust = TestTrust::open(&state, record("a", 0));
        trust.answer(own);
        let executor = std::mem::replace(
            &mut rig.executor,
            Rig::executor(&rig.root, &rig.vault, &rig.http, &rig.routing, rig.target).await,
        );
        rig.executor = executor.with_catalog_trust(trust.reader.clone());
        let refused = json!({"code": "catalog_withdrawn", "detail": {"state": "withdrawn"}});
        rig.routing
            .answer(Ok(Err(serde_json::to_vec(&refused).unwrap())));
        let end = rig.recheck(None).await;
        assert_eq!(rig.routing.asked().len(), 1 + usize::from(asks), "{name}");
        if name == "unreadable" {
            rig.assert_still_waiting(end, name).await;
            rig.close().await;
            continue;
        }
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Error, "{name}");
        assert_eq!(rig.kinds().await, ["start", "pause", "end"], "{name}");
        let records = rig.records().await;
        let error = records.into_iter().find_map(|(_, record)| match record {
            Record::RunEnd(end) => end.error,
            _ => None,
        });
        let error = error.unwrap().parse();
        assert_eq!(error["provider_code"], "catalog_withdrawn", "{name}");
        assert_eq!(error["cause"].as_str(), cause, "{name}");
        assert!(rig.http.requests.lock().unwrap().is_empty(), "{name}");
        rig.close().await;
    }
}
