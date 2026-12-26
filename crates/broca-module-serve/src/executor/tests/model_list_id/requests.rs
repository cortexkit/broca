//! The trust check on a run's requests, from the production executor to a loopback provider:
//! what is sent, what the run ends with, and what an attempt journal holds after a restart.

use super::*;
use broca_core::provider::StepRuntime;
use broca_core::run::{AttemptHook, PhysicalSend};
use broca_module_serve::catalog_trust::{FrozenListId, TestTrust, TestTrustSave};
use broca_records::record::{AttemptEnvelope, AttemptId, AttemptSent, BillingAttemptOutcome};
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};
use std::io::Write as _;

mod endings;
mod pictures;
mod sites;

/// Optionally write the synthetic replies for reviewers; assertions never read the captures.
fn capture_sample(name: &str, body: &serde_json::Value) {
    if let Some(dir) = std::env::var_os("BROCA_CATALOG_TRUST_SAMPLE_DIR") {
        let body = serde_json::to_string_pretty(body).unwrap();
        let path = std::path::PathBuf::from(dir).join(format!("{name}.json"));
        std::fs::write(path, body + "\n").unwrap();
    }
}

fn record(state: CatalogTrustState, id: &str, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: id.into(),
        since_ms,
        key_list_seq: 0,
        reason: String::new(),
    }
}

fn trust(name: &str, record: CatalogTrust) -> Arc<TestTrust> {
    let state = broca_test_support::scratch_root().join(name);
    broca_owner_only::create_dir(&state).unwrap();
    Arc::new(TestTrust::open(&state, record))
}

/// The trust in force changes to `next`, and every permission given before has run out.
fn turn(trust: &TestTrust, next: Option<CatalogTrust>) {
    trust.answer(next);
    trust.expire_permission();
}

fn reread(trust: &TestTrust, next: CatalogTrust) {
    trust.answer(Some(next));
    trust.forget_permission();
}

fn hold_write() -> (
    impl Fn() -> std::io::Result<()> + Send + Sync,
    Arc<tokio::sync::Notify>,
    std::sync::mpsc::Sender<()>,
) {
    let (release, wait) = std::sync::mpsc::channel();
    let wait = Mutex::new(wait);
    let staged = Arc::new(tokio::sync::Notify::new());
    let announce = staged.clone();
    let hold = move || {
        announce.notify_one();
        wait.lock()
            .unwrap()
            .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
            .map_err(std::io::Error::other)
    };
    (hold, staged, release)
}

fn hold_withdrawal(trust: &TestTrust) -> (Arc<tokio::sync::Notify>, std::sync::mpsc::Sender<()>) {
    let (hold, staged, release) = hold_write();
    trust.before_save(move |kind| match kind {
        TestTrustSave::Withdrawal => hold(),
        _ => Ok(()),
    });
    (staged, release)
}

fn withdrawn() -> CatalogTrust {
    record(CatalogTrustState::Withdrawn, A, 9)
}

fn pending_after_reset() -> CatalogTrust {
    record(CatalogTrustState::FirstReleasePending, B, 10)
}

async fn remember_withdrawal(trust: &TestTrust) {
    turn(trust, Some(withdrawn()));
    let check = trust.reader.request_check(FrozenListId::known(None));
    let error = check.check().await.unwrap_err();
    assert_eq!(error.provider_code.as_deref(), Some("catalog_withdrawn"));
    assert!(error.cause.is_none());
}

async fn assert_downgrade_after_reset(trust: &TestTrust, remembered: bool) {
    trust.answer_legacy();
    trust.expire_permission();
    let check = trust.reader.request_check(FrozenListId::known(None));
    let result = check.check().await;
    if remembered {
        let error = result.unwrap_err();
        assert_eq!(error.provider_code.as_deref(), Some("catalog_withdrawn"));
        assert!(error.cause.is_none());
    } else {
        result.unwrap();
    }
}

/// The code and cause `run_id` ended with, and the HTTP status of each attempt it recorded.
async fn ended(
    session: &Session<&'static MemoryBackend>,
    run_id: &str,
) -> ((String, Option<String>), Vec<Option<u32>>) {
    let (mut error, mut attempts) = (None, Vec::new());
    for (_, record) in session.open_log_records().await.unwrap() {
        match record {
            Record::RunEnd(end) if end.run_id == run_id => {
                let end = end.error.expect("the run ended in an error").parse();
                assert_eq!(end["class"], "transient", "{end}");
                error = Some((
                    end["provider_code"].as_str().unwrap().to_owned(),
                    end.get("cause")
                        .and_then(|cause| cause.as_str())
                        .map(str::to_owned),
                ));
            }
            Record::Attempt(attempt) if attempt.run_id == run_id => {
                attempts.push(attempt.http_status);
            }
            _ => {}
        }
    }
    (error.expect("the run ended"), attempts)
}

/// The first answer asks for a retry, and the list is withdrawn while the run waits for it.
#[tokio::test]
async fn a_withdrawal_between_two_attempts_ends_the_run_after_one_request() {
    if !run_catalog_drift_child(
        "model_list_id::requests::a_withdrawal_between_two_attempts_ends_the_run_after_one_request",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 4096));
    let trust = trust("trust-retry", record(CatalogTrustState::Verified, A, 3));
    let changed = trust.clone();
    let server = resume_http_fixture_with_response(move |_| {
        turn(&changed, Some(withdrawn()));
        Some((503, r#"{"error":{"message":"busy"}}"#.into()))
    })
    .await;
    let rig = Rig::start_with("retry", server, |executor| {
        executor.with_catalog_trust(trust.reader.clone())
    })
    .await;
    let mut session = store_session().await;
    let end = rig.run(&mut session, "retried", StoreRunMode::Fresh).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Error);
    assert_eq!(rig.sent().len(), 1);
    let (error, attempts) = ended(&session, "retried").await;
    assert_eq!(error, ("catalog_withdrawn".into(), None));
    assert_eq!(attempts, [Some(503)]);
    rig.close().await;
}

/// The run's own id decides, not the installed list's: a run resumed after its list was replaced
/// sends nothing, and one whose list is the trusted one again goes on.
#[tokio::test]
async fn a_run_is_checked_under_the_id_it_froze() {
    if !run_catalog_drift_child("model_list_id::requests::a_run_is_checked_under_the_id_it_froze") {
        return;
    }
    let trust = trust("trust-frozen-id", record(CatalogTrustState::Verified, A, 3));
    let rig = Rig::start_with("frozen-id", resume_http_fixture().await, |executor| {
        executor.with_catalog_trust(trust.reader.clone())
    })
    .await;

    let _list = install_catalog(list(Some(A), 4096));
    let mut session = store_session().await;
    rig.completed(&mut session, "frozen").await;
    assert_eq!(rig.sent().len(), 1);
    let replaced = |cause: &str| ("catalog_withdrawn".to_owned(), Some(cause.to_owned()));

    let _newer = install_catalog(list(Some(B), 2222));
    turn(&trust, Some(record(CatalogTrustState::Verified, B, 4)));
    let mut cut = cut_before_the_first_answer(&session).await;
    let end = rig.run(&mut cut, "frozen", StoreRunMode::Resume).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Error);
    assert!(rig.sent().is_empty());
    let (error, attempts) = ended(&cut, "frozen").await;
    assert_eq!(error, replaced("model_list_replaced"));
    assert!(attempts.is_empty(), "{attempts:?}");

    turn(&trust, Some(record(CatalogTrustState::Verified, A, 5)));
    let mut cut = cut_before_the_first_answer(&session).await;
    let end = rig.run(&mut cut, "frozen", StoreRunMode::Resume).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.sent().len(), 1);

    // A new run takes the id of the list it was admitted from: B, which isn't trusted here.
    let end = rig.run(&mut session, "fresh", StoreRunMode::Fresh).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Error);
    assert_eq!(
        ended(&session, "fresh").await.0,
        replaced("model_list_replaced")
    );

    turn(&trust, None);
    let end = rig
        .run(&mut session, "unanswered", StoreRunMode::Fresh)
        .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Error);
    assert_eq!(
        ended(&session, "unanswered").await.0,
        replaced("trust_record_unreadable")
    );
    assert!(rig.sent().is_empty());
    rig.close().await;
}

/// An attempt journal in a file, one synced line per reservation and per close.
struct FileJournal {
    path: std::path::PathBuf,
    /// Runs once a reservation is durable, before the transport hears of it.
    reserved: Box<dyn Fn() + Send + Sync>,
}

impl FileJournal {
    fn new(
        root: &std::path::Path,
        name: &str,
        reserved: impl Fn() + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            path: root.join(name),
            reserved: Box::new(reserved),
        })
    }

    fn write(&self, id: &AttemptId, close: Option<&AttemptEnvelope>) {
        let mut file = broca_owner_only::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
            .unwrap();
        writeln!(file, "{}", json!([id, close])).unwrap();
        file.sync_all().unwrap();
    }

    /// What a restarted process reads: each reservation, and its close if there is one.
    fn reopen(&self) -> Vec<Option<AttemptEnvelope>> {
        let mut attempts: Vec<(AttemptId, Option<AttemptEnvelope>)> = Vec::new();
        for line in std::fs::read_to_string(&self.path)
            .unwrap_or_default()
            .lines()
        {
            let (id, close) = serde_json::from_str(line).unwrap();
            match attempts.iter_mut().find(|attempt| attempt.0 == id) {
                Some(attempt) => attempt.1 = close,
                None => attempts.push((id, close)),
            }
        }
        attempts.into_iter().map(|attempt| attempt.1).collect()
    }
}

#[async_trait::async_trait]
impl AttemptHook for FileJournal {
    async fn before_send(
        &self,
        _send: PhysicalSend,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<AttemptId, broca_protocol::ProviderError> {
        let id = broca_core::attempt_id::mint_attempt_id().unwrap();
        self.write(&id, None);
        (self.reserved)();
        Ok(id)
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: broca_protocol::ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), broca_protocol::ProviderError> {
        let response = response.unwrap();
        let close = AttemptEnvelope {
            sent: if attempt.sent_at_ms.is_some() {
                AttemptSent::Yes
            } else {
                response.sent
            },
            outcome,
            sent_at_ms: attempt.sent_at_ms,
            http_status: attempt.http_status,
            response_bytes: attempt.response_body_len,
            ..response
        };
        self.write(&id, Some(&close));
        Ok(())
    }

    async fn warm_finished(
        &self,
        id: AttemptId,
        envelope: AttemptEnvelope,
        _sent: Option<broca_core::WarmSent>,
        _warm_body_sha256: String,
    ) -> Result<(), broca_protocol::ProviderError> {
        self.write(&id, Some(&envelope));
        Ok(())
    }
}

/// After a restart nothing is open, and nothing says a request may have been sent or billed.
fn assert_closed_as_never_sent(attempts: &[Option<AttemptEnvelope>]) {
    let [Some(close)] = attempts else {
        panic!("one closed reservation: {attempts:?}")
    };
    let finished_at_ms = close.finished_at_ms;
    assert_eq!(
        *close,
        AttemptEnvelope {
            sent: AttemptSent::No,
            outcome: BillingAttemptOutcome::Cancelled,
            finished_at_ms,
            ..Default::default()
        }
    );
    assert!(!broca_core::cache_warm::warm_budget_needs_pricing(close));
}

/// A recorded Anthropic request frozen under list A, which both a warm and a fork start from.
fn frozen_job(root: &std::path::Path, url: &str) -> ForkCallJob {
    let mut job = fork_job_with_render(root, url, |frozen| {
        // A warm can't carry the default config's thinking budget, and keeps only a cache that
        // the request's markers asked for.
        frozen.reasoning = Default::default();
        frozen.cache = Some(marker_policy(broca_provider::wire::CacheTtl::OneHour));
    });
    job.base.config.trust_id = Some(A.into());
    job
}

/// The durable reservation of a step takes longer than a permission lasts, and the list is
/// withdrawn meanwhile, or later: when the check after the reservation has its answer but hasn't
/// used it yet. Without the withdrawal the same step is sent.
#[tokio::test]
async fn a_step_reserved_before_a_withdrawal_is_closed_as_never_sent() {
    for withdraw in ["never", "reserving", "checking"] {
        let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
        let name = format!("trust-step-{withdraw}");
        let (root, _vault, executor, server) = fork_fixture(&name, router).await;
        let trust = trust(&name, record(CatalogTrustState::Verified, A, 3));
        let executor = executor.with_catalog_trust(trust.reader.clone());
        let job = frozen_job(&root, &server.url);
        let config = &job.base.config;
        let provider = broca_catalog::live::provider_for_recorded_config_with_quota_observer(
            "anthropic",
            "claude-test",
            serde_json::from_value(config.frozen_render_config.clone()).unwrap(),
            &AuthMode::Secret("stand-in-token".into()),
            &Default::default(),
            Some(AuthMethod::ApiKey),
            None,
            None,
            executor.run_client(FrozenListId::known(config.trust_id.as_deref())),
            &Default::default(),
            None,
        )
        .unwrap();
        let changed = trust.clone();
        let journal = FileJournal::new(&root, "steps", move || {
            if withdraw == "reserving" {
                turn(&changed, Some(withdrawn()));
            } else {
                changed.expire_permission();
            }
            if withdraw == "checking" {
                changed.withdraw_at_next_answer();
            }
        });
        let mut stream = provider
            .step_with_runtime(
                broca_protocol::StepId(1),
                Arc::new(job.base.opts.clone()),
                StepRuntime {
                    cancel: Default::default(),
                    deadline: None,
                    seal: None,
                    progress: None,
                    first_attempt: 0,
                    before_attempt: None,
                    attempt_hook: Some(journal.clone()),
                },
            )
            .await;
        let (mut attempts, mut errors) = (0, Vec::new());
        while let Some(event) = stream.recv().await {
            use broca_protocol::{NormalizedEvent, ProviderControl};
            match event {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { .. }) => attempts += 1,
                NormalizedEvent::Control(ProviderControl::Error {
                    error,
                    retries_used,
                }) => errors.push((error.provider_code.unwrap(), error.cause, retries_used)),
                _ => {}
            }
        }
        let sent = server.requests.lock().unwrap().len();
        if withdraw != "never" {
            assert_eq!(sent, 0, "{withdraw}");
            assert_eq!(attempts, 0, "a request that was never sent is no attempt");
            assert_eq!(errors, [("catalog_withdrawn".into(), None, 0)]);
            assert_closed_as_never_sent(&journal.reopen());
        } else {
            assert_eq!((sent, attempts, errors.len()), (1, 1, 0));
            let closes = journal.reopen();
            assert_eq!(closes[0].as_ref().unwrap().sent, AttemptSent::Yes);
        }
    }
}

/// The same for a cache warm that is journaled. One without a journal is blocked too, and writes
/// nothing.
#[tokio::test]
async fn a_warm_is_not_sent_once_its_list_is_withdrawn() {
    for (journaled, early) in [(false, true), (true, true), (true, false)] {
        let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
        let name = format!("trust-warm-{journaled}-{early}");
        let (root, _vault, executor, server) = fork_fixture(&name, router).await;
        let trust = trust(&name, record(CatalogTrustState::Verified, A, 3));
        let executor = executor.with_catalog_trust(trust.reader.clone());
        let changed = trust.clone();
        let journal = FileJournal::new(&root, "warms", move || {
            turn(&changed, Some(withdrawn()));
        });
        let warm = || {
            let job = frozen_job(&root, &server.url);
            executor.warm(broca_module::WarmJob {
                session: job.head,
                scope: job.head_scope,
                prefix_tokens: Some(100),
                config: job.base.config.clone(),
                base: broca_module::executor::WarmBase::Recorded(job.base),
                attempt_hook: journaled.then(|| journal.clone() as Arc<dyn AttemptHook>),
            })
        };
        if early {
            // The permission of an earlier request must not carry over.
            trust
                .reader
                .request_check(FrozenListId::known(Some(A)))
                .check()
                .await
                .unwrap();
            turn(&trust, Some(withdrawn()));
        }
        let result = warm().await;
        let Err(broca_module::WarmError::Withheld(error)) = result else {
            panic!("the warm is held back: {result:?}");
        };
        assert_eq!(error.provider_code.as_deref(), Some("catalog_withdrawn"));
        assert_eq!(error.cause, None);
        assert!(server.requests.lock().unwrap().is_empty());
        if early {
            assert!(!journal.path.exists(), "no reservation was made");
        } else {
            assert_closed_as_never_sent(&journal.reopen());
        }
    }
}

/// A fork's request carries the head's frozen id, so it stops with the head's list.
#[tokio::test]
async fn a_fork_is_sent_only_while_its_heads_list_is_trusted() {
    for id in [A, B] {
        let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
        let name = format!("trust-fork-{id}");
        let (root, _vault, executor, server) = fork_fixture(&name, router).await;
        let trust = trust(&name, record(CatalogTrustState::Verified, id, 3));
        let executor = executor.with_catalog_trust(trust.reader.clone());
        let outcome = executor.fork_call(frozen_job(&root, &server.url)).await;
        let sent = server.requests.lock().unwrap().len();
        assert_eq!(sent, usize::from(id == A), "{outcome:?}");
        let answered = matches!(outcome, ForkCallOutcome::Answered { .. });
        assert_eq!(answered, id == A, "{outcome:?}");
    }
}
