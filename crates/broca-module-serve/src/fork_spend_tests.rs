use super::{fork_chosen, fork_fixture, fork_job, fork_job_with_render, RunExecutor};
use broca_module::executor::{ForkCallJob, ForkCallOutcome, ForkCallRefusal};
use broca_protocol::spend_budget::{
    CardPolicy, Kind, Period, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
    SPEND_LIMIT_REACHED,
};
use broca_protocol::{BindIdentity, BindPrincipal, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, CallSpendContext, Question, RecheckGuard, SpendCheckOwner,
    SpendCheckReply,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

const VAULT_ID: &str = "apikey:anthropic";

#[derive(Debug)]
enum Ask {
    Priced(VerdictRequest),
    Unpriced(UnpricedVerdictRequest),
}

type Checked = (BindIdentity, Option<SessionScope>, Ask);

struct Tracker {
    verdict: Option<Verdict>,
    priced: bool,
    free: bool,
    included: bool,
    wait: bool,
    exact: Mutex<Vec<serde_json::Value>>,
    checked: Mutex<Vec<Checked>>,
    asked: tokio::sync::Notify,
    released: Mutex<Vec<(String, String)>>,
    released_one: tokio::sync::Notify,
    timeouts: AtomicUsize,
}

impl Tracker {
    fn new(verdict: Option<Verdict>) -> Self {
        Self {
            verdict,
            priced: true,
            free: false,
            included: false,
            wait: false,
            exact: Mutex::default(),
            checked: Mutex::default(),
            asked: tokio::sync::Notify::new(),
            released: Mutex::default(),
            released_one: tokio::sync::Notify::new(),
            timeouts: AtomicUsize::new(0),
        }
    }

    async fn ask(
        &self,
        head: &BindIdentity,
        scope: Option<&SessionScope>,
        ask: Ask,
        question: Question,
    ) -> BudgetReply {
        assert!(question == Question::Dispatch);
        self.checked
            .lock()
            .unwrap()
            .push((head.clone(), scope.cloned(), ask));
        self.asked.notify_one();
        match &self.verdict {
            Some(verdict) => BudgetReply::answer(verdict.clone()),
            None => std::future::pending().await,
        }
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn writes_spend_checks(&self) -> bool {
        self.wait
    }
    fn must_wait_for_verdict(&self) -> bool {
        self.wait
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: "tracker".into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: false,
            reports_limits: true,
            approves_runs: false,
            releases_unused: false,
            approves_at_placement: false,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        request: serde_json::Value,
        _: RecheckGuard<'_>,
        _: Instant,
        _payer: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> SpendCheckReply {
        self.exact.lock().unwrap().push(request);
        SpendCheckReply::Unanswered
    }

    fn needs_check(&self, selection: &broca_records::record::AuthSelection) -> bool {
        assert_eq!(selection.resolved_credential_id.as_deref(), Some(VAULT_ID));
        !self.included
    }

    fn rates(&self, catalog_provider: &str, model: &str) -> Option<CostSchedule> {
        assert_eq!((catalog_provider, model), ("anthropic", "claude-test"));
        Some(CostSchedule {
            input: self.priced.then_some(if self.free { 0.0 } else { 1.0 }),
            output: Some(if self.free { 0.0 } else { 2.0 }),
            ..Default::default()
        })
    }

    async fn verdict(
        &self,
        head: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        _: Instant,
    ) -> BudgetReply {
        self.ask(head, scope, Ask::Priced(request), question).await
    }

    async fn unpriced_verdict(
        &self,
        head: &BindIdentity,
        scope: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        _: Instant,
    ) -> Option<BudgetReply> {
        Some(
            self.ask(head, scope, Ask::Unpriced(request), question)
                .await,
        )
    }

    fn verdict_timed_out(&self) {
        self.timeouts.fetch_add(1, Ordering::SeqCst);
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let run_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.released.lock().unwrap().push((run_id.into(), hold_id));
        self.released_one.notify_one();
        true
    }
}

fn pinned(job: &mut ForkCallJob) {
    let selection = job.base.config.auth_selection.as_mut().unwrap();
    selection.account_decision.as_mut().unwrap().path = "pinned".into();
    selection.credential_id = "old-routing-key".into();
    selection.resolved_credential_id = Some(VAULT_ID.into());
}

fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 1000, 1000, 2000)
}

fn held() -> ForkCallOutcome {
    ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
        routing_code: Some(SPEND_LIMIT_REACHED.into()),
        mismatch: None,
        retry_after_s: None,
    })
}

#[tokio::test]
async fn pinned_fork_refused_by_spend_limit_never_sends_or_reports_usage() {
    let router = fork_routing_ok();
    let (root, _vault, executor, server) = fork_fixture("spend-refused", router.clone()).await;
    let tracker = Arc::new(Tracker::new(Some(Verdict::Refuse { limit: limit() })));
    let executor = executor.with_spend_budget(tracker.clone());
    let mut invalid = fork_job(&root, &server.url);
    pinned(&mut invalid);
    invalid.base.request_body_sha256.clear();
    assert!(matches!(
        executor.fork_call(invalid).await,
        ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(_))
    ));
    assert!(tracker.checked.lock().unwrap().is_empty());

    let mut job = fork_job(&root, &server.url);
    pinned(&mut job);
    let spend = Arc::new(AtomicUsize::new(0));
    let reports = spend.clone();
    job.on_step = Some(Arc::new(move |_| {
        reports.fetch_add(1, Ordering::SeqCst);
    }));
    let result = executor.fork_call(job).await;
    assert!(
        server.requests.lock().unwrap().is_empty(),
        "the refused fork sent to the provider: {result:?}"
    );
    assert_eq!(spend.load(Ordering::SeqCst), 0);
    assert_eq!(result, held());
    assert_eq!(tracker.checked.lock().unwrap().len(), 1);
    assert!(tracker.released.lock().unwrap().is_empty());
    assert!(router.requests.lock().unwrap().is_empty());
}

fn fork_routing_ok() -> Arc<super::ForkRouting> {
    super::fork_routing(fork_chosen("head-account", VAULT_ID, None))
}

#[tokio::test]
async fn a_fork_of_an_old_recording_checks_the_key_it_actually_resolves() {
    let (root, _vault, executor, server) = fork_fixture("spend-legacy", fork_routing_ok()).await;
    super::only_paid_anthropic(&executor);
    let tracker = Arc::new(Tracker::new(Some(Verdict::Refuse { limit: limit() })));
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job(&root, &server.url);
    job.base.config.auth_selection = None;
    assert_eq!(executor.fork_call(job).await, held());
    assert!(server.requests.lock().unwrap().is_empty());
    assert_eq!(tracker.checked.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn unrouted_fork_prices_the_actual_request_and_releases_only_its_hold() {
    let (root, _vault, mut executor, server) = fork_fixture("spend-allow", fork_routing_ok()).await;
    executor.routing = None;
    let tracker = Arc::new(Tracker::new(Some(Verdict::allow_with_hold(
        "fork-hold",
        5000,
    ))));
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job_with_render(&root, &server.url, |frozen| {
        frozen.reasoning = Default::default();
        frozen.max_output_tokens = 700;
    });
    // The recorded path still says routed; without a router the executor asks directly.
    job.head_scope = Some(SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "scope-owner".into(),
        },
        scope_ref: "head-scope".into(),
        scope_epoch: 7,
        agent_id_frozen: false,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    });
    let head = job.head.clone();
    let scope = job.head_scope.clone();
    let run_id = job.run_id.clone();
    let reservation = Arc::clone(&job.reservation);
    let result = executor.fork_call(job).await;
    assert!(
        matches!(result, ForkCallOutcome::Answered { .. }),
        "{result:?}"
    );
    assert!(tracker.released.lock().unwrap().is_empty());
    assert_eq!(reservation.get().unwrap().request_id, run_id);
    drop(reservation);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tracker.released_one.notified(),
    )
    .await
    .expect("the side question did not release its own hold");
    let sent = server.requests.lock().unwrap();
    assert_eq!(sent.len(), 1);
    let body = &sent[0].body;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(body).unwrap()["max_tokens"],
        700
    );
    let checked = tracker.checked.lock().unwrap();
    let [(checked_head, checked_scope, Ask::Priced(request))] = &checked[..] else {
        panic!("expected one priced question, got {checked:?}");
    };
    assert_eq!((checked_head, checked_scope), (&head, &scope));
    assert_eq!(request.request_id, run_id);
    assert_eq!(request.kind, Kind::Model);
    assert_eq!(request.card, Some(CardPolicy::Never));
    assert_eq!(request.hold_id, None);
    assert_eq!(request.credential_id.as_deref(), Some(VAULT_ID));
    assert_eq!(
        request.est_cost_nanos,
        (body.len() as u64 / 4) * 1000 + 700 * 2000
    );
    assert_eq!(
        &*tracker.released.lock().unwrap(),
        &[(run_id, "fork-hold".into())]
    );
}

#[tokio::test]
async fn a_priced_free_fork_is_not_an_unpriced_request() {
    let (root, _vault, executor, server) = fork_fixture("spend-free", fork_routing_ok()).await;
    let tracker = Arc::new(Tracker {
        free: true,
        ..Tracker::new(Some(Verdict::Refuse { limit: limit() }))
    });
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job(&root, &server.url);
    pinned(&mut job);
    let result = executor.fork_call(job).await;
    assert!(
        matches!(result, ForkCallOutcome::Answered { .. }),
        "{result:?}"
    );
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    assert!(tracker.checked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unrouted_fork_with_incomplete_rates_respects_pending_without_sending() {
    let (root, _vault, executor, server) = fork_fixture("spend-unpriced", fork_routing_ok()).await;
    let tracker = Arc::new(Tracker {
        priced: false,
        ..Tracker::new(Some(Verdict::Pending {
            limit: limit(),
            card_id: "unexpected-card".into(),
        }))
    });
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job(&root, &server.url);
    pinned(&mut job);
    assert_eq!(executor.fork_call(job).await, held());
    assert!(server.requests.lock().unwrap().is_empty());
    let checked = tracker.checked.lock().unwrap();
    let [(_, _, Ask::Unpriced(request))] = &checked[..] else {
        panic!("expected one unpriced question, got {checked:?}");
    };
    assert_eq!(request.request_id, "fork-run");
    assert_eq!(request.kind, Kind::Model);
    assert_eq!(request.card, Some(CardPolicy::Never));
    assert_eq!(request.hold_id, None);
    assert_eq!(request.credential_id.as_deref(), Some(VAULT_ID));
    assert!(tracker.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unrouted_fork_sends_after_one_unanswered_budget_question() {
    let (root, _vault, executor, server) = fork_fixture("spend-timeout", fork_routing_ok()).await;
    let tracker = Arc::new(Tracker::new(None));
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job(&root, &server.url);
    pinned(&mut job);
    let context = CallSpendContext::default();
    let cancel = context.cancel.clone();
    let stop = async {
        broca_test_support::wait_for(
            "legacy spending question sent",
            tracker.asked.notified(),
            || "the fork did not ask for a verdict".into(),
        )
        .await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(context.scope(executor.fork_call(job)), stop);
    assert!(
        matches!(result, ForkCallOutcome::Answered { .. }),
        "{result:?}"
    );
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    assert_eq!(tracker.checked.lock().unwrap().len(), 1);
    assert_eq!(tracker.timeouts.load(Ordering::SeqCst), 1);
    assert!(tracker.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn extra_spending_fork_at_its_caller_deadline_sends_no_model_request() {
    let (root, _vault, executor, server) =
        fork_fixture("fork-spending-wait", fork_routing_ok()).await;
    let tracker = Arc::new(Tracker {
        wait: true,
        ..Tracker::new(None)
    });
    let executor = executor.with_spend_budget(tracker.clone());
    let mut job = fork_job(&root, &server.url);
    pinned(&mut job);
    let context = CallSpendContext {
        deadline: Some(Instant::now() + std::time::Duration::from_secs(2)),
        ..Default::default()
    };
    let result = context.scope(executor.fork_call(job)).await;
    assert!(matches!(
        result,
        ForkCallOutcome::Refused(ForkCallRefusal::SpendCheckUnavailable(_))
    ));
    assert!(server.requests.lock().unwrap().is_empty());
    assert!(tracker.checked.lock().unwrap().is_empty());
    assert!(tracker.released.lock().unwrap().is_empty());
    let requests = tracker.exact.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[0]["card"], "never");
}

#[tokio::test]
async fn routed_and_verified_included_forks_do_not_ask_locally() {
    for included in [false, true] {
        let router = fork_routing_ok();
        let name = if included {
            "spend-included"
        } else {
            "spend-routed"
        };
        let (root, _vault, executor, server) = fork_fixture(name, router.clone()).await;
        let tracker = Arc::new(Tracker {
            included,
            ..Tracker::new(Some(Verdict::Refuse { limit: limit() }))
        });
        let executor = executor.with_spend_budget(tracker.clone());
        let mut job = fork_job(&root, &server.url);
        if included {
            pinned(&mut job);
        }
        let result = executor.fork_call(job).await;
        assert!(
            matches!(result, ForkCallOutcome::Answered { .. }),
            "{result:?}"
        );
        assert_eq!(server.requests.lock().unwrap().len(), 1);
        assert_eq!(
            router.requests.lock().unwrap().len(),
            if included { 0 } else { 2 }
        );
        assert!(tracker.checked.lock().unwrap().is_empty());
        assert!(tracker.released.lock().unwrap().is_empty());
    }
}
