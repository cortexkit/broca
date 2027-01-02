//! Use a real executor and a loopback provider. A refusal is only evidence that the spending
//! check worked if the same request reaches the provider when the tracker allows it.

use super::*;
use broca_protocol::spend_budget::{
    CardPolicy, Period, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
};
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, Question, RecheckGuard, SpendCheckOwner, SpendCheckReply,
};
use std::sync::Mutex;

#[derive(Default)]
struct Tracker {
    covered: bool,
    allow: bool,
    offline: bool,
    removed: bool,
    wait: bool,
    asks: Mutex<Vec<serde_json::Value>>,
    released: Mutex<Vec<(String, String)>>,
    release_seen: tokio::sync::Notify,
}

impl Tracker {
    fn answer(
        &self,
        scope: Option<&broca_protocol::SessionScope>,
        request: impl serde::Serialize,
    ) -> BudgetReply {
        assert_eq!(scope.unwrap().scope_ref, "example-scope");
        self.asks
            .lock()
            .unwrap()
            .push(serde_json::to_value(request).unwrap());
        if self.removed {
            BudgetReply::Removed
        } else if self.offline {
            BudgetReply::Unavailable
        } else if self.allow {
            BudgetReply::answer(Verdict::allow_with_hold("warm-hold", 60_000))
        } else {
            BudgetReply::answer(Verdict::Refuse {
                limit: SpendLimit::new(Scope::Overall, Period::Day, 0, 0, 60_000),
            })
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
        _: tokio::time::Instant,
        _payer: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> SpendCheckReply {
        self.asks.lock().unwrap().push(request);
        SpendCheckReply::Unanswered
    }

    fn needs_check(&self, _: &broca_core::AuthSelection) -> bool {
        !self.covered
    }

    fn rates(&self, provider: &str, model: &str) -> Option<broca_provider::spec::CostSchedule> {
        assert_eq!((provider, model), ("anthropic", "claude-test"));
        Some(broca_provider::spec::CostSchedule {
            cache_read: Some(0.5),
            ..Default::default()
        })
    }

    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        assert_eq!(request.card, Some(CardPolicy::Never));
        self.answer(scope, request)
    }

    async fn unpriced_verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        request: UnpricedVerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> Option<BudgetReply> {
        Some(self.answer(scope, request))
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        assert_eq!(
            release.dispatch,
            broca_session_loop::spend_limit::ModelDispatch::Sent
        );
        let request_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.released
            .lock()
            .unwrap()
            .push((request_id.to_owned(), hold_id));
        self.release_seen.notify_one();
        true
    }
}

#[tokio::test]
async fn decision_accounts_only_refresh_requires_the_source_runs_granted_account() {
    for (name, served, other_run, requests) in [
        ("wrong-account", Some("other-account"), false, 0),
        ("unknown-account", None, false, 0),
        ("wrong-run", Some("head-account"), true, 0),
        ("granted", Some("head-account"), false, 1),
    ] {
        let router = fork_routing(Err("routing is unavailable".into()));
        let (root, vault, executor, server) = fork_fixture(name, router.clone()).await;
        let mut job = fork_job_with_render(&root, &server.url, |frozen| {
            frozen.reasoning = Default::default();
            frozen.cache = Some(marker_policy(broca_provider::wire::CacheTtl::OneHour));
        });
        job.base.config.route_decision_id = Some("head-decision".into());
        let selection = job.base.config.auth_selection.as_mut().unwrap();
        selection.resolved_credential_id = Some(selection.credential_id.clone());
        let grant = selection.account_decision.as_mut().unwrap();
        grant.admission_id = Some(if other_run {
            "foreign-run".into()
        } else {
            job.base.run_id.0.clone()
        });
        vault.record.lock().unwrap().credential_replies.insert(
            "apikey:anthropic".into(),
            [serde_json::json!({"result": {
                "payload": stand_in_token(1).into_bytes(), "account_id": served,
                "record_version": 1, "hosts": ["127.0.0.1", "localhost"],
            }})]
            .into(),
        );
        let warmed = executor
            .warm(broca_module::WarmJob {
                session: job.head,
                scope: None,
                prefix_tokens: Some(100),
                config: job.base.config.clone(),
                base: broca_module::executor::WarmBase::Recorded(job.base),
                attempt_hook: None,
            })
            .await;
        assert_eq!(
            server.requests.lock().unwrap().len(),
            requests,
            "{name}: {warmed:?}"
        );
        assert_eq!(warmed.is_ok(), requests == 1, "{name}: {warmed:?}");
        assert!(router.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn paid_refresh_checks_the_limit_even_if_the_parent_was_admitted() {
    for mode in [
        "refused",
        "allowed",
        "covered",
        "unpriced",
        "unavailable",
        "skip-outage",
        "removed",
        "legacy",
    ] {
        let tracker = Arc::new(Tracker {
            covered: mode == "covered",
            allow: mode == "allowed",
            offline: mode == "unavailable",
            removed: mode == "removed",
            wait: mode == "skip-outage",
            ..Default::default()
        });
        let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
        let (root, _vault, executor, server) =
            fork_fixture(&format!("warm-check-{mode}"), router).await;
        let executor = executor.with_spend_budget(tracker.clone());
        let mut job = fork_job_with_render(&root, &server.url, |frozen| {
            frozen.reasoning = Default::default();
            frozen.cache = Some(marker_policy(broca_provider::wire::CacheTtl::OneHour));
        });
        if mode == "legacy" {
            only_paid_anthropic(&executor);
            job.base.config.auth_selection = None;
        }
        let result = executor
            .warm(broca_module::WarmJob {
                session: job.head,
                scope: Some(broca_protocol::SessionScope {
                    owner: broca_protocol::BindPrincipal::Reserved {
                        module_id: "example".into(),
                    },
                    scope_ref: "example-scope".into(),
                    scope_epoch: 1,
                    agent_id: None,
                    agent_id_frozen: false,
                    flow_id: None,
                    run_id: None,
                    sender: None,
                }),
                prefix_tokens: (mode != "unpriced").then_some(100),
                config: job.base.config.clone(),
                base: broca_module::executor::WarmBase::Recorded(job.base),
                attempt_hook: None,
            })
            .await;
        let expected = matches!(mode, "allowed" | "covered");
        assert_eq!(
            server.requests.lock().unwrap().len(),
            usize::from(expected),
            "{mode}: {result:?}"
        );
        let asks = tracker.asks.lock().unwrap().clone();
        if mode == "covered" {
            assert!(asks.is_empty());
            continue;
        }
        assert_eq!(asks.len(), 1, "{mode}");
        let ask = &asks[0];
        assert_eq!(ask["credential_id"], "apikey:anthropic");
        assert_eq!(ask["card"], "never");
        assert!(ask.get("hold_id").is_none());
        let id = ask["request_id"].as_str().unwrap();
        assert!(id.starts_with("warm-"));
        if let Some(dir) = std::env::var_os("BROCA_WARM_SPEND_SAMPLES") {
            let file = std::path::Path::new(&dir).join(format!("{mode}.json"));
            std::fs::write(file, serde_json::to_vec(ask).unwrap()).unwrap();
        }
        assert_eq!(
            ask.get("est_cost_nanos").and_then(|n| n.as_u64()),
            (mode != "unpriced").then_some(50_000)
        );
        if mode == "allowed" {
            let (_, reservation) = result.unwrap();
            let reservation = reservation.unwrap();
            assert_eq!(reservation.request_id, id);
            assert!(tracker.released.lock().unwrap().is_empty());
            drop(reservation);
            tokio::time::timeout(Duration::from_secs(10), tracker.release_seen.notified())
                .await
                .expect("the refresh did not release its own reservation");
            assert_eq!(
                *tracker.released.lock().unwrap(),
                [(id.to_owned(), "warm-hold".to_owned())]
            );
        } else {
            assert!(result.is_err());
            if mode == "skip-outage" {
                assert!(matches!(
                    result,
                    Err(broca_module::WarmError::SpendingCheckSkipped(_))
                ));
            }
            assert!(tracker.released.lock().unwrap().is_empty());
        }
    }
}
