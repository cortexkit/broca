use super::*;
use broca_core::RoutingUnavailableReason;
use broca_module::executor::{StoreRunEnd, StoreRunError, StoreRunMode};
use broca_module_serve::account_routing::{
    ListingCache, RoutingClient, RoutingReply, RoutingTransport,
};
use broca_session_store::record::{Record, RunEnd};
use serde_json::{json, Value};

const PREVIOUS: &str = "opaque-work-credential";
const PREVIOUS_ACCOUNT: &str = "account-work";
const OTHER: &str = "oauth:deepseek:personal";
const AFFINITY: &str = "fixture-account-affinity";

#[derive(Clone, Copy)]
enum RoutingAnswer {
    Choose,
    Fixture(&'static str),
    Grant {
        foreign_admission: bool,
        foreign_decision: bool,
        end: u64,
    },
    Silent,
    Unreachable,
    Malformed,
    AuthRequired,
    Refuse,
}

struct ReuseRouter {
    answer: Mutex<RoutingAnswer>,
    requests: Mutex<Vec<Value>>,
    limits: Mutex<Option<Value>>,
}

impl ReuseRouter {
    fn answer(&self, answer: RoutingAnswer) {
        *self.answer.lock().unwrap() = answer;
    }
}

#[async_trait::async_trait]
impl RoutingTransport for ReuseRouter {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        match name {
            "account_continue" | "account_continue_resume" => CapabilitySupport::Declared,
            _ => CapabilitySupport::NotDeclared,
        }
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let admission = request["method"] == "route.account_for";
        self.requests.lock().unwrap().push(request.clone());
        if !admission {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        let answer = *self.answer.lock().unwrap();
        match answer {
            RoutingAnswer::Grant {
                foreign_admission,
                foreign_decision,
                end,
            } => {
                let admission = if foreign_admission {
                    json!("some-other-run")
                } else {
                    request["params"]["admission_id"].clone()
                };
                let decision = if foreign_decision {
                    json!("some-other-decision")
                } else {
                    request["params"]["decision_id"].clone()
                };
                Ok(Ok(serde_json::to_vec(&json!({"result": {
                    "admission": {"id": admission, "state": "reserved"},
                    "reason": {"decision_id": decision},
                    "pin": {"admission_valid_until_ms": end},
                    "account": {"account_id": PREVIOUS_ACCOUNT, "credential_id": PREVIOUS},
                }}))
                .unwrap()))
            }
            RoutingAnswer::Fixture(bytes) => {
                let mut reply: Value = serde_json::from_str(bytes).unwrap();
                reply["result"]["admission"]["id"] = request["params"]["admission_id"].clone();
                reply["result"]["account"]["provider"] = json!("deepseek");
                reply["result"]["account"]["account_id"] = json!(PREVIOUS_ACCOUNT);
                reply["result"]["account"]["credential_id"] = json!(PREVIOUS);
                Ok(Ok(serde_json::to_vec(&reply).unwrap()))
            }
            RoutingAnswer::Choose => {
                let mut reply = json!({"result": {
                    "account": {"account_id": PREVIOUS_ACCOUNT, "credential_id": PREVIOUS},
                    "reason": {"decision_id": "chosen-by-routing"}
                }});
                if let Some(limits) = self.limits.lock().unwrap().as_ref() {
                    reply["result"]["limits"] = limits.clone();
                }
                Ok(Ok(serde_json::to_vec(&reply).unwrap()))
            }
            RoutingAnswer::Silent => {
                // Let the real admission timer expire without wall time. Resume the clock when
                // the timeout drops this request, before the executor next uses the vault socket.
                struct ResumeTime;
                impl Drop for ResumeTime {
                    fn drop(&mut self) {
                        tokio::time::resume();
                    }
                }
                tokio::time::pause();
                let _resume_time = ResumeTime;
                std::future::pending().await
            }
            RoutingAnswer::Unreachable => Err("fixture could not open the routing route".into()),
            RoutingAnswer::Malformed => Ok(Ok(b"not a routing reply".to_vec())),
            RoutingAnswer::AuthRequired => Ok(Err(br#"{"code":"auth_required"}"#.to_vec())),
            RoutingAnswer::Refuse => Ok(Err(br#"{"code":"account_pool_exhausted"}"#.to_vec())),
        }
    }
}

struct ReuseRig {
    _catalog: TestCatalog,
    root: std::path::PathBuf,
    vault: CapturingVaultDaemon,
    provider: ResumeHttpFixture,
    router: Arc<ReuseRouter>,
    routing: Arc<RoutingClient>,
    listing: Arc<ListingCache>,
    executor: LiveLoopExecutor,
    session:
        broca_session_store::session::Session<&'static broca_session_store::backend::MemoryBackend>,
    parts: broca_session_loop::parts::SharedParts,
    /// The context and output limit the caller gives with each send.
    caller: (Option<u64>, Option<u64>),
    decision: Option<&'static str>,
}

impl ReuseRig {
    async fn new(label: &str, include_other: bool) -> Self {
        Self::with_expiry(label, include_other, ExpiryScript::default()).await
    }

    async fn with_expiry(label: &str, include_other: bool, expiry: ExpiryScript) -> Self {
        let catalog = install_deepseek_test_catalog();
        let root = fresh_vault_root(label);
        let vault = CapturingVaultDaemon::start_expiring(
            &root,
            ExpiryScript {
                account_id: Some(PREVIOUS_ACCOUNT),
                ..expiry
            },
        )
        .await;
        let provider = resume_http_fixture().await;
        let listing = Arc::new(ListingCache::default());
        Self::list(&listing, Some("active"), include_other);
        let router = Arc::new(ReuseRouter {
            answer: Mutex::new(RoutingAnswer::Choose),
            requests: Mutex::new(Vec::new()),
            limits: Default::default(),
        });
        let routing = Arc::new(RoutingClient::new(router.clone(), Default::default()));
        let executor = executor_with_vault_addressing(
            &root,
            &vault,
            Duration::from_secs(2),
            listing.clone(),
            supervised_broca_identity(),
        )
        .await
        .with_routing(routing.clone())
        .with_provider_overrides(runtime_overrides(&provider.url));
        Self {
            _catalog: catalog,
            root,
            vault,
            provider,
            router,
            routing,
            listing,
            executor,
            session: store_session().await,
            parts: broca_session_loop::parts::SharedParts::new(Box::new(
                broca_session_loop::parts::MemoryParts::default(),
            )),
            caller: (None, None),
            decision: None,
        }
    }

    fn list(listing: &ListingCache, previous_state: Option<&str>, include_other: bool) {
        let row = |id, account, state, provider| {
            serde_json::from_value(json!({
                "id": id, "account_id": account, "state": state, "provider_ids": [provider],
                "type": "oauth", "auth_method": "oauth", "serves": ["deepseek"],
                "categories": ["llm-provider"], "operations": ["read"], "record_version": 1,
            }))
            .unwrap()
        };
        // The second model handle borrows DeepSeek's catalog rows but is a different provider.
        let mut credentials = vec![row(
            "other-provider-credential",
            "other-account",
            "active",
            "other-provider",
        )];
        if let Some(state) = previous_state {
            credentials.push(row(PREVIOUS, PREVIOUS_ACCOUNT, state, "deepseek"));
        }
        if include_other {
            credentials.push(row(OTHER, "personal-account", "active", "deepseek"));
        }
        listing.store(broca_subc::vault::ScopedList {
            credentials,
            grants: 1,
            grant_tuples: Vec::new(),
            view: "fixture".into(),
        });
    }

    async fn send(
        &mut self,
        run: &str,
        provider: &str,
        queued: bool,
        pin: Option<&str>,
    ) -> StoreRunEnd {
        let mut req = drift_request(&self.root);
        req.model = broca_protocol::request::ModelHandle::new(provider, "alias-model");
        req.run_id = broca_protocol::RunId(run.into());
        req.route_decision_id = self.decision.map(str::to_owned);
        (req.context_limit, req.generation.max_output_tokens) = self.caller;
        req.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text { text: run.into() }],
        )];
        let mut control = broca_core::run::RunControl::default();
        if run == "routed" {
            control.conversation_key = Some(AFFINITY.into());
        }
        if queued {
            req.send_id = Some("fixture-queued-send".into());
            req.submission_id = Some(broca_protocol::SubmissionId("fixture-submission".into()));
        }
        let auth = broca_protocol::AuthRequest {
            method: "oauth".into(),
            account: pin.map(str::to_owned),
            pool: None,
            credential_id: None,
        };
        serve_store_run_with_control(
            &self.executor,
            &mut self.session,
            &self.parts,
            req,
            StoreRunMode::Fresh,
            control,
            Some(auth),
        )
        .await
    }

    fn start(&self) -> &broca_session_store::record::RunStart {
        let run = self.session.operations.run.as_ref().unwrap();
        run.start.as_ref().unwrap()
    }

    /// The context limit and the output cap the session's last run froze.
    fn frozen_limits(&self) -> (Option<u64>, Option<u64>) {
        let config =
            broca_session_loop::run::run_config_of_start(self.start(), &self.parts).unwrap();
        (
            config.context_limit,
            config.frozen_render_config["max_output_tokens"].as_u64(),
        )
    }

    fn frozen(&self) -> broca_core::AuthSelection {
        let start = self.start();
        serde_json::from_value(start.auth_selection.clone().unwrap()).unwrap()
    }

    async fn first_run(&mut self) {
        let run = self
            .send("routed", "deepseek", false, None)
            .await
            .result
            .unwrap();
        assert_eq!(run.reason, RunFinishReason::Completed);
        let frozen = self.frozen();
        assert_eq!(frozen.credential_id, PREVIOUS);
        assert_eq!(frozen.account_decision.unwrap().path, "routed");
    }

    /// Fold a run like the last one that began on the other listed account and was moved to the
    /// last one's account before it ended. `lowered` are the context and output limit that the
    /// move froze, if the new account's were lower than the run's.
    async fn moved_run(&mut self, lowered: Option<(u64, u64)>) {
        let mut start = self.start().clone();
        let config = broca_session_loop::run::run_config_of_start(&start, &self.parts).unwrap();
        start.run_id = "moved-run".into();
        let moved_to = start.auth_selection.clone().unwrap();
        let mut started_on = moved_to.clone();
        started_on["credential_id"] = json!(OTHER);
        started_on["resolved_credential_id"] = json!(OTHER);
        started_on["account_ref"] = json!("personal-account");
        start.auth_selection = Some(started_on);
        let run_id = start.run_id.clone();
        let mut records = vec![Record::RunStart(Box::new(start))];
        if let Some((context, output)) = lowered {
            let mut render_config = config.frozen_render_config;
            render_config["max_output_tokens"] = json!(output);
            records.push(Record::ConfigRefrozen(
                broca_session_store::record::ConfigRefrozen {
                    run_id: run_id.clone(),
                    ts_ms: None,
                    renderer_version: config.renderer_version,
                    render_config,
                    context_limit: Some(context),
                },
            ));
        }
        records.push(Record::AuthRefrozen(
            broca_session_store::record::AuthRefrozen {
                replaces: None,
                run_id: run_id.clone(),
                ts_ms: None,
                auth_selection: moved_to,
            },
        ));
        records.push(Record::RunEnd(RunEnd {
            run_id,
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }));
        self.session.append(&records, true).await.unwrap();
    }

    async fn reused(&mut self, run: &str, queued: bool) {
        let result = self.send(run, "deepseek", queued, None).await.result;
        let finished = result.unwrap_or_else(|error| {
            panic!("expected {run} admitted on the previous account, got {error:?}")
        });
        assert_eq!(finished.reason, RunFinishReason::Completed);
        let frozen = self.frozen();
        assert_eq!(frozen.credential_id, PREVIOUS);
        assert_eq!(frozen.resolved_credential_id.as_deref(), Some(PREVIOUS));
        assert_eq!(frozen.account_ref.as_deref(), Some(PREVIOUS_ACCOUNT));
        assert_eq!(frozen.auth_method.as_deref(), Some("oauth"));
        let decision = frozen.account_decision.unwrap();
        assert_eq!(decision.path, "unreachable");
        assert_eq!(decision.conversation_key.as_deref(), Some(AFFINITY));
        assert_eq!(decision.admission_id, None);
        assert_eq!(decision.decision_id, None);
        assert!(
            broca_module_serve::account_routing::RunReporter::start_for_decision(
                self.routing.clone(),
                &decision,
                run.into(),
                None,
                Arc::new(AtomicU64::new(u64::MAX)),
                None,
            )
            .is_none()
        );
    }
}

impl Drop for ReuseRig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn fresh_answers_and_outage_reuse_keep_only_the_selected_paid_credit_mark() {
    let mut rig = ReuseRig::new("choice-marks-and-outage", true).await;
    let plan = include_str!("../tests/samples/route-paid-credits-v1/04-run-on-plan.reply.json");
    let paid = include_str!("../tests/samples/route-paid-credits-v1/05-renewal-extra.reply.json");
    let back = include_str!("../tests/samples/route-paid-credits-v1/07-renewal-plan.reply.json");
    let no_hold =
        include_str!("../tests/samples/route-paid-credits-v1/03-admission-no-limit.reply.json");
    for (run, reply, marked) in [
        ("routed", Some(plan), false),
        ("paid", Some(paid), true),
        ("offline-paid", None, true),
        ("back-on-plan", Some(back), false),
        ("offline-unmarked", None, false),
        ("paid-without-hold", Some(no_hold), true),
    ] {
        if let Some(reply) = reply {
            rig.router.answer(RoutingAnswer::Fixture(reply));
            let finished = rig.send(run, "deepseek", false, None).await.result.unwrap();
            assert_eq!(finished.reason, RunFinishReason::Completed, "{run}");
        } else {
            rig.router.answer(RoutingAnswer::Unreachable);
            rig.reused(run, false).await;
        }
        let selection = rig.frozen();
        assert_eq!(selection.credential_id, PREVIOUS, "{run}");
        let decision = selection.account_decision.unwrap();
        assert_eq!(decision.paid_credits.is_some(), marked, "{run}");
    }

    ReuseRig::list(&rig.listing, None, true);
    rig.router.answer(RoutingAnswer::Silent);
    let result = rig
        .send("must-not-send", "deepseek", false, None)
        .await
        .result;
    assert_unavailable(result, "marked previous credential is gone");
    assert_eq!(rig.start().run_id, "paid-without-hold");
    assert_eq!(rig.provider.requests.lock().unwrap().len(), 6);
    let requests = rig.router.requests.lock().unwrap();
    let modes: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "route.account_for")
        .map(|request| request["params"]["mode"].as_str().unwrap())
        .collect();
    assert_eq!(modes, ["admit"; 7]);
    assert!(requests.iter().all(|request| {
        request["params"].get("paid_credits").is_none()
            && request["params"].get("provider_paid_credits").is_none()
    }));
}

#[tokio::test]
async fn routing_outage_reuses_the_same_models_frozen_limits() {
    let mut rig = ReuseRig::new("reuse-frozen-limits", true).await;
    *rig.router.limits.lock().unwrap() = Some(json!({
        "context_tokens": 9_000, "output_tokens": 703,
        "source": {"context_tokens": {"from":"rule"}, "output_tokens": {"from":"rule"}}
    }));
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Unreachable);
    rig.reused("reused", false).await;
    let start = rig
        .session
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    let config = broca_session_loop::run::run_config_of_start(start, &rig.parts).unwrap();
    assert_eq!(config.context_limit, Some(9_000));
    assert_eq!(config.frozen_render_config["max_output_tokens"], 703);
    let requests = rig.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["max_tokens"], 703);
    }
}

/// A caller's limits count for its own message. While routing gives no answer, the next message
/// has the limits routing set for the account, lowered by what its own caller asks for.
#[tokio::test]
async fn routing_outage_never_passes_one_callers_limits_to_the_next_message() {
    let mut rig = ReuseRig::new("reuse-caller-limits", true).await;
    *rig.router.limits.lock().unwrap() = Some(json!({
        "context_tokens": 9_000, "output_tokens": 703,
        "source": {"context_tokens": {"from":"rule"}, "output_tokens": {"from":"rule"}}
    }));
    let routings = (Some(9_000), Some(703));
    let kept = broca_records::record::RouteLimits {
        context_tokens: routings.0,
        output_tokens: routings.1,
    };
    rig.caller = (Some(8_000), Some(500));
    rig.first_run().await;
    assert_eq!(rig.frozen_limits(), (Some(8_000), Some(500)));
    assert_eq!(rig.start().route_limits(), Some(kept));

    rig.router.answer(RoutingAnswer::Unreachable);
    rig.caller = (None, None);
    rig.reused("no-limits", false).await;
    assert_eq!(rig.frozen_limits(), routings);
    assert_eq!(rig.start().route_limits(), None, "nothing was hidden");

    rig.caller = (Some(8_500), Some(600));
    rig.reused("other-limits", false).await;
    assert_eq!(rig.frozen_limits(), (Some(8_500), Some(600)));

    rig.caller = (None, None);
    rig.reused("no-limits-again", false).await;
    assert_eq!(rig.frozen_limits(), routings);

    let requests = rig.provider.requests.lock().unwrap();
    let caps: Vec<_> = requests
        .iter()
        .map(|request| {
            serde_json::from_slice::<Value>(&request.body).unwrap()["max_tokens"].clone()
        })
        .collect();
    assert_eq!(caps, [500, 703, 600, 703]);
}

/// The last message was moved to another account, whose limits were not recorded because the
/// message's own were lower. While routing gives no answer, the next message on that account must
/// not get the limits of the account before it, nor the model's: only what is known to be allowed.
#[tokio::test]
async fn routing_outage_never_passes_the_first_accounts_limits_to_the_one_a_run_was_moved_to() {
    let both = json!({
        "context_tokens": 9_000, "output_tokens": 703,
        "source": {"context_tokens": {"from":"rule"}, "output_tokens": {"from":"rule"}}
    });
    let only_context = json!({
        "context_tokens": 9_000, "source": {"context_tokens": {"from":"rule"}}
    });
    for (name, limits, caller, lowered, kept) in [
        ("both", &both, (Some(8_000), Some(500)), None, (8_000, 500)),
        (
            "context",
            &only_context,
            (None, Some(500)),
            None,
            (9_000, 500),
        ),
        (
            "lowered",
            &both,
            (Some(8_000), Some(500)),
            Some((7_000, 400)),
            (7_000, 400),
        ),
    ] {
        let mut rig = ReuseRig::new(&format!("reuse-moved-limits-{name}"), true).await;
        *rig.router.limits.lock().unwrap() = Some(limits.clone());
        rig.caller = caller;
        rig.first_run().await;
        rig.moved_run(lowered).await;
        rig.router.answer(RoutingAnswer::Unreachable);
        rig.caller = (None, None);
        rig.reused("after-the-move", false).await;
        assert_eq!(rig.frozen_limits(), (Some(kept.0), Some(kept.1)), "{name}");
        let requests = rig.provider.requests.lock().unwrap();
        let sent: Value = serde_json::from_slice(&requests.last().unwrap().body).unwrap();
        assert_eq!(sent["max_tokens"], kept.1, "{name}");
    }
}

/// Where routing set no limits, the model's own apply to a message whose caller gives none.
#[tokio::test]
async fn routing_outage_keeps_the_models_limits_where_routing_set_none() {
    let mut rig = ReuseRig::new("reuse-model-limits", true).await;
    rig.first_run().await;
    let models = rig.frozen_limits();
    let limited = (Some(50_000), Some(500));
    assert_ne!(models, limited);
    rig.caller = limited;
    rig.send("limited", "deepseek", false, None)
        .await
        .result
        .unwrap();
    assert_eq!(rig.frozen_limits(), limited);

    rig.router.answer(RoutingAnswer::Unreachable);
    rig.caller = (None, None);
    rig.reused("no-limits", false).await;
    assert_eq!(rig.frozen_limits(), models);
    rig.caller = limited;
    rig.reused("limited-again", false).await;
    assert_eq!(rig.frozen_limits(), limited);
}

#[tokio::test]
async fn routing_silence_reuses_the_previous_routed_account() {
    let mut rig = ReuseRig::new("reuse-silent-routing", true).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Silent);
    rig.reused("reused", false).await;
    assert_eq!(rig.routing.counters().get("no_decision_within_budget"), 1);
    assert_eq!(rig.provider.requests.lock().unwrap().len(), 2);
    let requests = rig.router.requests.lock().unwrap();
    let reused_id = broca_module_serve::account_routing::admission_id("reused");
    let routed_id = broca_module_serve::account_routing::admission_id("routed");
    assert!(requests.iter().any(|request| {
        request["method"] == "route.account_for"
            && request["params"]["admission_id"] == reused_id
            && request["params"]["conversation_key"] == AFFINITY
    }));
    assert!(
        requests.iter().all(|request| {
            request["method"] == "route.account_for"
                || request["params"]["admission_id"] == routed_id
        }),
        "a reused run must not send route.report or route.account_observe: {requests:?}"
    );
    rig.vault.assert_healthy();
}

#[tokio::test]
async fn routing_silence_reuses_again_after_a_queued_send() {
    let mut rig = ReuseRig::new("reuse-twice", true).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Silent);
    rig.reused("queued", true).await;
    rig.reused("after-queued", false).await;
    assert_eq!(rig.routing.counters().get("no_decision_within_budget"), 2);
    assert_eq!(rig.provider.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn routing_silence_reuses_the_only_listed_account() {
    let mut rig = ReuseRig::new("reuse-only-candidate", false).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Silent);
    rig.reused("only-candidate", false).await;
    let requests = rig.router.requests.lock().unwrap();
    let account_for: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "route.account_for")
        .collect();
    assert_eq!(account_for.len(), 2);
    for request in account_for {
        assert_eq!(
            request["params"]["candidates"]["accounts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
}

/// A run that started on one account and was moved off it at that account's usage limit ended
/// on the account routing moved it to. When routing gives no answer for the next send, "the
/// previous account" is the one the run was moved to: the one it started on is still full.
#[tokio::test]
async fn routing_silence_reuses_the_account_the_previous_run_was_moved_to() {
    let mut rig = ReuseRig::new("reuse-after-a-move", true).await;
    rig.first_run().await;
    rig.moved_run(None).await;
    rig.router.answer(RoutingAnswer::Silent);
    rig.reused("after-the-move", false).await;
}

#[tokio::test]
async fn routing_silence_refuses_without_a_usable_previous_account() {
    for case in [
        "no-prior",
        "other-provider",
        "missing",
        "needs-reauth",
        "account-wall",
        "credential-refusal",
    ] {
        let mut rig = ReuseRig::new(case, true).await;
        if case != "no-prior" {
            rig.first_run().await;
        }
        match case {
            "missing" => ReuseRig::list(&rig.listing, None, true),
            "needs-reauth" => ReuseRig::list(&rig.listing, Some("needs_reauth"), true),
            "account-wall" | "credential-refusal" => {
                // Fold a previous run with the routed selection and a provider error at its end.
                let mut start = rig
                    .session
                    .operations
                    .run
                    .as_ref()
                    .unwrap()
                    .start
                    .clone()
                    .unwrap();
                start.run_id = "failed-routed-run".into();
                let error = if case == "account-wall" {
                    json!({"class":"transient", "message":"quota reached", "provider_code":"account_limit_exhausted",
                        "resets_at_ms":u64::MAX, "account_ref":PREVIOUS_ACCOUNT, "credential_id":PREVIOUS})
                } else {
                    json!({"class":"permanent", "message":"organization policy refused the credential",
                        "provider_code":"oauth_not_allowed_for_organization", "credential_id":PREVIOUS})
                };
                let end = RunEnd {
                    run_id: start.run_id.clone(),
                    reason: RunFinishReason::Error,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: Some(broca_protocol::json::Json::from_value(&error)),
                };
                rig.session
                    .append(
                        &[Record::RunStart(Box::new(start)), Record::RunEnd(end)],
                        true,
                    )
                    .await
                    .unwrap();
            }
            _ => {}
        }
        rig.router.answer(RoutingAnswer::Silent);
        let provider = if case == "other-provider" {
            case
        } else {
            "deepseek"
        };
        let result = rig.send("must-refuse", provider, false, None).await.result;
        assert_unavailable(result, case);
        assert!(
            rig.session
                .operations
                .run
                .as_ref()
                .is_none_or(|run| run.run_id != "must-refuse"),
            "{case}"
        );
        assert_eq!(
            rig.provider.requests.lock().unwrap().len(),
            usize::from(case != "no-prior"),
            "{case}"
        );
    }
}

fn assert_unavailable(result: Result<broca_session_loop::Finished, StoreRunError>, case: &str) {
    match result {
        Err(StoreRunError::Admission(RunError::RoutingUnavailable(error))) => {
            assert_eq!(
                error.reason,
                RoutingUnavailableReason::NoDecisionWithinBudget,
                "{case}"
            );
        }
        other => panic!("expected {case} refused routing_unavailable, got {other:?}"),
    }
}

#[tokio::test]
async fn routing_silence_does_not_replace_a_pinned_account() {
    let mut rig = ReuseRig::new("reuse-keeps-pin", true).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Silent);
    assert_unavailable(
        rig.send("pinned", "deepseek", false, Some("personal"))
            .await
            .result,
        "pin",
    );
    let requests = rig.router.requests.lock().unwrap();
    let pinned_id = broca_module_serve::account_routing::admission_id("pinned");
    let pinned = requests
        .iter()
        .find(|request| request["params"]["admission_id"] == pinned_id)
        .unwrap();
    assert_eq!(
        pinned["params"]["candidates"]["accounts"],
        json!([
            {"account_id": "personal-account", "credential_id": OTHER}
        ])
    );
}

#[tokio::test]
async fn routing_refusal_is_not_overridden_by_the_previous_account() {
    let mut rig = ReuseRig::new("reuse-real-refusal", true).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Refuse);
    let result = rig.send("refused", "deepseek", false, None).await.result;
    match result {
        Err(StoreRunError::Admission(RunError::AccountSelectionRefused(error))) => {
            assert_eq!(error.routing_code, "account_pool_exhausted");
        }
        other => panic!("expected routing's refusal, got {other:?}"),
    }
    assert_eq!(rig.routing.counters().get("no_decision_within_budget"), 0);
    assert_eq!(rig.provider.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn decision_accounts_only_blocks_fresh_and_queued_sends_without_their_own_grant() {
    let mut rig = ReuseRig::new("decision-account-guard", true).await;
    rig.first_run().await;
    rig.provider.requests.lock().unwrap().clear();
    rig.decision = Some("caller-decision");
    for (run, reply) in [
        ("silent", RoutingAnswer::Silent),
        ("unreadable", RoutingAnswer::Malformed),
        ("auth-required", RoutingAnswer::AuthRequired),
        (
            "foreign-run",
            RoutingAnswer::Grant {
                foreign_admission: true,
                foreign_decision: false,
                end: u64::MAX,
            },
        ),
        (
            "foreign-decision",
            RoutingAnswer::Grant {
                foreign_admission: false,
                foreign_decision: true,
                end: u64::MAX,
            },
        ),
        (
            "expired",
            RoutingAnswer::Grant {
                foreign_admission: false,
                foreign_decision: false,
                end: 1,
            },
        ),
    ] {
        rig.router.answer(reply);
        for (queued, pin) in [(false, None), (true, None), (false, Some("personal"))] {
            let id = format!("{run}-{queued}-{}", pin.unwrap_or("unpinned"));
            let result = rig.send(&id, "deepseek", queued, pin).await.result;
            assert!(
                matches!(
                    result,
                    Err(StoreRunError::Admission(RunError::RoutingUnavailable(_)))
                ),
                "{id}: {result:?}"
            );
            assert!(rig.provider.requests.lock().unwrap().is_empty(), "{id}");
            assert_eq!(rig.start().run_id, "routed", "{id}: no new run started");
        }
    }
    rig.router.answer(RoutingAnswer::Grant {
        foreign_admission: false,
        foreign_decision: false,
        end: u64::MAX,
    });
    assert_eq!(
        rig.send("granted", "deepseek", true, None)
            .await
            .result
            .unwrap()
            .reason,
        RunFinishReason::Completed
    );
    assert_eq!(rig.provider.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn decision_accounts_only_does_not_use_static_credentials_when_routing_is_absent() {
    let mut rig = ReuseRig::new("decision-no-router", true).await;
    rig.executor.routing = None;
    rig.decision = Some("caller-decision");
    let result = rig
        .send("no-router", "deepseek", false, Some("personal"))
        .await
        .result;
    assert!(
        matches!(
            result,
            Err(StoreRunError::Admission(RunError::RoutingUnavailable(_)))
        ),
        "{result:?}"
    );
    assert!(rig.provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn decision_accounts_only_does_not_send_a_refreshed_token_without_account_evidence() {
    let mut rig = ReuseRig::with_expiry(
        "decision-refresh-account",
        true,
        ExpiryScript {
            first_ttl_ms: Some(120_000),
            omit_refreshed_account: true,
            ..Default::default()
        },
    )
    .await;
    rig.decision = Some("caller-decision");
    rig.router.answer(RoutingAnswer::Grant {
        foreign_admission: false,
        foreign_decision: false,
        end: u64::MAX,
    });
    let result = rig
        .send("decision-refresh", "deepseek", false, None)
        .await
        .result
        .unwrap();
    assert_eq!(
        result.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert_eq!(rig.vault.scoped_reads().len(), 2);
    assert!(rig.provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn decision_accounts_only_resumes_on_its_own_grant_not_a_foreign_one() {
    use broca_protocol::PauseReason;
    let mut rig = ReuseRig::new("decision-resume-grant", true).await;
    let decision = "caller-decision";
    rig.decision = Some(decision);
    rig.router.answer(RoutingAnswer::Grant {
        foreign_admission: false,
        foreign_decision: false,
        end: u64::MAX,
    });
    let id = "decision-resume";
    assert_eq!(
        rig.send(id, "deepseek", false, None)
            .await
            .result
            .unwrap()
            .reason,
        RunFinishReason::Completed
    );
    let before_step: Vec<_> = rig
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .take_while(|record| !matches!(record, Record::StepStart(_)))
        .collect();
    rig.provider.requests.lock().unwrap().clear();
    rig.router.requests.lock().unwrap().clear();
    rig.router.answer(RoutingAnswer::Malformed);

    let mut req = drift_request(&rig.root);
    req.run_id = broca_protocol::RunId(id.into());
    req.model = broca_protocol::request::ModelHandle::new("deepseek", "alias-model");
    req.route_decision_id = Some(decision.into());
    for (pause, foreign, moved) in [
        (None, true, false),
        (Some(PauseReason::AuthRequired), true, false),
        (Some(PauseReason::Restart), true, false),
        (Some(PauseReason::ToolHeld), true, false),
        (Some(PauseReason::AccountLimit), true, false),
        (Some(PauseReason::SpendLimit), true, false),
        (Some(PauseReason::SpendCheck), true, false),
        (Some(PauseReason::Restart), true, true),
        (Some(PauseReason::Restart), false, false),
    ] {
        let mut batch = before_step.clone();
        let start = batch
            .iter_mut()
            .find_map(|record| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .expect("the cut includes its run start");
        let selection = start.auth_selection.as_mut().unwrap();
        if foreign {
            selection["account_decision"]["admission_id"] = json!("some-other-run");
        }
        if moved {
            let auth_selection = selection.clone();
            batch.push(Record::AuthRefrozen(
                broca_session_store::record::AuthRefrozen {
                    replaces: None,
                    run_id: id.into(),
                    ts_ms: None,
                    auth_selection,
                },
            ));
        }
        if let Some(reason) = pause {
            batch.push(Record::Pause(broca_session_store::record::Pause {
                run_id: id.into(),
                reason,
                ts_ms: None,
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            }));
        }
        let mut session = store_session().await;
        session.append(&batch, true).await.unwrap();
        let end = serve_store_run(
            &rig.executor,
            &mut session,
            &rig.parts,
            req.clone(),
            StoreRunMode::Resume,
        )
        .await;
        if foreign {
            assert!(
                matches!(
                    end.result,
                    Err(StoreRunError::Admission(RunError::RoutingUnavailable(_)))
                ),
                "{pause:?}, moved={moved}: {:?}",
                end.result
            );
            assert!(
                rig.provider.requests.lock().unwrap().is_empty(),
                "{pause:?}, moved={moved}"
            );
        } else {
            assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
            assert_eq!(rig.provider.requests.lock().unwrap().len(), 1);
        }
    }
}

#[tokio::test]
async fn unreachable_or_malformed_routing_reuses_the_previous_account() {
    let mut rig = ReuseRig::new("reuse-no-usable-reply", true).await;
    rig.first_run().await;
    rig.router.answer(RoutingAnswer::Unreachable);
    rig.reused("unreachable", false).await;
    rig.router.answer(RoutingAnswer::Malformed);
    rig.reused("malformed", false).await;
}
