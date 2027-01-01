use super::*;
use crate::system_one::{
    credential::{CredentialError, NoCredential, ProviderSecret},
    openai_decisions_tests,
    workers_ai::{WorkersAi, CLEF_MODEL_PATH},
    workers_ai_tests::{self, Answer, Cloudflare, ACCOUNT},
};
use broca_store::system_one::Outcome;
use cortexkit_model_batch::status::workers_ai_codes;

fn openai_reply(status: u16, error: Value) -> ProviderReply {
    crate::system_one::openai_decisions::http_error(
        &url::Url::parse("https://api.openai.com/v1/decisions").unwrap(),
        status,
        Some(100),
        json!({"error": error}).to_string().as_bytes(),
    )
}

fn workers_reply(code: u64) -> ProviderReply {
    crate::system_one::workers_ai::reply_from(
        &url::Url::parse("https://api.cloudflare.com/client/v4/accounts/test/ai/run/test").unwrap(),
        403,
        Some(100),
        json!({"success": false, "errors": [{"code": code}]})
            .to_string()
            .as_bytes(),
    )
}

pub(super) fn workers_payment() -> Script {
    Script::Reply(workers_reply(workers_ai_codes::NEEDS_PAID_PLAN))
}

struct ProviderKeys;

#[async_trait]
impl RoutingCredentials for ProviderKeys {
    async fn candidates(&self, provider: &str) -> Result<Candidates, String> {
        Keys.candidates(provider).await
    }

    fn source(&self, credential_id: &str) -> Arc<dyn CredentialSource> {
        Arc::new(ProviderKey(credential_id.to_owned()))
    }
}

struct ProviderKey(String);

#[async_trait]
impl CredentialSource for ProviderKey {
    fn credential_id(&self) -> Option<String> {
        Some(self.0.clone())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(Some("fixture-provider-token".into()))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        Ok(self.bearer().await?.map(|token| ProviderSecret {
            token,
            account_id: Some(ACCOUNT.into()),
            auth_selection: self.credential_id(),
            hosts: Default::default(),
        }))
    }
}

async fn run(pin: ModelPin, provider_code: Option<Option<&str>>) {
    let router = Router::new(true, true);
    let model = pin.catalog_id.clone();
    *router.models.lock().unwrap() = vec![model.clone()];
    let clock = router.clone();
    let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
    let service = Arc::new(
        SystemOne::new(
            store.clone(),
            "routed-process",
            Arc::new(Rows(HashMap::from([(model, row(Some("decision")))]))),
            vec![pin],
            Config::default(),
            Arc::default(),
        )
        .with_clock(Arc::new(move || clock.now() as i64))
        .with_routing(Routing {
            client: Arc::new(RoutingClient::new(router.clone(), Default::default())),
            credentials: Arc::new(ProviderKeys),
            module_id: "broca".into(),
        }),
    );
    // The first item answers so the refused attempt cannot trigger account reselection.
    let response = service
        .spawn_call(routed_request(&["paid", "refused"]), test_scope())
        .await
        .unwrap();
    let response: Value = serde_json::from_str(response.get()).unwrap();
    let error = &response["items"][1]["error"];
    assert_eq!(error["code"], "account_not_entitled");
    assert!(error.get("provider_code").is_none());
    let batch = store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
    let Outcome::Failed(stored) = &batch.outcomes[1].outcome else {
        panic!("the refused item must be stored as failed");
    };
    assert_eq!(&serde_json::from_str::<Value>(stored).unwrap(), error);
    let reports = router.bodies("route.report");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0]["runner_code"], "account_not_entitled");
    assert_eq!(reports[0]["outcome"], "failed");
    assert_eq!(router.selects.load(Ordering::SeqCst), 1);
    let attempts = router
        .bodies("route.account_observe")
        .into_iter()
        .filter(|body| {
            matches!(
                body["kind"].as_str(),
                Some("attempt" | "credential_refused")
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["kind"], "attempt");
    let refusal = &attempts[1];
    let Some(provider_code) = provider_code else {
        assert!(reports[0].get("refusal_class").is_none());
        assert!(reports[0].get("reset_at_ms").is_none());
        assert_bare_attempt(refusal);
        return;
    };
    assert_eq!(reports[0]["refusal_class"], "credential_refused");
    assert_eq!(refusal["kind"], "credential_refused");
    assert_eq!(
        refusal.get("provider_code").and_then(Value::as_str),
        provider_code
    );
    let admissions = router.admissions.lock().unwrap();
    let admission = admissions
        .get(refusal["admission_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(refusal["credential_id"], "apikey:a");
    assert_eq!(
        refusal["credential_id"],
        admission["account"]["credential_id"]
    );
}

#[tokio::test]
async fn routed_openai_custom_origin_keeps_item_error_without_refusing_credential() {
    for code in ["credit_balance_exhausted", "insufficient_quota"] {
        let (_, client) = openai_decisions_tests::start(vec![
            (
                200,
                r#"{"model":"gpt-6-luna","answers":[{"name":"q","type":"predicate","probability":0.5}],"usage":{"input_tokens":10,"output_tokens":0}}"#.into(),
                None,
            ),
            (429, json!({"error":{"code":code}}).to_string(), None),
        ])
        .await;
        run(ModelPin::openai_decisions(client), None).await;
    }
}

#[tokio::test]
async fn routed_workers_ai_custom_origin_keeps_item_error_without_refusing_credential() {
    for code in WORKERS_CODES {
        let cloudflare = Arc::new(Cloudflare::default());
        cloudflare.script(
            "paid",
            vec![Answer::Result(
                r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.5}},"usage":{"input_tokens":10,"output_tokens":0}}"#.into(),
            )],
        );
        cloudflare.script(
            "refused",
            vec![Answer::Error {
                status: 403,
                code: Some(code),
                retry_after_s: None,
            }],
        );
        let base = workers_ai_tests::start(cloudflare).await;
        let client = WorkersAi::new(
            Some(&base),
            CLEF_MODEL_PATH,
            Arc::new(NoCredential),
            Config::default().attempt_timeout,
        )
        .unwrap();
        run(ModelPin::clef(Arc::new(client)), None).await;
    }
}

const WORKERS_CODES: [u64; 3] = [
    workers_ai_codes::NEEDS_PAID_PLAN,
    workers_ai_codes::MODEL_AGREEMENT,
    workers_ai_codes::ACCOUNT_BLOCKED,
];

fn assert_bare_attempt(observation: &Value) {
    assert_eq!(observation["kind"], "attempt");
    for field in ["credential_id", "provider_code", "resets_at_ms"] {
        assert!(
            observation.get(field).is_none(),
            "unexpected {field}: {observation}"
        );
    }
}

fn assert_refused_attempt(observation: &Value, credential: &str, provider_code: Option<&str>) {
    assert_eq!(observation["kind"], "credential_refused");
    assert_eq!(observation["credential_id"], credential);
    assert_eq!(
        observation.get("provider_code"),
        provider_code.map(Value::from).as_ref()
    );
}

#[tokio::test]
async fn routed_proven_payment_refusals_keep_account_and_provider_code() {
    let provider = Arc::new(StandIn::default());
    provider.script(
        "paid",
        vec![Script::Answer(
            answered(Some(10)).replace("jev-1.13.0", "gpt-6-luna"),
        )],
    );
    provider.script(
        "refused",
        vec![Script::Reply(openai_reply(
            429,
            json!({"type":"insufficient_quota","code":"credit_balance_exhausted"}),
        ))],
    );
    run(
        ModelPin::openai_decisions(Arc::new(BindableProvider(provider))),
        Some(Some("billing_exhausted")),
    )
    .await;

    for code in WORKERS_CODES {
        let provider = Arc::new(StandIn::default());
        provider.script("paid", vec![Script::Answer(answered(Some(10)))]);
        provider.script("refused", vec![Script::Reply(workers_reply(code))]);
        run(
            ModelPin::clef_flash(Arc::new(BindableProvider(provider))),
            Some(None),
        )
        .await;
    }
}

fn ambiguous_replies() -> [ProviderReply; 2] {
    [
        openai_reply(429, json!({"code":"insufficient_quota"})),
        openai_reply(
            429,
            json!({"type":"billing_error","code":"credit_balance_exhausted"}),
        ),
    ]
}

fn wire_payment(model: &str) -> ProviderReply {
    if model == OPENAI_DECISIONS {
        openai_reply(
            429,
            json!({"type":"insufficient_quota","code":"credit_balance_exhausted"}),
        )
    } else {
        workers_reply(workers_ai_codes::NEEDS_PAID_PLAN)
    }
}

fn proof_name(model: &str) -> &'static str {
    match model {
        OPENAI_DECISIONS => "open_ai_prepaid_credit",
        CLEF => "workers_ai_entitlement",
        _ => panic!("unsupported payment fixture model: {model}"),
    }
}

fn enable_openai_pin(rig: &mut RoutedRig) {
    let service = Arc::get_mut(&mut rig.service).unwrap();
    service
        .pins
        .push(ModelPin::openai_decisions(service.pins[0].provider.clone()));
    let mut rows = rig.catalog.rows.0.clone();
    rows.insert(OPENAI_DECISIONS.to_owned(), row(Some("decision")));
    service.catalog = Arc::new(FrozenCatalog::new(rows));
}

#[tokio::test]
async fn routed_proven_payment_reselects_even_without_refusal_observation_capability() {
    for (model, observes) in [
        (OPENAI_DECISIONS, true),
        (OPENAI_DECISIONS, false),
        (CLEF, false),
    ] {
        let mut rig = routed_rig(true, true);
        enable_openai_pin(&mut rig);
        *rig.router.models.lock().unwrap() = vec![model.to_owned(), JEV.into()];
        if !observes {
            rig.router
                .describe
                .lock()
                .unwrap()
                .capabilities
                .retain(|cap| cap != "observe_credential_refused");
        }
        rig.provider.script(
            "refused",
            vec![
                Script::Reply(wire_payment(model)),
                Script::Answer(answered(Some(10))),
            ],
        );
        let result = call(&rig, &routed_request(&["refused"])).await.unwrap();
        let result: Value = serde_json::from_str(result.get()).unwrap();
        assert_eq!(result["decision_id"], "decision-1");
        assert!(result["items"][0].get("answers").is_some());
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 2);
        assert_eq!(rig.provider.calls("refused"), 2);
        let reports = rig.router.bodies("route.report");
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0]["refusal_class"], "credential_refused");
        assert_eq!(reports[0]["runner_code"], "account_not_entitled");
        assert_eq!(reports[1]["outcome"], "completed");
        assert!(reports[1].get("refusal_class").is_none());
        let observations = rig.router.bodies("route.account_observe");
        if observes {
            assert_eq!(observations[1]["kind"], "credential_refused");
            assert_eq!(observations[1]["provider_code"], "billing_exhausted");
        } else {
            assert_bare_attempt(&observations[1]);
        }
        let journal = fixture_journal(&rig);
        assert_eq!(
            journal["runs"][0]["credential_refusal_proof"],
            proof_name(model)
        );
        assert!(journal["runs"][1].get("credential_refusal_proof").is_none());
    }
}

#[tokio::test]
async fn routed_ambiguous_payments_cascade_without_retry_or_reselection() {
    let wrong_model = openai_reply(429, json!({"code":"credit_balance_exhausted"}));
    for reply in ambiguous_replies().into_iter().chain([wrong_model]) {
        for answered_first in [false, true] {
            let mut rig = routed_rig(true, true);
            Arc::get_mut(&mut rig.service).unwrap().config.max_attempts = 3;
            *rig.router.models.lock().unwrap() = vec![JEV.into(), CLEF.into()];
            rig.provider
                .script("paid", vec![Script::Answer(answered(Some(10)))]);
            rig.provider.script(
                "refused",
                vec![
                    Script::Reply(reply.clone()),
                    Script::Answer(answered(Some(7))),
                ],
            );
            let states = if answered_first {
                &["paid", "refused", "never"][..]
            } else {
                &["refused", "never"][..]
            };
            let result = call(&rig, &routed_request(states)).await.unwrap();
            let result: Value = serde_json::from_str(result.get()).unwrap();
            let first = usize::from(answered_first);
            let expected =
                crate::system_one::classify::map_reply(reply.clone(), &rig.service.pins[0])
                    .unwrap_err();
            assert_eq!(expected.code, "account_not_entitled");
            assert_eq!(result["items"][first]["error"], json!(expected));
            assert_eq!(result["items"][first + 1]["error"], json!(expected));
            let batch = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
            assert_eq!(batch.outcomes.len(), states.len());
            assert_eq!(batch.spent_nanos, if answered_first { 420 } else { 0 });
            if answered_first {
                assert!(result["items"][0].get("answers").is_some());
                assert_eq!(result["items"][0]["usage"]["input_tokens"], 10);
            }
            assert_eq!(rig.router.bodies("route.select").len(), 1);
            assert_eq!(rig.provider.bodies.lock().unwrap().len(), first + 1);
            assert_eq!(rig.provider.calls("refused"), 1);
            assert_eq!(rig.provider.calls("never"), 0);
            let observations = rig.router.bodies("route.account_observe");
            assert_eq!(observations.len(), first + 3);
            assert_bare_attempt(&observations[first + 1]);
            assert_eq!(observations[first + 2]["kind"], "run_finished");
            assert_unproved_report(&rig.router.bodies("route.report")[0]);
            let journal = fixture_journal(&rig);
            assert!(journal["runs"][0].get("credential_refusal_proof").is_none());
            assert!(journal["runs"][0]["reset_at_ms"].is_null());
        }
    }
}

fn assert_unproved_report(report: &Value) {
    assert_eq!(report["outcome"], "failed");
    assert_eq!(report["runner_code"], "account_not_entitled");
    assert!(report.get("refusal_class").is_none());
    assert!(report.get("reset_at_ms").is_none());
}

fn assert_proven_report(report: &Value, stored_run: &Value) {
    assert_eq!(report["outcome"], "failed");
    assert_eq!(report["runner_code"], "account_not_entitled");
    assert_eq!(report["refusal_class"], "credential_refused");
    assert_eq!(report["reset_at_ms"], stored_run["reset_at_ms"]);
    assert!(report["reset_at_ms"].is_u64());
}

async fn interrupt_payment(rig: &RoutedRig, request: &str, attempt: usize) {
    rig.router.panic_on_attempt.store(attempt, Ordering::SeqCst);
    assert_eq!(
        call(rig, request).await.unwrap_err()["code"],
        "internal_error"
    );
    wait_for("payment interruption releases batch", || {
        !rig.store
            .routing_batch_running(STORE_ROLE, "routed")
            .unwrap()
    })
    .await;
}

#[tokio::test]
async fn routed_bare_402_is_still_an_invalid_item_without_a_credential_effect() {
    let mut rig = routed_rig(true, true);
    Arc::get_mut(&mut rig.service).unwrap().config.max_attempts = 3;
    *rig.router.models.lock().unwrap() = vec![JEV.into(), CLEF.into()];
    rig.provider.script(
        "refused",
        vec![
            Script::Status(402, Some(100)),
            Script::Answer(answered(Some(7))),
        ],
    );
    rig.provider
        .script("next", vec![Script::Answer(answered(Some(10)))]);
    let result = call(&rig, &routed_request(&["refused", "next"]))
        .await
        .unwrap();
    let result: Value = serde_json::from_str(result.get()).unwrap();
    assert_eq!(
        result["items"][0]["error"],
        json!({
            "code": "invalid_item", "class": "permanent", "message": "the provider answered HTTP 402"
        })
    );
    assert!(result["items"][1].get("answers").is_some());
    assert_eq!(rig.provider.calls("refused"), 1);
    assert_eq!(rig.provider.calls("next"), 1);
    assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
    assert_eq!(
        rig.credentials.lock().unwrap().as_slice(),
        ["apikey:a", "apikey:a"]
    );
    let observations = rig.router.bodies("route.account_observe");
    assert_eq!(observations.len(), 4);
    assert_bare_attempt(&observations[1]);
    assert_eq!(observations[3]["kind"], "run_finished");
    let reports = rig.router.bodies("route.report");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0]["outcome"], "failed");
    assert_eq!(reports[0]["runner_code"], "invalid_item");
    for field in ["refusal_class", "reset_at_ms"] {
        assert!(reports[0].get(field).is_none());
    }
    let journal = fixture_journal(&rig);
    assert!(journal["runs"][0].get("credential_refusal_proof").is_none());
    assert!(journal["runs"][0]["reset_at_ms"].is_null());
}

#[tokio::test]
async fn routed_payment_restart_before_cascade_preserves_item_and_queued_observation() {
    for (reply, proven) in ambiguous_replies()
        .into_iter()
        .map(|reply| (reply, false))
        .chain([(workers_reply(workers_ai_codes::NEEDS_PAID_PLAN), true)])
    {
        let rig = routed_rig(true, true);
        *rig.router.models.lock().unwrap() = vec![CLEF.into(), JEV.into()];
        rig.provider
            .script("paid", vec![Script::Answer(answered(Some(10)))]);
        rig.provider.script("refused", vec![Script::Reply(reply)]);
        let request = routed_request(&["paid", "refused", "never"]);
        interrupt_payment(&rig, &request, 2).await;
        let batch = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
        assert_eq!(batch.outcomes.len(), 2);
        assert_eq!(batch.spent_nanos, 420);
        assert_eq!(rig.provider.bodies.lock().unwrap().len(), 2);
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
        assert!(rig.router.bodies("route.report").is_empty());
        let before = fixture_journal(&rig);
        let observation = rig.router.bodies("route.account_observe").pop().unwrap();
        if proven {
            assert_eq!(
                before["runs"][0]["credential_refusal_proof"],
                "workers_ai_entitlement"
            );
            assert_refused_attempt(&observation, "apikey:a", None);
        } else {
            assert!(before["runs"][0].get("credential_refusal_proof").is_none());
            assert_bare_attempt(&observation);
            // An unproved legacy refusal can still have a stored reset.
            let mut planted = before.clone();
            planted["runs"][0]["reset_at_ms"] = json!(1_100_000);
            save_fixture_journal(&rig, &planted);
        }
        let resumed = routed_rig_with_store(rig.store.clone(), rig.router.clone());
        drop(rig);
        resumed.router.clear();
        resumed.service.recover_routing().await.unwrap();
        let result = call(&resumed, &request).await.unwrap();
        let result: Value = serde_json::from_str(result.get()).unwrap();
        assert_eq!(result["items"][1]["error"], result["items"][2]["error"]);
        let after = resumed.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
        assert_eq!(after.spent_nanos, batch.spent_nanos);
        assert_eq!(after.outcomes[..2], batch.outcomes);
        assert!(resumed.router.bodies("route.select").is_empty());
        assert!(resumed.provider.bodies.lock().unwrap().is_empty());
        let observations = resumed.router.bodies("route.account_observe");
        assert_eq!(observations.len(), 2);
        assert_eq!(observations[0], observation);
        assert_eq!(observations[1]["kind"], "run_finished");
        let reports = resumed.router.bodies("route.report");
        assert_eq!(reports.len(), 1);
        if proven {
            assert_proven_report(&reports[0], &before["runs"][0]);
        } else {
            assert_unproved_report(&reports[0]);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn routed_payment_after_refused_renewal_wins_but_cannot_reselect() {
    let _clock = ManualClock::new();
    for (reply, proven) in [
        (workers_reply(workers_ai_codes::NEEDS_PAID_PLAN), true),
        (ambiguous_replies()[0].clone(), false),
    ] {
        let rig = routed_rig(true, true);
        *rig.router.models.lock().unwrap() = vec![CLEF.into(), JEV.into()];
        rig.router.lease_ms.store(12_000, Ordering::SeqCst);
        *rig.router.renewal_refusal.lock().unwrap() = Some(("auth_required", "sign in"));
        let gate = Arc::new(Semaphore::new(0));
        rig.provider
            .script("refused", vec![Script::HeldReply(gate.clone(), reply)]);
        let entered = rig.provider.entered.notified();
        let service = rig.service.clone();
        let task = tokio::spawn(async move {
            service
                .spawn_call(routed_request(&["refused", "never"]), test_scope())
                .await
        });
        broca_test_support::event_timeout("payment provider entered", entered, || {
            "provider call did not start".into()
        })
        .await
        .unwrap();
        let due = fixture_journal(&rig)["runs"][0]["renew_at_ms"]
            .as_u64()
            .unwrap();
        let renewed = rig.router.renewed.notified();
        tokio::time::advance(std::time::Duration::from_millis(due - rig.router.now())).await;
        broca_test_support::event_timeout("renewal refused", renewed, || {
            "router did not renew".into()
        })
        .await
        .unwrap();
        gate.add_permits(1);
        let result = task.await.unwrap().unwrap();
        let result: Value = serde_json::from_str(result.get()).unwrap();
        assert_eq!(result["items"][0]["error"]["code"], "account_not_entitled");
        assert_eq!(result["items"][1]["error"], result["items"][0]["error"]);
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
        assert_eq!(rig.provider.bodies.lock().unwrap().len(), 1);
        let run = &fixture_journal(&rig)["runs"][0];
        assert_eq!(run["renewal_refusal"]["code"], "routing_refused");
        assert_eq!(run["error"]["code"], "account_not_entitled");
        if proven {
            assert_eq!(run["credential_refusal_proof"], "workers_ai_entitlement");
        } else {
            assert!(run.get("credential_refusal_proof").is_none());
        }
        let reports = rig.router.bodies("route.report");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["runner_code"], "account_not_entitled");
        assert!(reports[0].get("refusal_class").is_none());
        let observations = rig.router.bodies("route.account_observe");
        if proven {
            assert_eq!(observations[1]["kind"], "credential_refused");
            assert_eq!(observations[1]["credential_id"], "apikey:a");
        } else {
            assert_bare_attempt(&observations[1]);
        }
    }
}

#[tokio::test]
async fn routed_fresh_payment_proof_drives_a_new_report_and_survives_reselection() {
    let payments = [(OPENAI_DECISIONS, wire_payment(OPENAI_DECISIONS))]
        .into_iter()
        .chain(WORKERS_CODES.map(|code| (CLEF, workers_reply(code))));
    for (model, reply, observes) in
        payments.flat_map(|(model, reply)| [(model, reply.clone(), true), (model, reply, false)])
    {
        let mut rig = routed_rig(true, true);
        enable_openai_pin(&mut rig);
        *rig.router.models.lock().unwrap() = vec![model.into(), JEV.into()];
        if !observes {
            rig.router
                .describe
                .lock()
                .unwrap()
                .capabilities
                .retain(|cap| cap != "observe_credential_refused");
        }
        rig.provider.script("refused", vec![Script::Reply(reply)]);
        let request = routed_request(&["refused"]);
        interrupt_payment(&rig, &request, 1).await;
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
        assert_eq!(rig.provider.calls("refused"), 1);
        assert!(rig.router.bodies("route.report").is_empty());
        let observation = rig.router.bodies("route.account_observe").pop().unwrap();
        if observes {
            assert_refused_attempt(
                &observation,
                "apikey:a",
                (model == OPENAI_DECISIONS).then_some("billing_exhausted"),
            );
        } else {
            assert_bare_attempt(&observation);
        }
        let before = fixture_journal(&rig);
        let proof = proof_name(model);
        assert_eq!(before["runs"][0]["error"]["code"], "account_not_entitled");
        assert_eq!(before["runs"][0]["credential_refusal_proof"], proof);
        let batch = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
        let Outcome::Failed(error) = &batch.outcomes[0].outcome else {
            panic!("the refused item must have been saved");
        };
        assert_eq!(
            serde_json::from_str::<Value>(error).unwrap(),
            before["runs"][0]["error"]
        );

        let mut resumed = routed_rig_with_store(rig.store.clone(), rig.router.clone());
        enable_openai_pin(&mut resumed);
        drop(rig);
        resumed.router.clear();
        resumed.service.recover_routing().await.unwrap();
        assert!(resumed.router.bodies("route.select").is_empty());
        assert!(resumed.provider.bodies.lock().unwrap().is_empty());
        assert_eq!(
            resumed.router.bodies("route.account_observe")[0],
            observation
        );
        let reports = resumed.router.bodies("route.report");
        assert_eq!(reports.len(), 1);
        assert_proven_report(&reports[0], &before["runs"][0]);
        assert_eq!(
            fixture_journal(&resumed)["runs"][0]["credential_refusal_proof"],
            proof
        );
        resumed
            .provider
            .script("refused", vec![Script::Answer(answered(Some(10)))]);
        let result = call(&resumed, &request).await.unwrap();
        let value: Value = serde_json::from_str(result.get()).unwrap();
        assert_eq!(value["decision_id"], "decision-1");
        assert!(value["items"][0].get("answers").is_some());
        assert_eq!(resumed.router.selects.load(Ordering::SeqCst), 2);
        assert_eq!(resumed.provider.calls("refused"), 1);
        let after = fixture_journal(&resumed);
        assert_eq!(after["runs"][0]["credential_refusal_proof"], proof);
        assert!(after["runs"][1].get("credential_refusal_proof").is_none());
        resumed.router.clear();
        assert_eq!(call(&resumed, &request).await.unwrap().get(), result.get());
        assert!(resumed.router.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn routed_proven_payment_after_reselection_does_not_reselect_on_resend() {
    let rig = routed_rig(true, true);
    *rig.router.models.lock().unwrap() = vec![CLEF.into(), CLEF.into()];
    rig.provider.script("refused", vec![workers_payment()]);
    let request = routed_request(&["refused", "never"]);
    interrupt_payment(&rig, &request, 2).await;
    assert_eq!(rig.router.selects.load(Ordering::SeqCst), 2);
    assert_eq!(rig.provider.calls("refused"), 2);
    assert_eq!(rig.provider.calls("never"), 0);
    let before = fixture_journal(&rig);
    assert_eq!(before["reselected"], true);
    for run in before["runs"].as_array().unwrap() {
        assert_eq!(run["credential_refusal_proof"], "workers_ai_entitlement");
    }
    let reports = rig.router.bodies("route.report");
    assert_eq!(reports.len(), 1);
    assert_proven_report(&reports[0], &before["runs"][0]);
    let observation = rig.router.bodies("route.account_observe").pop().unwrap();
    assert_refused_attempt(&observation, "apikey:b", None);

    let resumed = routed_rig_with_store(rig.store.clone(), rig.router.clone());
    drop(rig);
    resumed.router.clear();
    resumed.service.recover_routing().await.unwrap();
    let result = call(&resumed, &request).await.unwrap();
    let value: Value = serde_json::from_str(result.get()).unwrap();
    assert_eq!(value["decision_id"], "decision-1");
    assert_eq!(value["items"][0]["error"], before["runs"][1]["error"]);
    assert_eq!(value["items"][1]["error"], value["items"][0]["error"]);
    let reports = resumed.router.bodies("route.report");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0]["decision_id"], "decision-1");
    assert_proven_report(&reports[0], &before["runs"][1]);
    let observations = resumed.router.bodies("route.account_observe");
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0], observation);
    assert_eq!(observations[1]["kind"], "run_finished");
    assert!(resumed.router.bodies("route.select").is_empty());
    assert!(resumed.router.bodies("route.account_for").is_empty());
    assert!(resumed.provider.bodies.lock().unwrap().is_empty());
}

#[tokio::test]
async fn routed_recorded_replacement_without_run_needs_entitlement_proof_on_resend() {
    for (case, resume, lost_ack) in [
        ("fresh", true, true),
        ("old", false, false),
        ("loaded", true, false),
        ("auth", true, false),
    ] {
        let directory = broca_test_support::scratch_root().join(format!(
            "payment-replacement-{case}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("system-one.db");
        let rig = routed_rig_with_store(
            Arc::new(SystemOneStore::open(&path).unwrap()),
            Router::new(true, true),
        );
        let sql = rusqlite::Connection::open(&path).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER stop_at_replacement BEFORE UPDATE OF routing_runs ON batch
             WHEN json_extract(OLD.routing_runs, '$.reselection.choice.select.decision_id') IS NOT NULL
             AND json_extract(NEW.routing_runs, '$.pending_admission.id') IS NOT NULL
             BEGIN SELECT RAISE(ABORT, 'stopped before replacement admission'); END;",
        ).unwrap();
        *rig.router.models.lock().unwrap() = vec![CLEF.into(), JEV.into()];
        if case == "old" {
            rig.router
                .describe
                .lock()
                .unwrap()
                .capabilities
                .retain(|cap| cap != "observe_credential_refused");
        }
        rig.router.lose_ack.store(lost_ack, Ordering::SeqCst);
        let script = if case == "auth" {
            Script::Status(401, None)
        } else {
            workers_payment()
        };
        rig.provider.script("refused", vec![script]);
        let request = routed_request(&["refused", "never"]);
        assert_eq!(
            call(&rig, &request).await.unwrap_err()["code"],
            "internal_error",
            "{case}"
        );
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 2);
        assert_eq!(rig.router.bodies("route.account_for").len(), 1);
        assert_eq!(
            rig.provider.calls("refused"),
            if case == "auth" { 2 } else { 1 }
        );
        assert_eq!(rig.provider.calls("never"), 0);
        let mut planted = fixture_journal(&rig);
        assert_eq!(planted["reselection"]["finished"], false);
        assert_eq!(
            planted["reselection"]["choice"]["select"]["decision_id"],
            "decision-1"
        );
        assert_eq!(planted["runs"].as_array().unwrap().len(), 1);
        if case == "auth" {
            assert!(planted["runs"][0].get("credential_refusal_proof").is_none());
        } else {
            assert_eq!(
                planted["runs"][0]["credential_refusal_proof"],
                "workers_ai_entitlement"
            );
        }
        let original = rig.router.bodies("route.report").pop().unwrap();
        assert_eq!(original["decision_id"], "decision-0");
        assert_eq!(original["refusal_class"], "credential_refused");
        if case != "auth" {
            assert!(original["reset_at_ms"].is_u64());
        }
        if case == "old" {
            // The older writer could record a replacement without saving a proof.
            planted["runs"][0]
                .as_object_mut()
                .unwrap()
                .remove("credential_refusal_proof");
            save_fixture_journal(&rig, &planted);
        } else if case == "loaded" {
            planted["runs"][0]["credential_refusal_proof"] = json!("workers_ai_entitlement");
            save_fixture_journal(&rig, &planted);
        }
        sql.execute_batch("DROP TRIGGER stop_at_replacement")
            .unwrap();
        drop(sql);
        let router = rig.router.clone();
        drop(rig);
        let recovered = routed_rig_with_store(
            Arc::new(SystemOneStore::open(&path).unwrap()),
            router.clone(),
        );
        recovered
            .provider
            .script("refused", vec![Script::Answer(answered(Some(10)))]);
        recovered
            .provider
            .script("never", vec![Script::Answer(answered(Some(5)))]);
        router.clear();
        recovered.service.recover_routing().await.unwrap();
        let reports = router.bodies("route.report");
        if lost_ack {
            assert_eq!(reports.as_slice(), std::slice::from_ref(&original));
        } else {
            assert!(reports.is_empty());
        }
        router.clear();
        let result = call(&recovered, &request).await.unwrap();
        let value: Value = serde_json::from_str(result.get()).unwrap();
        assert!(router.bodies("route.select").is_empty(), "{case}");
        let reports = router.bodies("route.report");
        assert_eq!(reports.len(), 1, "{case}");
        assert_eq!(reports[0]["decision_id"], "decision-1");
        if resume {
            assert_eq!(value["decision_id"], "decision-1");
            assert_eq!(recovered.provider.bodies.lock().unwrap().len(), 2);
            assert_eq!(reports[0]["outcome"], "completed");
            assert!(value["items"][0].get("answers").is_some());
            assert!(value["items"][1].get("answers").is_some());
        } else {
            assert_eq!(value["decision_id"], "decision-0");
            assert_eq!(value["items"][0]["error"], planted["runs"][0]["error"]);
            assert_eq!(value["items"][1]["error"], value["items"][0]["error"]);
            assert!(router.bodies("route.account_for").is_empty());
            assert!(recovered.provider.bodies.lock().unwrap().is_empty());
            assert_eq!(reports[0]["outcome"], "launch_failed");
            assert!(reports[0].get("refusal_class").is_none());
        }
        let after = fixture_journal(&recovered);
        assert_eq!(after["reselection"]["finished"], true);
        assert_eq!(
            after["runs"][0].get("credential_refusal_proof"),
            planted["runs"][0].get("credential_refusal_proof")
        );
        let closed_original = after["outbox"]
            .as_array()
            .unwrap()
            .iter()
            .find(|rpc| {
                rpc["method"] == "route.report" && rpc["params"]["decision_id"] == "decision-0"
            })
            .unwrap();
        assert_eq!(closed_original["params"], original);
        assert_eq!(closed_original["closed"], true);
        router.clear();
        assert_eq!(
            call(&recovered, &request).await.unwrap().get(),
            result.get()
        );
        assert!(router.calls.lock().unwrap().is_empty());
        drop(recovered);
        broca_test_support::remove_rig_dir(directory);
    }
}
