use super::*;
use crate::system_one::{
    credential::{CredentialError, NoCredential, ProviderSecret},
    openai_decisions_tests,
    workers_ai::{WorkersAi, CLEF_MODEL_PATH},
    workers_ai_tests::{self, Answer, Cloudflare, ACCOUNT},
};
use broca_store::system_one::Outcome;
use cortexkit_model_batch::status::workers_ai_codes;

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

async fn run(pin: ModelPin) -> Value {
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
    assert_eq!(reports[0]["refusal_class"], "credential_refused");
    let mut refusals = router
        .bodies("route.account_observe")
        .into_iter()
        .filter(|body| body["kind"] == "credential_refused");
    let refusal = refusals.next().expect("credential refusal observation");
    assert!(refusals.next().is_none());
    let admissions = router.admissions.lock().unwrap();
    let admission = admissions
        .get(refusal["admission_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(refusal["credential_id"], "apikey:a");
    assert_eq!(
        refusal["credential_id"],
        admission["account"]["credential_id"]
    );
    refusal
}

#[tokio::test]
async fn routed_openai_credit_refusal_observes_billing_exhausted() {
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
        let refusal = run(ModelPin::openai_decisions(client)).await;
        assert_eq!(refusal["provider_code"], "billing_exhausted", "{code}");
    }
}

#[tokio::test]
async fn routed_workers_ai_entitlement_refusal_omits_provider_code() {
    for code in [
        workers_ai_codes::NEEDS_PAID_PLAN,
        workers_ai_codes::MODEL_AGREEMENT,
        workers_ai_codes::ACCOUNT_BLOCKED,
    ] {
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
        let refusal = run(ModelPin::clef(Arc::new(client))).await;
        assert!(refusal.get("provider_code").is_none(), "{code}: {refusal}");
    }
}
