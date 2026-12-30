//! A computer that sleeps while a routed request waits for its credential, past the lease of its
//! account. The request goes out only on a renewed lease.

use super::*;
use crate::system_one::{
    credential::{CredentialError, NoCredential, ProviderSecret},
    workers_ai::{WorkersAi, CLEF_MODEL_PATH},
    workers_ai_tests::{self, Answer, Cloudflare, ACCOUNT},
};

const LEASE_MS: usize = 12_000;

/// The computer sleeps past the lease during each read of the secret.
struct SleepyKeys;

#[async_trait]
impl RoutingCredentials for SleepyKeys {
    async fn candidates(&self, provider: &str) -> Result<Candidates, String> {
        Keys.candidates(provider).await
    }

    fn source(&self, _: &str) -> Arc<dyn CredentialSource> {
        Arc::new(SleepyKeys)
    }
}

#[async_trait]
impl CredentialSource for SleepyKeys {
    fn credential_id(&self) -> Option<String> {
        Some("apikey:a".into())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(Some("fixture-provider-token".into()))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        tokio::task::yield_now().await;
        broca_core::clock::pretend_sleep(std::time::Duration::from_millis(2 * LEASE_MS as u64));
        Ok(self.bearer().await?.map(|token| ProviderSecret {
            token,
            account_id: Some(ACCOUNT.into()),
            auth_selection: self.credential_id(),
            hosts: Default::default(),
        }))
    }
}

/// Routing refuses the renewal, and the provider hears nothing. Or it grants it, and the request
/// goes out after that.
#[tokio::test]
async fn a_credential_read_during_a_sleep_sends_nothing_on_an_expired_lease() {
    for refused in [true, false] {
        let cloudflare = Arc::new(Cloudflare::default());
        let answer = r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.25}},"usage":{"input_tokens":10}}"#;
        cloudflare.script("late", vec![Answer::Result(answer.into())]);
        let base = workers_ai_tests::start(cloudflare.clone()).await;
        let config = Config::default();
        let client = WorkersAi::new(
            Some(&base),
            CLEF_MODEL_PATH,
            Arc::new(NoCredential),
            config.attempt_timeout,
        )
        .unwrap();
        let router = Router::new(true, true);
        *router.models.lock().unwrap() = vec![CLEF.into()];
        router.lease_ms.store(LEASE_MS, Ordering::SeqCst);
        router.renew_refused.store(refused, Ordering::SeqCst);
        let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
        let clock = router.clone();
        let service = SystemOne::new(
            store.clone(),
            "routed-process",
            Arc::new(FrozenCatalog::new(catalog().0.clone())),
            vec![ModelPin::clef(Arc::new(client))],
            config,
            Arc::default(),
        )
        .with_clock(Arc::new(move || clock.now() as i64))
        .with_routing(Routing {
            client: Arc::new(RoutingClient::new(router.clone(), Default::default())),
            credentials: Arc::new(SleepyKeys),
            module_id: "broca".into(),
        });
        let reply = Arc::new(service)
            .spawn_call(routed_request(&["late"]), test_scope())
            .await
            .unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
        let reply: Value = serde_json::from_str(reply.get()).unwrap();

        let sent = usize::from(!refused);
        assert_eq!(cloudflare.received().len(), sent, "{reply}");
        assert_eq!(router.renew_times.lock().unwrap().len(), 1);
        let item = &reply["items"][0];
        if refused {
            assert_eq!(item["error"]["code"], "routing_refused", "{reply}");
            assert_eq!(
                item["error"]["detail"]["routing_code"], "pin_generation_conflict",
                "{reply}"
            );
        } else {
            assert!(item["answers"].is_object(), "{reply}");
        }
        let attempts = router
            .bodies("route.account_observe")
            .into_iter()
            .filter(|body| body["kind"] == "attempt")
            .count();
        assert_eq!(attempts, sent);
        let batch = store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
        if refused {
            assert_eq!(batch.spent_nanos, 0);
        }
        let routing = store.routing(STORE_ROLE, "routed").unwrap().unwrap();
        let journal: Value = serde_json::from_str(&routing.runs).unwrap();
        assert_eq!(journal["runs"][0]["dispatched"], sent, "{journal}");
        assert!(!router.pin_held.load(Ordering::SeqCst));
    }
}
