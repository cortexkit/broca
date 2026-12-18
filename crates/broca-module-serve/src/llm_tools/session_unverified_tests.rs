use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use broca_store::{grants::GrantsStore, SystemOneStore};
use broca_subc::{FlowPolicy, FlowProvidersError, PrivateContent, PrivateContentError, SourceKind};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::complete::{
    tests::{completed, metered, route, text_call, FakeSelect, FakeSessions},
    Complete,
};
use super::consent::Consent;
use super::held::HeldCalls;
use super::held_images_tests::{principal, stamp, Catalog, Io, Provider, Source};
use super::{Asks, LlmTools};
use crate::config::LlmToolsConfig;
use crate::system_one::{Config, ModelPin, SystemOne, CLEF, LLM_CLASSIFY_STORE_ROLE};

pub(crate) enum Check {
    Admission,
    Refresh,
    UnavailableRefresh,
}

pub(crate) struct Queries(Mutex<VecDeque<Result<PrivateContent, PrivateContentError>>>);

impl Queries {
    pub(crate) fn new(check: &Check) -> Arc<Self> {
        let mut replies = VecDeque::new();
        if matches!(check, Check::Refresh | Check::UnavailableRefresh) {
            replies.push_back(Ok(PrivateContent {
                marked: true,
                sources: vec![SourceKind::PersonBrowser],
            }));
        }
        replies.push_back(Err(match check {
            Check::Admission | Check::Refresh => PrivateContentError::SessionUnverified {
                detail: Some(json!({})),
            },
            Check::UnavailableRefresh => PrivateContentError::Refused {
                code: "unavailable".into(),
                message: "request refused".into(),
                detail: Some(json!({"retry":true})),
            },
        }));
        Arc::new(Self(Mutex::new(replies)))
    }

    pub(crate) fn assert_finished(&self) {
        assert!(self.0.lock().unwrap().is_empty(), "the check was not asked");
    }
}

#[async_trait::async_trait]
impl Asks for Queries {
    async fn marked(
        &self,
        scope: &broca_subc::StampedScope,
    ) -> Result<PrivateContent, PrivateContentError> {
        let owner = |scope_ref: &str| {
            subc_protocol::scope::ScopeParent::new(
                subc_protocol::Principal::Reserved {
                    module_id: "owner".into(),
                },
                scope_ref,
                1,
            )
        };
        assert_eq!(scope.scope(), &owner("run"));
        assert_eq!(scope.parent(), Some(&owner("original-parent")));
        self.0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected private-content query")
    }

    async fn flow_providers(&self, _: &str) -> Result<FlowPolicy, FlowProvidersError> {
        panic!("a run must not check a flow policy")
    }
}

pub(crate) fn assert_retry(body: &[u8], tools: &LlmTools, io: &Io, check: &Check) {
    let refusal: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(refusal["code"], "provider_error", "{refusal}");
    assert_eq!(refusal["detail"]["class"], "transient", "{refusal}");
    assert_eq!(refusal["detail"]["no_spend"], true, "{refusal}");
    assert!(refusal["message"]
        .as_str()
        .unwrap()
        .contains("same call_key"));
    assert_eq!(io.requests.load(Ordering::SeqCst), 0);
    let health = tools.consent_health();
    assert_eq!(health["verdicts"]["unreachable"], 0);
    assert_eq!(
        health["verdicts"]["session_unverified"],
        u64::from(matches!(check, Check::Admission))
    );
    assert_eq!(health["marked_outcomes"]["refused_session_unverified"], 1);
    assert_eq!(health["marked_outcomes"]["card_filed"], 0);
}

async fn run_scoped_call(check: Check, completion: bool) {
    let queries = Queries::new(&check);
    let provider = Arc::new(Provider::default());
    let system = Arc::new(
        SystemOne::new(
            Arc::new(SystemOneStore::open_in_memory().unwrap()),
            "private-content-test",
            Arc::new(Catalog),
            vec![ModelPin::clef(provider.clone())],
            Config::default(),
            Arc::default(),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_image_resolver(Arc::new(Source {
            present: true.into(),
            calls: 0.into(),
            scopes: Mutex::default(),
        })),
    );
    let sessions = FakeSessions::ending(vec![completed("Answer", Some(10), Some(5))]);
    let complete = Arc::new(Complete::new(
        Arc::new(SystemOneStore::open_in_memory().unwrap()),
        "process",
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions.clone(),
        "broca",
    ));
    let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
    let io = Arc::new(Io::default());
    let stop = CancellationToken::new();
    stop.cancel();
    let tools = Arc::new(
        LlmTools::new(
            system,
            LlmToolsConfig {
                private_content_providers: vec![],
            },
            queries.clone(),
        )
        .with_held(Arc::new(HeldCalls::new(grants.clone(), "process".into())))
        .with_consent(Arc::new(Consent::new(grants, io.clone())), stop)
        .with_complete(complete),
    );
    let body = if completion {
        json!({"name":"llm_complete", "call_key":"test-key", "arguments":text_call()})
    } else {
        json!({"name":"llm_classify", "call_key":"test-key", "arguments":{
            "model":CLEF,"questions":{"q":{"type":"noul","instructions":"Is it urgent?"}},
            "item":{"state":"private screenshot","images":[{"handle":"ih0123456789abcdef0123456789abcdef"}]},"max_cost_usd":1
        }})
    };
    let result = tools
        .answer(
            &serde_json::to_vec(&body).unwrap(),
            Some(&principal()),
            &stamp(),
        )
        .await;
    queries.assert_finished();
    assert_eq!(provider.call_count(), 0, "nothing reaches the classifier");
    assert!(
        sessions.sent().is_empty(),
        "the completion run was not started"
    );
    if matches!(check, Check::UnavailableRefresh) {
        let held: Value = serde_json::from_str(result.unwrap().get()).unwrap();
        assert_eq!(held["held"]["reason"], "consent");
        assert_eq!(io.requests.load(Ordering::SeqCst), 1);
    } else {
        let refusal = result.expect_err("an unverifiable session must not hold or start the call");
        assert_retry(&refusal, &tools, &io, &check);
    }
}

#[tokio::test]
async fn llm_classify_retries_an_unverified_run_without_a_card() {
    run_scoped_call(Check::Refresh, false).await;
    run_scoped_call(Check::Admission, false).await;
}

#[tokio::test]
async fn llm_complete_retries_an_unverified_run_without_starting_a_session() {
    run_scoped_call(Check::Admission, true).await;
    run_scoped_call(Check::Refresh, true).await;
}

#[tokio::test]
async fn unavailable_at_card_refresh_still_holds_the_run_scoped_call() {
    run_scoped_call(Check::UnavailableRefresh, false).await;
}
