//! A completion held for the person's consent, through the model-tool route: the card, the
//! held call and the approved run.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_module::ServeError;
use broca_protocol::SendScope;
use broca_store::grants::{GrantsStore, HeldCall, HeldState, RETENTION_MS};
use broca_subc::{ConsentRecord, ConsentState};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::complete::tests::{completed, metered, route, text_call, FakeSelect, FakeSessions};
use super::complete::Complete;
use super::consent::Consent;
use super::held::{HeldCalls, RETRY_FIRST_MS};
use super::held_images_tests::{principal, stamp, Catalog, Io, Marked, Provider};
use super::LlmTools;
use crate::system_one::{BatchCatalog, Config, ModelPin, SystemOne, LLM_CLASSIFY_STORE_ROLE};

/// A route whose completions are held for the person's consent, with one completion's worth of
/// answer behind it. Its call key is always `k1`.
struct Rig {
    tools: Arc<LlmTools>,
    held: Arc<HeldCalls>,
    consent: Arc<Consent>,
    io: Arc<Io>,
    sessions: Arc<FakeSessions>,
    clock: Arc<AtomicI64>,
}

impl Rig {
    fn new() -> Self {
        let clock = Arc::new(AtomicI64::new(1000));
        let now = clock.clone();
        let system = Arc::new(
            SystemOne::new(
                Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
                "complete-consent",
                Arc::new(Catalog),
                vec![ModelPin::clef(Arc::new(Provider::default()))],
                Config::default(),
                Arc::default(),
            )
            .with_store_role(LLM_CLASSIFY_STORE_ROLE)
            .with_clock(Arc::new(move || now.load(Ordering::SeqCst))),
        );
        let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
        let held = Arc::new(HeldCalls::new(grants.clone(), "process".into()));
        let io = Arc::new(Io::default());
        let now = clock.clone();
        let consent = Arc::new(
            Consent::new(grants, io.clone())
                .with_clock(Arc::new(move || now.load(Ordering::SeqCst))),
        );
        // The test decides the card itself rather than racing a background reader.
        let stop = CancellationToken::new();
        stop.cancel();
        let sessions = FakeSessions::ending(vec![completed("Teal.", Some(1_000), Some(500))]);
        let complete = Arc::new(
            Complete::new(
                Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
                "process",
                FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
                sessions.clone(),
                "broca",
            )
            .with_poll(Duration::from_millis(1)),
        );
        let tools = Arc::new(
            LlmTools::new(
                system,
                // No provider is approved for the person's private content.
                crate::config::LlmToolsConfig {
                    private_content_providers: vec![],
                },
                Arc::new(Marked),
            )
            .with_held(held.clone())
            .with_consent(consent.clone(), stop)
            .with_complete(complete),
        );
        Self {
            tools,
            held,
            consent,
            io,
            sessions,
            clock,
        }
    }

    fn now(&self) -> i64 {
        self.clock.load(Ordering::SeqCst)
    }

    async fn call(&self, arguments: Value, scope: &SendScope) -> Result<Value, Value> {
        let body = json!({"name": "llm_complete", "call_key": "k1", "arguments": arguments});
        self.tools
            .answer(
                &serde_json::to_vec(&body).unwrap(),
                Some(&principal()),
                scope,
            )
            .await
            .map(|answer| serde_json::from_str(answer.get()).unwrap())
            .map_err(|refusal| serde_json::from_slice(&refusal).unwrap())
    }

    /// The held row of the call.
    fn row(&self) -> HeldCall {
        self.held
            .store
            .recovering(self.now())
            .unwrap()
            .into_iter()
            .find(|row| row.call_key == "k1")
            .expect("the completion is held")
    }

    /// Holds the call and answers its card with `choice`.
    async fn held_and_answered(&self, choice: &str) -> HeldCall {
        let reply = self.call(text_call(), &stamp()).await.unwrap();
        assert_eq!(reply["held"]["reason"], "consent");
        let row = self.row();
        assert_eq!(self.stamp_of(&row), Some(stamp()));
        self.answer_card(&row, choice).await;
        row
    }

    fn stamp_of(&self, row: &HeldCall) -> Option<SendScope> {
        self.held.stamp(row).map(SendScope::Stamped)
    }

    async fn answer_card(&self, row: &HeldCall, choice: &str) {
        *self.io.answer.lock().unwrap() = Some(ConsentRecord {
            elicitation_id: "card".into(),
            state: ConsentState::Answered,
            fields: BTreeMap::from([
                ("requester_ref".into(), json!(row.dedup_key)),
                ("answered_choice_id".into(), json!(choice)),
            ]),
        });
        self.consent
            .wait_once(&row.dedup_key, self.now())
            .await
            .unwrap();
    }

    /// The held call once it ended, with `each` run on every look until then.
    async fn settled(&self, row: &HeldCall, each: impl Fn()) -> HeldCall {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                each();
                let current = self
                    .held
                    .store
                    .lookup(&row.batch_id, self.now())
                    .unwrap()
                    .expect("the held call is kept");
                if current.state == HeldState::Final {
                    break current;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the approved completion runs")
    }
}

#[tokio::test]
async fn damaged_decision_store_refuses_completion_before_routing_or_consent() {
    let system = SystemOne::new(
        None,
        "complete-damaged",
        Arc::new(Catalog),
        vec![],
        Config::default(),
        Arc::default(),
    )
    .with_store_role(LLM_CLASSIFY_STORE_ROLE);
    let sessions = FakeSessions::ending(vec![completed("unused", Some(1_000), Some(500))]);
    let complete = system.complete(
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions.clone(),
    );
    let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
    let io = Arc::new(Io::default());
    let tools = Arc::new(
        LlmTools::new(Arc::new(system), Default::default(), Arc::new(Marked))
            .with_complete(Arc::new(complete))
            .with_held(Arc::new(HeldCalls::new(grants.clone(), "process".into())))
            .with_consent(
                Arc::new(Consent::new(grants, io.clone())),
                CancellationToken::new(),
            ),
    );
    let body = json!({"name":"llm_complete", "call_key":"k1", "arguments":text_call()});
    let refused = tools
        .answer(body.to_string().as_bytes(), Some(&principal()), &stamp())
        .await
        .unwrap_err();
    let refused: Value = serde_json::from_slice(&refused).unwrap();
    assert_eq!(refused["code"], "store_damaged");
    assert_eq!(refused["detail"]["class"], "permanent");
    assert_eq!(refused["detail"]["retryable"], false);
    assert_eq!(refused["detail"]["no_spend"], true);
    assert_eq!(io.requests.load(Ordering::SeqCst), 0);
    assert!(sessions.sent().is_empty());
}

/// A completion asked by a run that read the person's private content waits for the person's
/// consent as a classify call does: a consent card is filed and the call held, nothing runs, and
/// a repeat of its key answers as held. Once the person allows it, the completion runs on the
/// route it was held with, under the caller's stamp kept beside the hold, and its answer becomes
/// the held call's result, which a repeat of the key then answers.
#[tokio::test]
async fn a_completion_waits_for_consent_and_runs_once_approved() {
    let rig = Rig::new();
    let call = || async { rig.call(text_call(), &stamp()).await.unwrap() };

    assert_eq!(call().await["held"]["reason"], "consent");
    assert!(
        rig.sessions.sent().is_empty(),
        "nothing runs before the person answers"
    );
    let row = rig.row();
    assert!(
        row.batch_id.starts_with("llm.complete:"),
        "{}",
        row.batch_id
    );
    assert_eq!(row.provider, "anthropic");
    assert_eq!(call().await["held"]["reason"], "consent");
    assert!(rig.sessions.sent().is_empty());

    rig.answer_card(&row, "allow_run").await;
    rig.tools.recover_authorized().unwrap();
    let settled = rig.settled(&row, || {}).await;
    let result = settled.final_result.expect("a result");
    assert!(!result.is_error);
    assert!(result.body.contains("Teal."), "{}", result.body);
    let sent = rig.sessions.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].request.scope,
        stamp(),
        "charged to the caller's run"
    );
    assert_eq!(
        sent[0].request.principal,
        Some(principal()),
        "sent as the caller, whom alone the run's scope lets in"
    );
    assert_eq!(sent[0].request.model.provider_module_id, "anthropic");
    assert_eq!(call().await["text"], "Teal.");
    assert_eq!(rig.sessions.sent().len(), 1);
}

/// An approved completion whose first attempt could not start a run then is tried again under the
/// caller's stamp, so the run that does start is charged to the caller's run. The stamp goes with
/// the call.
#[tokio::test]
async fn a_retried_approved_completion_keeps_its_callers_stamp() {
    let rig = Rig::new();
    let row = rig.held_and_answered("allow_run").await;
    rig.sessions
        .refuse_next(ServeError::Transient("not now".into()));
    rig.tools.recover_authorized().unwrap();
    // Each look moves the clock past the next retry, which the held-call timer then dispatches.
    let settled = rig
        .settled(&row, || {
            rig.clock.fetch_add(RETRY_FIRST_MS, Ordering::SeqCst);
            rig.held.expire_due(rig.now()).unwrap();
        })
        .await;
    assert!(!settled.final_result.expect("a result").is_error);
    let sent = rig.sessions.sent();
    assert_eq!(sent.len(), 1, "one run is charged");
    assert_eq!(
        sent[0].request.scope,
        stamp(),
        "charged to the caller's run"
    );
    assert_eq!(rig.stamp_of(&row), None);
}

/// A held completion that never runs leaves no stamp behind: not when the person denies it, not
/// when nobody answers in time, and not when an approved one is deleted at the end of its
/// retention.
#[tokio::test]
async fn a_held_completion_that_ends_unrun_drops_its_stamp() {
    let denied = Rig::new();
    let row = denied.held_and_answered("deny").await;
    assert_eq!(denied.stamp_of(&row), None, "denied");

    let unanswered = Rig::new();
    unanswered.call(text_call(), &stamp()).await.unwrap();
    let row = unanswered.row();
    assert_eq!(unanswered.stamp_of(&row), Some(stamp()));
    unanswered.held.expire_due(row.deadline_at_ms).unwrap();
    assert_eq!(unanswered.stamp_of(&row), None, "past its deadline");

    let swept = Rig::new();
    let row = swept.held_and_answered("allow_run").await;
    assert_eq!(swept.stamp_of(&row), Some(stamp()), "allowed, not yet run");
    swept
        .held
        .expire_due(row.admitted_at_ms + RETENTION_MS)
        .unwrap();
    assert_eq!(swept.stamp_of(&row), None, "past its retention");
}

/// The end of an earlier call under a key leaves the stamp of the call held there now.
#[tokio::test]
async fn a_stamp_goes_only_with_its_own_call() {
    let rig = Rig::new();
    rig.call(text_call(), &stamp()).await.unwrap();
    let first = rig.row();
    let expired = first.admitted_at_ms + RETENTION_MS;
    rig.clock.store(expired, Ordering::SeqCst);
    rig.call(text_call(), &stamp()).await.unwrap();
    let second = rig.row();
    assert_eq!(second.admitted_at_ms, expired);
    assert_eq!(rig.stamp_of(&second), Some(stamp()));
    assert_eq!(rig.stamp_of(&first), None);
}

/// A repeat of a held call's key with other arguments, or from another run of the same scope, is
/// refused as a reused key, spending nothing: while the call waits for the person, once they
/// allowed it, and after it ended. A true repeat keeps getting the held call's answer.
#[tokio::test]
async fn a_held_key_is_not_reused_for_another_call() {
    let rig = Rig::new();
    let mut other_prompt = text_call();
    other_prompt["prompt"] = json!("Name a fruit.");
    let mut other_run = stamp();
    let SendScope::Stamped(bind) = &mut other_run else {
        panic!("the test caller is stamped");
    };
    bind.scope.run_id = Some("another-run".into());
    let refuses_others = |when: &'static str| {
        let (rig, other_prompt, other_run) = (&rig, other_prompt.clone(), other_run.clone());
        async move {
            for (arguments, scope) in [(other_prompt, stamp()), (text_call(), other_run)] {
                let refused = rig.call(arguments, &scope).await.unwrap_err();
                assert_eq!(refused["code"], "invalid_params", "{when}: {refused}");
                assert_eq!(refused["detail"]["field"], "call_key", "{when}: {refused}");
                assert_eq!(refused["detail"]["no_spend"], true, "{when}: {refused}");
            }
        }
    };
    let repeat = || async { rig.call(text_call(), &stamp()).await.unwrap() };

    assert_eq!(repeat().await["held"]["reason"], "consent");
    let row = rig.row();
    refuses_others("while it waits").await;
    assert_eq!(repeat().await["held"]["reason"], "consent");

    rig.answer_card(&row, "allow_run").await;
    assert_eq!(rig.row().state, HeldState::Authorized);
    refuses_others("once allowed").await;
    assert_eq!(repeat().await["held"]["reason"], "consent");

    rig.tools.recover_authorized().unwrap();
    rig.settled(&row, || {}).await;
    refuses_others("after it ended").await;
    assert_eq!(repeat().await["text"], "Teal.");
    assert_eq!(rig.sessions.sent().len(), 1, "one call ran");
}

/// A catalog that names one chat model, keyed as Model Catalog keys its rows:
/// `<provider>/<model>`, never with a variant.
struct ChatCatalog;

impl BatchCatalog for ChatCatalog {
    fn row(&self, catalog_id: &str) -> Option<broca_catalog::ModelBatchRow> {
        (catalog_id == "anthropic/claude-sonnet").then(|| broca_catalog::ModelBatchRow {
            model_name: Some("Claude Sonnet 4".into()),
            provider_name: Some("Anthropic".into()),
            kind: Some("chat".into()),
            context_tokens: Some(200_000),
            attachment: true,
            input_rate_nanos: Some(3_000_000_000),
            output_rate_nanos: Some(15_000_000_000),
        })
    }
}

/// One `llm_complete` call from a scope that read the person's private content, routed to
/// `provider/model` with `variant`: the caller's answer, every consent card filed and the
/// held rows.
async fn hold_routed_completion(
    provider: &str,
    model: &str,
    variant: Option<&str>,
) -> (Value, Vec<Value>, Vec<HeldCall>) {
    let system = Arc::new(
        SystemOne::new(
            Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
            "complete-consent-names",
            Arc::new(ChatCatalog),
            vec![ModelPin::clef(Arc::new(Provider::default()))],
            Config::default(),
            Arc::default(),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_clock(Arc::new(|| 1000)),
    );
    let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
    let held = Arc::new(HeldCalls::new(grants.clone(), "process".into()));
    let io = Arc::new(Io::default());
    let consent = Arc::new(Consent::new(grants, io.clone()).with_clock(Arc::new(|| 1000)));
    let stop = CancellationToken::new();
    stop.cancel();
    let mut answer = route(provider, model, Some(metered()));
    answer.runner.model.variant = variant.map(str::to_owned);
    let complete = Arc::new(Complete::new(
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        "process",
        FakeSelect::answering(Ok(answer)),
        FakeSessions::ending(vec![]),
        "broca",
    ));
    let tools = Arc::new(
        LlmTools::new(
            system,
            crate::config::LlmToolsConfig {
                private_content_providers: vec![],
            },
            Arc::new(Marked),
        )
        .with_held(held.clone())
        .with_consent(consent, stop)
        .with_complete(complete),
    );
    let body = json!({"name": "llm_complete", "call_key": "k1", "arguments": text_call()});
    let reply = match tools
        .answer(
            &serde_json::to_vec(&body).unwrap(),
            Some(&principal()),
            &stamp(),
        )
        .await
    {
        Ok(reply) => serde_json::from_str::<Value>(reply.get()).unwrap(),
        Err(refusal) => serde_json::from_slice::<Value>(&refusal).unwrap(),
    };
    let cards = io.cards.lock().unwrap().clone();
    (reply, cards, held.store.recovering(1000).unwrap())
}

/// A completion routing sent to a chat model is held behind a consent card that names the
/// model as Model Catalog does, whether or not the route carries a variant: the catalog keys
/// rows by model, so a variant does not hide the names. The held row keeps the route with its
/// variant, which an approved run is sent on.
#[tokio::test]
async fn a_routed_completion_card_names_its_model_from_the_catalog() {
    for (variant, held_model) in [
        (None, "anthropic/claude-sonnet"),
        (Some("high"), "anthropic/claude-sonnet:high"),
    ] {
        let (reply, cards, rows) =
            hold_routed_completion("anthropic", "claude-sonnet", variant).await;
        assert_eq!(reply["held"]["reason"], "consent", "{variant:?}: {reply}");
        let [card] = cards.as_slice() else {
            panic!("{variant:?}: one card is filed, got {cards:?}");
        };
        assert_eq!(card["target"]["label"], "Anthropic", "{variant:?}");
        let prompt = card["prompt"].as_str().unwrap();
        assert!(
            prompt.contains("with Anthropic (Claude Sonnet 4)"),
            "{variant:?}: {prompt}"
        );
        let row = rows
            .iter()
            .find(|row| row.call_key == "k1")
            .expect("the completion is held");
        assert_eq!(row.model, held_model);
    }
}

/// A routed model the catalog has no display names for is still refused, unsent, rather than
/// shown to the person by its identifier.
#[tokio::test]
async fn a_routed_completion_the_catalog_cannot_name_is_refused() {
    let (reply, cards, rows) = hold_routed_completion("anthropic", "unlisted", Some("high")).await;
    assert_eq!(reply["detail"]["consent"], "consent_unavailable", "{reply}");
    assert!(cards.is_empty(), "no card is filed: {cards:?}");
    assert!(rows.is_empty(), "nothing is held: {rows:?}");
}
