use super::*;

const RETIRED_BODY: &str = r#"{"error":{"type":"ModelDeprecated","message":"Model muse-spark-1.3-contributor has been deprecated. Use muse-ember-1.1 instead."}}"#;
const NOT_FOUND_BODY: &str = r#"{"error":{"type":"ModelError","message":"Model muse-spark-1.3-contributor not found."}}"#;

/// One Go chat step to the wire model `muse-spark-1.3-contributor`, sent for `target` against a
/// server answering `status` with `body` once: the step's events and its one attempt.
async fn one_refused_step(
    target: ModelHandle,
    status: u16,
    body: &'static str,
) -> (Vec<NormalizedEvent>, ModelAttempt) {
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status,
        headers: vec![("content-type", "application/json")],
        body: body.as_bytes(),
    }])
    .await;
    let mut frozen = crate::families::openai_chat_frozen_config("muse-spark-1.3-contributor");
    frozen.base_url = Some(server.url.clone());
    frozen.opencode_go_session_id = Some("session-id-fixture".into());
    let provider = LiveProvider::new(crate::families::OpenAiChat, frozen, AuthHandle::None);
    let mut opts = CallOptions::new(Vec::new());
    opts.target_model = Some(target);
    let mut rx = provider.start_step(
        StepId(1),
        Arc::new(opts),
        CancellationToken::new(),
        None,
    );
    let mut events = Vec::new();
    while let Some(event) = rx.recv().await {
        events.push(event);
    }
    assert_eq!(server.request_bodies().len(), 1, "a refusal is not re-sent");
    let attempts: Vec<ModelAttempt> = events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                Some(attempt.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(attempts.len(), 1);
    (events, attempts.into_iter().next().unwrap())
}

/// A Go 410 `ModelDeprecated` attaches the retirement to the attempt it refused, naming the
/// model the step was sent for (here an alias of the wire model), never the wire id. The run
/// error, and the attempt as it is recorded, are exactly those of the same refusal sent for
/// another provider's model, which carries no retirement.
#[tokio::test]
async fn a_go_retired_model_refusal_marks_only_its_own_attempt() {
    let (events, attempt) =
        one_refused_step(ModelHandle::new("opencode-go", "muse-spark"), 410, RETIRED_BODY).await;
    let retired = attempt
        .account_observation
        .model_retired
        .clone()
        .expect("the refused attempt carries its retirement");
    assert_eq!(retired.target, ModelHandle::new("opencode-go", "muse-spark"));
    assert_eq!(retired.status, 410);
    assert_eq!(retired.provider_code, "ModelDeprecated");
    assert_eq!(retired.replacement.as_deref(), Some("muse-ember-1.1"));
    assert!(retired.observed_at_ms >= attempt.sent_at_ms.unwrap());
    assert!(retired.observed_at_ms <= attempt.ts_ms);
    let recorded = serde_json::to_string(&attempt).unwrap();
    for absent in ["ModelDeprecated", "muse-ember", "muse-spark\"", "model_retired"] {
        assert!(!recorded.contains(absent), "{absent} in {recorded}");
    }

    let (other_events, other) =
        one_refused_step(ModelHandle::new("openai", "muse-spark"), 410, RETIRED_BODY).await;
    assert_eq!(other.account_observation.model_retired, None);
    assert_eq!(terminal_error(&events), terminal_error(&other_events));
    let mut without = attempt.clone();
    without.account_observation.model_retired = None;
    // Receipt times differ between the two sends; everything else the attempt observed matches.
    without.account_observation.failure_received_at_ms =
        other.account_observation.failure_received_at_ms;
    assert_eq!(*without.account_observation, *other.account_observation);
    assert_eq!(
        (attempt.http_status, attempt.outcome.clone()),
        (other.http_status, other.outcome.clone())
    );
}

/// A Go model-not-found refusal is not a retirement, whatever its status.
#[tokio::test]
async fn a_go_model_not_found_refusal_is_not_a_retirement() {
    for status in [404, 410] {
        let (_, attempt) = one_refused_step(
            ModelHandle::new("opencode-go", "muse-spark-1.3-contributor"),
            status,
            NOT_FOUND_BODY,
        )
        .await;
        assert_eq!(attempt.account_observation.model_retired, None, "{status}");
    }
}
