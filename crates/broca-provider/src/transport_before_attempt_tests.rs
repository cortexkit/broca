//! The caller's check before each attempt: what it allows is sent unchanged, and once it says no
//! nothing more leaves, not even a retry that was already waiting its turn.

use super::*;
use broca_core::provider::{BeforeAttempt, StepRuntime};
use std::sync::atomic::AtomicUsize;

type Waits = Arc<Mutex<Vec<Duration>>>;

/// Allows sends until the transport has waited out a retry's backoff.
pub(in crate::transport) struct UntilBackoff {
    pub waits: Waits,
    pub asked: AtomicUsize,
}

pub(in crate::transport) fn held_back() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "message": "this model may no longer be used",
        "provider_code": "example_held_back",
    }))
    .unwrap()
}

#[async_trait::async_trait]
impl BeforeAttempt for UntilBackoff {
    async fn check(&self) -> Result<(), ProviderError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        // An async check may take a turn before it answers.
        tokio::task::yield_now().await;
        if self.waits.lock().unwrap().is_empty() {
            Ok(())
        } else {
            Err(held_back())
        }
    }
}

pub(in crate::transport) fn runtime(check: Option<Arc<dyn BeforeAttempt>>) -> StepRuntime {
    StepRuntime {
        cancel: CancellationToken::new(),
        deadline: None,
        seal: None,
        progress: None,
        first_attempt: 0,
        before_attempt: check,
        attempt_hook: None,
    }
}

/// The call ended with the caller's own error, and only the attempt that was sent is recorded.
pub(in crate::transport) fn assert_held_back(events: &[NormalizedEvent]) {
    let attempts = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                NormalizedEvent::Control(ProviderControl::AttemptFinished { .. })
            )
        })
        .count();
    assert_eq!(attempts, 1, "{events:?}");
    let errors: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used,
            }) => Some((error, *retries_used)),
            _ => None,
        })
        .collect();
    assert_eq!(errors, [(&held_back(), 0)], "no retry was sent");
}

fn script() -> Vec<ScriptResponse> {
    vec![
        ScriptResponse::Http {
            status: 503,
            headers: vec![],
            body: br#"{"error":{"message":"retry"}}"#,
        },
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: concat!(
                r#"data: {"id":"synthetic","choices":[{"index":0,"#,
                r#""delta":{"content":"ok"},"finish_reason":"stop"}]}"#,
                "\n\ndata: [DONE]\n\n",
            )
            .as_bytes(),
        },
    ]
}

async fn http_step(
    check: impl FnOnce(Waits) -> Option<Arc<dyn BeforeAttempt>>,
) -> (Vec<NormalizedEvent>, Vec<Vec<u8>>) {
    let server = ScriptedServer::start(script()).await;
    let mut frozen = openai_chat_frozen_config("test-model");
    frozen.base_url = Some(server.url.clone());
    let mut provider = LiveProvider::new(OpenAiChat, frozen, AuthHandle::None);
    let waits = use_virtual_retry_waits(&mut provider);
    let mut stream = broca_core::Provider::step_with_runtime(
        &provider,
        StepId(1),
        Arc::new(CallOptions::new(vec![])),
        runtime(check(waits)),
    )
    .await;
    let mut events = Vec::new();
    while let Some(event) = stream.recv().await {
        events.push(event);
    }
    (events, server.request_bodies())
}

struct Allowed(AtomicUsize);

#[async_trait::async_trait]
impl BeforeAttempt for Allowed {
    async fn check(&self) -> Result<(), ProviderError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn a_check_that_turns_during_backoff_stops_the_http_retry() {
    let mut check = None;
    let (events, bodies) = http_step(|waits| {
        let until = Arc::new(UntilBackoff {
            waits,
            asked: AtomicUsize::new(0),
        });
        check = Some(Arc::clone(&until));
        Some(until)
    })
    .await;
    assert_eq!(bodies.len(), 1, "the retry was never sent");
    assert_eq!(check.unwrap().asked.load(Ordering::SeqCst), 2);
    assert_held_back(&events);
}

#[tokio::test]
async fn an_allowing_check_is_asked_per_attempt_and_changes_no_byte() {
    let allowed = Arc::new(Allowed(AtomicUsize::new(0)));
    let check = Arc::clone(&allowed);
    let (events, asked) = http_step(|_| Some(check)).await;
    assert_eq!(allowed.0.load(Ordering::SeqCst), 2);
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Control(ProviderControl::Finished {
            retries_used: 1,
            ..
        })
    )));
    let (_, unasked) = http_step(|_| None).await;
    assert_eq!(asked, unasked);
}
