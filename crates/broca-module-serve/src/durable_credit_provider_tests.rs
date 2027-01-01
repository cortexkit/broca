use broca_core::provider::{Provider, StepRuntime};
use broca_protocol::provider::{ModelAttempt, NormalizedEvent, ProviderControl};
use broca_protocol::request::CallOptions;
use broca_protocol::{
    AssistantMessage, AttemptTierObservation, ContentBlock, FinishReason, MessageId, StepId, Usage,
};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A provider that reports whether one measured send used paid credits. HTTP adapters omit it.
pub(super) struct Statement {
    pub value: bool,
    pub sends: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Provider for Statement {
    async fn step(&self, _: StepId, _: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        unreachable!("the store loop supplies an attempt ordinal")
    }

    async fn step_with_runtime(
        &self,
        _: StepId,
        options: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        assert_eq!(self.sends.fetch_add(1, Ordering::SeqCst), 0);
        let body = broca_core::render::canonical_request_bytes(&options);
        let now = super::now_ms();
        let mut attempt: ModelAttempt = serde_json::from_value(serde_json::json!({
            "attempt": runtime.first_attempt,
            "request_body_len": body.len(),
            "request_body_sha256": format!("{:x}", Sha256::digest(&body)),
            "http_status": 200,
            "response_body_len": 0,
            "response_body_sha256": format!("{:x}", Sha256::digest(b"")),
            "outcome": "complete",
            "ts_ms": now,
            "sent_at_ms": now,
        }))
        .unwrap();
        attempt.tier_observation = Some(Box::new(AttemptTierObservation {
            provider_paid_credits: Some(self.value),
            service_tier_used: None,
            speed_used: None,
        }));
        let (tx, rx) = mpsc::channel(3);
        for control in [
            ProviderControl::AttemptFinished { attempt },
            ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("credit-statement-reply".into()),
                    content: vec![ContentBlock::Text {
                        text: "Synthetic answer.".into(),
                    }],
                },
            },
            ProviderControl::Finished {
                usage: Usage {
                    input_tokens: Some(1),
                    output_tokens: Some(1),
                    ..Default::default()
                },
                finish_reason: FinishReason::Stop,
                retries_used: 0,
            },
        ] {
            tx.try_send(NormalizedEvent::Control(control)).unwrap();
        }
        rx
    }

    fn reports_attempt_evidence(&self) -> bool {
        true
    }
}
