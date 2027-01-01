use super::{AttemptOutcome, ContentProgress, ModelAttempt};

/// Identifies the provider that proved an empty prepaid balance, without keeping its reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyBalanceProof {
    Anthropic,
    OpenAi,
    DeepSeek,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrepaidRejection {
    proof: EmptyBalanceProof,
    observed_at_ms: u64,
    status: u16,
}

impl PrepaidRejection {
    pub fn proof(self) -> EmptyBalanceProof {
        self.proof
    }

    pub fn observed_at_ms(self) -> u64 {
        self.observed_at_ms
    }

    pub fn status(self) -> u16 {
        self.status
    }
}

impl ModelAttempt {
    /// A live HTTP rejection received before the provider returned any work. The typed proof
    /// and its receipt time are deliberately absent from deserialized attempts.
    pub fn prepaid_rejection(&self) -> Option<PrepaidRejection> {
        let observation = &self.account_observation;
        let proof = observation.empty_balance_proof?;
        let observed_at_ms = observation.failure_received_at_ms?;
        let status = self.http_status?;
        self.sent_at_ms?;
        if self.transport.as_deref() != Some("https")
            || self.outcome != AttemptOutcome::HttpError
            || self.websocket_request.is_some()
            || self.websocket_close_code.is_some()
            || self.response_body_cap.is_some()
            || *self.content_progress != ContentProgress::default()
            || self.stopped_usage.is_some()
            || self.input_transformations.is_some()
            || self.tier_observation.is_some()
            || observation.limit.is_some()
            || observation.model_retired.is_some()
            || !matches!(
                (proof, status),
                (EmptyBalanceProof::Anthropic, 400)
                    | (EmptyBalanceProof::OpenAi, 429)
                    | (EmptyBalanceProof::DeepSeek, 402)
            )
        {
            return None;
        }
        Some(PrepaidRejection {
            proof,
            observed_at_ms,
            status,
        })
    }
}
