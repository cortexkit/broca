use super::*;

#[cfg(test)]
mod tests;

pub(super) fn payment_error(error: &ItemError) -> bool {
    error.code == errors::ACCOUNT_NOT_ENTITLED
}

pub(super) fn proof_matches(proof: CredentialRefusalProof, error: &ItemError, model: &str) -> bool {
    payment_error(error)
        && match proof {
            CredentialRefusalProof::OpenAiPrepaidCredit => model == OPENAI_DECISIONS,
            CredentialRefusalProof::WorkersAiEntitlement => matches!(model, CLEF | CLEF_FLASH),
        }
}

pub(super) fn attempt_observation(
    run: &mut Run,
    model: &str,
    reply: &ProviderReply,
    error: Option<&ItemError>,
    attempt: usize,
    received_at_ms: i64,
) -> (Option<Value>, Option<CredentialRefusalProof>) {
    if matches!(
        reply,
        ProviderReply::Credential(_) | ProviderReply::CredentialUnavailable(_)
    ) {
        return (None, None);
    }
    let retry_after = match reply {
        ProviderReply::Status { retry_after_ms, .. }
        | ProviderReply::WorkersAiError { retry_after_ms, .. } => *retry_after_ms,
        ProviderReply::ClassifiedError { error, .. } => error.retry_after_ms,
        _ => None,
    };
    let reset = || retry_after.map(|delay| (received_at_ms.max(0) as u64).saturating_add(delay));
    let event_id = format!("{}:{}:{attempt}", run.id, run.dispatched);
    let mut observation = json!({"event_id":event_id,"kind":"attempt","admission_id":run.observation_admission(),"run_id":run.id,"observed_at_ms":received_at_ms,"upstream_origin":"upstream"});
    let mut proof = None;
    if let Some(error) = error {
        if payment_error(error) {
            // This observation is immutable once queued. Only the error that will become
            // the run's error can change the credential or its reset.
            if run.error_wins(error) {
                proof = payment_proof(reply, model, run, error);
                run.reset_at_ms = proof.and_then(|_| reset());
            }
        } else if account_error(error) {
            run.reset_at_ms = reset();
        }
        if error.code == errors::ACCOUNT_LIMIT_EXHAUSTED {
            observation["kind"] = json!("account_limit_exhausted");
            if let Some(reset) = run.reset_at_ms {
                observation["resets_at_ms"] = json!(reset);
                observation["resets_at_source"] = json!("retry_after");
            }
        }
        if (proof.is_some() || (error.code == errors::AUTH_FAILED && attempt > 1))
            && run.choice.describe.serves("observe_credential_refused")
        {
            observation["kind"] = json!("credential_refused");
            observation["credential_id"] = json!(
                run.choice
                    .account
                    .as_ref()
                    .expect("admitted")
                    .account
                    .credential_id
            );
            if proof == Some(CredentialRefusalProof::OpenAiPrepaidCredit) {
                observation["provider_code"] = json!(broca_protocol::error::BILLING_EXHAUSTED);
            }
        }
        if matches!(
            reply,
            ProviderReply::Transport(_) | ProviderReply::Unconnected(_)
        ) {
            observation["terminal_reason"] = json!("transport_failure");
        }
    }
    (Some(observation), proof)
}

fn payment_proof(
    reply: &ProviderReply,
    model: &str,
    run: &Run,
    error: &ItemError,
) -> Option<CredentialRefusalProof> {
    if model != run.choice.model {
        return None;
    }
    let proof = match reply {
        ProviderReply::ClassifiedError {
            credential_refusal_proof: Some(proof @ CredentialRefusalProof::OpenAiPrepaidCredit),
            ..
        }
        | ProviderReply::WorkersAiError {
            credential_refusal_proof: Some(proof @ CredentialRefusalProof::WorkersAiEntitlement),
            ..
        } => *proof,
        _ => return None,
    };
    proof_matches(proof, error, &run.choice.model).then_some(proof)
}
