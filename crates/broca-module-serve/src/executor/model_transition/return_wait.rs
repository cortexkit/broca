use super::*;
use broca_module::executor::StoreRunError;
use broca_module_serve::account_routing::RoutingClient;
use broca_protocol::{ErrorClass, PauseReason, RunFinishReason};
use broca_session_loop::{Finished, LoopError, Writer};
use broca_session_store::record::{ModelReturnWait, Pause, Record};

const READ_AGAIN_MS: u64 = 60_000;
const MAX_READ_AGAIN_MS: u64 = 600_000;

pub(in crate::executor) fn pending_return_id(writer: &impl Writer) -> Option<String> {
    let change = writer
        .operations()
        .run
        .as_ref()?
        .pending_model_readmission()?;
    let question = change.validated_question(true).ok()??;
    Some(question.admission.params.admission_id)
}

pub(in crate::executor) async fn release_return(
    routing: &RoutingClient,
    plane: &Arc<broca_subc::SubcToolPlane>,
    req: &RunRequest,
    id: &str,
) {
    let routing = routing.for_session(plane, &req.session, req.scope.as_ref());
    if req.scope.is_none() || matches!(routing, Cow::Owned(_)) {
        routing.release_with_retry(id).await;
    }
}

pub(in crate::executor) async fn wait_for_return(
    writer: &mut impl Writer,
    run_id: &str,
    id: &str,
    error: Option<&RunError>,
    sign_in: bool,
    now: u64,
) -> Result<Finished, StoreRunError> {
    let reason = if sign_in
        || error.is_some_and(|error| error.admission_error_class() == ErrorClass::Auth)
    {
        PauseReason::AuthRequired
    } else {
        PauseReason::AccountLimit
    };
    let wake = match error {
        Some(RunError::AccountSelectionRefused(refused)) => {
            refused.resets_at_ms.filter(|wake| *wake > now).or_else(|| {
                refused
                    .retry_after_s
                    .filter(|secs| *secs > 0)
                    .map(|secs| now.saturating_add(secs.saturating_mul(1000)))
            })
        }
        _ => None,
    };
    let fallback = if wake.is_none() {
        Some(
            writer
                .newest_pause(run_id)
                .await
                .map_err(|error| store_run_error(error.into()))?
                .and_then(|(_, pause)| {
                    let error = pause.error.as_ref()?.parse();
                    let wait = ModelReturnWait::from_pause(&pause, &error)?;
                    (wait.admission_id == id)
                        .then_some(wait.fallback_ms)
                        .flatten()
                })
                .map_or(READ_AGAIN_MS, |ms| {
                    ms.saturating_mul(2).clamp(READ_AGAIN_MS, MAX_READ_AGAIN_MS)
                }),
        )
    } else {
        None
    };
    let wake = wake.unwrap_or_else(|| now.saturating_add(fallback.unwrap_or(READ_AGAIN_MS)));
    let mut detail = json!({
        "provider_code": "model_return_wait",
        "class": "transient",
        "message": if reason == PauseReason::AuthRequired { "The returning model is waiting for sign-in." } else { "The returning model is waiting for an account." },
        "resets_at_ms": wake,
        "admission_id": id,
    });
    if let Some(fallback) = fallback {
        detail["fallback_ms"] = json!(fallback);
    }
    let mut pause = Some(Record::Pause(Pause {
        run_id: run_id.to_owned(),
        reason,
        ts_ms: Some(now),
        error: Some(detail.into()),
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    }));
    let written = writer
        .append_with(
            &mut |_, operations, _| {
                if operations.run.as_ref().is_some_and(|run| {
                    run.run_id == run_id
                        && run.finished.is_none()
                        && run.cancel.is_none()
                        && run.pending_model_readmission().is_some()
                        && run
                            .model_placement()
                            .and_then(|placement| placement.admission_id())
                            == Some(id)
                }) {
                    pause.take().into_iter().collect()
                } else {
                    Vec::new()
                }
            },
            true,
        )
        .await
        .map_err(|error| store_run_error(error.into()))?;
    if written.is_empty() {
        return Err(StoreRunError::Loop(LoopError::Held));
    }
    Ok(Finished {
        reason: RunFinishReason::Interrupted,
        usage: None,
        retries_used: 0,
        paused: Some(reason),
        sign_in: None,
    })
}
