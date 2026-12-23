//! Management request timing wrapper and its `requests` target log line.

use super::*;

fn is_slow_request(phase: &str, elapsed_us: u64) -> bool {
    // The close phase measures the stream's lifetime, not request latency.
    matches!(phase, "open" | "reply") && elapsed_us > 2_000_000
}

pub(super) async fn log_served_request<F: std::future::Future>(
    operation: &str,
    session: &BrocaBindIdentity,
    caller_module_id: Option<&str>,
    phase: &str,
    future: F,
) -> F::Output {
    let started = tokio::time::Instant::now();
    broca_module::store_reads::media_timing::with_media_timing(
        operation == cortexkit_role_llm_runner::ops::SESSION_MEDIA_READ,
        REQUEST_OUTCOME.scope(std::cell::RefCell::new(None), async {
            let (output, actor_opened) =
                broca_module::registry::with_request_actor_opened(catch_panic(future)).await;
            if output.is_err() && !terminal_handed_off() {
                // reply_on_panic sends the wire code "transient" when no reply was claimed.
                record_request_outcome("transient");
            }
            let elapsed_us = started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
            // Compute the session-address hash only when a line will be emitted; log the hash rather than the raw session path or request body.
            if is_slow_request(phase, elapsed_us)
                || tracing::enabled!(target: "requests", tracing::Level::DEBUG)
            {
                REQUEST_OUTCOME.with(|outcome| {
                    emit_request_log(
                        operation,
                        &broca_core::session_addr(session),
                        caller_module_id,
                        outcome.borrow().as_deref().unwrap_or("ok"),
                        phase,
                        actor_opened,
                        elapsed_us,
                    );
                });
            }
            output.unwrap_or_else(|()| std::panic::resume_unwind(Box::new(())))
        }),
    )
    .await
}

pub(super) fn emit_request_log(
    operation: &str,
    session: &str,
    caller_module_id: Option<&str>,
    outcome: &str,
    phase: &str,
    actor_opened: bool,
    elapsed_us: u64,
) {
    let elapsed_ms = elapsed_us / 1000;
    let media = broca_module::store_reads::media_timing::current();
    if is_slow_request(phase, elapsed_us) {
        tracing::warn!(
                target: "requests", operation, session, caller_module_id, outcome, phase,
                actor_opened, elapsed_us, elapsed_ms,
                media_wait_us = media.map(|t| t.wait_us),
                media_authorize_us = media.map(|t| t.authorize_us),
                media_migration_us = media.map(|t| t.migration_us),
                media_expiry_us = media.map(|t| t.expiry_us),
                media_view_us = media.map(|t| t.view_us),
                media_actor_us = media.map(|t| t.actor_us),
                media_lookup_us = media.map(|t| t.lookup_us),
                media_index = media.and_then(|t| t.index.map(|i| i.as_str())),
                media_object_io_us = media.map(|t| t.object_io_us),
                media_object_verify_us = media.map(|t| t.object_verify_us),
                media_reply_us = media.map(|t| t.reply_us),
            "served management request"
        );
    } else {
        tracing::debug!(
                target: "requests", operation, session, caller_module_id, outcome, phase,
                actor_opened, elapsed_us, elapsed_ms,
                media_wait_us = media.map(|t| t.wait_us),
                media_authorize_us = media.map(|t| t.authorize_us),
                media_migration_us = media.map(|t| t.migration_us),
                media_expiry_us = media.map(|t| t.expiry_us),
                media_view_us = media.map(|t| t.view_us),
                media_actor_us = media.map(|t| t.actor_us),
                media_lookup_us = media.map(|t| t.lookup_us),
                media_index = media.and_then(|t| t.index.map(|i| i.as_str())),
                media_object_io_us = media.map(|t| t.object_io_us),
                media_object_verify_us = media.map(|t| t.object_verify_us),
                media_reply_us = media.map(|t| t.reply_us),
            "served management request"
        );
    }
}
