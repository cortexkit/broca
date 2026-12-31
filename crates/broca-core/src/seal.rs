//! Interrupted run seals and their terminal diagnostics.

/// Why a broca process ends a run it didn't finish: it is stopping while the run runs, or it
/// found, on opening the session, a run that a crashed process left running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealCause {
    Shutdown,
    CrashOrphan,
}

/// The diagnostic a seal records on the end of a run whose model step `step_id` was cut by a
/// restart `cuts` times in a row, which broca no longer sends again (interrupt reason
/// `restart_loop`). Permanent: the same step would meet the same fate.
pub fn restart_loop_error(step_id: u64, cuts: usize) -> broca_protocol::ProviderError {
    broca_protocol::ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message: format!(
            "restarts cut model step {step_id} of this run {cuts} times in a row; broca sends a \
             step cut by a restart again at most twice"
        ),
        provider_code: Some("restart_loop".into()),
        ..crash_orphan_error()
    }
}

/// The diagnostic a crash-orphan seal records on its `RunFinished`. The run's reason stays
/// `Interrupted`: recovery knows the old process left the run unsealed, not how it ended.
pub fn crash_orphan_error() -> broca_protocol::ProviderError {
    broca_protocol::ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        class: broca_protocol::ErrorClass::Transient,
        message: "the previous broca process ended without sealing this run: host crash, kill, \
                  or power loss"
            .into(),
        provider_code: Some("previous_process_ended_unsealed".into()),
        status: None,
        retry_after_secs: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}
