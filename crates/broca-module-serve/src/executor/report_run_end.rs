use super::*;

impl LiveLoopExecutor {
    /// Reports a terminal refusal and finish to Routing, and rejection of the
    /// admitted credential to the vault. Reads `terminal_error` only if a
    /// report needs it; `durable_head` supplies the terminal's sequence.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn report_run_end<F>(
        &self,
        summary: &Result<RunSummary, RunError>,
        account_reporter: Option<&broca_module_serve::account_routing::RunReporter>,
        report_selection: Option<broca_core::AuthSelection>,
        used_credential: Option<(broca_core::AuthSelection, u64)>,
        in_run_refresh: Option<&InRunRefresh>,
        terminal_error: impl Fn() -> F,
        durable_head: &std::sync::atomic::AtomicU64,
        session: &BindIdentity,
    ) where
        F: std::future::Future<Output = Option<ProviderError>>,
    {
        // The loop made its pause or finish durable and nothing has been appended since:
        // the durable head names that terminal, including a rejected key's auth pause.
        let routed_error = if let Some(reporter) = account_reporter {
            report_routed_terminal_error(
                reporter,
                report_selection.as_ref(),
                summary,
                terminal_error(),
                durable_head.load(Ordering::Acquire),
            )
            .await
        } else {
            None
        };
        if let (Some(reporter), Ok(finished)) = (&account_reporter, summary) {
            if finished.paused.is_none() {
                reporter.finish(durable_head.load(Ordering::Acquire), finished.reason);
            }
        }

        // Report a WIRE auth rejection to the vault so it invalidates a stale token
        // (marks it needs_reauth) instead of serving it again next run. This fires only
        // when the provider REJECTED a token we got from the vault — i.e. the vault
        // thought the credential was fresh but the provider returned 401 mid-run (the run
        // then paused AuthRequired, recording the status). Fire-and-forget; a 5xx/429 is a
        // provider hiccup rather than a dead credential — see `terminal_wire_auth_status`.
        //
        // HTTP 403 currently classifies Permanent (an entitlement refusal, not a stale token),
        // so the Auth check in `wire_auth_status` rejects it before matching the status. Keep
        // the 403 arm for providers that may classify it as Auth when a token actually expired.
        if let (Some(vault), Some((used_selection, admitted_version))) =
            (self.vault.as_ref(), used_credential)
        {
            if let Some(status) = post_run_wire_auth_status(
                summary,
                terminal_wire_auth_status(terminal_error()),
                routed_error.as_ref(),
            )
            .await
            {
                self.provider_client
                    .chatgpt_connections()
                    .retire_session(session);
                report_rejection_after_run(
                    vault,
                    &used_selection,
                    admitted_version,
                    in_run_refresh,
                    status,
                )
                .await;
            }
        }
    }
}
