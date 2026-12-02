use std::time::Duration;

use broca_core::tool_plane::CallYieldLog;
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    CALL_YIELD_DEADLINE_MS,
};
use tokio::time::Instant;

use super::{decode_error_body, ConnError, ConnResult, RouteHandle, SubcConnection};

impl SubcConnection {
    /// Ask on the call's own route, with the same runner identity and scope. Acknowledgement never
    /// replaces the original call's terminal frame; its waiter remains the only result path.
    pub async fn yield_call(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
    ) -> ConnResult<YieldAnswer> {
        self.yield_call_noted(route, call_key, reason, || {}).await
    }

    pub(super) async fn yield_call_noted(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
        dispatched: impl FnOnce() + Send,
    ) -> ConnResult<YieldAnswer> {
        let request = YieldArguments::new(call_key, reason).into_request();
        let body =
            serde_json::to_vec(&request).map_err(|error| ConnError::Protocol(error.to_string()))?;
        let response = self
            .route_request_terminal_noted(
                route,
                body,
                Duration::from_millis(CALL_YIELD_DEADLINE_MS),
                None,
                dispatched,
            )
            .await?
            .map_err(|error| ConnError::Rejected(decode_error_body(&error)))?;
        serde_json::from_slice(&response)
            .map_err(|error| ConnError::Protocol(format!("decode tool.yield answer: {error}")))
    }
}

/// A separate yield request can be enqueued even if its answer is never polled: a live tool's
/// own terminal frame still wins that race. Observe the enqueue without keeping the route alive.
pub(crate) struct YieldReplyLog<'a> {
    call: Option<&'a CallYieldLog>,
    mechanism: &'static str,
    reason: &'static str,
    sent_at: Option<Instant>,
}

impl<'a> YieldReplyLog<'a> {
    pub(crate) fn new(
        call: Option<&'a CallYieldLog>,
        mechanism: &'static str,
        reason: &'static str,
    ) -> Self {
        Self {
            call,
            mechanism,
            reason,
            sent_at: None,
        }
    }

    pub(crate) fn enqueued(&mut self) {
        self.sent_at = Some(Instant::now());
    }

    pub(crate) fn was_enqueued(&self) -> bool {
        self.sent_at.is_some()
    }

    pub(crate) fn finish(&mut self, answer: &Result<YieldAnswer, ConnError>) {
        let outcome = match answer {
            Ok(YieldAnswer::Accepted) => "accepted",
            Ok(YieldAnswer::NotYieldable { .. }) => "not_yieldable",
            Ok(YieldAnswer::UnknownCall) => "unknown_call",
            Ok(_) => "unrecognized_answer",
            Err(ConnError::Transport(text)) if text.starts_with("timed out after ") => "timeout",
            Err(ConnError::Transport(_)) => "transport_error",
            Err(ConnError::Protocol(_)) => "protocol_error",
            Err(error) => error
                .code()
                .filter(|code| {
                    !code.is_empty()
                        && code
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                })
                .unwrap_or("request_error"),
        };
        if self.was_enqueued() {
            self.write(outcome);
        } else {
            self.log_live_not_enqueued();
        }
        self.call = None;
    }

    fn log_live_not_enqueued(&self) {
        if let Some(call) = self
            .call
            .filter(|_| self.mechanism == "live_yield" && self.reason != "runner_restart")
        {
            call.skipped(self.mechanism, self.reason, "yield_not_enqueued");
        }
    }

    fn write(&mut self, outcome: &str) {
        if let Some((sent_at, call)) = self.sent_at.take().zip(self.call) {
            let elapsed_ms = u64::try_from(sent_at.elapsed().as_millis()).unwrap_or(u64::MAX);
            call.answered(self.mechanism, self.reason, outcome, elapsed_ms);
        }
    }
}

impl Drop for YieldReplyLog<'_> {
    fn drop(&mut self) {
        if self.was_enqueued() {
            self.write("answer_unobserved");
        } else {
            self.log_live_not_enqueued();
        }
    }
}
