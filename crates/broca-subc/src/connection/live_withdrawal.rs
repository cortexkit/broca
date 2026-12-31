use super::*;
use broca_core::tool_plane::LiveWithdrawalReport;
use cortexkit_role_tool_provider::withdraw::refuses_the_reason;

const ENQUEUE_BUDGET: Duration = Duration::from_millis(50);
const REPLY_BUDGET: Duration = Duration::from_secs(5);

impl SubcConnection {
    /// Use the original route so the withdrawal carries the same caller and scope, and shares
    /// the writer queue with the original call's CANCEL. Only enqueue is on the Stop path.
    pub(super) async fn withdraw_before_cut(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
        report: Option<LiveWithdrawalReport>,
    ) {
        let queued = time::timeout(
            ENQUEUE_BUDGET,
            self.enqueue_live_withdrawal(route, call_key, reason),
        )
        .await;
        let retry = self.clone();
        let route = *route;
        let call_key = call_key.to_owned();
        let federated = report.as_ref().is_some_and(|report| report.federated);
        tokio::spawn(async move {
            let answer = match queued {
                Ok(Ok((runtime, _registration, mut rx))) => {
                    let frame = retry
                        .await_terminal_deadline(&runtime, &mut rx, REPLY_BUDGET)
                        .await;
                    retry
                        .finish_live_withdrawal(&route, &call_key, federated, frame)
                        .await
                }
                _ => None,
            };
            if let Some(report) = report {
                report
                    .lifecycle
                    .live_withdrawal_finished(&report.module, &call_key, answer)
                    .await;
            }
        });
    }

    async fn enqueue_live_withdrawal(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
    ) -> ConnResult<(
        Arc<ConnectionRuntime>,
        PendingRegistration,
        mpsc::UnboundedReceiver<Frame>,
    )> {
        let corr = self.next_corr();
        let (runtime, registration, rx) =
            self.register_route(route, (route.channel, route.epoch, corr))?;
        let body = crate::late_results::withdraw_body(call_key, Some(reason));
        let frame = Frame::build(
            FrameType::Request,
            data_flags(),
            route.channel,
            route.epoch,
            corr,
            body,
        )
        .map_err(|error| ConnError::Transport(error.to_string()))?;
        self.send(&runtime, frame).await?;
        Ok((runtime, registration, rx))
    }

    async fn finish_live_withdrawal(
        &self,
        route: &RouteHandle,
        call_key: &str,
        federated: bool,
        frame: ConnResult<Frame>,
    ) -> Option<serde_json::Value> {
        let frame = frame.ok()?;
        match frame.header.ty {
            FrameType::Response => final_withdrawal(Ok(frame.body), federated),
            FrameType::Error => {
                let refused_reason =
                    serde_json::from_slice::<subc_protocol::ErrorBody>(&frame.body)
                        .is_ok_and(|error| refuses_the_reason(&error));
                if refused_reason {
                    let body = crate::late_results::withdraw_body(call_key, None);
                    let answer = time::timeout(
                        REPLY_BUDGET,
                        self.route_request_terminal_with_deadline(route, body, REPLY_BUDGET),
                    )
                    .await
                    .ok()?
                    .ok()?;
                    final_withdrawal(answer, federated)
                } else {
                    final_withdrawal(Err(frame.body), federated)
                }
            }
            _ => None,
        }
    }
}

fn final_withdrawal(reply: Result<Vec<u8>, Vec<u8>>, federated: bool) -> Option<serde_json::Value> {
    match reply {
        Ok(bytes) => Some(
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| serde_json::json!({"unreadable_body": bytes})),
        ),
        Err(bytes) => {
            let error: subc_protocol::ErrorBody = serde_json::from_slice(&bytes).ok()?;
            if crate::connection::refused_before_delivery(&error.code)
                || crate::late_results::withdrawal_refusal(federated, error).retries()
            {
                return None;
            }
            serde_json::from_slice(&bytes).ok()
        }
    }
}
