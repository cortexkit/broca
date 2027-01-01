//! A paused turn can stop at any point in discovery, dispatch or the reply wait.

use super::*;

impl Client {
    pub(super) async fn direct_recheck(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: RecheckRequest,
        guard: RecheckGuard<'_>,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        // A polled client future does not prove that the spending service got a verdict
        // request. Stop must also cancel discovery and a blocked route open.
        let prepare = async {
            let owner = self.owner_for(guard.confirm_removal).await?;
            if let RecheckRequest::Unpriced(ask) = &request {
                if !owner.takes_unpriced(ask.hold_id.is_some()) {
                    return Ok(None);
                }
            }
            let about = self.attribute(session, scope, deadline).await;
            let body = match request {
                RecheckRequest::Priced(mut ask) => {
                    apply_completion_card_policy(session, &mut ask.card);
                    ask.agent_id = about.agent_id;
                    ask.project_id = about.project_id;
                    encode_call(wire::VERDICT, ask)
                }
                RecheckRequest::Unpriced(mut ask) => {
                    apply_completion_card_policy(session, &mut ask.card);
                    ask.agent_id = about.agent_id;
                    ask.project_id = about.project_id;
                    encode_call(wire::VERDICT, ask)
                }
            }
            .map_err(unavailable)?;
            let route = self.route(&owner.module).await?;
            let unused = owner.releases_unused && guard.dispatch == ModelDispatch::NothingSent;
            Ok(Some((route, body, self.model_ticket(&owner)?, unused)))
        };
        let (route, body, ticket, unused) = tokio::select! {
            biased;
            () = guard.cancel.cancelled() => return Some(BudgetReply::Unavailable),
            () = tokio::time::sleep_until(deadline) => return Some(timed_out(self)),
            result = prepare => match result {
                Ok(prepared) => prepared?,
                Err(error) => return Some(verdict_reply(Err(error), Question::Paused, &OUTAGE)),
            },
        };
        if Instant::now() >= deadline {
            return Some(timed_out(self));
        }
        let conn = Arc::clone(&self.conn);
        let (sent, mut enqueued) = tokio::sync::oneshot::channel();
        let mut reply = Box::pin(async move {
            let response = conn
                .route_request_terminal_observed(&route, body, || {
                    let _ = sent.send(());
                })
                .await
                .map_err(unavailable)?;
            match response {
                Ok(bytes) => Ok(bytes),
                Err(bytes) => Err(unavailable(
                    serde_json::from_slice::<subc_protocol::ErrorBody>(&bytes)
                        .map(|error| error.code)
                        .unwrap_or_else(|_| "invalid spending reply".into()),
                )),
            }
        });
        tokio::select! {
            biased;
            () = guard.cancel.cancelled() => {
                // Only receive an already sent question. Never finish sending one after Stop.
                if enqueued.try_recv().is_ok() {
                    let conn = Arc::clone(&self.conn);
                    let known = guard.known_hold.map(str::to_owned);
                    let bound = self.bound;
                    tokio::spawn(async move {
                        if let Ok(Ok(bytes)) =
                            tokio::time::timeout(Duration::from_secs(10), reply).await
                        {
                            if let Ok(wire::Verdict::Allow {hold_id:Some(hold),..}) =
                                decode_verdict_reply(&bytes)
                            {
                                if known.as_ref() != Some(&hold) {
                                    return_hold(&conn, route, hold, bound, unused).await;
                                }
                            }
                        }
                    });
                }
                Some(BudgetReply::Unavailable)
            }
            () = tokio::time::sleep_until(deadline) => Some(timed_out(self)),
            answer = &mut reply => Some(verdict_reply(
                answer.and_then(|bytes| decode_model_verdict(&bytes, ticket)),
                Question::Paused,
                &OUTAGE,
            )),
        }
    }
}

fn timed_out(client: &Client) -> BudgetReply {
    client.verdict_timed_out();
    BudgetReply::Unavailable
}

/// A late grant belongs only to the route that issued it. Do not send its ID to a
/// replacement owner or make a second verdict request to recover a missing reply.
pub(super) async fn return_hold(
    conn: &SubcConnection,
    route: RouteHandle,
    hold: String,
    bound: Duration,
    unused: bool,
) {
    let release = async {
        let mut request = ReleaseRequest::new(hold);
        if unused {
            request = request.with_nothing_sent();
        }
        let body = encode_call(wire::RELEASE, request).map_err(unavailable)?;
        decode_call(
            conn.route_unary_reply(&route, body, bound).await,
            decode_release_reply,
        )
    };
    if !matches!(tokio::time::timeout(bound, release).await, Ok(Ok(_))) {
        tracing::warn!(target: "budget.release", "the original spending service did not confirm release of a late reservation");
    }
}
