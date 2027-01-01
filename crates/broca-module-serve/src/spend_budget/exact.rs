use super::*;
use broca_core::payer_observation::PayerFailure;
use broca_session_loop::payer_confirmation::ConfirmationRefusal;
use broca_session_loop::spend_limit::{
    ExactPayer, LateCallHolds, SpendCheckOwner, SpendCheckReply, SpendCheckStamp, TrackerDamage,
};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) type DamagedStarts = HashMap<(String, String), TrackerDamage>;

fn only<'a>(mut entries: impl Iterator<Item = &'a CatalogEntry>) -> Option<&'a CatalogEntry> {
    entries.next().filter(|_| entries.next().is_none())
}

impl Client {
    pub(super) async fn submit_linked_release(&self, hold: HoldRelease<'_>) -> bool {
        let Some(issuer) = hold.issuer else {
            return false;
        };
        let ended = hold.mode == ReleaseMode::LinkedRun { ended: true };
        let sent = AtomicBool::new(false);
        let release = async {
            let owner = self
                .exact_owner()
                .await
                .filter(|owner| owner.running && owner.issuer == issuer)?;
            let route = self
                .budget_route(issuer, owner.instance.as_deref())
                .await
                .ok()?;
            let names_end = ended && owner.approves_runs;
            let request = release_request(hold, names_end, owner.releases_unused);
            let body = encode_call(wire::RELEASE, request).ok()?;
            let _ = self
                .conn
                .route_request_terminal_observed(&route, body, || {
                    sent.store(true, Ordering::Release);
                })
                .await;
            Some(())
        };
        let _ = tokio::time::timeout(self.bound, release).await;
        sent.load(Ordering::Acquire)
    }

    pub(super) async fn exact_owner(&self) -> Option<SpendCheckOwner> {
        let ticket = self.learned.as_ref()?.begin()?;
        let roster = match self
            .conn
            .catalog_installation_with_instances(wire::LIMITS_KNOWN_CAPABILITY)
            .await
        {
            Ok(roster) => roster,
            Err(_) => {
                ticket.roster_failed();
                return None;
            }
        };
        ticket.roster(roster.installed, roster.complete);
        let providers = || {
            roster.entries.iter().filter(|entry| {
                entry.configured_enabled != Some(false)
                    && broca_subc::catalog_entry_provides(entry, wire::CONTRACT)
            })
        };
        let running = || providers().filter(|entry| entry.is_running());
        let entry = if running().next().is_some() {
            only(running())?
        } else {
            only(providers())?
        };
        let declares = |capability| broca_subc::catalog_entry_provides(entry, capability);
        Some(SpendCheckOwner {
            issuer: entry.module_id.clone(),
            instance: roster.instances.get(&entry.module_id).cloned(),
            running: entry.is_running(),
            accepts_unpriced: declares(wire::BUDGET_UNPRICED_CAPABILITY),
            extends_unpriced: declares(wire::BUDGET_UNPRICED_EXTEND_CAPABILITY),
            reports_limits: declares(wire::LIMITS_KNOWN_CAPABILITY),
            approves_runs: declares(wire::BUDGET_RUN_APPROVAL_CAPABILITY),
            releases_unused: declares(wire::BUDGET_RELEASE_UNUSED_CAPABILITY),
            approves_at_placement: declares(wire::BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY),
        })
    }

    pub(super) async fn exact_stamp(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> SpendCheckStamp {
        let about = self.attribute(session, scope, deadline).await;
        let mut card = None;
        apply_completion_card_policy(session, &mut card);
        SpendCheckStamp {
            agent_id: about.agent_id,
            project_id: about.project_id,
            card,
        }
    }

    pub(super) async fn exact_verdict(
        &self,
        owner: &SpendCheckOwner,
        params: Value,
        guard: RecheckGuard<'_>,
        deadline: Instant,
        call: Option<(LateCallHolds, bool)>,
        payer: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        if !owner.running {
            return self.exact_missing("no budget provider is present");
        }
        if let Some(damage) = self.known_damage(owner) {
            return SpendCheckReply::Damaged(damage);
        }
        if call.as_ref().is_some_and(|(_, unpriced)| *unpriced) && !owner.accepts_unpriced {
            return self.exact_missing("the spending service does not check unpriced calls");
        }
        let opened = tokio::select! {
            biased;
            () = guard.cancel.cancelled() => return SpendCheckReply::Unanswered,
            () = tokio::time::sleep_until(deadline) => return self.exact_missing("no budget answer within 300 ms"),
            result = self.budget_route(&owner.issuer, owner.instance.as_deref()) => result,
        };
        let route = match opened {
            Ok(route) => route,
            Err(ConnError::Rejected(error)) if error.code() == "store_damaged" => {
                return self.note_damage(owner, error.message(), error.provider_detail());
            }
            Err(error) => return self.exact_missing(&error.to_string()),
        };
        let body = match encode_call(wire::VERDICT, params) {
            Ok(body) => body,
            Err(error) => return self.exact_missing(&error.to_string()),
        };
        let ticket = match self.learned.as_ref().and_then(learned::Learned::begin) {
            Some(ticket) => ticket,
            None => return self.exact_missing("the runner is stopping"),
        };
        let conn = Arc::clone(&self.conn);
        let (sent, enqueued) = tokio::sync::oneshot::channel();
        let reply = async move {
            match conn
                .route_request_terminal_observed(&route, body, || {
                    let _ = sent.send(());
                })
                .await?
            {
                Ok(bytes) => Ok(Ok(bytes)),
                Err(bytes) => Ok(Err(serde_json::from_slice::<subc_protocol::ErrorBody>(
                    &bytes,
                )
                .map_err(|error| ConnError::Protocol(error.to_string()))?)),
            }
        };
        let mut pending = PendingReply {
            reply: Some(Box::pin(reply)),
            enqueued,
            conn: Arc::clone(&self.conn),
            route,
            bound: self.bound,
            issuer: owner.issuer.clone(),
            call: call.map(|(late, _)| late),
            unused: owner.releases_unused && guard.dispatch == ModelDispatch::NothingSent,
        };
        let first = if let Some(ExactPayer {
            permit,
            confirmation,
        }) = payer
        {
            let until = deadline.min(permit.deadline());
            let held = tokio::select! {
                biased;
                () = guard.cancel.cancelled() => return SpendCheckReply::Unanswered,
                result = tokio::time::timeout_at(until, confirmation.confirm_payer(&permit)) => result,
            };
            let held = match held {
                Ok(Ok(held)) => held,
                Ok(Err(ConfirmationRefusal::Changed)) => {
                    return SpendCheckReply::PayerRefused(PayerFailure::Changed);
                }
                Err(_) if Instant::now() >= deadline => return SpendCheckReply::Unanswered,
                _ => return SpendCheckReply::PayerRefused(PayerFailure::Pending),
            };
            // Opening a route is not a request. Keep the confirmed writer held for exactly
            // the first poll that submits the request, even if the socket needs queue space.
            let first = poll_fn(|cx| {
                Poll::Ready(if guard.cancel.is_cancelled() || Instant::now() >= until {
                    None
                } else {
                    Some(
                        pending
                            .reply
                            .as_mut()
                            .expect("reply is pending")
                            .as_mut()
                            .poll(cx),
                    )
                })
            })
            .await;
            drop(held);
            match first {
                None if guard.cancel.is_cancelled() || Instant::now() >= deadline => {
                    return SpendCheckReply::Unanswered;
                }
                None => return SpendCheckReply::PayerRefused(PayerFailure::Pending),
                Some(Poll::Ready(reply)) => Some(reply),
                Some(Poll::Pending) => None,
            }
        } else {
            None
        };
        let response: TransportReply = if let Some(reply) = first {
            reply
        } else {
            tokio::select! {
                biased;
                () = guard.cancel.cancelled() => {
                    if pending.call.is_none() {
                        pending.receive_late(guard.known_hold.map(str::to_owned));
                    }
                    return SpendCheckReply::Unanswered;
                }
                () = tokio::time::sleep_until(deadline) => return self.exact_missing("no budget answer within 300 ms"),
                response = pending.reply.as_mut().expect("reply is pending") => response,
            }
        };
        pending.reply = None;
        match response {
            Ok(Ok(bytes)) => {
                let ticket = owner.reports_limits.then_some(ticket);
                match decode_model_verdict(&bytes, ticket) {
                    Ok(verdict) => {
                        outage(&OUTAGE, true, "");
                        SpendCheckReply::Answer(Box::new(verdict))
                    }
                    Err(Unanswered::Unavailable(reason)) => self.exact_missing(&reason),
                    Err(Unanswered::Removed) => self.exact_missing("no budget provider is present"),
                }
            }
            Ok(Err(error)) if error.code == "store_damaged" => {
                self.note_damage(owner, &error.message, error.detail.as_ref())
            }
            Ok(Err(error)) => self.exact_missing(&error.code),
            Err(error) => self.exact_missing(&error.to_string()),
        }
    }

    pub(super) fn exact_missing(&self, reason: &str) -> SpendCheckReply {
        outage(&OUTAGE, false, reason);
        SpendCheckReply::Unanswered
    }

    fn known_damage(&self, owner: &SpendCheckOwner) -> Option<TrackerDamage> {
        let instance = owner.instance.as_ref()?;
        self.damaged_starts
            .lock()
            .unwrap()
            .get(&(owner.issuer.clone(), instance.clone()))
            .cloned()
    }

    fn note_damage(
        &self,
        owner: &SpendCheckOwner,
        message: &str,
        detail: Option<&Value>,
    ) -> SpendCheckReply {
        let damage = TrackerDamage {
            message: message.to_owned(),
            causes: detail.and_then(|detail| detail.get("causes")).cloned(),
        };
        if let Some(instance) = &owner.instance {
            self.damaged_starts
                .lock()
                .unwrap()
                .insert((owner.issuer.clone(), instance.clone()), damage.clone());
        }
        outage(&OUTAGE, false, "store_damaged");
        SpendCheckReply::Damaged(damage)
    }
}

/// Even dropping the caller can leave a sent verdict on its issuing route. Continue reading
/// only after the send was enqueued, and never let this reply authorize another model call.
struct PendingReply<F: Future<Output = TransportReply> + Send + 'static> {
    reply: Option<Pin<Box<F>>>,
    enqueued: tokio::sync::oneshot::Receiver<()>,
    conn: Arc<SubcConnection>,
    route: RouteHandle,
    bound: Duration,
    issuer: String,
    call: Option<LateCallHolds>,
    unused: bool,
}

impl<F: Future<Output = TransportReply> + Send + 'static> PendingReply<F> {
    fn receive_late(&mut self, known_hold: Option<String>) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        if self.enqueued.try_recv().is_err() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let conn = Arc::clone(&self.conn);
        let route = self.route;
        let bound = self.bound;
        let issuer = self.issuer.clone();
        let call = self.call.take();
        let unused = self.unused;
        runtime.spawn(async move {
            if let Ok(Ok(Ok(bytes))) = tokio::time::timeout(Duration::from_secs(10), reply).await {
                if let Ok(wire::Verdict::Allow {
                    hold_id: Some(hold),
                    ..
                }) = decode_verdict_reply(&bytes)
                {
                    if known_hold.as_ref() == Some(&hold) {
                        return;
                    }
                    let unused = match call {
                        Some(call) => match call.returning(issuer, hold.clone()).await {
                            Some(dispatch) => unused && dispatch == ModelDispatch::NothingSent,
                            None => return,
                        },
                        None => unused,
                    };
                    super::recheck::return_hold(&conn, route, hold, bound, unused).await;
                }
            }
        });
    }
}

impl<F: Future<Output = TransportReply> + Send + 'static> Drop for PendingReply<F> {
    fn drop(&mut self) {
        if self.call.is_some() {
            self.receive_late(None);
        }
    }
}
