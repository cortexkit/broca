//! Release a held call on a fresh route; never resend an unanswered release.

use super::*;
use crate::connection::{decode_error_body, yield_log::YieldReplyLog, RejectedMessage};
use broca_core::tool_plane::{
    CallYieldLog, DispatchSignals, HeldRelease, HeldReleaseDelivery, HeldReleaseGuard,
    LateResultRegistration, ProviderHeldReply,
};
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    CALL_YIELD_DEADLINE_MS, CALL_YIELD_V1, HELD_RELEASE_V1, HELD_REPLY_V1,
    TOOL_RESULT_V1_CAPABILITY,
};

impl SubcToolPlane {
    pub(super) fn release_hold_after_sync(
        &self,
        ctx: &BatchCtx,
        reply: &ProviderHeldReply,
        routed: bool,
        signals: &DispatchSignals,
        lifecycle: &dyn broca_core::tool_plane::ProviderHeldLifecycle,
    ) {
        let Some(reason) = signals.steer_since_dispatch() else {
            return;
        };
        let log_skip = |cause| {
            CallYieldLog::new(
                &ctx.bind,
                &ctx.run_id.0,
                &reply.tool_call_id.0,
                &reply.module,
            )
            .skipped("held_release", reason.as_str(), cause)
        };
        if signals.interrupted() {
            log_skip("run_interrupted");
            return;
        }
        let Some((lineage, _)) = reply.call_key.rsplit_once(':') else {
            log_skip("invalid_call_key");
            return;
        };
        // Only a call that was yieldable at dispatch carries an enqueue observation. A live
        // hand-back has already returned as Yielded, before the held record is synced.
        lifecycle.release_held(HeldRelease {
            run_id: ctx.run_id.clone(),
            tool_call_id: reply.tool_call_id.clone(),
            call: LateResultRegistration {
                lineage: lineage.into(),
                call_key: reply.call_key.clone(),
                module: reply.module.clone(),
                bind: ctx.bind.clone(),
                scope: ctx.scope.clone(),
                routed,
            },
            session_identity: self.frozen_contract(ctx, &reply.module).session_identity,
            reason,
        });
    }
}

pub async fn release_held_call(
    conn: &SubcConnection,
    describer: &dyn ScopeDescriber,
    release: &HeldRelease,
    guard: &HeldReleaseGuard,
) -> HeldReleaseDelivery {
    if conn.consumer_module_id().is_none() {
        release.log_skipped("missing_release_carrier");
        return HeldReleaseDelivery::Undelivered;
    }
    if !guard.is_open() {
        release.log_skipped("release_claim_closed");
        return HeldReleaseDelivery::Undelivered;
    }
    let call = &release.call;
    let catalog = tokio::select! {
        biased;
        _ = guard.cancel.cancelled() => {
            release.log_skipped("release_claim_closed");
            return HeldReleaseDelivery::Undelivered;
        }
        catalog = conn.provider_catalog() => catalog,
    };
    let Ok(catalog) = catalog else {
        return before_delivery(guard);
    };
    let Some(entry) = crate::provider_catalog::find_module(&catalog, &call.module) else {
        return before_delivery(guard);
    };
    if !crate::catalog_entry_provides(entry, HELD_RELEASE_V1) {
        release.log_skipped("provider_lacks_held_release");
        return HeldReleaseDelivery::Undelivered;
    }
    if !crate::catalog_entry_provides(entry, CALL_YIELD_V1) {
        release.log_skipped("provider_lacks_call_yield");
        return HeldReleaseDelivery::Undelivered;
    }
    let module = &entry.module_id;
    let mut selector = match &call.scope {
        Some(scope) => {
            // A daemon without scoped routes can drop the selector. Never release a scoped
            // call on an unscoped route.
            let caps = tokio::select! {
                biased;
                _ = guard.cancel.cancelled() => {
                    release.log_skipped("release_claim_closed");
                    return HeldReleaseDelivery::Undelivered;
                }
                caps = conn.server_capabilities() => caps,
            };
            // Only a failed read may succeed later. A daemon that answers without scoped routes
            // won't gain them during this hold.
            match caps {
                Err(_) => return before_delivery(guard),
                Ok(caps) if !caps.iter().any(|cap| cap == CAP_SCOPES_V1) => {
                    release.log_skipped("scoped_release_route_unavailable");
                    return HeldReleaseDelivery::Undelivered;
                }
                Ok(_) => {}
            }
            // Start at the frozen epoch. A composed call itself is never sent again under
            // another epoch, but a release can follow the same scope: it only gives the call up.
            let Ok(selector) = frozen_scope_selector(scope) else {
                release.log_skipped("invalid_frozen_scope");
                return HeldReleaseDelivery::Undelivered;
            };
            Some(selector)
        }
        None => None,
    };
    let policy = crate::connection::ToolProviderRoutePolicy::for_provider(
        &catalog,
        module,
        release.session_identity,
    );
    let target = GateTarget::tool_provider(module);
    let open = async |selector: &Option<ScopeSelector>| {
        retry_route_open_waiting_out_outage(
            OutageWait {
                patience: TOOL_DISPATCH_PATIENCE.deadline,
                max_interval: TOOL_DISPATCH_PATIENCE.max_interval,
                deadline: None,
            },
            selector.as_ref().map(|_| ScopeHold {
                deadline: Instant::now() + SCOPE_SYNC_HOLD,
                max_interval: SCOPE_SYNC_HOLD_MAX_INTERVAL,
            }),
            Some(&guard.cancel),
            || Some(conn.module_gate(&target)),
            || async {
                if !guard.is_open() {
                    return Err(ConnError::Protocol(
                        "held release stopped before route open".into(),
                    ));
                }
                conn.route_open_tool_with_fallback(
                    module,
                    &call.bind,
                    selector.clone(),
                    &policy,
                    Some(release_capabilities()),
                )
                .await
            },
        )
        .await
    };
    let reason = release.reason.as_str();
    let log_call = CallYieldLog::new(
        &call.bind,
        &release.run_id.0,
        &release.tool_call_id.0,
        module,
    );
    let body = serde_json::to_vec(&YieldArguments::new(&call.call_key, reason).into_request())
        .expect("tool.yield request serializes");
    let mut unfollowed_scope = call.scope.as_ref();
    // As with dispatch, a route can lose its bind between open and send. Reopen once if
    // the daemon's routing refusal proves the request did not reach the provider.
    for _ in 0..2 {
        let opened = match (open(&selector).await, unfollowed_scope) {
            (Err(RouteOpenError::Conn(ConnError::Rejected(refusal))), Some(scope))
                if refusal.code() == SCOPE_ENDED =>
            {
                // The refused open made no route. Follow at most once, even if the scope moves
                // again or a stale route needs reopening after the fallback.
                unfollowed_scope = None;
                match later_release_selector(describer, scope, guard).await {
                    Ok(later) => selector = Some(later),
                    Err(cause) => {
                        release.log_skipped(cause);
                        return HeldReleaseDelivery::Undelivered;
                    }
                }
                open(&selector).await
            }
            (opened, _) => opened,
        };
        let route = match opened {
            Ok(route) => route,
            Err(error) => {
                let delivery = open_failed(guard, error);
                if delivery == HeldReleaseDelivery::Undelivered {
                    release.log_skipped("release_route_unavailable");
                }
                return delivery;
            }
        };
        let mut log = YieldReplyLog::new(Some(&log_call), "held_release", reason);
        let answer = conn
            .route_request_terminal_noted(
                &route,
                body.clone(),
                Duration::from_millis(CALL_YIELD_DEADLINE_MS),
                Some(guard),
                || log.enqueued(),
            )
            .await;
        let closer = conn.route_closer();
        tokio::spawn(async move { closer.close(route).await });
        if matches!(answer, Err(ConnError::StaleRouteHandle(_))) {
            continue;
        }
        if !log.was_enqueued() {
            let delivery = before_delivery(guard);
            if delivery == HeldReleaseDelivery::Undelivered {
                release.log_skipped("release_claim_closed");
            }
            return delivery;
        }
        let answer = answer.and_then(|terminal| match terminal {
            Ok(bytes) => serde_json::from_slice::<YieldAnswer>(&bytes)
                .map_err(|error| ConnError::Protocol(error.to_string())),
            Err(bytes) => Err(ConnError::Rejected(decode_error_body(&bytes))),
        });
        log.finish(&answer);
        match answer {
            Ok(YieldAnswer::Accepted) => return HeldReleaseDelivery::Accepted,
            Err(ConnError::Rejected(error)) if pre_delivery_route_refusal(&error) => continue,
            // Refusal by the provider, silence, or transport loss after enqueue spends the claim.
            _ => return HeldReleaseDelivery::Sent,
        }
    }
    before_delivery(guard)
}

/// The selector of the later live epoch that a call of `scope` may be asked about under, if
/// there is one.
pub(crate) async fn later_epoch_selector(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
) -> Option<ScopeSelector> {
    later_release_selector(describer, scope, &HeldReleaseGuard::default())
        .await
        .ok()
}

async fn later_release_selector(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    guard: &HeldReleaseGuard,
) -> Result<ScopeSelector, &'static str> {
    if !guard.is_open() {
        return Err("release_claim_closed");
    }
    let owner = owner_principal(scope).map_err(|_| "invalid_frozen_scope")?;
    let answer = tokio::select! {
        biased;
        _ = guard.cancel.cancelled() => return Err("release_claim_closed"),
        answer = describe_either_owner(describer, &owner, &scope.scope_ref) => answer,
    };
    if !guard.is_open() {
        return Err("release_claim_closed");
    }
    let answer = answer.map_err(|_| "release_scope_unverifiable")?;
    let live = followable_later_epoch(scope, &owner, &answer).ok_or(match answer.status {
        ScopeStatus::Ended => "release_scope_ended",
        ScopeStatus::NotLive => "release_scope_not_live",
        ScopeStatus::Live => "release_scope_not_followable",
    })?;
    Ok(ScopeSelector::new(
        live.owner,
        live.scope_ref,
        Some(live.scope_epoch),
    ))
}

/// A terminal refusal is not retried after the available route fallbacks: the scope ended,
/// the module is unknown, or the daemon or provider would not bind the route.
/// Timeouts, transport losses and temporary refusals that outlasted the wait may still pass.
fn open_failed(
    guard: &HeldReleaseGuard,
    error: crate::connection::RouteOpenError,
) -> HeldReleaseDelivery {
    match error {
        crate::connection::RouteOpenError::Conn(ConnError::Rejected(refusal))
            if !crate::daemon_upgrade::is_switch_refusal(&refusal)
                && !crate::connection::route_open_is_retryable(refusal.code()) =>
        {
            HeldReleaseDelivery::Undelivered
        }
        _ => before_delivery(guard),
    }
}

fn before_delivery(guard: &HeldReleaseGuard) -> HeldReleaseDelivery {
    if guard.is_open() {
        HeldReleaseDelivery::Retryable
    } else {
        HeldReleaseDelivery::Undelivered
    }
}

fn pre_delivery_route_refusal(error: &RejectedMessage) -> bool {
    use crate::connection::{classify_tool_route_code, ToolRouteRefusal};
    crate::daemon_upgrade::is_switch_refusal(error)
        || classify_tool_route_code(error.code()) == ToolRouteRefusal::Reopen
        || error.code() == subc_protocol::error_codes::MODULE_RELOADING
}

fn release_capabilities() -> Vec<String> {
    [
        CALL_YIELD_V1,
        TOOL_RESULT_V1_CAPABILITY,
        HELD_REPLY_V1,
        HELD_RELEASE_V1,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}
