//! Release a held call on a fresh route; never resend an unanswered release.

use super::*;
use broca_core::tool_plane::{
    DispatchSignals, HeldRelease, HeldReleaseDelivery, HeldReleaseGuard, LateResultRegistration,
    ProviderHeldReply, SteerYield,
};
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments, PERSON_MESSAGE},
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
        let Some(reason) = signals
            .steer_since_dispatch()
            .filter(|_| !signals.interrupted())
        else {
            return;
        };
        let Some((lineage, _)) = reply.call_key.rsplit_once(':') else {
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
    release: &HeldRelease,
    guard: &HeldReleaseGuard,
) -> HeldReleaseDelivery {
    if conn.consumer_module_id().is_none() || !guard.is_open() {
        return HeldReleaseDelivery::Undelivered;
    }
    let call = &release.call;
    let catalog = tokio::select! {
        biased;
        _ = guard.cancel.cancelled() => return HeldReleaseDelivery::Undelivered,
        catalog = conn.catalog_list() => catalog,
    };
    let Ok(catalog) = catalog else {
        return before_delivery(guard);
    };
    let catalog = crate::provider_catalog::ProviderCatalog::from(catalog);
    let Some(entry) = crate::provider_catalog::find_module(&catalog, &call.module) else {
        return before_delivery(guard);
    };
    if !crate::catalog_entry_provides(entry, HELD_RELEASE_V1)
        || !crate::catalog_entry_provides(entry, CALL_YIELD_V1)
    {
        return HeldReleaseDelivery::Undelivered;
    }
    let module = &entry.module_id;
    let selector = match &call.scope {
        Some(scope) => {
            // A daemon without scoped routes can drop the selector. Never release a scoped
            // call on an unscoped route.
            let caps = tokio::select! {
                biased;
                _ = guard.cancel.cancelled() => return HeldReleaseDelivery::Undelivered,
                caps = conn.server_capabilities() => caps,
            };
            // Only a failed read may succeed later. A daemon that answers without scoped routes
            // won't gain them during this hold.
            match caps {
                Err(_) => return before_delivery(guard),
                Ok(caps) if !caps.iter().any(|cap| cap == CAP_SCOPES_V1) => {
                    return HeldReleaseDelivery::Undelivered
                }
                Ok(_) => {}
            }
            let Ok(selector) = frozen_scope_selector(scope) else {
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
    let open = || {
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
    };
    let reason = match release.reason {
        SteerYield::PersonMessage => PERSON_MESSAGE,
        SteerYield::UrgentNotice => "urgent_notice",
    };
    let body = serde_json::to_vec(&YieldArguments::new(&call.call_key, reason).into_request())
        .expect("tool.yield request serializes");
    // As with dispatch, a route can lose its bind between open and send. Reopen once if
    // the daemon's routing refusal proves the request did not reach the provider.
    for _ in 0..2 {
        let route = match open().await {
            Ok(route) => route,
            Err(error) => return open_failed(guard, error),
        };
        let mut enqueued = false;
        let answer = conn
            .route_request_terminal_noted(
                &route,
                body.clone(),
                Duration::from_millis(CALL_YIELD_DEADLINE_MS),
                Some(guard),
                || enqueued = true,
            )
            .await;
        let closer = conn.route_closer();
        tokio::spawn(async move { closer.close(route).await });
        if matches!(answer, Err(ConnError::StaleRouteHandle(_))) {
            continue;
        }
        if !enqueued {
            return before_delivery(guard);
        }
        match answer {
            Ok(Ok(bytes))
                if matches!(
                    serde_json::from_slice::<YieldAnswer>(&bytes),
                    Ok(YieldAnswer::Accepted)
                ) =>
            {
                return HeldReleaseDelivery::Accepted;
            }
            Ok(Err(bytes)) if pre_delivery_route_refusal(&bytes) => continue,
            // Refusal by the provider, silence, or transport loss after enqueue spends the claim.
            _ => return HeldReleaseDelivery::Sent,
        }
    }
    before_delivery(guard)
}

/// A route open the daemon or the provider refused for good, with a code the protocol never
/// lets a route open retry, fails the same way on every later attempt: the scope ended, the
/// module is unknown, the bind isn't permitted, or the target refused even the fallback bind.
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

fn pre_delivery_route_refusal(bytes: &[u8]) -> bool {
    use crate::connection::{classify_tool_route_code, decode_error_body, ToolRouteRefusal};
    let error = decode_error_body(bytes);
    crate::daemon_upgrade::is_switch_refusal(&error)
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
