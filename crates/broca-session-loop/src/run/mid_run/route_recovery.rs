use super::*;
use crate::{
    recorded_request::Before,
    refusal::{self, client::Clock, Route},
};

pub(in crate::run) struct FirstRoute<'a> {
    pub(in crate::run) cut_step: Option<u64>,
    pub(in crate::run) step: u64,
    pub(in crate::run) applied_eligibility: bool,
    pub(in crate::run) admission: &'a Admission,
}

pub(in crate::run) async fn first_route<W: Writer, P: Provider>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    provider: &P,
    at: FirstRoute<'_>,
    clock: impl FnOnce() -> Clock,
) -> Result<Route, LoopError> {
    let FirstRoute {
        cut_step,
        step,
        applied_eligibility,
        admission,
    } = at;
    let apply = admission
        .mid_run
        .replay
        .0
        .iter()
        .find(|apply| apply.step == step && !apply.was_sent);
    if let Some(apply) =
        apply.filter(|_| cut_step == Some(step) && refusal::has_configured_fallback(provider))
    {
        return Box::pin(choose_before_apply(
            writer, parts, bind, provider, at, apply, clock,
        ))
        .await;
    }
    Route::decide(writer, provider, step, applied_eligibility, clock)
}

async fn choose_before_apply<W: Writer, P: Provider>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    provider: &P,
    at: FirstRoute<'_>,
    apply: &Applied,
    clock: impl FnOnce() -> Clock,
) -> Result<Route, LoopError> {
    let log = writer.log_before(apply.apply_seq).await?;
    let before = Before::apply_cut(writer, &log, apply.apply_seq, at.step)?;
    let allowed =
        super::super::preview::historical_fallback_allowed(&before, parts, bind, provider, at.step)
            .await?;
    // The schedule, provider fill and view come from the cut tested before the apply.
    // Keep the resumed account: moving accounts ends a client round even on recovery.
    let mut route = Route::decide(&before, provider, at.step, allowed, || {
        let mut clock = clock();
        if provider.refusal_fallback_plan().is_some() {
            clock.now_ms = apply.started_at_ms;
        }
        clock
    })?;
    route.refresh_legacy_resend(writer, provider, at.applied_eligibility);
    Ok(route)
}
