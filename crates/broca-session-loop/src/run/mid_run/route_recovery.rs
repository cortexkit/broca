use super::*;
use crate::{
    recorded_request::Before,
    refusal::{self, client::Clock, Route},
};

pub(in crate::run) struct FirstRoute<'a> {
    pub(in crate::run) cut_step: Option<u64>,
    pub(in crate::run) step: u64,
    pub(in crate::run) applied_eligibility: bool,
    /// The fallbacks this step may not be sent to (see `fallback_send::blocked`).
    pub(in crate::run) blocked: &'a [broca_protocol::request::ModelHandle],
    pub(in crate::run) prompt: &'a [Message],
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
        blocked,
        prompt,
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
    Route::decide(
        writer,
        provider,
        step,
        applied_eligibility,
        blocked,
        prompt,
        clock,
    )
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
    let (allowed, prompt) =
        super::super::preview::historical_route_inputs(&before, parts, bind, provider, at.step)
            .await?;
    let mut route = if provider.refusal_fallback_plan().is_some() {
        let mut clock = clock();
        clock.now_ms = apply.started_at_ms;
        // A resumed account can end a round, but returning to the round's account must not
        // revive it if the original step was validated on the source. Without a recorded
        // account there is no proof that the original decision allowed the round to continue.
        let same_account = apply
            .account_ref
            .as_deref()
            .zip(clock.account.as_deref())
            .is_some_and(|(original, resumed)| {
                broca_records::account_identity::same_account(original, resumed)
            });
        Route::decide(
            &before,
            provider,
            at.step,
            allowed && same_account,
            at.blocked,
            &prompt,
            || clock,
        )
    } else {
        Route::decide(
            &before, provider, at.step, allowed, at.blocked, &prompt, clock,
        )
    }?;
    route.refresh_legacy_resend(writer, provider, at.applied_eligibility, at.blocked);
    Ok(route)
}
