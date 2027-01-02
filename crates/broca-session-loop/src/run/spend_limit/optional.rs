use super::*;

/// Whether one optional dispatch may go ahead. Call once after the run starts, instead of the
/// ordinary check for that step. A skipped dispatch is not a spending pause.
pub(in crate::run) async fn check_optional<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    route: &crate::refusal::Route,
    opts: &CallOptions,
) -> Result<bool, LoopError> {
    let Some(budget) = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget())
    else {
        return Ok(false);
    };
    if !usable_placement(writer, Some(budget)) {
        return Ok(false);
    }
    let Some(selection) = run_selection(seams, admission) else {
        return Ok(budget.owner_removed().await);
    };
    if !budget.needs_check(selection) {
        return Ok(true);
    }
    let state = run_state(writer);
    if let Some(start) = &state.start {
        budget.started_with(start);
    } else {
        let start = writer
            .run_start(&admission.run_id)
            .await?
            .ok_or(LoopError::Unsupported(
                "optional dispatch with no recorded run start",
            ))?;
        budget.started_with(&start);
    }

    let routed = route.fallback_target();
    let priced = Priced::step(
        admission,
        routed.as_ref(),
        crate::paid_extras::marked(selection),
    );
    let Ok(usage) = step_usage(seams.provider, state.last_step_usage, opts) else {
        return Ok(budget.owner_removed().await);
    };
    let unseen = priced.is_fallback && matches!(round_fallback(writer)?, Some((_, true)));
    let Some(cost) = priced.quote_for(
        budget,
        selection,
        (seams.now_ms)(),
        usage,
        unseen,
        state.last_step_usage,
    ) else {
        return Ok(budget.owner_removed().await);
    };
    let has_price = cost.complete;
    let recorded = if budget.has_asked() {
        None
    } else {
        recorded_question(writer, &admission.run_id, step)
            .await?
            .and_then(|saved| saved.step_id)
            .and_then(|id| asked_unpriced(&admission.run_id, step, &id))
    };
    let unpriced = recorded.unwrap_or(!has_price);
    if !has_price && !unpriced {
        // A replay of a priced question must not silently change its form or understate cost.
        return Ok(budget.owner_removed().await);
    }
    Ok(budget
        .check_optional(
            admission.send.scope.as_ref(),
            &admission.run_id,
            selection,
            step,
            StepCost {
                nanos: if unpriced { 0 } else { cost.nanos },
                unpriced,
            },
        )
        .await)
}

#[cfg(test)]
pub(in crate::run) mod tests;
