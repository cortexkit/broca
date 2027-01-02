use super::*;

pub(in crate::run) fn owns_wake<W: Writer, P, T>(writer: &W, seams: &Seams<'_, P, T>) -> bool {
    let run = run_state(writer);
    let step = run.completed_steps.saturating_add(1);
    key_search::searches_another_key_at_a_limit()
        && run.paused == Some(PauseReason::SpendCheck)
        && spend_check::budget(seams).is_some_and(|budget| budget.recovered_key_search_step(step))
}

pub(in crate::run) async fn opening<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<(), LoopError> {
    let (Some(accounts), Some(budget)) = (seams.account_continue, spend_check::budget(seams))
    else {
        return Ok(());
    };
    let run = run_state(writer);
    if seams.cancel.is_cancelled() {
        if let Some(search) = run.key_search() {
            tracker::abandon(accounts, budget, search).await;
        }
    }
    if run.refrozen_auth.is_none() {
        return Ok(());
    }
    let rows = writer.key_search_rows(&admission.run_id).await?;
    let mut newest = rows.iter().rev();
    let Some(refrozen) = newest.find_map(|(_, row)| match row {
        Record::AuthRefrozen(row) if row.replaces.is_some() => Some(row),
        _ => None,
    }) else {
        return Ok(());
    };
    let current = &refrozen.auth_selection["account_decision"]["admission_id"];
    let Some(current) = current.as_str() else {
        return Ok(());
    };
    let placing = newest.find_map(|(_, row)| match row {
        Record::KeySearch(row)
            if row.stage == broca_session_store::record::KeySearchStage::Placing =>
        {
            row.grant
                .as_ref()
                .filter(|grant| grant.admission_id == current)
                .map(|grant| (row, grant))
        }
        _ => None,
    });
    let step = run.completed_steps.saturating_add(1);
    let recovered = budget.use_key_search_placement(
        current,
        placing.filter(|(row, _)| row.step_id == step).map(|_| step),
    );
    if let Some((_, grant)) = placing.filter(|_| recovered) {
        if let (Some(hold), Some(issuer)) = (&grant.hold_id, &grant.issuer) {
            budget.learn_routed_hold(hold.clone(), issuer);
        }
    }
    let replaced = refrozen
        .replaces
        .as_ref()
        .expect("only a replacement is selected");
    if !budget.key_search_replacement_settled(&replaced.admission_id)
        && accounts
            .report_other_key_started(current, &admission.run_id)
            .await
    {
        release_replaced(accounts, budget, &admission.run_id, replaced).await;
    }
    for (_, row) in newest {
        if let Record::AuthRefrozen(row) = row {
            if let Some(replaced) = &row.replaces {
                release_replaced(accounts, budget, &admission.run_id, replaced).await;
            }
        }
    }
    Ok(())
}
