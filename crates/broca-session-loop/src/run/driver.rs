use super::*;

/// Model steps and tool batches from the run's current state until a decision ends the run.
///
/// A step whose account spent its usage window may move the run to another account (see
/// [`crate::account_move`]): the step is then entered again on the new account's provider, under
/// the selection and render config the move made durable, until the run ends or moves again.
pub(super) async fn drive<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    previous_cut_run: Option<Box<signed_floor::Prior>>,
    (mut preparing, reentry): (Option<RunPreparing>, Option<crate::account_move::Reentry>),
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let mut moving = None;
    let mut tool_sets = ToolSetCache::with_previous(previous_cut_run, run_facts::held(seams));
    let finished = drive_from(
        writer,
        parts,
        admission,
        seams,
        compaction,
        reentry,
        &mut moving,
        &mut tool_sets,
        &mut preparing,
    )
    .await?;
    let Some(mut next) = moving.take() else {
        return Ok(finished);
    };
    // The account the run left is not sent to again by this run.
    seams.provider.close_run_transport();
    // Keep the flag identifying a run for the agent's head. It isn't recorded at the run's
    // start, so the rebuilt admission would otherwise read false. Routing still needs the
    // flag when a later account reaches its usage-window limit.
    let head_turn = admission.head_turn;
    loop {
        let run = run_state(writer);
        let structured_downgraded = run.structured_downgraded;
        // Continue under the selection and render config the move recorded, as a resume does.
        let mut admission = mid_run::after_refreeze(writer, parts, admission).await?;
        admission.head_turn = head_turn;
        let crate::account_move::Moving { moved, reentry } = next;
        // A strict schema the run already downgraded stays downgraded on the new provider, which
        // was built from the run's frozen config without it.
        if structured_downgraded {
            moved.provider.downgrade_structured_output();
        }
        // The new account's provider owns its transport for the rest of the run, as the run's
        // own provider does: bound to the session, seeded with what the log says the new
        // account last accepted, which a timed pause on that account also uses, and completed or closed
        // with the run's end, or closed at the next move.
        let mut transport = crate::transport::Guard::bind(&moved.provider, &seams.bind);
        crate::transport::seed(
            &*writer,
            &moved.provider,
            Some(broca_records::account_identity::evidence_account(
                &moved.selection,
            )),
            &admission.render_config,
            (seams.now_ms)(),
        )
        .await?;
        let moved_seams = seams.moved_to(&moved.provider, moved.selection.clone());
        let finished = drive_from(
            writer,
            parts,
            &admission,
            &moved_seams,
            compaction,
            Some(reentry),
            &mut moving,
            &mut tool_sets,
            &mut preparing,
        )
        .await?;
        let Some(again) = moving.take() else {
            transport.finished(&finished);
            return Ok(finished);
        };
        drop(transport);
        next = again;
    }
}
