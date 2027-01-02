use super::*;

pub(in crate::run) fn defer_resume_for_check(
    operations: &broca_session_store::fold::operations::Operations,
    batch: &mut Vec<Record>,
) {
    defer_resume_batch(keeps_waiting_step(operations), batch);
}

pub(in crate::run) fn keeps_waiting_step(
    operations: &broca_session_store::fold::operations::Operations,
) -> bool {
    key_search::searches_another_key_at_a_limit()
        && operations.run.as_ref().is_some_and(|run| {
            run.paused == Some(PauseReason::SpendCheck)
                && (run.key_search().is_some()
                    || (crate::account_move::paid::has_admission_permission(run)
                        && !linked_bill(operations)
                        && run.step_spend_question().is_some_and(|question| {
                            question.terms().card()
                                == Some(broca_protocol::spend_budget::CardPolicy::Never)
                        })))
        })
}

pub(super) fn defer_resume_batch(waiting: bool, batch: &mut Vec<Record>) {
    if waiting && matches!(batch.as_slice(), [Record::Resumed(_)]) {
        // The outstanding service question must be answered before the run leaves its pause.
        batch.clear();
    }
}

pub(in crate::run) async fn dispatch<W: Writer, P: Provider, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    route: &crate::refusal::Route,
    opts: &CallOptions,
) -> Result<ResultOfSearch<P>, LoopError> {
    let run = run_state(writer);
    let open = key_search::searches_another_key_at_a_limit()
        && run
            .key_search()
            .is_some_and(|search| search.step_id == step_id);
    let keeps_pause = keeps_waiting_step(writer.operations());
    // The ordinary question was answered before this search; its saved row remains for an
    // exact final question if no key is found, not as permission to ask on both keys.
    let refused = if open {
        None
    } else if let Some(refused) = spend_check::budget(seams)
        .and_then(|budget| budget.take_key_search_refusal(&admission.run_id, step_id))
    {
        Some(refused)
    } else {
        match Box::pin(super::super::check(
            writer, seams, admission, step_id, route, opts,
        ))
        .await
        {
            Err(CheckError::KeySearch(question, limit)) => Some((question, limit)),
            checked => {
                if let Some(done) =
                    super::super::linked::finish_locked(writer, seams, &admission.run_id).await?
                {
                    return Ok(ResultOfSearch::Ended(done));
                }
                return before_dispatch(writer, keeps_pause, ResultOfSearch::Checked(checked))
                    .await;
            }
        }
    };
    let outcome = Box::pin(super::run(
        writer,
        parts,
        seams,
        admission,
        Step {
            step_id,
            opts,
            refused,
        },
    ))
    .await?;
    before_dispatch(writer, keeps_pause, outcome).await
}

async fn before_dispatch<W: Writer, P>(
    writer: &mut W,
    keeps_pause: bool,
    outcome: ResultOfSearch<P>,
) -> Result<ResultOfSearch<P>, LoopError> {
    if keeps_pause {
        match &outcome {
            ResultOfSearch::Checked(Ok(Some(pause))) if pause.reason == PauseReason::SpendCheck => {
                return Ok(ResultOfSearch::Ended(Finished {
                    paused: Some(PauseReason::SpendCheck),
                    ..crate::run::finished(writer, RunFinishReason::Interrupted)
                }));
            }
            ResultOfSearch::Checked(Ok(None)) | ResultOfSearch::Moved(_) => {
                let record = crate::run::resumed_record(
                    writer,
                    &crate::run::Resolution::Paused(PauseReason::SpendCheck),
                );
                let mut record = Some(Record::Resumed(record));
                let marks_spend_resumes = writer.marks_spend_resumes();
                writer
                    .append_with(
                        &mut |_, operations, seq| {
                            if operations
                                .run
                                .as_ref()
                                .is_some_and(|run| run.cancel.is_some())
                            {
                                return Vec::new();
                            }
                            let mut batch = record.take().into_iter().collect::<Vec<_>>();
                            crate::run::name_resumed_from(
                                &mut batch,
                                operations,
                                seq,
                                marks_spend_resumes,
                            );
                            batch
                        },
                        true,
                    )
                    .await?;
            }
            _ => {}
        }
    }
    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
pub(in crate::run) fn reenter<P>(
    moving: &mut Option<crate::account_move::Moving<P>>,
    moved: Box<Move<P>>,
    admission: &Admission,
    entering: Option<crate::account_move::Reentry>,
    step_id: u64,
    retries: u32,
    first_attempt: u32,
    media: crate::compaction::media::Step,
    release_baseline: Option<u64>,
) {
    *moving = Some(crate::account_move::Moving {
        moved,
        reentry: crate::account_move::Reentry {
            step_id,
            refused: Vec::new(),
            retries,
            first_attempt,
            accepted_under: entering
                .map(|entry| entry.accepted_under)
                .unwrap_or_else(|| Box::new(admission.clone())),
            overflow: None,
            media,
            release_baseline,
        },
    });
}
