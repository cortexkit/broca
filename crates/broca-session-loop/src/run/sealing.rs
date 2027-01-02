//! What becomes of a run that a stopping or crashed broca process left running: it pauses for
//! the restart and continues afterwards, or it ends `Interrupted`.

use super::*;
use broca_session_store::fold::operations::OpenBatch;

/// How many times in a row a restart may cut the same model step and have it sent again. A cut
/// beyond this ends the run `Interrupted` (`restart_loop`): a step that keeps stopping
/// broca, or keeps being cut by restarts, would otherwise be sent forever.
pub const RESTART_RESENDS: usize = 2;

/// Whether a run cut off where it stands, by a stopping broca or by a crash, continues after the
/// restart rather than ending `Interrupted`, as far as the run's state folded from its records
/// decides it: nobody asked it to stop, and either no batch started or its last batch owes
/// nothing to anyone but the runner ([`OpenBatch::runner_can_finish`]). A model request cut
/// mid-way is sent again from its start. A batch that only lacks its close can be finished without
/// dispatching any of its calls again, and one in a `clock.sleep` waits for what is left of it. A run
/// whose last step met a stop condition sends none of that step's calls: after the restart it only
/// takes the end that condition gives it.
///
/// The restart cut bound ([`RESTART_RESENDS`]) is read from the log by [`seal`], so a run this
/// says continues may still end at that bound.
pub fn continues_after_cut(run: &broca_session_store::fold::operations::Run) -> bool {
    run.finished.is_none()
        && run.cancel.is_none()
        && (run.stop_met
            || run
                .open_batch
                .as_ref()
                .is_none_or(OpenBatch::runner_can_finish))
        && run.resolution() == Resolution::Resume
}

pub(super) fn batch_has_all_outcomes(batch: &OpenBatch) -> bool {
    batch.calls.iter().all(|call| call.terminal.is_some())
}

/// How many times restarts already cut the run's current step: the restart pauses written after
/// the step's first `StepStart`. Each continuation of a cut step writes a new `StepStart` with the
/// same step id and each cut a new pause, so the count survives every crash it guards against.
/// A step not yet started has none.
///
/// A pause of a step whose newest attempt never connected isn't counted: the step waited for a
/// network, and a chat may wait through many restarts. A crash is counted all the same (its
/// `Resumed` comes between), since the step itself may have caused it.
async fn restart_cuts<W: Writer>(writer: &W, run_id: &str) -> Result<usize, LoopError> {
    let step_id = run_state(writer).completed_steps + 1;
    let records = writer.open_log_records().await?;
    let Some(first) = records.iter().position(|(_, record)| {
        matches!(record, Record::StepStart(start) if start.run_id == run_id && start.step_id == step_id)
    }) else {
        return Ok(0);
    };
    let mut cuts = 0;
    let mut unconnected = false;
    for (_, record) in &records[first..] {
        match record {
            Record::Attempt(attempt) if attempt.run_id == run_id => {
                unconnected =
                    attempt.outcome == broca_protocol::AttemptOutcome::ConnectFailed.as_str();
            }
            Record::StepStart(_) | Record::Resumed(_) => unconnected = false,
            Record::Pause(pause)
                if pause.run_id == run_id
                    && pause.reason == PauseReason::Restart
                    && !unconnected =>
            {
                cuts += 1;
            }
            _ => {}
        }
    }
    Ok(cuts)
}

/// Ends or pauses the session's unfinished latest run, sending nothing: on a graceful stop
/// (`SealCause::Shutdown`), or when a session opens on a run a crashed process left running
/// (`SealCause::CrashOrphan`), which first records the resume.
///
/// A run that [`continues_after_cut`] pauses for the restart (`Pause{restart}`), as a run stopped
/// at a step boundary does. The restart resumes the tool turn if it was recorded, or resends a
/// model step with the request rendered as before the cut. On a graceful stop, the actor trips the
/// run's shutdown seal and waits a short bound for the transport to hand over the attempt it
/// had in flight (`broca_core::ShutdownSeal`); that record, outcome `sealed_in_flight`, is
/// appended ahead of the pause or the close-out below. When that record doesn't come and none of
/// the step's requests is recorded, the pause follows a resume entry instead, as after a crash: a
/// restart pause right after a step's start says that the step sent nothing. The record can carry
/// reported counters and estimates based on the request and its streamed response. A hard crash
/// can instead leave just the durable step boundary; where the same request can be rebuilt,
/// record its estimated input without assuming any response. A cut past [`RESTART_RESENDS`] of the
/// same step ends the run as below, naming `restart_loop`.
///
/// A durable submit ends the run with its recorded answer. Otherwise a run that cannot pause
/// ends `Interrupted`. A tool turn it left open closes as a crash resume closes it
/// ([`turn_close_out`]). The same write ends the run, naming the crash or the shutdown.
///
/// Only a run that was running is sealed here: a paused run waits for its own resume, and a run
/// whose last step already ended is finished by [`resume`].
///
/// Boxed for the same reason as [`run`](super::run): a caller awaiting it in place keeps only a
/// pointer on its stack.
pub async fn seal<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    cause: broca_core::seal::SealCause,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    Box::pin(seal_run(writer, parts, seams, cause)).await
}

/// Builds the attempt the cut transport handed over, with the usage and request it reported.
pub(super) async fn handed_over_attempt<W: Writer, P: Provider, T>(
    writer: &W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: Option<&Admission>,
) -> Result<Option<Record>, LoopError> {
    let Some(run) = writer
        .operations()
        .run
        .as_ref()
        .filter(|run| run.finished.is_none())
    else {
        return Ok(None);
    };
    let Some(mut cut) = seams
        .shutdown_seal
        .as_ref()
        .and_then(broca_core::ShutdownSeal::take_handed_over)
        .filter(|cut| cut.step_id.0 == run.completed_steps + 1)
    else {
        return Ok(None);
    };
    let frozen;
    let admission = match admission {
        Some(admission) => admission,
        None => {
            frozen = frozen_admission(run, parts)?;
            &frozen
        }
    };
    let request = cut.request_facts.take();
    let evidence = cut.attempt.stopped_usage.take();
    let cache = cut.attempt.cache_evidence.clone();
    let mut record = attempt::cut_attempt_record(
        &run.run_id,
        cut,
        crate::refusal::has_configured_fallback(seams.provider),
        admission,
    )?;
    stopped_usage::attach(writer, &mut record, evidence, cache.as_deref()).await?;
    if let Some(request) = request {
        attempt::stage_request(writer, &record, &request);
    }
    Ok(Some(record))
}

/// The body of [`seal`], which boxes it.
async fn seal_run<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    cause: broca_core::seal::SealCause,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    use broca_core::seal::SealCause;
    let run = writer
        .operations()
        .run
        .as_ref()
        .ok_or(LoopError::Unsupported("a session with no run to seal"))?;
    if let Some(reason) = run.finished {
        return Ok(finished(writer, reason));
    }
    let run_id = run.run_id.clone();
    let resolution = run.resolution();
    if !matches!(resolution, Resolution::Resume | Resolution::Interrupted(_)) {
        return Err(LoopError::Unsupported("sealing a run that wasn't running"));
    }
    let continues = continues_after_cut(run);
    let recover_submit = resolution == Resolution::Resume && run.cancel.is_none();
    let saved_unsent_question = writer.records_model_request_facts()
        && run.model_change().is_some_and(|change| {
            change.phase == broca_session_store::record::ModelChangePhase::Asked
                && change.step_id == run.completed_steps + 1
        });
    let step_could_be_in_flight = run.open_batch.is_none() && !saved_unsent_question;
    let admission = frozen_admission(run, parts)?;
    let runner = runner_of_start(writer, parts, &run_id).await?;
    // The closing results message is placed with the facts its run's frozen rules give it, as a
    // resume places it.
    let mut placed = Placed {
        calls: Default::default(),
        floor_mid: Default::default(),
        runner,
        rich_ui: admission
            .manifest
            .as_ref()
            .and_then(|manifest| manifest.rich_ui.as_ref())
            .and_then(crate::entries::rich_ui),
        reply: Default::default(),
        facts: Tags::for_session(
            admission.compaction_plan_version.is_some(),
            admission.manifest.as_deref(),
            &admission.render_config,
        )
        .with_plan_version(admission.compaction_plan_version),
        inner: writer,
    };
    let writer = &mut placed;
    let now = (seams.now_ms)();
    if recover_submit {
        let resume = (cause == SealCause::CrashOrphan).then_some(&resolution);
        if let Some(done) = submit::finish_recorded(writer, &admission, now, resume).await? {
            return Ok(done);
        }
    }
    let mut records = Vec::new();
    if cause == SealCause::CrashOrphan {
        let mut resumed = resumed_record(writer, &resolution);
        resumed.redone.clear();
        records.push(Record::Resumed(resumed));
    }
    // The attempt the graceful stop cut, when its transport handed it over in time. Only the
    // run's current step can have one in flight.
    let step_id = run_state(writer).completed_steps + 1;
    if let Some(record) = handed_over_attempt(writer, parts, seams, Some(&admission)).await? {
        records.push(record);
    } else if cause == SealCause::CrashOrphan && continues && step_could_be_in_flight {
        if let Some(record) = Box::pin(stopped_usage::crash_attempt(
            writer,
            parts,
            &seams.bind,
            &admission,
            step_id,
            now,
        ))
        .await?
        {
            records.push(record);
        }
    } else if continues
        && seams
            .shutdown_seal
            .as_ref()
            .is_some_and(|seal| seal.attempted(broca_protocol::StepId(step_id)))
        && attempt::next_attempt(&writer.open_log_records().await?, &run_id, step_id) == 0
    {
        // The step's request may have gone out, and no record of it came back in time. Without a
        // trace the pause below would say that the step sent nothing
        // (`mid_run::restarts_cut_it_unsent`), so the run is recorded as one a crash left.
        let mut resumed = resumed_record(writer, &resolution);
        resumed.redone.clear();
        records.push(Record::Resumed(resumed));
    }
    let resend_limit = if continues {
        let cuts = restart_cuts(writer, &run_id).await?;
        if cuts < RESTART_RESENDS {
            // Messages steered in stay unplaced, for the resume, as at a boundary pause.
            records.push(restart_pause(&run_id, now));
            let mut batch = Some(records);
            let marks_spend_resumes = writer.marks_spend_resumes();
            writer
                .append_with(
                    &mut |_, operations, first_seq| {
                        let mut batch = batch.take().expect("one batch");
                        name_resumed_from(&mut batch, operations, first_seq, marks_spend_resumes);
                        batch
                    },
                    true,
                )
                .await?;
            let mut paused = finished(writer, RunFinishReason::Interrupted);
            paused.paused = Some(PauseReason::Restart);
            return Ok(paused);
        }
        Some(broca_core::seal::restart_loop_error(
            run_state(writer).completed_steps + 1,
            cuts + 1,
        ))
    } else {
        None
    };
    let (close_out, withdrawn) = turn_close_out(writer, &run_id, now, RunFinishReason::Interrupted);
    records.extend(close_out);
    let mut end = run_end(writer, &run_id, RunFinishReason::Interrupted, now);
    if let Record::RunEnd(end) = &mut end {
        for record in &records {
            if let Record::Attempt(attempt) = record {
                if let Some(usage) = attempt.stopped_usage {
                    *end.usage.get_or_insert_with(Default::default) += usage;
                }
            }
        }
        end.interrupt_reason = Some(
            match (&resend_limit, cause) {
                (Some(_), _) => cortexkit_role_llm_runner::run::interrupt_reasons::RESTART_LOOP,
                (None, SealCause::CrashOrphan) => "runner_crash",
                (None, SealCause::Shutdown) => "runner_shutdown",
            }
            .into(),
        );
        let error = match resend_limit {
            Some(error) => Some(error),
            None => (cause == SealCause::CrashOrphan).then(broca_core::seal::crash_orphan_error),
        };
        if let Some(error) = error {
            end.error = Some(
                serde_json::to_value(error)
                    .map_err(|e| LoopError::Parts(e.to_string()))?
                    .into(),
            );
        }
    }
    let stopped_end = records.iter().find_map(|record| match record {
        Record::Attempt(attempt) => stopped_usage::step_end(attempt),
        _ => None,
    });
    records.extend(stopped_end);
    records.push(end);
    append_end(writer, &run_id, records).await?;
    withdraw(seams, &withdrawn).await;
    Ok(finished(writer, RunFinishReason::Interrupted))
}
