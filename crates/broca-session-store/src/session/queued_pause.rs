//! Preflight for routing admission pauses, before publishing any record feature.

use super::{Session, SessionBackend, SessionError};
use crate::fold::operations::Run;
use crate::record::{moved_at_a_wall, InvalidRoutingAdmission, Pause, Record, RunStart};

use SessionError::QueuedAdmissionRefused as refuse;

impl<B: SessionBackend> Session<B> {
    /// Validates pauses in the proposed batch only. Returns whether to fence routing evidence.
    pub(super) async fn check_routing_admission_records(
        &self,
        records: &[Record],
        first_seq: u64,
        marked_close: bool,
    ) -> Result<bool, SessionError> {
        let mut evidence = false;
        for (index, record) in records.iter().enumerate() {
            let Record::Pause(pause) = record else {
                continue;
            };
            evidence |= pause.routing_admission.is_some();
            pause
                .validate_unsettled()
                .map_err(SessionError::InvalidUnsettledWait)?;
            if pause.reason == broca_protocol::PauseReason::SpendingUnsettled {
                // This reader never replays the saved request. The spend-limit admission
                // checks require a limit answer, which a wait for earlier spending cannot provide.
                continue;
            }
            if marked_close && index + 1 == records.len() {
                // The start check already matched the closing pause against the saved question.
                continue;
            }
            if pause.is_routing_admission_question() {
                let saved = self
                    .operations
                    .run
                    .as_ref()
                    .filter(|run| run.run_id == pause.run_id);
                if let Some((run, start)) = saved.and_then(|run| Some((run, run.start.as_ref()?))) {
                    let marker = start
                        .queued_placement_id()
                        .map_err(|_| refuse("invalid queued placement marker"))?;
                    if marker.is_some() {
                        self.check_later_marked_pause(
                            run,
                            start,
                            pause,
                            &records[..index],
                            first_seq,
                        )
                        .await?;
                        continue;
                    }
                }
                if pause.claims_second_admission() {
                    return Err(SessionError::InvalidRoutingAdmission(
                        InvalidRoutingAdmission,
                    ));
                }
            }
            if pause.routing_admission.is_some() {
                pause
                    .validate_admission_boundary()
                    .map_err(SessionError::InvalidRoutingAdmission)?;
            }
        }
        Ok(evidence)
    }

    async fn check_later_marked_pause(
        &self,
        run: &Run,
        start: &RunStart,
        pause: &Pause,
        preceding: &[Record],
        first_seq: u64,
    ) -> Result<(), SessionError> {
        if run.finished.is_some()
            || preceding
                .iter()
                .any(|record| matches!(record, Record::RunStart(_) | Record::RunEnd(_)))
        {
            return Err(refuse(
                "a second admission pause requires an open marked run",
            ));
        }

        let run_id = &run.run_id;
        let refrozen = preceding
            .iter()
            .rev()
            .find_map(|record| match record {
                Record::ConfigRefrozen(config) if config.run_id == *run_id => {
                    Some(&config.render_config)
                }
                _ => None,
            })
            .or_else(|| run.refrozen_render.as_ref()?.get("render_config"));
        let original;
        let render = if let Some(refrozen) = refrozen {
            refrozen
        } else {
            original = self.queued_start_render(start).await?;
            &original
        };
        let admission = pause
            .validated_routing_admission_for_start(start, render)
            .ok()
            .flatten()
            .ok_or(refuse("invalid routing pause for the marked run"))?;

        let has_account = run.refrozen_auth.is_some()
            || preceding.iter().any(
                |record| matches!(record, Record::AuthRefrozen(auth) if auth.run_id == *run_id),
            );
        if admission.params.decision_id != start.route_decision_id
            && (!has_account
                || !moved_at_a_wall(
                    run_id,
                    self.kept_run_records(run_id)
                        .iter()
                        .map(|(seq, record)| (*seq, record))
                        .chain((first_seq..).zip(preceding)),
                ))
        {
            return Err(refuse("routing decision changed without an account move"));
        }
        if !has_account {
            let earlier = preceding.iter().rev().find_map(|record| match record {
                Record::Pause(earlier) if earlier.run_id == *run_id => Some(earlier),
                _ => None,
            });
            let stored;
            let previous = if let Some(earlier) = earlier {
                earlier
            } else {
                stored = self
                    .newest_pause(run_id)
                    .await
                    .map_err(|_| refuse("could not read the previous routing pause"))?
                    .ok_or(refuse("no previous routing pause for the marked run"))?;
                &stored.1
            };
            if previous.routing_admission != pause.routing_admission
                || !matches!(
                    previous.validated_routing_admission_for_start(start, render),
                    Ok(Some(_))
                )
            {
                return Err(refuse(
                    "marked routing request changed before an account was recorded",
                ));
            }
        }
        Ok(())
    }
}
