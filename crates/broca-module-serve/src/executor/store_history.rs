use super::{PersonaHistory, PriorRunView};
use broca_session_loop::writer::Writer as _;

/// What a store run's admission reads from the session: its latest run and that run's
/// config, rebuilt from the run's start and setup parts, the persona's history and
/// the seq of its last record.
pub(super) struct StoreHistory {
    pub(super) prior_run: Option<PriorRunView>,
    pub(super) persona: PersonaHistory,
    pub(super) head_seq: u64,
}

pub(super) async fn store_history(
    writer: &broca_session_loop::shared::ActorWriter,
    parts: &dyn broca_session_loop::parts::Parts,
) -> Result<StoreHistory, broca_session_loop::LoopError> {
    // A refreeze of the account marks a move at a quota wall only when no resume wrote it
    // (see `moved_at_a_wall`). An unfinished run's records are all in the open log; one that
    // can't be read counts as no move, so the run keeps the account it recorded.
    let moved = match writer.operations().run.as_ref() {
        Some(run) if run.refrozen_auth.is_some() && run.finished.is_none() => writer
            .open_run_tail(&run.run_id, 0)
            .await
            .is_ok_and(|records| {
                broca_session_loop::account_move::moved_at_a_wall(&run.run_id, &records)
            }),
        _ => false,
    };
    let prior_run = match writer.operations().run.as_ref() {
        Some(run) => {
            let start = run.start.as_ref().ok_or_else(|| {
                broca_session_loop::LoopError::Parts(format!(
                    "the run {} has no start in the session",
                    run.run_id
                ))
            })?;
            let config = broca_session_loop::run::read_for_run(parts, |parts| {
                broca_session_loop::run::run_config_of_run(run, parts)
            })?;
            // The session's record of a schema refusal outlives the process memo of refusals.
            broca_provider::structured_output::remember_session_refusal(
                &config.frozen_render_config,
                run.structured_downgraded,
            );
            Some(PriorRunView {
                run_id: broca_protocol::RunId(run.run_id.clone()),
                config,
                idle: run.finished.is_some(),
                moved,
                records_account_change:
                    broca_session_loop::account_move::resume_can_record_account_change(run),
                routed_limits: start.has_routed_limits(),
            })
        }
        None => None,
    };
    let conversation = writer.conversation();
    // The session's first run is the first of its sealed runs, if any were sealed.
    let first_run = conversation
        .sealed_episodes
        .iter()
        .chain(conversation.episodes.iter())
        .find(|episode| episode.first_user.is_some());
    let (first_user, first_user_sealed) = match first_run.and_then(|episode| episode.first_user) {
        None => (None, false),
        // In the window, read back whole if its content was released.
        Some(ordinal) if ordinal >= conversation.window_start() => {
            let message = writer
                .window_message_whole(ordinal)
                .await
                .map_err(broca_session_loop::LoopError::Session)?;
            (
                Some(broca_protocol::content::Message::clone(&message)),
                false,
            )
        }
        Some(_) => (None, true),
    };
    Ok(StoreHistory {
        prior_run,
        persona: PersonaHistory {
            first_user,
            first_user_sealed,
            human_prompts: conversation.human_prompts,
        },
        head_seq: writer.next_seq().saturating_sub(1),
    })
}
