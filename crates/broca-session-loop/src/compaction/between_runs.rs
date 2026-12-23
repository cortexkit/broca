//! What a step boundary does with a waiting view and a waiting cut, for a session whose owner needs
//! it done while no run is going and none will start: a chat that is about to move to another
//! harness is described by the view that applies, and its closed messages by its sealed history.

use cortexkit_role_compaction::notice::Event;

use super::*;

/// The step a view is recorded as applied at when no step applied it. Steps count from 1. An
/// import that installs a session's first view records it the same way.
pub const NO_STEP: u64 = 0;

fn ctx(session: &Arc<v2::session::Session>) -> Ctx {
    Ctx {
        session: Arc::clone(session),
        provider: String::new(),
        preset: String::new(),
        earlier: None,
        window: WindowTranscript::default(),
    }
}

/// Whether the provider handed over a view newer than the applied one, or the applied view has a
/// cut whose marker a crash kept from being written.
fn boundary_owes<W: Writer>(writer: &W, state: &State) -> bool {
    let operations = writer.operations();
    let version = |slot: Option<u64>| slot.unwrap_or(0);
    let accepted = version(operations.view_accepted.as_ref().map(|view| view.version));
    let applied = version(
        operations
            .view_applied
            .as_ref()
            .map(|slot| slot.view.version),
    );
    accepted > applied
        || (state
            .applied()
            .is_some_and(|view| v2::views::cut_through(view).is_some())
            && writer
                .conversation()
                .marker
                .as_ref()
                .is_none_or(|marker| marker.view_version != applied))
}

/// Applies the newest view the provider handed over, or leaves it unapplied when it no longer fits,
/// by the rules of [`apply_boundary`] and under the settings of the session's latest run. Writes
/// nothing when no newer view waits, so asking again is free. `Ok(false)` when the view was refused.
///
/// The next step refuses that view again and tells the provider then, as if nobody had asked here.
pub async fn apply_between_runs<W: Writer>(
    writer: &mut W,
    parts: &dyn crate::parts::Parts,
    bind: &BindIdentity,
    session: &Arc<v2::session::Session>,
) -> Result<bool, LoopError> {
    if writer.operations().view_accepted.is_none() {
        return Ok(true);
    }
    if !session.is_initialized() {
        let state = restore_live(writer, bind).await?;
        session.restore(state).await;
    }
    if !boundary_owes(writer, &*session.state.lock().await) {
        return Ok(true);
    }
    let admission = crate::run::latest_settings(writer, parts).await?;
    let transcript = transcript(writer, &ctx(session)).await?;
    let entries = &transcript.entries;
    let floor = crate::run::signed_floor(writer, parts, &mut Default::default()).await?;
    let through = floor_through(writer, entries, floor).await?;
    let conditions = conditions_for(writer, &admission, entries, false, through.as_deref())
        .map_err(LoopError::Parts)?;
    let journal =
        StoreJournal::new(writer, bind).with_note_route(&admission, floor, &transcript.sealed);
    let events = session
        .state
        .lock()
        .await
        .apply(
            &journal,
            v2::state::Boundary {
                step: NO_STEP,
                entries,
                rules: &conditions.rules,
                floor: v2::host::view_floor(&conditions),
                plan_version: view_plan_version(&admission),
                next_mid: NEXT_MID,
            },
        )
        .await
        .map_err(LoopError::Parts)?;
    let mut fits = true;
    for event in events {
        if matches!(event, Event::ViewRefused { .. }) {
            fits = false;
        } else {
            session.runtime.event(event);
        }
    }
    Ok(fits)
}

/// Whether the applied view has a cut whose earlier history isn't sealed yet, as far as this
/// process knows (see [`cut_to_seal`]).
pub fn cut_waits<W: Writer>(writer: &W, session: &Arc<v2::session::Session>) -> bool {
    cut_to_seal(writer, &ctx(session)).is_some()
}

/// Seals the history before the applied view's cut, as the end of a run does, if a cut is waiting.
pub async fn seal_between_runs<W: Writer>(
    writer: &mut W,
    parts: &dyn crate::parts::Parts,
    session: &Arc<v2::session::Session>,
    now_ms: u64,
) -> Result<(), LoopError> {
    let ctx = ctx(session);
    let Some(ordinal) = cut_to_seal(writer, &ctx) else {
        return Ok(());
    };
    let admission = crate::run::latest_settings(writer, parts).await?;
    let after_input = crate::repetition::after_input(&admission.render_config);
    seal_before(writer, &ctx, ordinal, after_input, now_ms).await?;
    session.sealed_at(ordinal, writer.conversation().window_start());
    Ok(())
}
