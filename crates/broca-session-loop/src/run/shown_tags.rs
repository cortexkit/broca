use super::*;

/// A new run starts numbering after the highest part number shown in the prompt,
/// with each message numbered under the rules
/// of the run that placed it. Only a run that renders numbers counts anything, so a session
/// that has never rendered stays at 0.
///
/// Counted over the window. A window that doesn't start at the session's first message has had
/// numbers sealed out with the history before it, which isn't modelled yet. Only an archive
/// session (`SessionFacts::archive`) keeps the highest number of every message it holds, sealed
/// or not, and of those before its first one, so a run there starts above all of them.
pub(super) async fn shown_high<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    checked: bool,
    facts: &RunFacts,
) -> Result<u64, LoopError> {
    let conversation = writer.conversation();
    let start = conversation.window_start();
    // History before the window was sealed at a compaction cut, whose marker records the highest
    // number shown through it; numbers never change at a cut.
    let sealed = start > conversation.first_ordinal();
    let sealed_high = match (sealed, &conversation.marker) {
        (false, _) => 0,
        (true, Some(marker)) => marker.checkpoint,
        (true, None) if conversation.session.archive => 0,
        (true, None) => {
            return Err(LoopError::Unsupported(
                "a new run after history was sealed without a compaction cut",
            ))
        }
    };
    // Each window run's frozen choices: whether it rendered numbers (its start's run config), and
    // whether its replies were cleaned (that and its render config).
    // A request lists the runs sealed before the window first; only the window's own place
    // messages here.
    let rendered = if checked {
        signed_floor::render_episodes_checked(writer, parts).map_err(signed_floor::before_start)?
    } else {
        render_episodes(writer, parts)?
    };
    let window_runs = &rendered[conversation.sealed_episodes.len()..];
    // A run that keeps earlier reasoning reads each run's tool set too, right after this
    // (`signed_floor::old_tool_floor`): both come from one read of the run's start.
    let ask = if checked {
        run_facts::Ask::Tags
    } else {
        run_facts::Ask::ToolSetIfReadable
    };
    run_facts::learn(writer, parts, facts, conversation.episodes.iter(), ask).await?;
    let mut runs = Vec::new();
    for (episode, render_input) in conversation.episodes.iter().zip(window_runs) {
        let render = run_facts::of(writer, parts, facts, &episode.run_id, ask)
            .await?
            .ok_or_else(|| run_facts::no_start("window", &episode.run_id))?
            .render_tags;
        let clean =
            broca_core::compaction_v2::metadata::clean_replies(render, &render_input.frozen_config);
        runs.push(((episode.start - 1) as usize, render, clean));
    }
    let mut high = sealed_high;
    // The run that placed a message is the last one starting at or before it. Runs are in the
    // order they started and messages in the order they were placed, so one pass finds each.
    let mut placing = (false, false);
    let mut next_run = runs.iter().peekable();
    for (index, message) in conversation.messages.iter().enumerate() {
        let facts = conversation
            .entries
            .get(index)
            .and_then(|entry| entry.facts.as_ref())
            .map(AsRef::as_ref);
        if let Some(base) = facts.and_then(|facts| facts.runner_tag_base) {
            high = high.max(base);
        }
        let index = index + (start - 1) as usize;
        while let Some((_, render, clean)) = next_run.next_if(|(first, _, _)| *first <= index) {
            placing = (*render, *clean);
        }
        let (render, clean) = placing;
        let cleaning = facts
            .and_then(|facts| facts.reply_cleaning)
            .unwrap_or_default();
        high = crate::window_shape::runner_high(
            message,
            ComputedRules { render, clean },
            cleaning,
            high,
        )
        .map_err(|_| LoopError::Unsupported("part numbers past the numbering limit"))?;
    }
    if conversation.session.archive {
        // An imported message can list its numbers, or name a base its import's run counts no
        // parts after, and the walk above sees neither.
        let given = crate::entries::lifetime_tag_high(conversation, writer.operations())
            .map_err(|error| LoopError::Session(SessionError::Fold(error)))?;
        high = high.max(given);
    }
    Ok(high.max(writer.retired_tag_floor().saturating_sub(1)))
}

#[cfg(test)]
mod tests;
