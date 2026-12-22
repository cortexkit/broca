//! What a run's start reads of each earlier run's start record, read once for as long as the
//! session is open (see `broca_core::compaction_v2::between_runs`).

use super::*;
use broca_core::compaction_v2::between_runs::RunFact;
use broca_session_store::fold::conversation::Conversation;

/// What a caller of [`of`] reads.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Ask {
    /// The run's part-number choices.
    Tags,
    /// Those, and its tool set for a later caller, whose own call answers a tool set that can't
    /// be read.
    ToolSetIfReadable,
    /// Its tool set, or why it can't be read.
    ToolSet,
}

/// The facts the session `seams` runs keeps, or none for a run whose owner keeps nothing.
pub(super) fn held<P, T>(seams: &Seams<'_, P, T>) -> Arc<RunFacts> {
    seams
        .compaction_session
        .as_ref()
        .map(|session| Arc::clone(&session.run_facts))
        .unwrap_or_default()
}

/// The facts of the run `run_id`; `None` when the session holds no start for it.
pub(super) async fn of<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    facts: &RunFacts,
    run_id: &str,
    ask: Ask,
) -> Result<Option<RunFact>, LoopError> {
    if let Some(known) = facts
        .get(run_id)
        .filter(|known| ask == Ask::Tags || known.tool_set.is_some())
    {
        return Ok(Some(known));
    }
    let Some(start) = writer.run_start(run_id).await? else {
        return Ok(None);
    };
    let config = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("config"));
    let fact = RunFact {
        render_tags: config.is_some_and(|config| config["render_tags"].as_bool().unwrap_or(false)),
        computed_tags: config
            .and_then(|config| config.get("computed_tags"))
            .cloned(),
        tool_set: match ask {
            Ask::Tags => None,
            Ask::ToolSetIfReadable => start_config::tool_set_of_start(&start, parts).ok(),
            Ask::ToolSet => Some(start_config::tool_set_of_start(&start, parts)?),
        },
    };
    facts.put(run_id, fact.clone());
    Ok(Some(fact))
}

/// The error of a run that `names` lists and the session holds no start for.
pub(super) fn no_start(names: &str, run_id: &str) -> LoopError {
    LoopError::Parts(format!(
        "the {names} names run {run_id} but the session holds no start for it"
    ))
}

/// Keeps only the facts a later run start asks for: those of the runs `conversation` lists.
pub(super) fn trim(facts: &RunFacts, conversation: &Conversation) {
    facts.retain(signed_floor::starts(conversation).map(|episode| episode.run_id.as_str()));
}
