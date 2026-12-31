//! Generated conversation fold states, for the checkpoint property tests. They live here because
//! a held tool turn is private to the fold.

use super::{
    Conversation, Delivered, EntryState, Episode, HighMarks, OpenSources, PersistentDeadline,
    ToolRepetitionState, ToolTurn, WindowChanges,
};
use crate::fuzzing::gen::{fields, plain_notice};

/// A fold's own record of its changes, which no checkpoint carries: a new one.
impl crate::fuzzing::gen::Gen for WindowChanges {
    fn gen(_: &mut crate::fuzzing::gen::G<'_>) -> Self {
        Self::default()
    }
}

/// Where a held tool turn's records were, which no checkpoint carries: not known.
impl crate::fuzzing::gen::Gen for OpenSources {
    fn gen(_: &mut crate::fuzzing::gen::G<'_>) -> Self {
        Self::default()
    }
}

impl crate::fuzzing::gen::Gen for ToolRepetitionState {
    fn gen(_: &mut crate::fuzzing::gen::G<'_>) -> Self {
        Self::default()
    }
}

fields!(Delivered {
    part,
    notice,
    text,
    send_id,
    ride
} then |mut delivered: Delivered| {
    plain_notice(&mut delivered.notice);
    delivered
});
fields!(EntryState {
    facts,
    delivered,
    turn,
    fallback_reasoning
});
fields!(Episode {
    run_id,
    start,
    first_user,
    render_config,
    render_key,
    first_model_answer,
});
fields!(ToolTurn {
    assistant,
    calls,
    replies
});
fields!(Conversation {
    messages,
    open,
    appends_in_conversation,
    marker,
    placed,
    entries,
    open_entry,
    window_pending,
    render_config,
    episodes,
    render_key,
    sealed_episodes,
    window_repetition,
    first_protocol_compaction,
    human_prompts,
    joined_through,
    persistent_notes,
    latest_deadline,
    high_marks,
    changes,
    open_sources,
    tool_repetition,
} runtime { session, episode_switch, copied_model_boundaries });

fields!(HighMarks { number, runner });
fields!(PersistentDeadline {
    ordinal,
    item_id,
    deadline
});
