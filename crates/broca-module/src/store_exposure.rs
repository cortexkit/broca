//! How the llm-runner surface exposes what a session kept in the session store holds.
//!
//! **Replies.** The model is shown a number in front of each part (`§N§`) and often starts its
//! own reply with one. The stored message keeps what the model wrote; every caller-facing
//! exposure of it serves the text cleaned of tag notation when its run cleans replies, or when
//! an imported reply is shown in a session using part numbers. [`served_message`] cleans for
//! `session.read` in every mode, `session.history` (whose pages are `session.read` pages), and
//! the final message `run.result` and `send.status` carry. Only the model's text parts change;
//! ids, ordinals, part keys and tags don't. Subscribers' `assistant_message` units still carry
//! the stored text on both storages, live and replayed alike.
//!
//! **History version.** Serving replies cleaned that earlier builds served with their tags is a
//! history rewrite, which the runner contract marks by raising `history_version` before the
//! changed bytes are served. Nothing stored changes, so the raise is an offset: every read a
//! client caches by version serves [`served_history_version`] of the head's stored version, and
//! a caller's version is read back through [`stored_history_version`]. An older build serves the
//! stored version with raw text again, which is what that version meant. Ids that name stored
//! state keep the stored version: an output-reference id names stored tool output, which
//! cleaning never changes, so an id handed out before stays valid. The compaction provider's
//! surface (`session.entries` and the rest of its route) carries no history version and is
//! unaffected.

use std::borrow::Cow;

use broca_protocol::Message;
use broca_session_store::{fold::operations::Operations, record::EntryFacts};

/// How many times this runner has changed how it exposes the replies a session kept in the new
/// storage holds, without changing what is stored: the offset between a session's stored history
/// version and the one the llm-runner surface serves. It is 1 since replies are served cleaned of
/// tag notation where their run cleans them. Session-specific changes use a separate offset so
/// they don't invalidate cached pages for unrelated sessions.
pub const EXPOSURE_EPOCH: u64 = 1;

/// A separate range for pages that clean imported replies. This bit is within JSON's exact
/// integer range and above any history version a session can reach by reverting. Keeping the
/// ranges disjoint lets output references recover the stored version from a pinned page without
/// consulting the session's current policy.
const IMPORT_DISPLAY_EPOCH: u64 = 1 << 52;

/// The base llm-runner history version for a session whose head stores `stored`.
///
/// Use it only where a client caches what it reads by version: the `history_version` that
/// `session.read`, `session.head`, `session.history` (and its cursors) and an import's reply
/// serve, and the version a caller sends back with `after_mid`. Never use it for anything that
/// scopes an id or names stored state: output-reference ids, subscribe cursors and compaction
/// entries name the stored transcript and keep the stored version.
pub fn served_history_version(stored: u64) -> u64 {
    stored.saturating_add(EXPOSURE_EPOCH)
}

/// A policy flip changes the displayed version even without a revert. Turning cleaning off can
/// revisit an earlier value if the stored version did not advance; at that value the same stored
/// bytes are served again, and the client sees a version change at each flip.
pub(crate) fn display_history_version(stored: u64, clean_imports: bool) -> u64 {
    let version = served_history_version(stored);
    if clean_imports {
        version.saturating_add(IMPORT_DISPLAY_EPOCH)
    } else {
        version
    }
}

/// The stored history version a caller's `served` version names, or `None` when it names none
/// this build serves (one from before the epoch was raised), which no session's history matches.
/// Output-reference ids are scoped by it (`ServeHandler::output_ref_history_version`), so an id
/// handed out before the epoch was raised still names the same stored transcript.
pub fn stored_history_version(served: u64) -> Option<u64> {
    let base = served.checked_sub(IMPORT_DISPLAY_EPOCH).unwrap_or(served);
    base.checked_sub(EXPOSURE_EPOCH)
}

/// An import seed has no render plan. A view installed before the first model step lets a
/// moved session show clean replies before its first run. A real run freezes its `render_tags`
/// choice, including the plan's setting, directly on its start record.
pub(crate) fn clean_imports(operations: &Operations) -> bool {
    operations.imported_ids.is_some()
        && (operations
            .view_applied
            .as_ref()
            .is_some_and(|view| view.step_id == 0 && view.view.version == 1)
            || operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .and_then(|start| start.run_choices.as_ref())
                .and_then(|choices| choices["config"]["render_tags"].as_bool())
                == Some(true))
}

/// This policy is for display only. Imported entries have no writing run; native entries
/// keep using the cleaning fact their own run recorded, even if a later run changes policy.
pub(crate) fn clean_entry(facts: &EntryFacts, clean_imports: bool) -> bool {
    facts.clean_reply || (clean_imports && !facts.native && facts.run_id.is_none())
}

/// `message` as the llm-runner surface serves it: cleaned of tag notation if the display
/// policy says to clean it, otherwise unchanged.
pub fn served_message(message: &Message, clean_reply: bool) -> Cow<'_, Message> {
    broca_protocol::tags::exposed_reply(message, clean_reply)
}
