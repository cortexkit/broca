//! Request-local suppression of reasoning items the Responses API already discarded.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message};
use broca_protocol::request::RenderHistory;
use broca_protocol::{CallOptions, InputTransformation};
use broca_session_store::record::Record;
use broca_session_store::session::{InputReport, SessionError};

use crate::writer::Writer;

/// A session's removed Responses reasoning IDs, projected from existing attempt telemetry.
/// The first reporting step is relative to the current run: `None` means an earlier run.
#[derive(Default)]
pub struct ResponsesReasoningRemovals {
    known: HashMap<String, Option<u64>>,
    /// The ordinal of the first message whose removed items are all known. An item of an earlier
    /// message may be missing; `0` when none is.
    from: u64,
    rendered: Option<RenderedHistory>,
}

struct RenderedHistory {
    base: Arc<RenderHistory>,
    with_removals: Arc<RenderHistory>,
}

impl ResponsesReasoningRemovals {
    pub(crate) fn applies(config: &serde_json::Value) -> bool {
        matches!(
            config.get("family_id").and_then(serde_json::Value::as_str),
            Some("openai_responses" | "openai_responses_chatgpt")
        )
    }

    /// What `reports` say was removed from the message with ordinal `from` and the later ones, as
    /// run `run_id` sees it.
    pub(crate) fn from_reports(run_id: &str, from: u64, reports: &[InputReport]) -> Self {
        let mut removals = Self {
            from,
            ..Self::default()
        };
        for report in reports {
            let step = (report.run_id == run_id).then_some(report.step_id);
            removals.observe(step, &report.telemetry);
        }
        removals
    }

    pub(crate) fn observe_record(&mut self, run_id: &str, record: &Record) {
        let Record::Attempt(attempt) = record else {
            return;
        };
        if let Some(telemetry) = &attempt.telemetry {
            let step = (attempt.run_id == run_id).then_some(attempt.step_id);
            self.observe(step, telemetry);
        }
    }

    fn observe(&mut self, step: Option<u64>, telemetry: &broca_protocol::json::Json) {
        let Some(entries) = crate::billing::reported_input_transformations(telemetry) else {
            return;
        };
        for id in entries.iter().filter_map(removed_id) {
            self.known
                .entry(id.to_owned())
                .and_modify(|first| *first = (*first).min(step))
                .or_insert(step);
        }
    }

    /// Other transformations still warn normally. The first report of a reasoning ID both
    /// adds it to the suppression set and makes it worth warning about.
    pub(crate) fn observe_live(&mut self, step: u64, entry: &InputTransformation) -> bool {
        let Some(id) = removed_id(entry) else {
            return true;
        };
        if self.known.contains_key(id) {
            return false;
        }
        self.known.insert(id.to_owned(), Some(step));
        true
    }

    /// [`Self::apply`] for a request whose prompt is rendered, which may show messages from
    /// before the ones the removals were read for. They are read from the window's start on,
    /// because a view's cut usually hides everything older. A later view may have no cut, though,
    /// and then the prompt holds the sealed messages its edits name. The removals of those are
    /// read here, so the request is the one all the session's reports give.
    pub(crate) async fn cover<W: Writer>(
        &mut self,
        writer: &W,
        run_id: &str,
        opts: &mut CallOptions,
        step: u64,
    ) -> Result<(), SessionError> {
        let Some(ordinal) = self.first_missing(&opts.prompt) else {
            return Ok(());
        };
        let earlier = writer
            .responses_reasoning_removals(run_id, ordinal, None)
            .await?;
        for (id, step) in earlier.known {
            self.known
                .entry(id)
                .and_modify(|first| *first = (*first).min(step))
                .or_insert(step);
        }
        self.from = earlier.from;
        self.apply(opts, step);
        Ok(())
    }

    /// The ordinal of the first message of `prompt` that holds a reasoning item whose removal
    /// wasn't looked for. The messages of a prompt are in session order, each stamped with its
    /// position; a message a view inserted has none, and no reasoning.
    fn first_missing(&self, prompt: &[Message]) -> Option<u64> {
        prompt
            .iter()
            .take_while(|message| {
                message
                    .ordinal
                    .is_none_or(|position| position + 1 < self.from)
            })
            .filter(|message| {
                message
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::RedactedReasoning { .. }))
            })
            .find_map(|message| message.ordinal)
            .map(|position| position + 1)
    }

    pub(crate) fn apply(&mut self, opts: &mut CallOptions, step: u64) {
        if self.known.is_empty() {
            return;
        }
        // A retry of the same step keeps the request it had before any of its own attempts.
        let removed = self
            .known
            .iter()
            .filter(|(_, first)| first.is_none_or(|first| first < step))
            .map(|(id, _)| id);
        let count = removed.clone().count();
        if count == 0 {
            return;
        }
        // The set only grows as a run advances. Reuse the shared episode list until either an
        // item becomes visible to a later step or a seal or view changes the base history.
        if let Some(cached) = self.rendered.as_ref().filter(|cached| {
            Arc::ptr_eq(&cached.base, &opts.render_episodes)
                && cached.with_removals.removed_responses_reasoning.len() == count
        }) {
            opts.render_episodes = Arc::clone(&cached.with_removals);
            return;
        }
        let base = Arc::clone(&opts.render_episodes);
        Arc::make_mut(&mut opts.render_episodes).removed_responses_reasoning =
            removed.cloned().collect::<HashSet<_>>();
        self.rendered = Some(RenderedHistory {
            base,
            with_removals: Arc::clone(&opts.render_episodes),
        });
    }
}

/// Responses identifies the removed reasoning item with `id`, not a transcript position.
/// Missing identifiers and any other kind of transformation are diagnostic evidence only.
fn removed_id(entry: &InputTransformation) -> Option<&str> {
    match (
        entry.kind.as_deref(),
        entry.action.as_deref(),
        entry.id.as_deref(),
    ) {
        (Some("reasoning"), Some("removed"), Some(id)) if !id.is_empty() => Some(id),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
