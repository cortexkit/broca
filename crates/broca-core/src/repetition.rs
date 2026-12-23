//! Repetition guidance reconstructed from raw tool results without changing durable history.

use crate::tool_repetition::{RepetitionFold, RepetitionObserver, WarningRules};
use broca_protocol::{ContentBlock, Message, ToolOutput, ToolResult};

pub(crate) fn append_repetition_guidance(result: &mut ToolResult, guidance: &str) {
    const LABEL: &str = "Tool repetition guidance: ";
    let suffix = format!("\n\n{LABEL}{guidance}");

    match &mut result.output {
        ToolOutput::Parts { parts } => parts.push(broca_protocol::ToolOutputPart::Text {
            text: suffix.into(),
        }),
        ToolOutput::Text { text } => *text = text.appended(&suffix),
        ToolOutput::Denied { reason } => reason.push_str(&suffix),
        ToolOutput::Error { message, .. } => message.push_str(&suffix),
        ToolOutput::Json { value } => {
            // Structured outputs have no metadata slot. Preserve their JSON text before the note;
            // this copy is provider-facing only, while the durable result remains structured.
            let text = format!("{value}{suffix}");
            result.output = ToolOutput::Text { text: text.into() };
        }
    }
}

/// Recreate guidance that an uninterrupted run retained in its in-memory prompt. Replay
/// deliberately reconstructs only the tool-owned output from the log, so this folds raw
/// result copies in source order and decorates those copies without changing durable
/// history.
///
/// Pass one episode's model-step messages, excluding other episodes' messages and the
/// episode's initial input. Each call starts fresh repetition counters. The slice must
/// contain raw, undecorated tool outputs: applying this fold twice would duplicate warnings.
/// Offline renderers use this same fold so their reconstructed inputs receive exactly the
/// decoration the run loop sends to the provider.
pub fn restore_repetition_guidance(prompt: &mut [Message], rules: WarningRules) {
    restore_guidance_with_originals(prompt, 0, None, rules);
}

/// [`restore_repetition_guidance`] for a run whose earlier steps aren't in `prompt`: counting
/// starts from `seed`, the run's [`repetition_checkpoint`] just before `prompt`'s first message,
/// so the warnings are the ones the whole run would get. False, with nothing changed, when the
/// checkpoint was taken under other warning rules or doesn't read as one.
pub fn restore_repetition_guidance_seeded(
    prompt: &mut [Message],
    seed: &crate::tool_repetition::RepetitionCheckpoint,
    rules: WarningRules,
) -> bool {
    let Some(mut guidance) = RepetitionGuidance::seeded(seed, rules) else {
        return false;
    };
    for message in prompt.iter_mut() {
        guidance.guide(message);
    }
    true
}

/// [`restore_repetition_guidance`] one message at a time, for a caller that keeps a run's
/// guided prompt and adds each new message as it comes: guiding a run's model-step messages
/// one by one, in order, gives each the warnings the whole-slice fold gives it.
#[derive(Clone)]
pub struct RepetitionGuidance(RepetitionFold);

impl RepetitionGuidance {
    /// Fresh counters, for a run's first model-step message.
    pub fn new(rules: WarningRules) -> Self {
        Self(RepetitionFold::default().with_rules(rules))
    }

    /// Counters continuing from `seed`, as [`restore_repetition_guidance_seeded`] starts. `None`
    /// when the checkpoint was taken under other warning rules or doesn't read as one.
    pub fn seeded(
        seed: &crate::tool_repetition::RepetitionCheckpoint,
        rules: WarningRules,
    ) -> Option<Self> {
        RepetitionFold::seeded(seed).map(|fold| Self(fold.with_rules(rules)))
    }

    /// Counts `message`, raw, then adds to its tool results the warnings due.
    pub fn guide(&mut self, message: &mut Message) {
        for (index, verdict) in self.0.push(message) {
            if let Some(guidance) = verdict.guidance() {
                if let ContentBlock::ToolResult(result) = &mut message.content[index] {
                    append_repetition_guidance(result, &guidance);
                }
            }
        }
    }
}

/// What [`repetition_checkpoint`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepetitionCheckpointTaken {
    /// The counters after the steps given.
    Taken(crate::tool_repetition::RepetitionCheckpoint),
    /// An assistant's calls among the steps still wait for their results. A checkpoint keeps no
    /// call text to pair them with, so none can be taken there.
    CallsWaiting,
    /// The seed doesn't read as a checkpoint under the current warning rules.
    SeedRejected,
}

/// The repetition counters after a run's raw, undecorated steps `prompt`, from its first step,
/// continuing from `seed` when the run's steps before `prompt` were counted already.
pub fn repetition_checkpoint(
    prompt: &[Message],
    seed: Option<&crate::tool_repetition::RepetitionCheckpoint>,
) -> RepetitionCheckpointTaken {
    let mut fold = match seed {
        Some(seed) => match RepetitionFold::seeded(seed) {
            Some(fold) => fold,
            None => return RepetitionCheckpointTaken::SeedRejected,
        },
        None => RepetitionFold::default(),
    };
    for message in prompt {
        fold.push(message);
    }
    match fold.checkpoint() {
        Some(checkpoint) => RepetitionCheckpointTaken::Taken(checkpoint),
        None => RepetitionCheckpointTaken::CallsWaiting,
    }
}

pub(crate) fn restore_guidance_with_originals(
    prompt: &mut [Message],
    base: usize,
    mut originals: Option<&mut crate::compaction::OriginalMessages>,
    rules: WarningRules,
) -> RepetitionObserver {
    let mut fold = RepetitionFold::default().with_rules(rules);
    for (index, message) in prompt.iter_mut().enumerate() {
        let verdicts = fold.push(message);
        let original = originals
            .as_ref()
            .filter(|_| !verdicts.is_empty())
            .map(|_| message.clone());
        for (block_index, verdict) in verdicts {
            if let Some(guidance) = verdict.guidance() {
                if let ContentBlock::ToolResult(result) = &mut message.content[block_index] {
                    append_repetition_guidance(result, &guidance);
                }
            }
        }
        if let (Some(originals), Some(original)) = (originals.as_deref_mut(), original) {
            originals.retain_change(base + index, original, message);
        }
    }
    fold.into_observer()
}
