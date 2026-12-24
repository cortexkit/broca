//! A tool's answer between its arrival and what the chat keeps of it.
//!
//! The model gets at most [`MAX_MODEL_VISIBLE_BYTES`](tool_result_limit::MAX_MODEL_VISIBLE_BYTES)
//! and [`MAX_MODEL_VISIBLE_LINES`](tool_result_limit::MAX_MODEL_VISIBLE_LINES) of an answer. The
//! `post_tool` hooks subscribed for the tool see it before that cut: one that hides secrets
//! wouldn't recognise a key the cut had gone through, and the model would get the key's first half.
//!
//! So an answer is an [`UncutResult`] from the moment it arrives. No record, event or message takes
//! one, and it doesn't show its text. [`UncutResult::settle`] is the only way to a [`ToolResult`]:
//! it runs the hooks on the whole text and then cuts what they return.

use std::sync::Arc;

use broca_protocol::{
    content::{MediaRef, ResultCut, ToolOutputPart},
    ToolCallId, ToolOutput, ToolResult,
};
use cortexkit_role_llm_runner::{errors::tool_result_reasons::OUTCOME_UNKNOWN, tool_result_limit};
use cortexkit_role_step_transform_provider::answer::Operation;
use cortexkit_role_tool_provider::result::{self as provider_result, ContentPart};

use crate::hooks::{ChainOutput, HookRuntime, Subject, ToolTexts, Trace};

/// A tool's answer that its hooks haven't seen and that may be over the model's limits.
#[derive(Clone)]
pub struct UncutResult(Arc<Answer>);

#[derive(Clone)]
struct Answer {
    /// All the text the runner has of the answer.
    whole: Mapped,
    /// What is left of `whole` within the model's limits, when it is over them.
    over: Option<OverLimits>,
    /// What an older version cut off before it saved the answer, so `whole` ends early.
    gone: Option<ResultCut>,
    /// The runner wrote the result, because the provider gave no answer it could use.
    by_runner: bool,
}

#[derive(Clone)]
struct OverLimits {
    /// The part of the answer that fits, without the cut's note.
    kept: Mapped,
    /// `kept` with the cut's note and counts: what the chat keeps when no hook changes the answer.
    stored: ToolResult,
}

/// A provider's answer in the runner's form.
#[derive(Clone)]
pub struct Mapped {
    pub result: ToolResult,
    /// The positions of the parts that only say in words that a file isn't shown. No tool wrote
    /// them, so they are no text for a hook.
    pub notices: Vec<usize>,
}

impl From<ToolResult> for Mapped {
    fn from(result: ToolResult) -> Self {
        Self {
            result,
            notices: Vec::new(),
        }
    }
}

impl Mapped {
    /// The texts a hook sees, in order: each text part of its own, or the one text of an answer
    /// without parts.
    fn texts(&self) -> Vec<String> {
        match &self.result.output {
            ToolOutput::Parts { parts } => parts
                .iter()
                .enumerate()
                .filter_map(|(at, part)| self.text(at, part))
                .map(str::to_owned)
                .collect(),
            output => vec![output.model_text()],
        }
    }

    fn text<'p>(&self, at: usize, part: &'p ToolOutputPart) -> Option<&'p str> {
        match part {
            ToolOutputPart::Text { text } if !self.notices.contains(&at) => Some(text.as_str()),
            _ => None,
        }
    }

    /// Keeps only the media `captured` for this call; a notice takes the place of any other.
    fn enforce_provenance(&mut self, captured: &[MediaRef]) {
        if let ToolOutput::Parts { parts } = &self.result.output {
            let strange = parts.iter().enumerate().filter(|(_, part)| {
                matches!(part, ToolOutputPart::Media { media } if !captured.contains(media))
            });
            self.notices.extend(strange.map(|(at, _)| at));
        }
        crate::tool_media::enforce_provenance(&mut self.result, captured);
    }
}

/// Which call a result answers, as its hooks are told.
#[derive(Clone, Copy)]
pub struct PostToolCall<'a> {
    /// The run and the step that made the call, also when its result comes days later.
    pub run_id: &'a str,
    pub step_id: u64,
    pub tool: &'a str,
    pub call_key: &'a str,
}

/// A result after its hooks and the cut: what the chat may store and show.
#[derive(Debug, Clone)]
pub struct SettledResult {
    pub result: ToolResult,
    /// The outcome's reason when a hook the plan requires was unavailable and `result` says that
    /// the answer is withheld.
    pub reason: Option<String>,
    /// Which operations the hooks applied and which hooks were unavailable. Never the text from
    /// before the hooks.
    pub hooks: Option<Box<broca_records::record::Hooks>>,
    /// A hook replaced text of the answer or the answer is withheld, so nothing else that its
    /// provider sent with it may be kept either.
    pub taken_out: bool,
}

/// Names the call only, since the text may hold what a hook takes out.
impl std::fmt::Debug for UncutResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UncutResult")
            .field("tool_call_id", self.tool_call_id())
            .field("is_error", &self.is_error())
            .field("over_limits", &self.0.over.is_some())
            .finish_non_exhaustive()
    }
}

/// Measures an answer that arrived as one [`ToolResult`]. One that says it was cut already, as an
/// answer an older version saved, keeps that cut: the text after it is gone.
impl From<ToolResult> for UncutResult {
    fn from(result: ToolResult) -> Self {
        let mut answer = Answer {
            over: None,
            gone: result.cut,
            by_runner: false,
            whole: result.into(),
        };
        if let Some(cut) = answer.gone {
            let stored = answer.whole.result.clone();
            answer.whole = without_note(&stored, &cut).into();
            let kept = answer.whole.clone();
            answer.over = Some(OverLimits { kept, stored });
        } else {
            answer.over = cut_to_limits(&answer.whole.result);
        }
        Self(Arc::new(answer))
    }
}

impl UncutResult {
    /// An answer that its mapper measured and found within the limits. Text the runner put around
    /// it doesn't count.
    pub fn within_limits(whole: impl Into<Mapped>) -> Self {
        Self(Arc::new(Answer {
            whole: whole.into(),
            over: None,
            gone: None,
            by_runner: false,
        }))
    }

    /// An answer over the limits that its mapper cut by the rules for its own form: `whole` is all
    /// of it, `kept` what fits, and `stored` is `kept` with the note and the counts.
    pub fn over_limits(
        whole: impl Into<Mapped>,
        kept: impl Into<Mapped>,
        stored: ToolResult,
    ) -> Self {
        debug_assert!(stored.cut.is_some());
        Self(Arc::new(Answer {
            whole: whole.into(),
            over: Some(OverLimits {
                kept: kept.into(),
                stored,
            }),
            gone: None,
            by_runner: false,
        }))
    }

    /// A result the runner wrote itself, for a call without a usable answer. Hooks see only what a
    /// provider wrote, so none is asked about it, and it is short enough not to be cut.
    pub fn by_runner(result: ToolResult) -> Self {
        Self(Arc::new(Answer {
            whole: result.into(),
            over: None,
            gone: None,
            by_runner: true,
        }))
    }

    /// Whether the hooks subscribed for the call's tool are to be asked about the result. The text
    /// of a refused call is the runner's own, also when it comes back from a record.
    pub fn is_for_hooks(&self) -> bool {
        !self.0.by_runner
            && !self.0.whole.result.refused
            && !self.is_outcome_unknown()
            && !matches!(self.output(), ToolOutput::Json { .. })
    }

    fn output(&self) -> &ToolOutput {
        &self.0.whole.result.output
    }

    pub fn tool_call_id(&self) -> &ToolCallId {
        &self.0.whole.result.tool_call_id
    }

    pub fn is_error(&self) -> bool {
        self.0.whole.result.is_error
    }

    /// The runner's own code of an error result, such as `outcome_unknown`.
    pub fn error_code(&self) -> Option<&str> {
        match self.output() {
            ToolOutput::Error { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    fn nothing_sent(&self) -> bool {
        matches!(
            self.output(),
            ToolOutput::Error {
                nothing_sent: Some(true),
                ..
            }
        )
    }

    /// Whether the call's provider answered it, rather than the runner in its place.
    pub fn answered_by_provider(&self) -> bool {
        !self.nothing_sent()
            && !matches!(
                self.error_code(),
                Some("outcome_unknown" | "not_started" | "module_unavailable")
            )
    }

    /// Whether this is the runner's own text for a call that may have run and has no usable answer.
    pub fn is_outcome_unknown(&self) -> bool {
        self.error_code() == Some(OUTCOME_UNKNOWN)
    }

    /// The runner's own text for a call that may have run and has no usable answer. Any other
    /// result comes back as it was.
    pub fn outcome_unknown(self) -> Result<ToolResult, Self> {
        if self.is_outcome_unknown() {
            Ok(self.0.whole.result.clone())
        } else {
            Err(self)
        }
    }

    /// Names the reason of an error result.
    pub fn with_error_code(mut self, reason: &str) -> Self {
        self.change(|answer| {
            if let ToolOutput::Error { code, .. } = &mut answer.result.output {
                *code = Some(reason.to_owned());
            }
        });
        self
    }

    /// Keeps only the media `captured` for this call (`tool_media::enforce_provenance`).
    pub fn enforce_provenance(&mut self, captured: &[MediaRef]) {
        let holds_media = matches!(self.output(), ToolOutput::Parts { parts }
            if parts.iter().any(|part| matches!(part, ToolOutputPart::Media { .. })));
        if holds_media {
            self.change(|answer| answer.enforce_provenance(captured));
        }
    }

    fn change(&mut self, mut change: impl FnMut(&mut Mapped)) {
        let answer = Arc::make_mut(&mut self.0);
        change(&mut answer.whole);
        if let Some(over) = &mut answer.over {
            change(&mut over.kept);
            let mut stored = Mapped::from(over.stored.clone());
            change(&mut stored);
            over.stored = stored.result;
        }
    }

    /// The result as the chat keeps it: through the `post_tool` hooks subscribed for its tool, then
    /// cut to the model's limits. Without such a hook it is only cut.
    pub async fn settle(
        self,
        hooks: Option<&HookRuntime<'_>>,
        call: PostToolCall<'_>,
    ) -> SettledResult {
        let answer = &*self.0;
        let subscribed =
            hooks.filter(|runtime| self.is_for_hooks() && runtime.plan.post_tool(call.tool));
        let Some(runtime) = subscribed else {
            return SettledResult {
                result: answer.stored().clone(),
                reason: None,
                hooks: None,
                taken_out: false,
            };
        };
        let subject = Subject::post_tool(
            crate::hooks::step_name(call.run_id, call.step_id),
            call.tool,
            self.tool_call_id().0.clone(),
            answer.whole.texts(),
            self.is_error(),
        )
        .with_call_key(call.call_key);
        let output = runtime
            .post_tool_chain(subject, Trace::default(), answer.gone)
            .await;
        answer.after_hooks(output)
    }
}

impl Answer {
    /// What the chat keeps when no hook changes the answer.
    fn stored(&self) -> &ToolResult {
        self.over
            .as_ref()
            .map_or(&self.whole.result, |over| &over.stored)
    }

    fn after_hooks(&self, output: ChainOutput) -> SettledResult {
        let hooks = output.trace.without_subject();
        let stored = self.stored();
        if let Some((provider, _, _)) = &output.refusal {
            return SettledResult {
                result: ToolResult {
                    output: ToolOutput::error(format!(
                        "post_tool_unavailable: {provider}; the call executed, but its result is withheld"
                    )),
                    is_error: true,
                    cut: None,
                    tool_call_id: stored.tool_call_id.clone(),
                    provider_error_code: stored.provider_error_code.clone(),
                    refused: false,
                },
                reason: Some("post_tool_unavailable".into()),
                hooks,
                taken_out: true,
            };
        }
        let changed = !output.operations.is_empty();
        let taken_out =
            (output.operations.iter()).any(|op| matches!(op, Operation::Replace { .. }));
        let (Subject::PostTool { blocks, .. }, Some(texts)) = (output.subject, output.tool_texts)
        else {
            unreachable!("a post-tool chain keeps its subject");
        };
        // Without a change the answer is cut as it is without hooks. But no hook could judge text
        // beyond the bound of a hook call, so such text must not stay. The cut alone doesn't see to
        // that: the runner's own words, such as its notices about files, don't count toward it, and
        // with many of them it keeps more than a hook call holds.
        let own: Vec<&str> = blocks.iter().map(String::as_str).collect();
        let unseen = texts.left_out.is_some() && !self.saw_all_kept(&own, &texts);
        let result = if changed || unseen {
            self.with_texts(&blocks, &texts)
        } else {
            stored.clone()
        };
        SettledResult {
            result,
            reason: None,
            hooks,
            taken_out,
        }
    }

    /// The answer with the texts the hooks left, cut to the model's limits. What hooks added stands
    /// before and after what is left of its own part, and every other part stays where it is.
    fn with_texts(&self, blocks: &[String], texts: &ToolTexts) -> ToolResult {
        let split: Vec<_> = (texts.parts.iter().zip(blocks))
            .map(|(text, block)| text.split(block))
            .collect();
        let own: Vec<&str> = split.iter().map(|(_, own, _)| *own).collect();
        let (kept, cut) = self.kept_texts(&own, texts);
        // Per text part of the whole answer, what stands there now; `None` once it is cut away.
        let count = texts.parts.last().map_or(0, |text| text.index + 1);
        let mut left: Vec<Option<String>> = vec![None; count];
        for ((text, (before, _, after)), kept) in texts.parts.iter().zip(&split).zip(kept) {
            if kept.is_some() || text.has_additions() {
                let kept = kept.unwrap_or_default();
                left[text.index] = Some([before, kept.as_str(), after].concat());
            }
        }
        let whole = &self.whole.result;
        let mut code = self.stored().provider_error_code.clone();
        let output = match &whole.output {
            ToolOutput::Parts { parts } => {
                let mut left = left.into_iter();
                let mut parts: Vec<_> = parts
                    .iter()
                    .enumerate()
                    .filter_map(|(at, part)| match self.whole.text(at, part) {
                        Some(_) => left
                            .next()
                            .flatten()
                            .map(|text| ToolOutputPart::Text { text: text.into() }),
                        None => Some(part.clone()),
                    })
                    .collect();
                if let Some(cut) = &cut {
                    parts.push(note_part(&parts, cut));
                }
                ToolOutput::Parts { parts }
            }
            output => {
                let mut text = left.pop().flatten().unwrap_or_default();
                if let Some(cut) = &cut {
                    push_note(&mut text, cut);
                }
                match output {
                    // The hooks saw the error as the model sees it, with its code among the text.
                    ToolOutput::Error { code: named, .. } => {
                        code = code.or_else(|| named.clone());
                        ToolOutput::error(text)
                    }
                    ToolOutput::Denied { .. } if text.starts_with("denied: ") => {
                        ToolOutput::Denied {
                            reason: text["denied: ".len()..].into(),
                        }
                    }
                    _ => ToolOutput::Text { text: text.into() },
                }
            }
        };
        ToolResult {
            tool_call_id: whole.tool_call_id.clone(),
            output,
            is_error: whole.is_error,
            cut,
            provider_error_code: code,
            // No hook is asked about a refused call (`UncutResult::is_for_hooks`).
            refused: false,
        }
    }

    /// Whether the last hook saw all the text that the cut keeps without hooks. `own` is the text
    /// that is left of each part, without the hooks' additions.
    fn saw_all_kept(&self, own: &[&str], texts: &ToolTexts) -> bool {
        let kept = self.over.as_ref().map_or(&self.whole, |over| &over.kept);
        kept.texts().iter().enumerate().all(|(at, kept)| {
            (texts.parts.iter().zip(own))
                .any(|(text, own)| text.index == at && own.len() >= kept.len())
        })
    }

    /// What stays within the model's limits of `own`, the texts without the hooks' additions, and
    /// what was left out of the answer altogether. `None` stands for a text that is cut away.
    fn kept_texts(
        &self,
        own: &[&str],
        texts: &ToolTexts,
    ) -> (Vec<Option<String>>, Option<ResultCut>) {
        let all = || own.iter().map(|text| Some((*text).to_owned())).collect();
        let replaced = texts.parts.iter().any(|text| text.replaced);
        // The tool's own text is cut as it is without hooks, unless a hook already got less.
        if !replaced && self.saw_all_kept(own, texts) {
            let Some(over) = &self.over else {
                return (all(), None);
            };
            let mut kept = over.kept.texts().into_iter().map(Some).collect::<Vec<_>>();
            let count = texts.parts.last().map_or(0, |text| text.index + 1);
            kept.resize(kept.len().max(count), None);
            let kept = texts.parts.iter().map(|text| kept[text.index].take());
            return (kept.collect(), over.stored.cut);
        }
        match kept_lengths(own) {
            Some((lengths, cut)) => (
                lengths
                    .into_iter()
                    .zip(own)
                    .map(|(kept, text)| kept.map(|kept| text[..kept].to_owned()))
                    .collect(),
                add_cuts(texts.left_out, Some(cut)),
            ),
            None => (all(), texts.left_out),
        }
    }
}

pub(crate) fn add_cuts(first: Option<ResultCut>, second: Option<ResultCut>) -> Option<ResultCut> {
    match (first, second) {
        (Some(first), Some(second)) => Some(ResultCut::new(
            first.lines_omitted + second.lines_omitted,
            first.bytes_omitted + second.bytes_omitted,
        )),
        (first, second) => first.or(second),
    }
}

/// Puts the cut's note after `text`, on a line of its own.
fn push_note(text: &mut String, cut: &ResultCut) {
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(&tool_result_limit::cut_note(cut));
}

/// `result` without the note of the cut it was stored with. A line end before the note stays: the
/// result doesn't say whether the cut put it there.
fn without_note(result: &ToolResult, cut: &ResultCut) -> ToolResult {
    let note = tool_result_limit::cut_note(cut);
    let mut kept = ToolResult {
        cut: None,
        ..result.clone()
    };
    match &mut kept.output {
        ToolOutput::Text { text } => {
            if let Some(before) = text.as_str().strip_suffix(&note) {
                *text = before.to_owned().into();
            }
        }
        ToolOutput::Error { message, .. } => {
            if message.ends_with(&note) {
                message.truncate(message.len() - note.len());
            }
        }
        ToolOutput::Parts { parts } => {
            if matches!(parts.last(), Some(ToolOutputPart::Text { text })
                if text.as_str().trim_start_matches('\n') == note)
            {
                parts.pop();
            }
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => {}
    }
    kept
}

/// Cuts a result by the runner's rules when it is over the model's limits. Media don't count and
/// stay where they are. A denial is the runner's own short text, and JSON isn't cut.
fn cut_to_limits(result: &ToolResult) -> Option<OverLimits> {
    let (kept, stored, cut) = match &result.output {
        ToolOutput::Text { text } => {
            let (kept, cut) = over_limits(text.as_str())?;
            let mut stored = kept.clone();
            push_note(&mut stored, &cut);
            let text = |text: String| ToolOutput::Text { text: text.into() };
            (text(kept), text(stored), cut)
        }
        ToolOutput::Error { message, .. } => {
            let (kept, cut) = over_limits(message)?;
            let mut stored = kept.clone();
            push_note(&mut stored, &cut);
            let error = |text: String| {
                let mut output = result.output.clone();
                if let ToolOutput::Error { message, .. } = &mut output {
                    *message = text;
                }
                output
            };
            (error(kept), error(stored), cut)
        }
        ToolOutput::Parts { parts } => {
            let (kept, cut) = cut_parts(parts)?;
            let mut stored = kept.clone();
            stored.push(note_part(&kept, &cut));
            (
                ToolOutput::Parts { parts: kept },
                ToolOutput::Parts { parts: stored },
                cut,
            )
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => return None,
    };
    let with = |output, cut| ToolResult {
        tool_call_id: result.tool_call_id.clone(),
        output,
        cut,
        provider_error_code: result.provider_error_code.clone(),
        refused: result.refused,
        is_error: result.is_error,
    };
    Some(OverLimits {
        kept: with(kept, None).into(),
        stored: with(stored, Some(cut)),
    })
}

/// What fits of a text over the limits, and what was left out; `None` for one within them.
fn over_limits(text: &str) -> Option<(String, ResultCut)> {
    if text.len() <= tool_result_limit::MAX_MODEL_VISIBLE_BYTES
        && provider_result::text_lines(text) <= tool_result_limit::MAX_MODEL_VISIBLE_LINES
    {
        return None;
    }
    let mut kept = text.to_owned();
    let cut = tool_result_limit::cut_refusal(&mut kept)?;
    kept.truncate(text.len() - cut.bytes_omitted);
    Some((kept, cut))
}

/// The cut's note as a part of its own, which starts a line after the last text of `kept`.
fn note_part(kept: &[ToolOutputPart], cut: &ResultCut) -> ToolOutputPart {
    let mid_line = kept
        .iter()
        .rev()
        .find_map(|part| match part {
            ToolOutputPart::Text { text } => Some(!text.as_str().ends_with('\n')),
            ToolOutputPart::Media { .. } => None,
        })
        .unwrap_or(false);
    let line_end = if mid_line { "\n" } else { "" };
    ToolOutputPart::Text {
        text: format!("{line_end}{}", tool_result_limit::cut_note(cut)).into(),
    }
}

fn cut_parts(parts: &[ToolOutputPart]) -> Option<(Vec<ToolOutputPart>, ResultCut)> {
    let texts: Vec<&str> = parts
        .iter()
        .filter_map(|part| match part {
            ToolOutputPart::Text { text } => Some(text.as_str()),
            ToolOutputPart::Media { .. } => None,
        })
        .collect();
    let (lengths, cut) = kept_lengths(&texts)?;
    let mut lengths = lengths.into_iter();
    let kept = parts
        .iter()
        .filter_map(|part| match part {
            ToolOutputPart::Media { .. } => Some(part.clone()),
            ToolOutputPart::Text { text } => {
                lengths.next().flatten().map(|kept| ToolOutputPart::Text {
                    text: text.as_str()[..kept].to_owned().into(),
                })
            }
        })
        .collect();
    Some((kept, cut))
}

/// How many bytes stay of each of a result's text parts, by the cut's rules for several parts, and
/// what is left out; `None` for a part of which nothing stays. `None` altogether within the limits.
fn kept_lengths(texts: &[&str]) -> Option<(Vec<Option<usize>>, ResultCut)> {
    let cut = tool_result_limit::cut(&mut provider_result::ToolResult::new(
        texts.iter().copied().map(ContentPart::text).collect(),
    ))?;
    let mut left = texts.iter().map(|text| text.len()).sum::<usize>() - cut.bytes_omitted;
    let kept = texts.iter().map(|text| {
        let within = left > 0;
        let kept = left.min(text.len());
        left -= kept;
        within.then_some(kept)
    });
    Some((kept.collect(), cut))
}

#[cfg(test)]
mod tests;
