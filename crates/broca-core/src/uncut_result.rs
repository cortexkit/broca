//! A tool's answer between its arrival and what the chat keeps of it.
//!
//! The model gets at most [`MAX_MODEL_VISIBLE_BYTES`](tool_result_limit::MAX_MODEL_VISIBLE_BYTES)
//! and [`MAX_MODEL_VISIBLE_LINES`](tool_result_limit::MAX_MODEL_VISIBLE_LINES) of an answer. The
//! `post_tool` hooks subscribed for the tool see it before that cut: one that hides secrets
//! wouldn't recognise a key the cut had gone through, and the model would get the key's first half.
//!
//! So an answer is an [`UncutResult`] from the moment it arrives. No record, event or message takes
//! one, and it doesn't show its text. [`UncutResult::settle`] is the only way to a [`ToolResult`]:
//! it runs the hooks on the whole text and then cuts what they return. The shared crate's
//! [`HookedResult`] keeps the text while the hooks change it and makes the cut. This module puts an
//! answer into that form and back.

use std::sync::Arc;

use broca_protocol::{
    content::{MediaRef, ResultCut, ToolOutputPart},
    ToolCallId, ToolOutput, ToolResult,
};
use cortexkit_role_llm_runner::{
    errors::tool_result_reasons::OUTCOME_UNKNOWN,
    saved_output,
    tool_result_limit::{self, HookedResult},
};
use cortexkit_role_step_transform_provider::answer::Operation;
use cortexkit_role_tool_provider::result::{self as provider_result, ContentPart, ImageContent};
use serde_json::{Map, Value};

use crate::hooks::{HookRuntime, Subject};
use crate::saved_output::OutputSaver;
use crate::tool_media::ArrivedFiles;
use crate::tool_plane::BatchCtx;

/// A tool's answer that its hooks haven't seen and that may be over the model's limits.
#[derive(Clone)]
pub struct UncutResult(Arc<Answer>);

#[derive(Clone)]
struct Answer {
    /// All the text the runner has of the answer.
    whole: Mapped,
    /// For an answer over the model's limits: what fits of it, with the cut's note and counts. The
    /// chat keeps this when no hook changes the answer.
    cut: Option<ToolResult>,
    /// The data that the provider sent beside the text for programs (`structuredContent`). Only the
    /// hooks that ask for it get it. It is never stored, shown or sent to a model.
    data: Option<Map<String, Value>>,
    /// What an older version cut off before it saved the answer, so `whole` ends early.
    gone: Option<ResultCut>,
    /// The runner wrote the result, because the provider gave no answer it could use.
    by_runner: bool,
    /// The answer with the files that came with it, until a chat takes them. `whole` and `cut` then
    /// only say in words that they aren't shown.
    with_files: Option<Arc<WithFiles>>,
}

/// Every version of an answer with its files in their places, and the files.
#[derive(Clone)]
struct WithFiles {
    whole: Mapped,
    cut: Option<Mapped>,
    files: ArrivedFiles,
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
    /// The answer as the shared crate cuts it: each text part of its own, or the one text of an
    /// answer without parts. An empty picture stands for every other part and names its position,
    /// so that the part comes back to where it stood ([`with_content`]).
    fn content(&self) -> Vec<ContentPart> {
        match &self.result.output {
            ToolOutput::Parts { parts } => parts
                .iter()
                .enumerate()
                .map(|(at, part)| match self.text(at, part) {
                    Some(text) => ContentPart::text(text),
                    None => {
                        let mut stand_in = ImageContent::new("", "", 0, 0);
                        stand_in.id = Some(at.to_string());
                        ContentPart::image(stand_in)
                    }
                })
                .collect(),
            output => vec![ContentPart::text(output.model_text())],
        }
    }

    fn text<'p>(&self, at: usize, part: &'p ToolOutputPart) -> Option<&'p str> {
        match part {
            ToolOutputPart::Text { text } if !self.notices.contains(&at) => Some(text.as_str()),
            _ => None,
        }
    }

    /// Keeps only the media `captured` for this call; a notice takes the place of any other.
    fn enforce_provenance(&mut self, captured: &[MediaRef]) -> bool {
        let before = self.notices.len();
        if let ToolOutput::Parts { parts } = &self.result.output {
            let strange = parts.iter().enumerate().filter(|(_, part)| {
                matches!(part, ToolOutputPart::Media { media } if !captured.contains(media))
            });
            self.notices.extend(strange.map(|(at, _)| at));
        }
        crate::tool_media::enforce_provenance(&mut self.result, captured);
        self.notices.len() != before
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
    /// A hook changed text of the answer with a `replace` or the answer is withheld, so nothing else that its
    /// provider sent with it may be kept either.
    pub taken_out: bool,
}

/// Names the call only, since the text may hold what a hook takes out.
impl std::fmt::Debug for UncutResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UncutResult")
            .field("tool_call_id", self.tool_call_id())
            .field("is_error", &self.is_error())
            .field("over_limits", &self.0.cut.is_some())
            .finish_non_exhaustive()
    }
}

/// Measures an answer that arrived as one [`ToolResult`]. One that says it was cut already, as an
/// answer an older version saved, keeps that cut: the text after it is gone.
impl From<ToolResult> for UncutResult {
    fn from(result: ToolResult) -> Self {
        let mut answer = Answer {
            cut: None,
            data: None,
            gone: result.cut,
            by_runner: false,
            with_files: None,
            whole: result.into(),
        };
        if let Some(cut) = answer.gone {
            let whole = without_note(&answer.whole.result, &cut);
            answer.cut = Some(std::mem::replace(&mut answer.whole.result, whole));
        } else {
            answer.cut = cut_to_limits(&answer.whole);
        }
        Self(Arc::new(answer))
    }
}

impl UncutResult {
    fn new(whole: impl Into<Mapped>, cut: Option<ToolResult>, by_runner: bool) -> Self {
        Self(Arc::new(Answer {
            whole: whole.into(),
            cut,
            data: None,
            gone: None,
            by_runner,
            with_files: None,
        }))
    }

    /// An answer that its mapper measured and found within the limits. Text the runner put around
    /// it doesn't count.
    pub fn within_limits(whole: impl Into<Mapped>) -> Self {
        Self::new(whole, None, false)
    }

    /// An answer over the limits that its mapper cut by the rules for its own form: `whole` is all
    /// of it, `stored` what fits, with the note and the counts.
    pub fn over_limits(whole: impl Into<Mapped>, stored: ToolResult) -> Self {
        debug_assert!(stored.cut.is_some());
        Self::new(whole, Some(stored), false)
    }

    /// A result the runner wrote itself, for a call without a usable answer. Hooks see only what a
    /// provider wrote, so none is asked about it, and it is short enough not to be cut.
    pub fn by_runner(result: ToolResult) -> Self {
        Self::new(result, None, true)
    }

    /// The same answer with the data that its provider sent beside the text, for the hooks that ask
    /// for it. Such data is always an object; anything else isn't taken.
    pub fn with_data(mut self, data: Option<Value>) -> Self {
        if let Some(Value::Object(data)) = data {
            Arc::make_mut(&mut self.0).data = Some(data);
        }
        self
    }

    /// The same answer with the `files` that came with it, for an answer that arrives without the
    /// chat that keeps them, as a late result does. `whole` and `cut` are its versions with the files
    /// in their places. Until [`Self::capture_files`] the answer stays the one that only says in words
    /// that they aren't shown.
    pub fn with_files(mut self, whole: Mapped, cut: Option<Mapped>, files: ArrivedFiles) -> Self {
        debug_assert_eq!(self.0.cut.is_some(), cut.is_some());
        Arc::make_mut(&mut self.0).with_files = Some(Arc::new(WithFiles { whole, cut, files }));
        self
    }

    /// Whether the answer brought files that no chat has taken yet.
    pub fn has_files(&self) -> bool {
        self.0.with_files.is_some()
    }

    /// The answer with its files handed to the chat of `ctx`, which stores them in the write that
    /// stores the result, and named in every version of the answer. An answer without such files comes
    /// back as it was. Another copy of the answer keeps them, for a chat that has to take them again.
    pub async fn capture_files(mut self, ctx: &BatchCtx) -> Self {
        if self.0.with_files.is_none() {
            return self;
        }
        let Some(arrived) = Arc::make_mut(&mut self.0).with_files.take() else {
            return self;
        };
        if ctx.media_capture.is_none() {
            return self;
        }
        let WithFiles {
            mut whole,
            mut cut,
            files,
        } = Arc::try_unwrap(arrived).unwrap_or_else(|shared| WithFiles::clone(&shared));
        let captured = files.capture(ctx, &whole.result.tool_call_id).await;
        captured.name_in(std::iter::once(&mut whole).chain(&mut cut));
        let answer = Arc::make_mut(&mut self.0);
        answer.whole = whole;
        answer.cut = cut.map(|cut| cut.result);
        self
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
    /// Returns whether a media part in the whole answer was replaced with a notice.
    pub fn enforce_provenance(&mut self, captured: &[MediaRef]) -> bool {
        let holds_media = matches!(self.output(), ToolOutput::Parts { parts }
            if parts.iter().any(|part| matches!(part, ToolOutputPart::Media { .. })));
        holds_media && self.change(|answer| answer.enforce_provenance(captured))
    }

    fn change<T>(&mut self, mut change: impl FnMut(&mut Mapped) -> T) -> T {
        let answer = Arc::make_mut(&mut self.0);
        let whole = change(&mut answer.whole);
        if let Some(stored) = &mut answer.cut {
            let mut changed = Mapped::from(stored.clone());
            change(&mut changed);
            *stored = changed.result;
        }
        whole
    }

    /// The result as the chat keeps it: through the `post_tool` hooks subscribed for its tool, then
    /// cut to the model's limits. Without such a hook it is only cut. With `saver`, the whole text
    /// of a cut result, as the hooks left it, goes into a file that the cut's note names.
    pub async fn settle(
        self,
        hooks: Option<&HookRuntime<'_>>,
        saver: Option<&OutputSaver>,
        call: PostToolCall<'_>,
    ) -> SettledResult {
        let answer = &self.0;
        let subscribed =
            hooks.filter(|runtime| self.is_for_hooks() && runtime.asks_post_tool(call.tool));
        let mut trace = None;
        let mut changed = None;
        if let Some(runtime) = subscribed {
            let subject = Subject::post_tool(
                crate::hooks::step_name(call.run_id, call.step_id),
                call.tool,
                self.tool_call_id().0.clone(),
                Vec::new(),
                self.is_error(),
            )
            .with_call_key(call.call_key);
            let output = runtime
                .post_tool_chain(subject, answer.for_hooks(), answer.gone)
                .await;
            trace = output.trace.without_subject();
            if let Some((provider, _, _)) = &output.refusal {
                return answer.withheld(provider, trace);
            }
            let result = output
                .tool_result
                .expect("a post-tool chain keeps its result");
            let added =
                |op: &Operation| matches!(op, Operation::Prepend { .. } | Operation::Append { .. });
            // Without a change to its text the answer is cut as it is without hooks. But no hook
            // could judge text beyond the bound of a hook call, so such text must not stay.
            let bounded =
                matches!(&output.subject, Subject::PostTool { cut, .. } if *cut != answer.gone);
            if bounded || result.replaced() || output.operations.iter().any(added) {
                changed = Some(result);
            }
        }
        let (result, taken_out) = match saver.filter(|_| changed.is_some() || answer.cut.is_some())
        {
            // Writing the file blocks on the disk.
            Some(saver) => {
                let (answer, saver) = (answer.clone(), saver.clone());
                let call_key = call.call_key.to_owned();
                tokio::task::spawn_blocking(move || {
                    answer.finish(changed, Some((&saver, &call_key)))
                })
                .await
                .unwrap_or_else(|stopped| std::panic::resume_unwind(stopped.into_panic()))
            }
            None => answer.finish(changed, None),
        };
        SettledResult {
            result,
            reason: None,
            hooks: trace,
            taken_out,
        }
    }
}

impl Answer {
    /// What the chat keeps when no hook changes the answer.
    fn stored(&self) -> &ToolResult {
        self.cut.as_ref().unwrap_or(&self.whole.result)
    }

    fn for_hooks(&self) -> HookedResult {
        let mut reply = provider_result::ToolResult::new(self.whole.content());
        reply.is_error = Some(self.whole.result.is_error);
        reply.structured_content = self.data.clone();
        HookedResult::new(reply)
    }

    /// What the chat keeps when a hook had to answer and couldn't.
    fn withheld(
        &self,
        provider: &str,
        hooks: Option<Box<broca_records::record::Hooks>>,
    ) -> SettledResult {
        SettledResult {
            result: ToolResult {
                output: ToolOutput::error(format!(
                    "post_tool_unavailable: {provider}; the call executed, but its result is withheld"
                )),
                is_error: true,
                cut: None,
                tool_call_id: self.whole.result.tool_call_id.clone(),
                // A withheld result is the runner's own post_tool_unavailable error, so none of the
                // withheld answer's code is kept beside it either.
                provider_error_code: None,
                refused: false,
            },
            reason: Some("post_tool_unavailable".into()),
            hooks,
            taken_out: true,
        }
    }

    /// The answer within the model's limits, and whether a hook replaced text of it. `changed` is
    /// what the hooks made of it, absent when its text is still the tool's own.
    fn finish(
        &self,
        changed: Option<HookedResult>,
        save: Option<(&OutputSaver, &str)>,
    ) -> (ToolResult, bool) {
        // The end of an answer that an older version cut is gone, so its whole text can't be saved.
        let save = save.filter(|_| self.gone.is_none());
        let unchanged = changed.is_none();
        if unchanged && save.is_none() {
            return (self.stored().clone(), false);
        }
        let hooked = changed.unwrap_or_else(|| self.for_hooks());
        let mut long_lines = false;
        let finished = match save {
            Some((saver, call_key)) => hooked.finish_saving(|text| {
                long_lines = saved_output::has_long_line(text);
                saver.save(call_key, text)
            }),
            None => hooked.finish(),
        };
        if unchanged {
            let mut stored = self.stored().clone();
            if let (Some(cut), Some(saved)) = (&stored.cut, finished.saved) {
                let note =
                    tool_result_limit::cut_note_saved(cut, &saved.path, saved.until, long_lines);
                change_note(&mut stored.output, cut, &note);
            }
            return (stored, false);
        }
        let whole = &self.whole.result;
        let content = finished.result.content;
        let mut code = self.stored().provider_error_code.clone();
        let mut output = match &whole.output {
            // The hooks saw the error as the model sees it, with its code among the text.
            ToolOutput::Error { code: named, .. } => {
                code = code.or_else(|| named.clone());
                ToolOutput::error(joined(content))
            }
            ToolOutput::Denied { .. } => {
                let text = joined(content);
                match text.strip_prefix("denied: ") {
                    Some(reason) => ToolOutput::Denied {
                        reason: reason.into(),
                    },
                    None => ToolOutput::Text { text: text.into() },
                }
            }
            output => with_content(output, content),
        };
        let cut = add_cuts(self.gone, finished.cut);
        if let (Some(_), Some(all)) = (self.gone, &cut) {
            match &finished.cut {
                Some(own) => change_note(&mut output, own, &tool_result_limit::cut_note(all)),
                None => push_note(&mut output, all),
            }
        }
        let result = ToolResult {
            tool_call_id: whole.tool_call_id.clone(),
            output,
            is_error: whole.is_error,
            cut,
            provider_error_code: code,
            // No hook is asked about a refused call (`UncutResult::is_for_hooks`).
            refused: false,
        };
        (result, finished.replaced)
    }
}

/// What two cuts of one text left out together.
pub(crate) fn add_cuts(first: Option<ResultCut>, second: Option<ResultCut>) -> Option<ResultCut> {
    match (first, second) {
        (Some(first), Some(second)) => Some(ResultCut::new(
            first.lines_omitted + second.lines_omitted,
            first.bytes_omitted + second.bytes_omitted,
        )),
        (first, second) => first.or(second),
    }
}

/// The text of a result that is one text: what is kept of it and then the cut's note.
fn joined(content: Vec<ContentPart>) -> String {
    let texts = content.into_iter().filter_map(|part| match part {
        ContentPart::Text { text } => Some(text),
        _ => None,
    });
    texts.collect()
}

/// `output` with the texts of `content`, which was made from it by [`Mapped::content`].
fn with_content(output: &ToolOutput, content: Vec<ContentPart>) -> ToolOutput {
    let mut output = output.clone();
    match &mut output {
        ToolOutput::Parts { parts } => {
            let own = std::mem::take(parts);
            parts.extend(content.into_iter().filter_map(|part| match part {
                ContentPart::Text { text } => Some(ToolOutputPart::Text { text: text.into() }),
                ContentPart::Image(image) => own.get(image.id?.parse::<usize>().ok()?).cloned(),
                _ => None,
            }));
        }
        ToolOutput::Error { message, .. } => *message = joined(content),
        output => {
            *output = ToolOutput::Text {
                text: joined(content).into(),
            }
        }
    }
    output
}

/// Where the note of `cut` starts in `text`. The note may name a file in which the whole text was
/// saved.
fn note_start(text: &str, cut: &ResultCut) -> Option<usize> {
    let note = tool_result_limit::cut_note(cut);
    text.rfind(note.strip_suffix(']').unwrap_or(&note))
}

/// Puts `note` in the place of the note of `cut` in `output`.
fn change_note(output: &mut ToolOutput, cut: &ResultCut, note: &str) {
    let old = tool_result_limit::cut_note(cut);
    let change = |text: &str| {
        let at = text.rfind(&old)?;
        Some([&text[..at], note, &text[at + old.len()..]].concat())
    };
    match output {
        ToolOutput::Text { text } => {
            if let Some(changed) = change(text.as_str()) {
                *text = changed.into();
            }
        }
        ToolOutput::Error { message, .. } => {
            if let Some(changed) = change(message) {
                *message = changed;
            }
        }
        ToolOutput::Parts { parts } => {
            for part in parts.iter_mut().rev() {
                if let ToolOutputPart::Text { text } = part {
                    if let Some(changed) = change(text.as_str()) {
                        *text = changed.into();
                        return;
                    }
                }
            }
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => {}
    }
}

/// Puts the note of `cut` at the end of `output`, on a line of its own.
fn push_note(output: &mut ToolOutput, cut: &ResultCut) {
    let after = |text: &str| {
        let line_end = if text.is_empty() || text.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        format!("{line_end}{}", tool_result_limit::cut_note(cut))
    };
    match output {
        ToolOutput::Text { text } => *text = format!("{text}{}", after(text.as_str())).into(),
        ToolOutput::Error { message, .. } => *message += &after(message),
        ToolOutput::Parts { parts } => {
            let last = parts.iter().rev().find_map(|part| match part {
                ToolOutputPart::Text { text } => Some(text.as_str()),
                ToolOutputPart::Media { .. } => None,
            });
            let text = after(last.unwrap_or_default()).into();
            parts.push(ToolOutputPart::Text { text });
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => {}
    }
}

/// `result` without the note of the cut it was stored with. A line end before the note stays: the
/// result doesn't say whether the cut put it there.
fn without_note(result: &ToolResult, cut: &ResultCut) -> ToolResult {
    let mut kept = ToolResult {
        cut: None,
        ..result.clone()
    };
    match &mut kept.output {
        ToolOutput::Text { text } => {
            if let Some(at) = note_start(text.as_str(), cut) {
                *text = text.as_str()[..at].to_owned().into();
            }
        }
        ToolOutput::Error { message, .. } => {
            if let Some(at) = note_start(message, cut) {
                message.truncate(at);
            }
        }
        ToolOutput::Parts { parts } => {
            if matches!(parts.last(), Some(ToolOutputPart::Text { text })
                if note_start(text.as_str(), cut).is_some_and(|at| text.as_str()[..at].trim_start_matches('\n').is_empty()))
            {
                parts.pop();
            }
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => {}
    }
    kept
}

/// What the chat keeps of a result over the model's limits, by the runner's rules; `None` for one
/// within them. Media don't count and stay where they are. A denial is the runner's own short text,
/// and JSON isn't cut.
fn cut_to_limits(whole: &Mapped) -> Option<ToolResult> {
    let result = &whole.result;
    let content = match &result.output {
        // Its code and detail stay beside the message and aren't cut.
        ToolOutput::Error { message, .. } => vec![ContentPart::text(message)],
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => return None,
        ToolOutput::Text { .. } | ToolOutput::Parts { .. } => whole.content(),
    };
    let finished = HookedResult::new(provider_result::ToolResult::new(content)).finish();
    Some(ToolResult {
        cut: Some(finished.cut?),
        output: with_content(&result.output, finished.result.content),
        ..result.clone()
    })
}

#[cfg(test)]
mod tests;
