//! Only visible deltas enter the estimate; neither SSE framing nor encrypted items do.

use super::{AttemptTrace, DisplayEvent, NormalizedEvent, ProviderControl};
use broca_protocol::provider::StoppedAttemptUsage;
use broca_protocol::Usage;
use std::collections::BTreeMap;

#[derive(Clone, Default)]
pub(super) struct StreamUsage {
    pub(super) began: bool,
    reported: Usage,
    reported_iterations: Option<Usage>,
    text: BTreeMap<Option<u64>, String>,
    reasoning: BTreeMap<Option<u64>, String>,
    arguments: BTreeMap<String, String>,
}

impl StreamUsage {
    fn add_starts(&mut self, starts: crate::normalize::VisibleBlockStarts) {
        for (part, mut text) in starts.text {
            let delta = self.text.entry(Some(part)).or_default();
            text.push_str(delta);
            *delta = text;
        }
        for (part, mut reasoning) in starts.reasoning {
            let delta = self.reasoning.entry(Some(part)).or_default();
            reasoning.push_str(delta);
            *delta = reasoning;
        }
        for (call, arguments) in starts.arguments {
            // Anthropic uses the opening input only if no deltas replace it.
            let delta = self.arguments.entry(call).or_default();
            if delta.is_empty() {
                *delta = arguments;
            }
        }
    }

    pub(super) fn observe(&mut self, events: &[NormalizedEvent]) {
        for event in events {
            match event {
                NormalizedEvent::Display(DisplayEvent::TextDelta { part, delta, .. }) => {
                    self.text.entry(*part).or_default().push_str(delta);
                }
                NormalizedEvent::Display(DisplayEvent::ReasoningDelta { part, delta, .. }) => {
                    self.reasoning.entry(*part).or_default().push_str(delta);
                }
                NormalizedEvent::Display(DisplayEvent::ToolInputDelta {
                    tool_call_id,
                    delta,
                    ..
                }) => {
                    self.arguments
                        .entry(tool_call_id.0.clone())
                        .or_default()
                        .push_str(delta);
                }
                NormalizedEvent::Control(ProviderControl::StepFinished {
                    usage,
                    usage_iterations,
                    ..
                }) => {
                    self.reported = *usage;
                    self.reported_iterations = usage_iterations
                        .as_deref()
                        .filter(|_| super::tool_args_cut(events))
                        .map(|iterations| {
                            broca_protocol::usage::step_usage(*usage, Some(iterations))
                        });
                }
                _ => {}
            }
        }
    }

    pub(super) fn stopped(self, model: &str, reported: Usage) -> Option<Box<StoppedAttemptUsage>> {
        let mut usage = self.reported;
        let mut estimated = Vec::new();
        macro_rules! keep_reported {
            ($($field:ident),+) => { $( usage.$field = usage.$field.or(reported.$field); )+ };
        }
        keep_reported!(
            input_tokens,
            cached_input_tokens,
            cache_write_tokens,
            cache_write_5m_tokens,
            cache_write_1h_tokens,
            output_tokens,
            reasoning_tokens
        );
        if self.began {
            let count = |parts: &mut dyn Iterator<Item = &String>| {
                parts
                    .filter(|text| !text.is_empty())
                    .map(|text| {
                        broca_core::compaction_v2::tokens::count_output_estimate(model, text)
                    })
                    .filter(|tokens| *tokens > 0)
                    .reduce(u64::saturating_add)
            };
            let reasoning = count(&mut self.reasoning.values());
            let output = [
                count(&mut self.text.values()),
                reasoning,
                count(&mut self.arguments.values()),
            ]
            .into_iter()
            .flatten()
            .reduce(u64::saturating_add);
            if usage.output_tokens.is_none() {
                usage.output_tokens = output;
                if usage.output_tokens.is_some() {
                    estimated.push("output_tokens".to_owned());
                }
            }
            if usage.reasoning_tokens.is_none() {
                usage.reasoning_tokens = reasoning;
                if usage.reasoning_tokens.is_some() {
                    estimated.push("reasoning_tokens".to_owned());
                }
            }
        }
        (self.began || usage != Usage::default()).then(|| {
            Box::new(StoppedAttemptUsage {
                began: self.began,
                usage,
                estimated,
            })
        })
    }
}

impl AttemptTrace {
    pub(super) fn stopped_usage(
        &mut self,
        outcome: &broca_protocol::AttemptOutcome,
    ) -> Option<Box<StoppedAttemptUsage>> {
        use broca_protocol::AttemptOutcome::{Complete, ToolArgsTrailingGarbage};
        let model = self.stopped_model.as_deref()?;
        if matches!(outcome, Complete) {
            return None;
        }
        let mut evidence = self
            .response_evidence
            .as_ref()
            .map(|evidence| evidence.lock().unwrap());
        if matches!(outcome, ToolArgsTrailingGarbage)
            && !evidence
                .as_ref()
                .is_some_and(|evidence| evidence.tool_args_limit_hit)
        {
            return None;
        }
        let reported = evidence
            .as_ref()
            .and_then(|evidence| evidence.reported_usage)
            .unwrap_or_default();
        if let Some(evidence) = &mut evidence {
            self.stream_usage
                .add_starts(std::mem::take(&mut evidence.visible_starts));
        }
        let model = evidence
            .as_ref()
            .and_then(|evidence| evidence.model_used.as_deref())
            .unwrap_or(model);
        let mut usage = std::mem::take(&mut self.stream_usage);
        // This attempt replaces the step's usage contribution. Keep its full reported total
        // even though a stopped attempt cannot distinguish each serving model's share.
        if let Some(total) = usage
            .reported_iterations
            .filter(|_| matches!(outcome, ToolArgsTrailingGarbage))
        {
            usage.reported = total;
        }
        usage.stopped(model, reported)
    }
}

pub(super) fn observe_response_finish(
    evidence: &Option<crate::normalize::SharedResponseEvidence>,
    events: &[NormalizedEvent],
) {
    if let Some(evidence) = evidence {
        for event in events {
            if let NormalizedEvent::Control(ProviderControl::StepFinished {
                service_tier_used,
                speed_used,
                served_model,
                ..
            }) = event
            {
                let mut evidence = evidence.lock().unwrap();
                if let Some(model) = served_model {
                    evidence.observe_served_model(model);
                }
                if service_tier_used.is_some() {
                    evidence.service_tier_used = service_tier_used.clone();
                }
                if speed_used.is_some() {
                    evidence.speed_used = speed_used.clone();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::{MessageId, ToolCallId};

    #[test]
    fn stopped_stream_counts_unicode_text_reasoning_and_partial_arguments_without_framing() {
        let mid = MessageId("synthetic".into());
        let mut stream = StreamUsage {
            began: true,
            ..Default::default()
        };
        stream.observe(&[
            NormalizedEvent::Display(DisplayEvent::TextDelta {
                mid: None,
                part: Some(1),
                message_id: mid.clone(),
                tool_call_id: None,
                delta: "éééé".into(),
            }),
            NormalizedEvent::Display(DisplayEvent::ReasoningDelta {
                mid: None,
                part: Some(2),
                message_id: mid,
                delta: "abcde".into(),
            }),
            NormalizedEvent::Display(DisplayEvent::ToolInputDelta {
                mid: None,
                part: Some(3),
                tool_call_id: ToolCallId("synthetic-tool".into()),
                tool_name: Some("not_part_of_arguments".into()),
                delta: "{\"a".into(),
            }),
            NormalizedEvent::Display(DisplayEvent::ToolInputDelta {
                mid: None,
                part: Some(3),
                tool_call_id: ToolCallId("synthetic-tool".into()),
                tool_name: None,
                delta: "\":1".into(),
            }),
        ]);
        let stopped = stream
            .stopped("unknown-synthetic-model", Usage::default())
            .unwrap();
        assert_eq!(stopped.usage.output_tokens, Some(5));
        assert_eq!(stopped.usage.reasoning_tokens, Some(2));
        assert_eq!(stopped.estimated, ["output_tokens", "reasoning_tokens"]);
    }
}
