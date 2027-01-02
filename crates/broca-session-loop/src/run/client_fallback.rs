//! A `client`-mode episode's own handling of a refusal by its own model (see
//! `crate::refusal::client` for the round it starts).
//!
//! A refusal on a routed category is retried in the same request on the category's targets, in
//! order: the exact refused request, re-addressed, with the refusal's credit when Anthropic gave
//! one, so the retry's prompt is billed as a cache read. A target that can't take the request is
//! passed over, as is one that rejects the credit as not valid for its model; any other failure
//! of a retry, or a retry that is refused too, leaves the refusal standing for its step. When no
//! target can take the request unchanged, a request carrying per-message effort is retried once
//! more with its effort folded, without the credit.
//!
//! Once the refused answer has streamed something (a block of any kind, thinking included), the
//! retry can only continue it: that needs the credit and Anthropic's claim that the answer can be
//! continued, and the retry then appends the streamed blocks as the last assistant message, so
//! the answer reads as one. Without both, the refusal stands for its step and the round starts
//! with the next request. A refusal after a tool call starts the round with the next request too.
//!
//! Before the first retry is sent, the refusal's `StepRefused` record (with the refused
//! attempt's usage) is synced, marked so replay ignores it: a crash from then on resumes the step
//! on the episode's own model, since the credit lived only in memory and the refused request had
//! no other effect. Every retry's attempt is recorded with the target it went to. A retry refused
//! too gets a record of its own for its usage; the step then stands on the first refusal, with
//! no usage of its own, so each send is billed once, by the record right after its attempt. The
//! round a served retry starts becomes durable only with the step's end.

use super::*;

pub(super) fn routed_options<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    route: &mut crate::refusal::Route,
    step: u64,
    source: CallOptions,
    fallback: &mut Option<CallOptions>,
    (media, compaction): (
        &mut crate::compaction::media::Step,
        Option<&crate::compaction::Ctx>,
    ),
) -> Arc<CallOptions> {
    let target = route.fallback_target();
    let mut opts = target
        .as_ref()
        .and_then(|_| fallback.take())
        .unwrap_or(source);
    media.use_fallback(target.is_some());
    opts.media_fit = media.fit(compaction.is_some() && opts.media_fit.managed());
    let front = compaction.map(|ctx| ctx.window.sealed());
    Arc::new(route.prepare(
        writer.conversation(),
        front.as_deref().map_or(&[], |front| &front.messages),
        reserve_for(writer, step, opts, target),
        seams.provider.reasoning_is_prefix_bound(),
    ))
}
use crate::refusal::client::{Clock, Refusal};
use broca_protocol::content::ContentBlock;

/// Whether Anthropic rejected the credit as not valid for the target's model, which moves the
/// retry on to the next target rather than ending it. Only the rejection's own `error.message`
/// counts, and only when it is that sentence and nothing else (optionally naming the model), as
/// Anthropic writes it: the phrase quoted in another field, or inside another message, is some
/// other rejection, which ends the retry.
fn wrong_model(error: &ProviderError) -> bool {
    let message = (error.status == Some(400))
        .then(|| error.message.strip_prefix("400: "))
        .flatten()
        .and_then(|body| serde_json::from_str::<serde_json::Value>(body).ok())
        .and_then(|body| {
            body.pointer("/error/message")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        });
    message.is_some_and(|message| wrong_model_message(&message))
}

/// `^fallback_credit_token: is not valid for model(?: claude-[\w.-]+)?\.?$`
fn wrong_model_message(message: &str) -> bool {
    let Some(rest) = message.strip_prefix("fallback_credit_token: is not valid for model") else {
        return false;
    };
    let rest = rest.strip_suffix('.').unwrap_or(rest);
    let Some(model) = rest.strip_prefix(" claude-") else {
        return rest.is_empty();
    };
    !model.is_empty()
        && model
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '.' || c == '-')
}

/// The time and cache lifetime a `client`-mode step decides its round with.
pub(super) fn clock<P: Provider, T>(seams: &Seams<'_, P, T>, admission: &Admission) -> Clock {
    Clock {
        now_ms: Some((seams.now_ms)()).filter(|at| *at != 0),
        ttl_ms: requested_cache_ttl(admission),
        account: run_selection(seams, admission)
            .and_then(|selection| selection.account_ref.clone()),
    }
}

/// When the step commits, and the cache lifetime its final request sent, as the provider read
/// it from that request.
pub(super) fn commit_clock<P: Provider, T>(seams: &Seams<'_, P, T>) -> crate::refusal::CommitClock {
    crate::refusal::CommitClock {
        now_ms: now_ms(seams),
        sent_ttl_ms: seams.provider.sent_cache_ttl_ms(),
    }
}

/// The clock a `client`-mode step starting now decides its round with, kept in `slot` until the
/// round decides: the one a resumed step's recorded start holds (left in `slot` already), else
/// the time and account now. A step entered again (after an account move) starts no new clock:
/// its round decides afresh. Episodes without a client plan keep none.
pub(super) fn start_clock<P: Provider, T>(
    slot: &mut Option<Clock>,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    starts: bool,
) {
    if !starts {
        *slot = None;
    } else if slot.is_none() && seams.provider.refusal_fallback_plan().is_some() {
        *slot = Some(clock(seams, admission));
    }
}

/// The clock step `step_id`'s first recorded start holds, for a step resumed after a restart:
/// its round then decides at the time the step's first send did. The account is the one the
/// resumed step is sent on (`account`): a step resumed on another account than it started on
/// (it moved before the crash, or the resume chose another) is a request the round's model
/// hasn't seen on that account, so its round ends, as a live move ends it. A resume that names
/// no account ends a round that recorded one too, since nothing shows the account didn't move.
/// `None` when the start recorded no clock.
pub(super) fn recorded_clock(
    records: &[(u64, Record)],
    admission: &Admission,
    step_id: u64,
    account: Option<String>,
) -> Option<Clock> {
    records.iter().find_map(|(_, record)| match record {
        Record::StepStart(start)
            if start.run_id == admission.run_id && start.step_id == step_id =>
        {
            Some(Clock {
                now_ms: Some(start.started_at_ms?),
                ttl_ms: requested_cache_ttl(admission),
                account: account.clone(),
            })
        }
        _ => None,
    })
}

/// What a step's start records of `clock`, the clock its round decides with.
pub(super) fn started(clock: &Option<Clock>) -> (Option<u64>, Option<String>) {
    match clock {
        Some(clock) => (clock.now_ms, clock.account.clone()),
        None => (None, None),
    }
}

/// A served retry: the target that answered, the refusal's category, whether it continued the
/// refused answer, and how many attempts the step made before the call that served it.
struct ServedRetry {
    target: ModelHandle,
    category: String,
    continued: bool,
    attempts_before: u32,
}

pub(super) struct AfterRefusal<'r, 'w, 's, W, P, T> {
    writer: &'w mut W,
    seams: &'r Seams<'s, P, T>,
    admission: &'r Admission,
    step_id: u64,
    opts: &'r Arc<CallOptions>,
}

pub(super) fn after_refusal<'r, 'w, 's, W, P, T>(
    writer: &'w mut W,
    seams: &'r Seams<'s, P, T>,
    admission: &'r Admission,
    step_id: u64,
    opts: &'r Arc<CallOptions>,
) -> AfterRefusal<'r, 'w, 's, W, P, T> {
    AfterRefusal {
        writer,
        seams,
        admission,
        step_id,
        opts,
    }
}

impl<W: Writer, P: Provider, T> AfterRefusal<'_, '_, '_, W, P, T> {
    /// The step to commit after `step` answered: `step` itself unless the episode's own model
    /// refused it and a retry was served, which answers instead. Records on `route` what the
    /// refusal did.
    pub(super) async fn refused(
        mut self,
        mut step: Step,
        route: &mut crate::refusal::Route,
        first_attempt: u32,
        live_display: &mut super::display::LiveDisplay,
        through: Option<&Option<String>>,
    ) -> Result<Result<Step, StepFailure>, LoopError> {
        let Some(client) = route.client.as_mut() else {
            return Ok(Ok(step));
        };
        if route.route != broca_core::refusal_fallback::StepRoute::Source
            || step.finish_reason != FinishReason::ContentFilter
        {
            return Ok(Ok(step));
        }
        // The prefix a round keeps is the one keep-warm keeps warm: the last request the run's
        // own model answered and the answer was accepted, not the refused one. When the step
        // before went to a round's model (or was refused), that request is still the one an
        // earlier round kept, as long as the prompt still starts with it.
        let schedule = crate::refusal::schedule(&*self.writer)?;
        let accepted = accepted_prefix(&self.writer.open_log_records().await?, &self.opts.prompt)
            .or_else(|| kept_by_round(schedule.as_ref(), &self.opts.prompt));
        client.kept_prefix = accepted.as_ref().map(|(kept, _)| *kept);
        client.kept_digest = accepted.map(|(_, digest)| digest);
        let refusal = step.refusal.take().unwrap_or_default();
        let category = refusal.category.clone().unwrap_or_default();
        let targets = client
            .plan
            .targets_for(refusal.category.as_deref())
            .to_vec();
        let input = step.usage.fill_tokens();
        client.refusal = Refusal::Stood;
        if targets.is_empty() {
            return Ok(Ok(step));
        }
        // The refusal stands for its step, and the round starts with the next request.
        let defer = |route: &mut crate::refusal::Route| {
            let client = route.client.as_mut().expect("a client-mode route");
            if let Some(first) = client.first_fitting(&targets, input, &[]) {
                client.refusal = Refusal::Deferred {
                    first: first.model.clone(),
                    category: category.clone(),
                };
            }
        };
        if step.message.tool_calls().next().is_some() {
            defer(route);
            return Ok(Ok(step));
        }
        // Without a measured input there is no telling whether a target can take the request.
        let Some(input) = input else {
            return Ok(Ok(step));
        };
        let streamed = !step.message.content.is_empty() || refusal.unheld_content;
        let claimed = refusal.prefill_claim && refusal.credit.is_some();
        let prefill = (streamed && claimed)
            .then(|| exact_prefill(&step.message.content, refusal.unheld_content))
            .flatten();
        // Once content has been shown, only a continuation can finish it.
        if streamed && prefill.is_none() {
            defer(route);
            return Ok(Ok(step));
        }
        let mut tried: Vec<String> = Vec::new();
        // The attempts the step has made so far, which a served retry's step counts as retries,
        // and the ordinal the next one is recorded with: after every attempt the step recorded,
        // so no two attempts of the step share one, however many a call retried internally.
        let mut made = step.retries_used.saturating_add(1);
        let mut next = first_attempt.saturating_add(made);
        // Whether the refusal's record is durable: it is written, with the refused attempt's
        // usage, before the first retry is sent, and only then.
        let mut recorded_refusal = false;
        let sent_before = fallback_send::recorded_sends(
            &self.writer.open_log_records().await?,
            &self.admission.run_id,
            self.step_id,
        );
        let mut allowed = 0u32;
        for folded in [false, true] {
            // A folded body is not the refused one, so it can't continue a streamed answer.
            if folded && streamed {
                if recorded_refusal {
                    return Ok(Ok(stands(step, made.saturating_sub(1))));
                }
                defer(route);
                return Ok(Ok(step));
            }
            for model in &targets {
                if tried.contains(model) {
                    continue;
                }
                let retry = broca_core::provider::CreditedRetry {
                    model: model.clone(),
                    input_tokens: input,
                    credit: refusal.credit.clone().filter(|_| !folded),
                    prefill: prefill.clone().filter(|_| !folded),
                    folded,
                };
                if !self
                    .seams
                    .provider
                    .credited_retry_ready(StepId(self.step_id), &retry)
                {
                    continue;
                }
                let target = ModelHandle::new(
                    broca_core::refusal_fallback::CLIENT_FALLBACK_PROVIDER,
                    model.as_str(),
                );
                let send = fallback_send::FallbackSend {
                    step: self.step_id,
                    nth: sent_before.saturating_add(allowed).saturating_add(1),
                    model: &target,
                    prompt_tokens: input,
                    credited: retry.credit.is_some(),
                };
                match send
                    .check(&mut *self.writer, self.seams, self.admission, self.opts)
                    .await?
                {
                    Ok(true) => {}
                    Ok(false) => {
                        tried.push(model.clone());
                        continue;
                    }
                    Err(error) => {
                        if !recorded_refusal {
                            self.record_refusal(&step, &category, prefill.is_some())
                                .await?;
                        }
                        return Ok(Err(error.step_failure(self.seams, made.saturating_sub(1))));
                    }
                }
                allowed = allowed.saturating_add(1);
                if !recorded_refusal {
                    self.record_refusal(&step, &category, prefill.is_some())
                        .await?;
                    recorded_refusal = true;
                }
                let recorded = attempt::next_attempt(
                    &self.writer.open_log_records().await?,
                    &self.admission.run_id,
                    self.step_id,
                );
                let attempt = next.max(recorded);
                let outcome = model_step(
                    &mut *self.writer,
                    None,
                    self.seams,
                    &self.admission.run_id,
                    self.step_id,
                    Arc::clone(self.opts),
                    requested_cache_ttl(self.admission),
                    self.admission.account_limit_pause,
                    attempt,
                    run_selection(self.seams, self.admission),
                    live_display,
                    None,
                    through,
                    Some(retry),
                    crate::refusal::StepRouting {
                        removed: &[],
                        routed_model: Some(&target),
                    },
                    self.admission,
                    &mut false,
                    None,
                    &mut None,
                    None,
                )
                .await?;
                // A retry that doesn't serve the step is discarded, and so is anything it
                // streamed to the display.
                if !matches!(&outcome, Ok(retried) if retried.finish_reason != FinishReason::ContentFilter)
                {
                    reset_live_display(super::display::Lanes::of(self.seams), live_display).await;
                }
                match outcome {
                    Err(failure)
                        if matches!(&failure, StepFailure::Error(error, _, _)
                        if spend_limit::linked::is_payer_refusal(error)) =>
                    {
                        return Ok(Err(failure))
                    }
                    // Only the provider's own answer that it never sent the retry, never a code a
                    // response carried, lets the next target be tried.
                    Err(StepFailure::NotSent) => continue,
                    Err(StepFailure::Error(error, retries, _))
                        if !folded && wrong_model(&error) =>
                    {
                        tried.push(model.clone());
                        made = made.saturating_add(retries).saturating_add(1);
                        next = attempt.saturating_add(retries).saturating_add(1);
                        continue;
                    }
                    Err(failure @ (StepFailure::Cancelled | StepFailure::Restarted)) => {
                        return Ok(Err(failure));
                    }
                    // The step counts the failed retry's attempts that were sent. A provider that
                    // reports its attempts says which those are: a failure before the request
                    // left (a model call that wasn't ready, a request that didn't render) sent
                    // none. Without that report, the error's own count is all there is.
                    Err(StepFailure::Error(_, retries, _)) => {
                        let sent = if self.seams.provider.reports_attempt_evidence() {
                            sent_attempts(
                                &self.writer.open_log_records().await?,
                                &self.admission.run_id,
                                self.step_id,
                                attempt,
                            )
                        } else {
                            retries.saturating_add(1)
                        };
                        return Ok(Ok(stands(
                            step,
                            made.saturating_sub(1).saturating_add(sent),
                        )));
                    }
                    Ok(retried) if retried.finish_reason == FinishReason::ContentFilter => {
                        // The refused retry's usage is billed in a record of its own, right
                        // after its attempt; the step then stands on the first refusal.
                        let record = refused::retry_record(
                            self.admission,
                            self.step_id,
                            &retried,
                            &target,
                            now_ms(self.seams),
                        )?;
                        self.writer.append(&[record], true).await?;
                        let retries = made.saturating_add(retried.retries_used);
                        return Ok(Ok(stands(step, retries)));
                    }
                    Ok(retried) => {
                        let served = ServedRetry {
                            target,
                            category: category.clone(),
                            continued: prefill.is_some() && !folded,
                            attempts_before: made,
                        };
                        return Ok(Ok(self.served(step, retried, route, served)));
                    }
                }
            }
        }
        Ok(Ok(if recorded_refusal {
            stands(step, made.saturating_sub(1))
        } else {
            step
        }))
    }

    /// Makes the refusal durable before its first retry is sent: the `StepRefused` record with
    /// the refused attempt's usage, synced together with the attempt before it. The record is
    /// marked `credited`, so replay neither marks the step as re-sent nor applies a schedule: a
    /// crash from here on resumes the step on the run's own model, whose refused request had no
    /// other effect. The round a served retry starts becomes durable only with the step's end.
    async fn record_refusal(
        &mut self,
        step: &Step,
        category: &str,
        continues: bool,
    ) -> Result<(), LoopError> {
        let current = crate::refusal::schedule(&*self.writer)?;
        let record = refused::client_record(
            self.admission,
            self.step_id,
            step,
            refused::ClientRefusal {
                schedule: current.as_ref(),
                category,
                credited: true,
                continued: continues,
            },
            now_ms(self.seams),
        )?;
        self.writer.append(&[record], true).await?;
        Ok(())
    }

    /// Answers the step with `retried`, the target's answer: after the refused answer's own
    /// blocks when it continued them.
    fn served(
        self,
        refused: Step,
        mut retried: Step,
        route: &mut crate::refusal::Route,
        served: ServedRetry,
    ) -> Step {
        let ServedRetry {
            target,
            category,
            continued,
            attempts_before,
        } = served;
        if let Some(client) = route.client.as_mut().filter(|_| continued) {
            client.continued_from = Some(refused.message.content.len());
        }
        if continued {
            let mut joined = refused.message.content;
            joined.append(&mut retried.message.content);
            retried.message.content = joined;
        }
        // Every attempt before the serving call counts as a retry of the step: the refused one,
        // its own retries, and each target's that didn't serve.
        retried.retries_used = retried.retries_used.saturating_add(attempts_before);
        route.route = broca_core::refusal_fallback::StepRoute::Fallback;
        route.reason = broca_records::record::StepRouteReason::Refusal;
        route.fallback = Some(target.clone());
        if let Some(client) = route.client.as_mut() {
            client.refusal = Refusal::Served { target, category };
        }
        retried
    }
}

/// The most a continued answer's streamed blocks may hold, as Anthropic's own client keeps them.
const PREFILL_MAX_BYTES: usize = 8 * 1024 * 1024;

/// The refused answer's streamed blocks as a continuation sends them back, when they can be sent
/// exactly: all of them held (no content shown that the message doesn't hold), every one
/// convertible by the same rule the continuation's body uses
/// (`broca_provider::families::anthropic_messages::exact_prefill_blocks`), and within
/// [`PREFILL_MAX_BYTES`] in that form. `None` otherwise: the answer can't be continued, so the
/// refusal stands for its step and the round starts with the next request.
fn exact_prefill(content: &[ContentBlock], unheld: bool) -> Option<Vec<ContentBlock>> {
    let wire = broca_provider::families::anthropic_messages::exact_prefill_blocks(content)
        .filter(|_| !unheld)?;
    serde_json::to_vec(&wire)
        .is_ok_and(|bytes| bytes.len() <= PREFILL_MAX_BYTES)
        .then(|| content.to_vec())
}

/// The prefix of `prompt` (a refused request's) that the run's own model last answered with an
/// accepted answer, as its message count and digest: the request of the step before, which ends
/// where that step's answer, the prompt's last assistant message, begins. `None` when the step
/// before wasn't an accepted answer of the run's own model (it was refused, or went to a
/// fallback), or there was none: then the round keeps no prefix and the request back marks none.
fn accepted_prefix(
    records: &[(u64, Record)],
    prompt: &[broca_protocol::Message],
) -> Option<(u64, String)> {
    let last = records.iter().rev().find_map(|(_, record)| match record {
        Record::StepEnd(end) => Some(end),
        _ => None,
    })?;
    let routed = last
        .fallback
        .as_ref()
        .is_some_and(|fallback| !fallback.parse()["route"].is_null());
    if routed || last.finish_reason == Some(FinishReason::ContentFilter) {
        return None;
    }
    let kept = prompt
        .iter()
        .rposition(|message| message.role == broca_protocol::Role::Assistant)
        .filter(|kept| *kept > 0)?;
    Some((
        kept as u64,
        crate::refusal::client::prefix_digest(&prompt[..kept]),
    ))
}

/// The prefix an earlier round kept (see [`accepted_prefix`]), as its message count and digest,
/// while `prompt` still starts with it; `None` when no round kept one or the prompt changed.
fn kept_by_round(
    schedule: Option<&broca_records::record::RefusalFallbackSchedule>,
    prompt: &[broca_protocol::Message],
) -> Option<(u64, String)> {
    let schedule = schedule?;
    let kept = schedule.kept_prefix_messages?;
    let digest = schedule.kept_prefix_digest.clone()?;
    let at = usize::try_from(kept).ok().filter(|at| *at < prompt.len())?;
    (crate::refusal::client::prefix_digest(&prompt[..at]) == digest).then_some((kept, digest))
}

/// How many attempts of step `step_id` from ordinal `from` on the log records: the attempts of
/// one call that were sent.
fn sent_attempts(records: &[(u64, Record)], run_id: &str, step_id: u64, from: u32) -> u32 {
    let sent = records
        .iter()
        .filter(|(_, record)| {
            matches!(record, Record::Attempt(attempt)
                if attempt.run_id == run_id && attempt.step_id == step_id && attempt.attempt >= from)
        })
        .count();
    u32::try_from(sent).unwrap_or(u32::MAX)
}

/// The time a record is stamped with, absent when the clock reads zero.
fn now_ms<P, T>(seams: &Seams<'_, P, T>) -> Option<u64> {
    Some((seams.now_ms)()).filter(|at| *at != 0)
}

/// `step`, a refusal whose record (with its usage) is already durable, as the answer that stands
/// for its step: its usage is billed by that record, so the step's end carries none, and every
/// send is counted once. `retries_used` counts every attempt the step made after its first,
/// each retry that was sent included.
fn stands(mut step: Step, retries_used: u32) -> Step {
    step.usage = Usage::default();
    step.retries_used = retries_used;
    step.served.served_model = None;
    step.served.usage_iterations = None;
    step
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The decision to continue a refused answer and the continuation's body follow one rule: a
    /// block the body would leave out (an empty text, redacted thinking in another provider's
    /// encoding, unsigned thinking) means the answer can't be continued at all.
    #[test]
    fn a_continuation_is_only_built_from_blocks_the_body_keeps() {
        let text = |text: &str| ContentBlock::Text { text: text.into() };
        let foreign = ContentBlock::RedactedReasoning {
            data: "opaque".into(),
            provider_format: Some(
                broca_protocol::content::EncryptedReasoningFormat::OpenAiResponses,
            ),
        };
        let unsigned = ContentBlock::Reasoning {
            text: "thought".into(),
            signature: None,
        };
        for blocks in [
            vec![text("")],
            vec![text("shown"), foreign],
            vec![unsigned, text("shown")],
        ] {
            assert_eq!(exact_prefill(&blocks, false), None, "{blocks:?}");
        }
        let signed = ContentBlock::Reasoning {
            text: "thought".into(),
            signature: Some("sig".into()),
        };
        let kept = vec![signed, text("shown")];
        let prefill = exact_prefill(&kept, false).expect("every block is kept");
        assert_eq!(
            broca_provider::families::anthropic_messages::prefill_blocks(&prefill).len(),
            kept.len()
        );
        assert_eq!(
            exact_prefill(&kept, true),
            None,
            "content shown but not held"
        );
    }

    fn rejection(status: u16, body: serde_json::Value) -> ProviderError {
        let mut error = incomplete_stream();
        error.status = Some(status);
        error.message = format!("{status}: {body}");
        error
    }

    /// Only a 400 whose own `error.message` is the wrong-model sentence moves the retry on.
    #[test]
    fn only_the_anchored_wrong_model_message_moves_on() {
        for message in [
            "fallback_credit_token: is not valid for model",
            "fallback_credit_token: is not valid for model.",
            "fallback_credit_token: is not valid for model claude-opus-4-8",
            "fallback_credit_token: is not valid for model claude-opus-4-8.",
        ] {
            let error = rejection(
                400,
                serde_json::json!({"type": "error", "error": {"type": "invalid_request_error", "message": message}}),
            );
            assert!(wrong_model(&error), "{message}");
        }
        for (status, body) in [
            (
                400,
                serde_json::json!({"error": {"message": "fallback_credit_token: expired",
                    "detail": "fallback_credit_token: is not valid for model claude-opus-4-8"}}),
            ),
            (
                400,
                serde_json::json!({"error": {"message":
                    "invalid: fallback_credit_token: is not valid for model claude-opus-4-8"}}),
            ),
            (
                400,
                serde_json::json!({"error": {"message":
                    "fallback_credit_token: is not valid for model claude-opus-4-8; also expired"}}),
            ),
            (
                403,
                serde_json::json!({"error": {"message": "fallback_credit_token: is not valid for model"}}),
            ),
        ] {
            assert!(!wrong_model(&rejection(status, body.clone())), "{body}");
        }
    }
}
