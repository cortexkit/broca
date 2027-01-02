//! Admission-time sizing from the store's prompt inputs, without constructing a provider request.

use broca_core::{RunControl, RunRequest};
use broca_module_serve::account_routing::{AccountChoice, FirstStepEstimate};
use broca_records::record::RunConfig;
use broca_session_loop::writer::Writer;
use broca_session_store::fold::{conversation::Conversation, operations::Operations};

mod input_size;
use input_size::{json_bytes, InputSize};
#[cfg(test)]
mod tests;

pub(super) struct History<'a> {
    conversation: &'a Conversation,
    operations: &'a Operations,
    control: &'a RunControl,
    last_accepted: Option<&'a RunConfig>,
}

impl<'a> History<'a> {
    pub(super) fn new(
        writer: &'a impl Writer,
        control: &'a RunControl,
        last_accepted: Option<&'a RunConfig>,
    ) -> Self {
        Self::of(
            writer.conversation(),
            writer.operations(),
            control,
            last_accepted,
        )
    }

    pub(super) fn of(
        conversation: &'a Conversation,
        operations: &'a Operations,
        control: &'a RunControl,
        last_accepted: Option<&'a RunConfig>,
    ) -> Self {
        Self {
            conversation,
            operations,
            control,
            last_accepted,
        }
    }

    pub(super) fn estimate(&self, req: &RunRequest, last: Option<&RunConfig>) -> FirstStepEstimate {
        let state = self
            .control
            .compaction_session
            .as_ref()
            .and_then(|session| session.state.try_lock().ok());
        let view = state.as_ref().and_then(|state| state.latest());
        let view_changed = self
            .operations
            .view_accepted
            .as_ref()
            .is_some_and(|accepted| {
                self.operations
                    .view_applied
                    .as_ref()
                    .is_none_or(|applied| applied.view != *accepted)
            });
        let profile = input_size::profile(&req.model);
        let input = InputSize::messages(req.input.iter(), &profile);
        let measured = self
            .operations
            .estimate
            .as_ref()
            .map(broca_session_loop::compaction::history)
            .filter(|history| !view_changed && history.previous_model.as_ref() == Some(&req.model))
            .and_then(|history| history.previous_native_usage)
            .and_then(|usage| {
                Some((
                    usage.fill_tokens().filter(|n| *n != 0)?,
                    usage.output_tokens.unwrap_or(0),
                ))
            });
        if let Some((fill, output)) = measured {
            let added = input.since_answer(
                self.conversation
                    .messages
                    .iter()
                    .rev()
                    .map(|message| (message.role(), message.held().map(AsRef::as_ref))),
                &profile,
            );
            return FirstStepEstimate {
                input_tokens: added.after(fill, output),
                cached: self.cached(fill),
                names_run: false,
            };
        }

        let cut = view.and_then(broca_core::compaction_v2::views::cut_through);
        let first = cut
            .and_then(|mid| {
                self.conversation
                    .entries
                    .iter()
                    .position(|entry| entry.facts.as_ref().is_some_and(|facts| facts.mid == mid))
            })
            .map_or(0, |index| index + 1);
        let messages = self.conversation.messages[first..]
            .iter()
            .filter_map(|message| message.held())
            .fold(input, |size, message| size.add(message.as_ref(), &profile));
        let manifest = self.control.manifest.as_deref();
        let system = manifest.map_or_else(
            || {
                last.and_then(|config| config.global_system.as_deref())
                    .map_or(0, json_bytes)
            },
            |plan| plan.system_text.len() as u64,
        );
        let tools = if self.control.send_disabled_tools {
            0
        } else {
            manifest.map_or_else(
                || json_bytes(&req.tools),
                |plan| json_bytes(plan.tools.as_ref()),
            )
        };
        let view_bytes = view.map_or(0, |view| json_bytes(&view.edits));
        let input_tokens = messages
            .with_bytes(system.saturating_add(tools).saturating_add(view_bytes))
            .after(0, 0)
            .max(1);
        FirstStepEstimate {
            input_tokens,
            cached: None,
            names_run: false,
        }
    }

    fn cached(&self, fill: u64) -> Option<(String, u64)> {
        let sent = self.operations.last_cache_send.as_ref()?;
        if Some(sent.run_id.as_str()) != self.operations.last_send_run.as_deref()
            || self.control.rebuild_point
        {
            return None;
        }
        let now = self.control.clock.as_ref().map_or_else(
            || super::epoch_millis().max(0) as u64,
            |clock| clock.now_ms(),
        );
        let reading = broca_core::CacheClockReading {
            last_sent_at_ms: sent.sent_at_ms,
            ttl_ms: sent.requested_ttl_ms,
            prefix_tokens: Some(fill),
        };
        if reading.expires_at_ms()? <= now {
            return None;
        }
        Some((self.previous_credential()?.to_owned(), fill))
    }

    fn previous_credential(&self) -> Option<&str> {
        Some(
            self.last_accepted?
                .auth_selection
                .as_ref()?
                .credential_id
                .as_str(),
        )
    }

    pub(super) fn ordinary_payer(&self) -> bool {
        !self
            .operations
            .owner
            .billing_binding()
            .is_some_and(|binding| binding.billed_to_parent())
    }
}

pub(super) fn remember_grant(
    job: &super::EpisodeJob<'_>,
    history: &super::EpisodeHistory<'_>,
    fresh: bool,
    choice: &AccountChoice,
    selection: Option<&broca_core::AuthSelection>,
) {
    if !fresh && job.saved_admission.is_none() {
        return;
    }
    if history
        .first_step
        .as_ref()
        .is_none_or(|facts| !facts.ordinary_payer())
    {
        return;
    }
    if let (
        Some(budget),
        Some(selection),
        AccountChoice::Routed {
            budget_hold: Some(hold),
            credential_id,
            ..
        },
    ) = (job.spend_budget, selection, choice)
    {
        if selection.credential_id == *credential_id {
            if let Some(grant) = hold.first_step_grant(
                history
                    .first_step
                    .as_ref()
                    .and_then(History::previous_credential),
            ) {
                budget.granted_first_step(credential_id, grant);
            }
        }
    }
}
