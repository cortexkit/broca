//! Whether the chat's last real request already has a size the next model accepts, so that nobody
//! needs to summarize the chat before it moves.

use broca_session_loop::Writer as _;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Record, StepEnd};

use super::{unavailable, MoveRefusal, StoreActor};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Whether the chat's newest model step was answered by the session's own model, was sent
    /// under the view that applies now, and its whole input is at most `limit` tokens. Whatever
    /// isn't recorded makes the answer `false`; nothing is estimated.
    pub(super) async fn last_request_fits(&self, limit: Option<u64>) -> Result<bool, MoveRefusal> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let tail = self
            .session
            .ledger_tail_until(|record| matches!(record, Record::StepStart(_)))
            .await
            .map_err(|error| unavailable("the chat's last step could not be read", error))?;
        let Some((_, Record::StepStart(start))) = tail.last() else {
            return Ok(false);
        };
        let Some(mid) = &start.mid else {
            return Ok(false);
        };
        let input = tail.iter().find_map(|(_, record)| match record {
            Record::StepEnd(end) if end.run_id == start.run_id && end.step_id == start.step_id => {
                let run = self.session.operations().run.as_ref()?;
                own_input_tokens(end, &run.start.as_ref()?.model)
            }
            _ => None,
        });
        if input.is_none_or(|input| input > limit) {
            return Ok(false);
        }
        self.sent_under_applied_view(mid).await
    }

    /// Whether the request that message `mid` answers was rendered from the view that applies now.
    /// The message keeps the view it was written under.
    async fn sent_under_applied_view(&self, mid: &str) -> Result<bool, MoveRefusal> {
        let applied = self
            .session
            .operations()
            .view_applied
            .as_ref()
            .map_or(0, |applied| applied.view.version);
        let entry = self
            .session
            .entry_by_mid(mid)
            .await
            .map_err(|error| unavailable("the chat's last answer could not be read", error))?;
        Ok(entry
            .and_then(|entry| entry.state.facts)
            .is_some_and(|facts| {
                let under = facts
                    .generated_under
                    .as_ref()
                    .map_or(0, |view| view.version);
                facts.native && under == applied
            }))
    }
}

/// The input tokens the provider reported for `step`: fresh, read from its cache and written to
/// it. `None` when they aren't all the provider's own counts, and when another model than `model`
/// had a part in the answer, because models count tokens differently.
fn own_input_tokens(step: &StepEnd, model: &broca_protocol::ModelHandle) -> Option<u64> {
    let own = !step.by_model.is_empty()
        && step.by_model.iter().all(|share| {
            share.provider == model.provider_module_id.as_str() && share.model == model.model_id
        });
    if !own || step.stopped == Some(true) || !step.estimated.is_empty() {
        return None;
    }
    step.usage?.fill_tokens()
}

#[cfg(test)]
mod tests {
    use broca_protocol::{ModelHandle, Usage};
    use broca_session_store::record::ModelStepUsage;

    use super::*;

    /// A step that sent 100 tokens, answered by `models` of one provider.
    fn step(models: &[&str]) -> StepEnd {
        let usage = Usage {
            input_tokens: Some(70),
            cached_input_tokens: Some(20),
            cache_write_tokens: Some(10),
            output_tokens: Some(900),
            ..Usage::default()
        };
        StepEnd {
            run_id: "r1".into(),
            step_id: 1,
            usage: Some(usage),
            finish_reason: None,
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            call_count: 0,
            fallback: None,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            by_model: models
                .iter()
                .map(|model| ModelStepUsage {
                    provider: "anthropic".into(),
                    model: (*model).into(),
                    variant: None,
                    usage,
                })
                .collect(),
            estimated: Vec::new(),
            stopped: None,
        }
    }

    #[test]
    fn only_the_providers_own_count_for_the_chats_own_model_is_used() {
        let model = ModelHandle::new("anthropic", "own");
        assert_eq!(own_input_tokens(&step(&["own"]), &model), Some(100));
        assert_eq!(own_input_tokens(&step(&["fallback"]), &model), None);
        assert_eq!(own_input_tokens(&step(&["own", "fallback"]), &model), None);
        assert_eq!(own_input_tokens(&step(&[]), &model), None);
        let elsewhere = ModelHandle::new("bedrock", "own");
        assert_eq!(own_input_tokens(&step(&["own"]), &elsewhere), None);

        let mut estimated = step(&["own"]);
        estimated.estimated = vec!["input_tokens".into()];
        assert_eq!(own_input_tokens(&estimated, &model), None);
        let mut stopped = step(&["own"]);
        stopped.stopped = Some(true);
        assert_eq!(own_input_tokens(&stopped, &model), None);
    }
}
