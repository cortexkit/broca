//! The post-tool hooks of a late result that no running batch takes: one that is saved while its
//! chat is held or frozen, and the final result of a call that was handed back, which reaches the
//! chat as a notice. A batch that waits for a late result asks the hooks itself.

use std::sync::Arc;

use broca_core::hooks::{HookPlan, HookPlane, HookRuntime};
use broca_core::{PostToolCall, SettledResult, UncutResult};

use super::*;

/// What asking a call's hooks takes, apart from the actor, which can go on serving its run.
pub(super) struct LateHooks {
    bind: broca_protocol::BindIdentity,
    scope: Option<broca_protocol::SessionScope>,
    hooks: Option<(HookPlan, Arc<dyn HookPlane>)>,
    run_id: String,
    step_id: u64,
    tool: String,
    call_key: String,
    /// Saves the whole text of a result that is cut, when a tool of the chat's plan can open it.
    saver: Option<broca_core::saved_output::OutputSaver>,
    seal: tokio_util::sync::CancellationToken,
}

impl LateHooks {
    fn runtime(&self) -> Option<HookRuntime<'_>> {
        let (plan, plane) = self.hooks.as_ref()?;
        Some(HookRuntime {
            plan,
            plane,
            bind: &self.bind,
            scope: self.scope.as_ref(),
            cancel: None,
            stop: None,
        })
    }

    /// Whether the chat's plan has a post-tool hook for the call's tool.
    pub(super) fn subscribed(&self) -> bool {
        self.runtime()
            .is_some_and(|runtime| runtime.asks_post_tool(&self.tool))
    }

    /// `result` through the hooks and the cut. An error when the actor closes meanwhile: the
    /// provider still has the entry and serves it again.
    pub(super) async fn settle(self, mut result: UncutResult) -> Result<SettledResult, String> {
        if self.subscribed() && result.is_for_hooks() {
            // A notice or a freeze-only save has no capture of its own.
            result.enforce_provenance(&[]);
        }
        self.settle_checked(result).await
    }

    /// Process a held answer whose media provenance was already checked for its call.
    pub(super) async fn settle_checked(self, result: UncutResult) -> Result<SettledResult, String> {
        let call = PostToolCall {
            run_id: &self.run_id,
            step_id: self.step_id,
            tool: &self.tool,
            call_key: &self.call_key,
        };
        let saver = self.saver.as_ref();
        if !self.subscribed() || !result.is_for_hooks() {
            return Ok(result.settle(None, saver, call).await);
        }
        let runtime = self.runtime();
        tokio::select! {
            biased;
            () = self.seal.cancelled() => Err("session actor is closing".into()),
            settled = result.settle(runtime.as_ref(), saver, call) => Ok(settled),
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The hooks of the call dispatched under `call_key`: those the chat's latest run has, called
    /// under the plan that was in force at the call's step.
    pub(super) async fn late_hooks(&self, call_key: &str) -> Result<LateHooks, String> {
        self.late_hooks_for(call_key, None).await
    }

    pub(super) async fn late_hooks_for(
        &self,
        call_key: &str,
        batch: Option<&broca_core::tool_plane::BatchCtx>,
    ) -> Result<LateHooks, String> {
        use broca_session_loop::plan;
        let intent = Writer::tool_intent(&self.session, call_key)
            .await
            .map_err(|error| format!("the call's intent: {error:?}"))?
            .ok_or("the chat has no intent for the call")?;
        if self.inert_run()
            && self
                .unfinished_run()
                .is_some_and(|run| run.run_id == intent.run_id)
        {
            return Err(crate::held_slots::HELD_UNTIL_RESTART.into());
        }
        // A dispatched batch's id ends in the number of its step.
        let step_id = intent
            .batch_id
            .rsplit_once("-b")
            .and_then(|(_, step)| step.parse().ok())
            .unwrap_or_default();
        let operations = self.session.operations();
        // The chat may have another plan by now, but the hooks of one step all name the same one.
        let applied =
            match plan::step_manifest(&self.session, &self.parts, &intent.run_id, step_id).await? {
                Some(manifest) => Some(manifest),
                None => plan::applied_manifest(operations, &self.parts)?,
            };
        let hooks = plan::latest_hooks_manifest(operations, &self.parts)?;
        let plane = self.session_hook_plane()?;
        let plan = broca_core::fresh_start::admitted_hook_plan(
            hooks.as_ref(),
            applied.as_ref(),
            plane.is_some(),
        )
        .map_err(|error| format!("the plan's hooks: {error:?}"))?;
        // The model reads on with a tool of the plan it has now.
        let saver = match plan::applied_manifest(operations, &self.parts)? {
            Some(plan) => self.output_saver(&plan).await?,
            None => None,
        };
        Ok(LateHooks {
            bind: self.key.clone(),
            scope: match batch {
                Some(batch) => batch.scope.clone(),
                None => self.ownership()?.scope,
            },
            hooks: plan.zip(plane),
            run_id: intent.run_id,
            step_id,
            tool: intent.tool_name.unwrap_or_default(),
            call_key: call_key.to_owned(),
            saver,
            seal: self.seal.clone(),
        })
    }

    async fn output_saver(
        &self,
        plan: &broca_records::record::PlanManifest,
    ) -> Result<Option<broca_core::saved_output::OutputSaver>, String> {
        let policy = &self.session.operations().retention_policy;
        if !broca_core::saved_output::may_save(policy.as_ref()) {
            return Ok(None);
        }
        let manifest = broca_core::ToolManifest::from_tools(plan.tools.to_vec())
            .with_plan_manifest(plan)
            .map_err(|error| format!("the plan's tools: {error}"))?;
        Ok(self.executor.output_saver(&self.key, &manifest).await)
    }

    /// The final result of a call that was handed back, as the chat may show it. A run that goes on
    /// meanwhile is served while the hooks answer, and so are reads and a stop.
    pub(super) async fn settle_late_result(
        &mut self,
        call_key: &str,
        result: UncutResult,
        mailbox: Option<&mut Commands>,
    ) -> Result<broca_protocol::ToolResult, String> {
        let hooks = self.late_hooks(call_key).await?;
        self.while_serving_run(hooks.settle(result), mailbox, &mut Default::default())
            .await
            .map(|settled| settled.result)
    }
}
