//! The post-tool hooks of a late result that no running batch takes: one that is saved while its
//! chat is frozen, and the final result of a call that was handed back, which reaches the chat as a
//! notice. A batch that waits for a late result asks the hooks itself.

use std::sync::Arc;

use broca_core::hooks::{HookPlan, HookPlane, HookRuntime};
use broca_core::{PostToolCall, SettledResult, UncutResult};

use super::*;

/// What asking a call's hooks takes, apart from the actor, which can go on serving its run.
pub(super) struct LateHooks {
    bind: broca_protocol::BindIdentity,
    scope: Option<broca_protocol::SessionScope>,
    hooks: Option<(HookPlan, Arc<dyn HookPlane>)>,
    step_id: u64,
    tool: String,
    call_key: String,
    /// Saves the whole text of a result that is cut, when a tool of the chat's plan can open it.
    saver: Option<broca_core::saved_output::OutputSaver>,
    seal: tokio_util::sync::CancellationToken,
}

impl LateHooks {
    /// Whether the chat's plan has a post-tool hook for the call's tool.
    pub(super) fn subscribed(&self) -> bool {
        self.hooks
            .as_ref()
            .is_some_and(|(plan, _)| plan.post_tool(&self.tool))
    }

    /// `result` through the hooks and the cut. An error when the actor closes meanwhile: the
    /// provider still has the entry and serves it again.
    pub(super) async fn settle(self, mut result: UncutResult) -> Result<SettledResult, String> {
        let call = PostToolCall {
            step_id: self.step_id,
            tool: &self.tool,
            call_key: &self.call_key,
        };
        let saver = self.saver.as_ref();
        if !self.subscribed() || !result.is_for_hooks() {
            return Ok(result.settle(None, saver, call).await);
        }
        // A late result's media were never captured for this chat, so none of them may be named.
        result.enforce_provenance(&[]);
        let runtime = self.hooks.as_ref().map(|(plan, plane)| HookRuntime {
            plan,
            plane,
            bind: &self.bind,
            scope: self.scope.as_ref(),
            cancel: None,
            stop: None,
        });
        tokio::select! {
            biased;
            () = self.seal.cancelled() => Err("session actor is closing".into()),
            settled = result.settle(runtime.as_ref(), saver, call) => Ok(settled),
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The hooks of the call dispatched under `call_key`, by the plan the chat's latest run has.
    pub(super) async fn late_hooks(&self, call_key: &str) -> Result<LateHooks, String> {
        let intent = Writer::tool_intent(&self.session, call_key)
            .await
            .map_err(|error| format!("the call's intent: {error:?}"))?
            .ok_or("the chat has no intent for the call")?;
        let manifest =
            broca_session_loop::plan::applied_manifest(self.session.operations(), &self.parts)?;
        let plane = self.executor.hook_plane();
        let plan = broca_core::fresh_start::admitted_hook_plan(manifest.as_ref(), plane.is_some())
            .map_err(|error| format!("the plan's hooks: {error:?}"))?;
        // A dispatched batch's id ends in the number of its step.
        let step_id = intent
            .batch_id
            .rsplit_once("-b")
            .and_then(|(_, step)| step.parse().ok())
            .unwrap_or_default();
        let saver = match &manifest {
            Some(plan) => self.output_saver(plan).await?,
            None => None,
        };
        Ok(LateHooks {
            bind: self.key.clone(),
            scope: self.ownership()?.scope,
            hooks: plan.zip(plane),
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
    /// meanwhile is served while the hooks answer.
    pub(super) async fn settle_late_result(
        &mut self,
        call_key: &str,
        result: UncutResult,
    ) -> Result<broca_protocol::ToolResult, String> {
        let hooks = self.late_hooks(call_key).await?;
        self.while_serving_run(hooks.settle(result), None, &mut Default::default())
            .await
            .map(|settled| settled.result)
    }
}
