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
    run_id: String,
    step_id: u64,
    tool: String,
    call_key: String,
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
            run_id: &self.run_id,
            step_id: self.step_id,
            tool: &self.tool,
            call_key: &self.call_key,
        };
        if !self.subscribed() || !result.is_for_hooks() {
            return Ok(result.settle(None, call).await);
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
            settled = result.settle(runtime.as_ref(), call) => Ok(settled),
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
        // The chat may have another plan by now, but the hooks of one step all name the same one.
        let plan = match plan {
            Some(plan) => {
                let of_step = broca_session_loop::plan::step_manifest(
                    &self.session,
                    &self.parts,
                    &intent.run_id,
                    step_id,
                )
                .await?;
                Some(match of_step {
                    Some(manifest) => plan.in_force(&manifest),
                    None => plan,
                })
            }
            None => None,
        };
        Ok(LateHooks {
            bind: self.key.clone(),
            scope: self.ownership()?.scope,
            hooks: plan.zip(plane),
            run_id: intent.run_id,
            step_id,
            tool: intent.tool_name.unwrap_or_default(),
            call_key: call_key.to_owned(),
            seal: self.seal.clone(),
        })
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
