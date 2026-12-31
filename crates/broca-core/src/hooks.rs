//! Write-time step transforms. Wire types and operation rules belong to commons; this
//! module owns runner cancellation, durability attribution, and the output byte ceiling.

use async_trait::async_trait;
use broca_protocol::{content::ResultCut, BindIdentity};
use broca_records::{record::HookOp, record::Hooks, record::OpaqueJson, record::PlanManifest};
use cortexkit_role_llm_runner::{session_change::hooks_in_force, tool_result_limit::HookedResult};
pub use cortexkit_role_step_transform_provider::{
    answer::HookAnswer,
    hook::{HookCall, Subject},
};
use cortexkit_role_step_transform_provider::{
    answer::{
        apply_ops, apply_to_result, check_answer, check_post_tool_grant, check_pre_user_grant,
        Operation,
    },
    grant::{is_granted, plan_user_grants, UserGrant},
    subscription::{
        check_reduction, hook_order, Declaration, Hook, OnUnavailable, Op, Phase, Subscription,
    },
};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub use broca_protocol::STEP_TRANSFORM_HOOK_CAP;

mod accepted;
pub use accepted::{AcceptedPlan, SessionHooks};

/// Transport failure, timeout, or an undecodable answer. It is not a provider denial.
#[derive(Debug, Clone)]
pub struct HookUnavailable;

/// Session-scoped route adapter. Opening/reopening a route and any transient retry happen
/// inside this future, so the core's timeout covers the entire call, not just the RPC.
/// `scope` is the session's frozen selector identity, not a scope supplied by a hook request.
#[async_trait]
pub trait HookPlane: Send + Sync {
    async fn hook(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable>;

    /// The newest plan the session accepted, read right before each hook call: what it doesn't have
    /// any more isn't asked. `None` where nothing else than the calls' own plan was accepted.
    fn accepted_plan(&self) -> Option<Arc<Map<String, Value>>> {
        None
    }
}

#[derive(Clone, Deserialize)]
pub(crate) struct HookItem {
    pub provider: String,
    #[serde(default)]
    pub preset: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
    #[serde(default)]
    pub subscriptions: Vec<Subscription>,
}

#[derive(Clone)]
pub struct HookPlan {
    /// The plan the hooks come from.
    plan: Map<String, Value>,
    reduction_owner: Option<String>,
    items: Vec<HookItem>,
    declarations: Vec<Declaration>,
    grants: Vec<UserGrant>,
    /// The identity of the plan in force, which every hook call names.
    plan_id: String,
    /// Result-operation permissions are retained in the frozen catalog JSON. The model's
    /// Tool schema intentionally contains only the renderer-facing catalog fields.
    result_ops: std::collections::HashMap<String, Vec<Op>>,
}

fn plan_object(manifest: &PlanManifest) -> Result<Map<String, Value>, String> {
    match serde_json::from_str(manifest.plan.as_json_text()).map_err(|e| e.to_string())? {
        Value::Object(plan) => Ok(plan),
        _ => Err("frozen plan is not an object".into()),
    }
}

/// How hook calls name step `step` of the run `run_id`. The step's number alone repeats in every
/// run, and a provider joins the hooks of one tool call by this name and the call's id.
pub fn step_name(run_id: &str, step: u64) -> String {
    format!("{run_id}:step-{step}")
}

pub fn has_transforms(plan: &OpaqueJson) -> bool {
    serde_json::from_str::<Value>(plan.as_json_text())
        .ok()
        .and_then(|plan| {
            plan.get("step_transform_items")
                .and_then(Value::as_array)
                .map(|items| !items.is_empty())
        })
        .unwrap_or(false)
}

impl HookPlan {
    pub fn from_manifest(manifest: &PlanManifest) -> Result<Self, String> {
        Self::of(manifest, manifest)
    }

    /// The hooks and the user's grants of the plan `hooks`, called under `applied`, the plan whose
    /// tools and system text the model has. The two differ while a newer plan is accepted but still
    /// waits: what a person allows or takes back mustn't wait until the prompt is built anew.
    /// `applied` says who compacts the chat, what a tool's catalog allows on its results, and which
    /// plan the calls name.
    pub fn of(hooks: &PlanManifest, applied: &PlanManifest) -> Result<Self, String> {
        let object = plan_object(hooks)?;
        let manifest = hooks;
        let items: Vec<HookItem> = serde_json::from_value(
            object
                .get("step_transform_items")
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new())),
        )
        .map_err(|e| e.to_string())?;
        if items.len() != manifest.declarations.len() {
            return Err("frozen transform declarations do not match plan items".into());
        }
        let mut declarations = Vec::new();
        for (item, frozen) in items.iter().zip(&manifest.declarations) {
            // Open wire enums retain future values on decode. A frozen plan must still
            // validate them before an unknown hook or policy could silently skip work.
            for sub in &item.subscriptions {
                sub.check().map_err(|problem| {
                    format!("invalid frozen transform subscription: {problem:?}")
                })?;
            }
            // Resume bypasses admission, so enforce the fail-closed approval policy here too.
            if item.subscriptions.iter().any(|sub| {
                sub.phase == Some(Phase::Approve) && sub.on_unavailable == OnUnavailable::Pass
            }) {
                return Err("approve_on_unavailable_pass".into());
            }
            if item.provider != frozen.provider {
                return Err("frozen transform declaration provider mismatch".into());
            }
            let declaration: Declaration =
                serde_json::from_str(frozen.answer.as_json_text()).map_err(|e| e.to_string())?;
            let problems = declaration.check();
            if !problems.is_empty() {
                return Err(format!(
                    "invalid frozen transform declaration: {problems:?}"
                ));
            }
            declarations.push(declaration);
        }
        let grants = plan_user_grants(&object).map_err(|e| e.to_string())?;
        let manifest = applied;
        let mut result_ops = std::collections::HashMap::new();
        let tool_owners: std::collections::HashMap<_, _> = manifest
            .tools
            .iter()
            .map(|tool| (tool.name.as_str(), tool.module.as_deref()))
            .collect();
        // Permissions come only from the catalog that owns the selected model tool.
        // An unused provider's same-named tool cannot widen another tool's permissions.
        for fetch in &manifest.fetches {
            if let broca_records::record::FetchOutcome::Answered {
                result_ops: Some(permissions),
                ..
            } = &fetch.outcome
            {
                for (name, ops) in permissions {
                    if tool_owners.get(name.as_str()).copied().flatten()
                        != Some(fetch.provider.as_str())
                    {
                        continue;
                    }
                    result_ops.insert(
                        name.clone(),
                        // Catalog permissions are open strings. A future operation grants no
                        // permission to this runner, but must not disable the known operations.
                        ops.iter()
                            .filter_map(|op| match op.as_str() {
                                "prepend" => Some(Op::Prepend),
                                "append" => Some(Op::Append),
                                "replace" => Some(Op::Replace),
                                _ => None,
                            })
                            .collect(),
                    );
                }
            }
        }
        Ok(Self {
            reduction_owner: plan_object(applied)?
                .get("compaction_item")
                .and_then(|item| item.get("provider"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            items,
            declarations,
            grants,
            plan_id: manifest.plan_identity.clone(),
            result_ops,
            plan: object,
        })
    }

    /// The subscriptions that count for `subject`, in the order in which they're asked: those of
    /// this plan that `accepted` has, too. The provider, the hook, its phase and a filter that
    /// covers the tool must be in both; everything else is this plan's.
    fn matching<'a>(
        &'a self,
        subject: &Subject,
        accepted: Option<&Map<String, Value>>,
    ) -> Vec<Matching<'a>> {
        let providers: Vec<&str> = self
            .items
            .iter()
            .map(|item| item.provider.as_str())
            .collect();
        let hook = subject.hook();
        let phase = subject.phase();
        let in_force = hooks_in_force(&self.plan, accepted.unwrap_or(&self.plan)).asked(
            hook.as_str(),
            phase.as_ref().map(Phase::as_str),
            subject.tool(),
        );
        let mut matching = Vec::new();
        for item in hook_order(&providers, &hook, subject.tool(), &self.grants) {
            let covering = self.items[item]
                .subscriptions
                .iter()
                .enumerate()
                .filter(|(_, sub)| {
                    sub.hook == hook
                        && sub.phase == phase
                        && sub.tools.as_ref().is_none_or(|tools| {
                            subject
                                .tool()
                                .is_some_and(|tool| tools.iter().any(|t| t == tool))
                        })
                });
            // Both lists have an item's covering subscriptions in the plan's order, and `accepted`
            // keeps all of them or none.
            let left = in_force.iter().filter(|left| left.item_index == item);
            for ((position, sub), left) in covering.zip(left) {
                matching.push(Matching {
                    at: (item, position),
                    item: &self.items[item],
                    sub,
                    declaration: &self.declarations[item],
                    ops: (sub.ops.iter())
                        .filter(|op| left.ops.contains(&op.as_str()))
                        .cloned()
                        .collect(),
                });
            }
        }
        matching
    }

    /// A restore has no live hook connection. It checks the original plan alone before
    /// deciding whether an older saved result can be used without calling any module.
    pub fn asks_post_tool(&self, tool: &str, accepted: Option<&Map<String, Value>>) -> bool {
        let subject = Subject::post_tool("", tool, "", Vec::new(), false);
        !self.matching(&subject, accepted).is_empty()
    }

    /// The user's grants that both this plan and `accepted` have.
    fn grants_in_force(&self, accepted: Option<&Map<String, Value>>) -> Vec<UserGrant> {
        match accepted {
            None => self.grants.clone(),
            // Both plans' grants were read when they were admitted.
            Some(accepted) => {
                plan_user_grants(&hooks_in_force(&self.plan, accepted).grants()).unwrap_or_default()
            }
        }
    }

    /// Whether the person allowed the module of `item` to change messages.
    fn may_change_messages(&self, item: &HookItem) -> bool {
        is_granted(&self.grants, &item.provider, &Hook::PreUser, None)
    }

    /// Whether a module that may change messages has a hook on them.
    pub fn changes_messages(&self) -> bool {
        self.items.iter().any(|item| {
            let mut subscriptions = item.subscriptions.iter();
            self.may_change_messages(item) && subscriptions.any(|sub| sub.hook == Hook::PreUser)
        })
    }

    /// The module that compacts the chat.
    pub fn reduction_owner(&self) -> Option<&str> {
        self.reduction_owner.as_deref()
    }

    pub fn approves(&self) -> bool {
        self.items.iter().any(|item| {
            item.subscriptions
                .iter()
                .any(|sub| sub.phase == Some(Phase::Approve))
        })
    }
}

/// One subscription to ask.
struct Matching<'a> {
    /// The item's and the subscription's places in the plan.
    at: (usize, usize),
    item: &'a HookItem,
    sub: &'a Subscription,
    declaration: &'a Declaration,
    /// What the provider may answer with.
    ops: Vec<Op>,
}

#[derive(Clone, Default)]
pub struct Trace {
    pub ops: Vec<HookOp>,
    pub unavailable: Vec<String>,
}
impl Trace {
    /// The trace of a tool result's hooks. It never keeps the text from before them: that may hold
    /// exactly what a hook took out.
    pub fn without_subject(&self) -> Option<Box<Hooks>> {
        self.metadata(Value::Null, Value::Null, false)
    }

    pub fn metadata(
        &self,
        original: Value,
        final_value: Value,
        intentless: bool,
    ) -> Option<Box<Hooks>> {
        let changed = original != final_value;
        if self.ops.is_empty() && self.unavailable.is_empty() {
            return None;
        }
        Some(Box::new(Hooks {
            original: changed.then_some(original),
            final_value: (changed && intentless).then_some(final_value),
            ops: self.ops.clone(),
            unavailable: (!self.unavailable.is_empty()).then(|| self.unavailable.clone()),
            changed_by: Vec::new(),
        }))
    }
}

/// Why a live hook chain was cancelled, distinct from provider unavailability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookCancellation {
    CallerCancel,
    StopRequested,
}

enum HookCompletion {
    Answer(Option<HookAnswer>),
    Cancelled(HookCancellation),
}

#[derive(Clone)]
pub struct ChainOutput {
    pub subject: Subject,
    pub operations: Vec<Operation>,
    pub trace: Trace,
    pub refusal: Option<(String, String, bool)>,
    pub cancellation: Option<HookCancellation>,
    pub ask: Option<broca_records::record::DeferredAsk>,
    /// The tool result that the subject shows; `None` for every other subject. Its text and data
    /// change here, and each hook is shown them anew.
    pub tool_result: Option<HookedResult>,
}
impl ChainOutput {
    fn fallback(&self, remaining: &[Matching<'_>]) -> Self {
        let mut output = self.clone();
        for Matching { item, sub, .. } in remaining {
            if sub.on_unavailable == OnUnavailable::Refuse {
                output.refusal = Some((item.provider.clone(), "unavailable".into(), true));
                break;
            }
            output.trace.unavailable.push(item.provider.clone());
        }
        output
    }
}

pub struct HookRuntime<'a> {
    pub plan: &'a HookPlan,
    pub plane: &'a Arc<dyn HookPlane>,
    pub bind: &'a BindIdentity,
    pub scope: Option<&'a broca_protocol::SessionScope>,
    pub cancel: Option<&'a CancellationToken>,
    pub stop: Option<&'a CancellationToken>,
}
async fn cancelled(token: Option<&CancellationToken>) {
    match token {
        Some(token) => token.cancelled().await,
        None => std::future::pending().await,
    }
}
impl HookRuntime<'_> {
    /// Whether a hook is to be asked about a result of `tool` now.
    pub fn asks_post_tool(&self, tool: &str) -> bool {
        let accepted = self.plane.accepted_plan();
        self.plan.asks_post_tool(tool, accepted.as_deref())
    }

    /// Run one ordered chain. `observe` receives a whole-chain fallback before the
    /// first call and after each accepted answer; false loses hand-over and parks the run.
    /// Cancelled input-hook outputs must be discarded by the send handler or batch gate.
    pub async fn chain(
        &self,
        subject: Subject,
        trace: Trace,
        observe: impl FnMut(&ChainOutput) -> bool,
    ) -> ChainOutput {
        self.run_chain(subject, trace, None, None, observe).await
    }

    /// The hooks of a user message: those of the modules that the person allowed to change messages
    /// (`granted`), or all others. The first are asked first, about every message of a send, so that
    /// nobody else sees or keeps what they take out.
    pub async fn pre_user_chain(
        &self,
        subject: Subject,
        trace: Trace,
        granted: bool,
    ) -> ChainOutput {
        self.run_chain(subject, trace, None, Some(granted), |_| true)
            .await
    }

    /// The hooks of a tool result. `subject` names the call, and each hook gets the text of `result`
    /// as the hooks before it left it. `gone` is what an earlier cut already took off its end.
    pub(crate) async fn post_tool_chain(
        &self,
        subject: Subject,
        result: HookedResult,
        gone: Option<ResultCut>,
    ) -> ChainOutput {
        let subject = subject.with_cut(gone);
        let result = Some((result, gone));
        self.run_chain(subject, Trace::default(), result, None, |_| true)
            .await
    }

    async fn run_chain(
        &self,
        subject: Subject,
        trace: Trace,
        tool_result: Option<(HookedResult, Option<ResultCut>)>,
        granted: Option<bool>,
        mut observe: impl FnMut(&ChainOutput) -> bool,
    ) -> ChainOutput {
        let mut matching = self
            .plan
            .matching(&subject, self.plane.accepted_plan().as_deref());
        if let Some(granted) = granted {
            matching.retain(|matching| self.plan.may_change_messages(matching.item) == granted);
        }
        let (tool_result, gone) = tool_result.unzip();
        let gone = gone.flatten();
        let mut output = ChainOutput {
            subject,
            operations: Vec::new(),
            trace,
            refusal: None,
            cancellation: None,
            ask: None,
            tool_result,
        };
        if !observe(&output.fallback(&matching)) {
            std::future::pending::<()>().await;
        }
        for (index, planned) in matching.iter().enumerate() {
            // A refresh can be accepted while an earlier hook answers.
            let accepted = self.plane.accepted_plan();
            let left = self.plan.matching(&output.subject, accepted.as_deref());
            let Some(now) = left.into_iter().find(|left| left.at == planned.at) else {
                continue;
            };
            let grants = self.plan.grants_in_force(accepted.as_deref());
            let Matching {
                item,
                sub,
                declaration,
                ops,
                ..
            } = now;
            // A result whose additions alone are over the bound can't be sent to a further hook,
            // which is then unavailable for it.
            let fits = match &mut output.tool_result {
                Some(result) => show_result(&mut output.subject, result, sub, gone),
                None => true,
            };
            let call = HookCall::new(output.subject.clone())
                .with_plan_id(&self.plan.plan_id)
                .with_item(item.preset.clone(), item.params.clone());
            let answer = tokio::select! {
                biased;
                _ = cancelled(self.cancel) => HookCompletion::Cancelled(HookCancellation::CallerCancel),
                _ = cancelled(self.stop) => HookCompletion::Cancelled(HookCancellation::StopRequested),
                _ = std::future::ready(()), if !fits => HookCompletion::Answer(None),
                answer = tokio::time::timeout(std::time::Duration::from_millis(sub.budget_ms.min(STEP_TRANSFORM_HOOK_CAP)),
                    self.plane.hook(&item.provider, self.bind, self.scope, call)) => HookCompletion::Answer(answer.ok().and_then(Result::ok)),
            };
            let answer = match answer {
                HookCompletion::Answer(answer) => answer,
                HookCompletion::Cancelled(cause) => {
                    output.cancellation = Some(cause);
                    // Input-hook cancellation is not unavailability. Send handlers discard the
                    // pre-user output; the gate loop stops the entire pre-tool batch.
                    if matches!(output.subject.hook(), Hook::PreUser | Hook::PreTool) {
                        return output;
                    }
                    output = output.fallback(&matching[index..]);
                    if !observe(&output) {
                        std::future::pending::<()>().await;
                    }
                    return output;
                }
            };
            let answer = answer.filter(|answer| {
                declaration.bound(sub).is_ok()
                    && check_reduction(
                        sub,
                        &item.provider,
                        self.plan.reduction_owner.as_deref(),
                        &grants,
                    )
                    .is_ok()
                    && check_answer(
                        &output.subject,
                        &ops,
                        output
                            .subject
                            .tool()
                            .and_then(|tool| self.plan.result_ops.get(tool))
                            .map(Vec::as_slice)
                            .or(Some(&[Op::Prepend, Op::Append])),
                        answer,
                    )
                    .is_ok()
                    && check_pre_user_grant(
                        &output.subject,
                        &item.provider,
                        self.plan.reduction_owner.as_deref(),
                        &grants,
                        answer,
                    )
                    .is_ok()
                    && check_post_tool_grant(&output.subject, &item.provider, &grants, answer)
                        .is_ok()
            });
            if let (None, Some(result)) = (&answer, &mut output.tool_result) {
                result.hook_unavailable();
            }
            match answer {
                None if sub.on_unavailable == OnUnavailable::Refuse
                    || output.subject.phase() == Some(Phase::Approve) =>
                {
                    output.refusal = Some((item.provider.clone(), "unavailable".into(), true));
                }
                None => output.trace.unavailable.push(item.provider.clone()),
                Some(HookAnswer::Pass) => {}
                Some(HookAnswer::Ops { ops }) => {
                    match (&mut output.tool_result, &mut output.subject) {
                        (Some(result), _) => {
                            apply_to_result(result, &ops).expect("checked operations");
                        }
                        (
                            None,
                            Subject::PreUser { blocks, .. } | Subject::PostAssistant { blocks, .. },
                        ) => *blocks = apply_ops(blocks, &ops).expect("checked block indices"),
                        _ => unreachable!("check_answer permits ops only on text subjects"),
                    }
                    output
                        .trace
                        .ops
                        .extend(ops.iter().map(|op| attribution(&item.provider, sub, op)));
                    output.operations.extend(ops);
                }
                Some(HookAnswer::Mutate { input, note }) => {
                    if let Subject::PreTool { input: current, .. } = &mut output.subject {
                        *current = input;
                    }
                    output.trace.ops.push(HookOp {
                        module: item.provider.clone(),
                        hook: "pre_tool".into(),
                        phase: Some("mutate".into()),
                        op: "mutate".into(),
                        block: None,
                        note,
                    });
                }
                Some(HookAnswer::Deny { text }) => {
                    output.trace.ops.push(HookOp {
                        module: item.provider.clone(),
                        hook: "pre_tool".into(),
                        phase: Some("validate".into()),
                        op: "deny".into(),
                        block: None,
                        note: None,
                    });
                    output.refusal = Some((item.provider.clone(), text, false));
                }
                Some(HookAnswer::Ask { ask }) => {
                    output.ask = Some(
                        serde_json::from_value(
                            serde_json::to_value(ask).expect("ApprovalAsk serializes"),
                        )
                        .expect("the log preserves ApprovalAsk"),
                    );
                    // Keep the first provider's approval question for this tool call. A later
                    // provider must not replace the consent terms the human will answer.
                    return output;
                }
                Some(_) => {
                    output.refusal = Some((item.provider.clone(), "unavailable".into(), true));
                }
            }
            if output.refusal.is_some() {
                if !observe(&output) {
                    std::future::pending::<()>().await;
                }
                return output;
            }
            if !observe(&output.fallback(&matching[index + 1..])) {
                std::future::pending::<()>().await;
            }
        }
        output
    }
}

/// Puts into `subject` what the hook of `subscription` gets of `result`. `gone` is missing at the end
/// of the text besides what `result` left out. False when what earlier hooks added is too long for
/// a hook call.
fn show_result(
    subject: &mut Subject,
    result: &mut HookedResult,
    subscription: &Subscription,
    gone: Option<ResultCut>,
) -> bool {
    let shown = if subscription.reads_structured {
        result.request_with_data()
    } else {
        result.blocks_for_hook()
    };
    let (
        Ok(shown),
        Subject::PostTool {
            blocks,
            cut,
            structured,
            structured_omitted,
            ..
        },
    ) = (shown, subject)
    else {
        return false;
    };
    *blocks = shown.blocks;
    *cut = crate::uncut_result::add_cuts(gone, shown.cut);
    *structured = shown.structured;
    *structured_omitted = shown.structured_omitted;
    true
}

fn attribution(provider: &str, sub: &Subscription, operation: &Operation) -> HookOp {
    let note = match operation {
        Operation::Prepend { note, .. }
        | Operation::Append { note, .. }
        | Operation::Replace { note, .. }
        | Operation::ReplaceStructured { note, .. } => note.clone(),
        _ => None,
    };
    HookOp {
        module: provider.into(),
        hook: sub.hook.as_str().into(),
        phase: sub.phase.as_ref().map(|phase| phase.as_str().into()),
        op: operation.op().as_str().into(),
        block: operation.block(),
        note,
    }
}

/// Splice text-only answers in place. The step-transform answer validator preserves block count
/// and order, so tool-call inputs retain their exact original values. Editing provider-owned text
/// removes its opaque state: a signature must never be attached to rewritten text.
pub fn apply_message_ops(
    content: &mut [broca_protocol::ContentBlock],
    ops: &[Operation],
) -> Result<(), cortexkit_role_step_transform_provider::answer::AnswerProblem> {
    use broca_protocol::ContentBlock;
    // The answer edits text as strings; message text is shared, so each part's text is taken
    // out as a string, edited there, and put back only where an operation changed it.
    let mut texts: Vec<Option<String>> = content
        .iter()
        .map(|part| match part {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                Some(text.to_string())
            }
            _ => None,
        })
        .collect();
    cortexkit_role_step_transform_provider::answer::apply_to_parts(
        &mut texts,
        |text| text.as_mut(),
        ops,
    )?;
    for (part, edited) in content.iter_mut().zip(texts) {
        let Some(edited) = edited else {
            continue;
        };
        let (ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. }) = &*part
        else {
            continue;
        };
        if *text == edited {
            continue;
        }
        *part = ContentBlock::Text {
            text: edited.into(),
        };
    }
    Ok(())
}

#[cfg(test)]
mod permission_tests {
    use super::*;
    use serde_json::json;

    fn manifest(result_ops: Value) -> PlanManifest {
        serde_json::from_value(json!({
            "plan":json!({"step_transform_items":[]}).to_string(), "plan_identity":"", "composition_digest":"",
            "tools":[{"name":"edit", "description":"", "input_schema":{}, "module":"aft", "execution_mode":"sequential"}],
            "fetches":[{"provider":"aft", "catalog_digest":"", "tools":[], "result_ops":result_ops}],
            "system_text":"", "system_digest":"", "join_version":1, "role_versions":{}
        })).unwrap()
    }

    #[test]
    fn unknown_catalog_result_ops_grant_only_known_permissions() {
        let plan =
            HookPlan::from_manifest(&manifest(json!({"edit":["prepend", "rotate"]}))).unwrap();
        assert_eq!(plan.result_ops["edit"], vec![Op::Prepend]);
    }

    #[test]
    fn a_tool_without_catalog_permissions_has_no_grant() {
        let mut frozen = manifest(json!({"edit":["replace"]}));
        frozen.fetches.clear();
        let plan = HookPlan::from_manifest(&frozen).unwrap();
        assert!(plan.result_ops.is_empty());
    }

    #[test]
    fn frozen_unknown_hook_policies_and_declarations_are_rejected() {
        let known = json!({"hook":"pre_user", "ops":["append"], "on_unavailable":"refuse", "budget_ms":500});
        let frozen = |planned: Value, declared: Value| {
            let mut manifest = manifest(json!({}));
            manifest.plan = broca_records::record::OpaqueJson::from_json_text(
                json!({"step_transform_items":[{
                    "provider":"transform", "subscriptions":[planned]
                }]})
                .to_string(),
            )
            .unwrap();
            manifest.declarations = vec![broca_records::record::FrozenDeclaration {
                provider: "transform".into(),
                answer: broca_records::record::OpaqueJson::from_json_text(
                    json!({"subscriptions":[declared]}).to_string(),
                )
                .unwrap(),
            }];
            manifest
        };
        assert!(HookPlan::from_manifest(&frozen(known.clone(), known.clone())).is_ok());
        for (field, value) in [
            ("hook", json!("future_hook")),
            ("on_unavailable", json!("future_policy")),
            ("ops", json!(["future_op"])),
        ] {
            let mut unknown = known.clone();
            unknown[field] = value;
            assert!(
                HookPlan::from_manifest(&frozen(unknown.clone(), known.clone())).is_err(),
                "unknown planned {field}"
            );
            assert!(
                HookPlan::from_manifest(&frozen(known.clone(), unknown)).is_err(),
                "unknown declared {field}"
            );
        }
    }
}
