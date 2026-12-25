//! Input transforms shared by the session actors, before a steer can take the inbox lock or
//! interrupt a run.

use std::sync::Arc;

use broca_core::hooks::{HookPlan, HookRuntime, Subject, Trace};
use broca_protocol::content::{ContentBlock, Role};

use crate::session_cmd::SendOutcome;

#[derive(Clone)]
pub(crate) struct PreparedInput {
    pub at_ms: Option<u64>,
    pub input: Vec<broca_protocol::Message>,
    pub hooks: Option<Box<broca_records::record::Hooks>>,
    pub refused: Option<String>,
}

impl PreparedInput {
    /// Queued.request remains the caller's payload; only the final input belongs in hooks.
    pub fn queued_hooks(&self) -> Option<Box<broca_records::record::Hooks>> {
        self.hooks.clone().map(|mut hooks| {
            if hooks.original.take().is_some() {
                hooks.final_value = Some(serde_json::to_value(&self.input).expect("message JSON"));
            }
            hooks
        })
    }
}

/// A plan's `pre_user` transforms and the hook plane that calls them.
pub(crate) type InputTransforms = (HookPlan, Arc<dyn broca_core::HookPlane>);

/// The plans that a message goes by: its hooks come from `hooks`, the newest one the session
/// accepted, and everything else from `applied`, the one in force ([`HookPlan::of`]).
pub(crate) struct MessagePlans {
    pub hooks: Arc<broca_records::record::PlanManifest>,
    pub applied: Arc<broca_records::record::PlanManifest>,
}

/// The `pre_user` transforms `plans` declare, with the hook plane that calls them.
/// `None` when they declare no step transforms, so the input goes on as sent and nothing
/// is recorded about it. A plan whose transforms can't be read, or that has no plane to call
/// them, is refused.
pub(crate) fn input_transforms(
    plans: Option<MessagePlans>,
    plane: Option<Arc<dyn broca_core::HookPlane>>,
) -> Result<Option<InputTransforms>, SendOutcome> {
    let Some(MessagePlans { hooks, applied }) =
        plans.filter(|plans| broca_core::hooks::has_transforms(&plans.hooks.plan))
    else {
        return Ok(None);
    };
    let plan = HookPlan::of(&hooks, &applied).map_err(SendOutcome::Error)?;
    let plane = plane.ok_or_else(|| {
        SendOutcome::Error("plan.step_transform_items requires an installed hook plane".into())
    })?;
    Ok(Some((plan, plane)))
}

/// Asks each provider `plan` subscribes to `pre_user` to transform `prepared`'s user messages,
/// one message at a time, for a send delivered as `delivery` under `scope`. Each answer's edits
/// are applied to the message in place. The first provider that refuses stops the chain and is
/// named in `refused`. `hooks` records the input before and after when any provider acted.
/// `abandon` stops the work early with its answer, for a module that is stopping or a sender
/// that stopped waiting; nothing a provider answered after that is kept.
pub(crate) async fn transform_input(
    runtime: HookRuntime<'_>,
    run_id: Option<&broca_protocol::RunId>,
    delivery: broca_protocol::Delivery,
    mut prepared: PreparedInput,
    abandon: impl std::future::Future<Output = SendOutcome>,
) -> Result<PreparedInput, SendOutcome> {
    let at_ms = prepared.at_ms;
    let original = serde_json::to_value(&prepared.input).expect("message JSON");
    let mut trace = Trace::default();
    tokio::pin!(abandon);
    for message in prepared
        .input
        .iter_mut()
        .filter(|message| message.role == Role::User)
    {
        let blocks = message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.to_string()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // The hook contract carries `delivery` as an open string; broca sends the wire
        // spelling of the mode this input was delivered in. The sender's mark is
        // intentionally absent.
        let subject = Subject::PreUser {
            blocks,
            mark: None,
            delivery: Some(delivery.as_str().to_owned()),
            at_ms,
        };
        let output = tokio::select! {
            biased;
            outcome = &mut abandon => return Err(outcome),
            output = runtime.chain(subject, trace.clone(), |_| true) => output,
        };
        trace = output.trace;
        broca_core::hooks::apply_message_ops(&mut message.content, &output.operations).map_err(
            |error| {
                tracing::warn!(session = ?runtime.bind, run_id = ?run_id, error = ?error, "could not apply input hook operation");
                SendOutcome::Error("The input hook returned an operation broca could not apply. Retrying won't help.".into())
            },
        )?;
        if let Some((provider, error, unavailable)) = output.refusal {
            tracing::warn!(session = ?runtime.bind, run_id = ?run_id, %provider, ?error, unavailable, "input hook refused the send");
            prepared.refused = Some(provider);
            break;
        }
    }
    prepared.hooks = trace.metadata(
        original,
        serde_json::to_value(&prepared.input).expect("message JSON"),
        false,
    );
    Ok(prepared)
}

/// The error a fresh run ends with when a `pre_user` provider refused its input: the run is
/// admitted, then ends with this error before any model call.
pub(crate) fn refusal_error() -> broca_protocol::ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent", "provider_code": cortexkit_role_llm_runner::errors::PRE_USER_UNAVAILABLE,
        "message": crate::serve::INPUT_HOOK_REFUSED,
    }))
    .expect("input refusal error JSON")
}

/// The hooks a run started from a queued send records. The send's transforms ran when it was
/// queued, and their final value is the input the run sends, so they never run again. `input`
/// is the send's input as its caller sent it, which the queue kept, and becomes `original`.
pub(crate) fn drained_hooks(
    queued: Option<Box<broca_records::record::Hooks>>,
    input: &[broca_protocol::Message],
) -> Option<Box<broca_records::record::Hooks>> {
    queued.map(|mut hooks| {
        hooks.original = Some(serde_json::to_value(input).expect("message JSON"));
        hooks
    })
}
