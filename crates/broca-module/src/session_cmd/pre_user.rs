//! Input transforms shared by the session actors, before a steer can take the inbox lock or
//! interrupt a run.

use std::sync::Arc;

use broca_core::hooks::{HookPlan, HookRuntime, Subject, Trace};
use broca_protocol::content::{ContentBlock, Message, Role};
use cortexkit_role_llm_runner::delivery_order::TemplateUse;
use cortexkit_role_llm_runner::hooked_message::HookedMessage;
use cortexkit_role_step_transform_provider::answer::{apply_to_message, AnswerProblem};

use crate::session_cmd::SendOutcome;

#[derive(Clone)]
pub(crate) struct PreparedInput {
    pub at_ms: Option<u64>,
    pub input: Vec<broca_protocol::Message>,
    /// The messages as the last module that the person allowed to change them left them. `None`
    /// when no such module was asked. Nothing may keep an older form of them.
    pub kept: Option<Vec<Message>>,
    pub hooks: Option<Box<broca_records::record::Hooks>>,
    pub refused: Option<String>,
    /// The hooks were asked, whether or not any of them did something.
    pub asked: bool,
}

/// The words that a send brought, which its caller is about to store.
///
/// A module that the person allowed may take some of them out, a password for example. Then no
/// record may keep them, so they're overwritten here, before anything is written.
pub(crate) struct SentWords<'a> {
    input: &'a mut Vec<Message>,
    title: &'a mut Option<String>,
    template: Option<&'a mut TemplateUse>,
    joins: bool,
}

impl<'a> SentWords<'a> {
    pub fn of(input: &'a mut Vec<Message>, title: &'a mut Option<String>) -> Self {
        Self {
            input,
            title,
            template: None,
            joins: false,
        }
    }

    /// The template that the messages were made from, whose values hold the same words.
    pub fn made_from(mut self, template: Option<&'a mut TemplateUse>) -> Self {
        self.template = template;
        self
    }

    /// The words of a send that joins a run, which keeps its system prompt: only the other messages
    /// are transformed and placed.
    pub fn joining(input: &'a mut Vec<Message>, title: &'a mut Option<String>) -> Self {
        Self {
            joins: true,
            ..Self::of(input, title)
        }
    }

    pub fn to_transform(&self) -> Vec<Message> {
        let input = self.input.iter();
        let input = input.filter(|message| !self.joins || message.role != Role::System);
        input.cloned().collect()
    }

    /// Overwrites the messages with `kept` ([`PreparedInput::kept`]). True when that changed one.
    pub fn keep_only(self, kept: Option<&[Message]>) -> bool {
        let is_user = |message: &&Message| message.role == Role::User;
        let kept = kept.unwrap_or_default().iter().filter(is_user);
        let sent = self.input.iter_mut();
        let sent = sent.filter(|message| message.role == Role::User);
        let mut changed = false;
        for (sent, kept) in sent.zip(kept).filter(|(sent, kept)| *sent != *kept) {
            *sent = kept.clone();
            changed = true;
        }
        if changed {
            // An app may have made the title from the words that are gone, in any form.
            *self.title = None;
            if let Some(template) = self.template {
                broca_core::admission::digest_slots(&mut template.slots);
            }
        }
        changed
    }
}

fn texts(message: &Message) -> impl Iterator<Item = String> + '_ {
    message.content.iter().filter_map(|block| match block {
        ContentBlock::Text { text } => Some(text.to_string()),
        _ => None,
    })
}

impl PreparedInput {
    /// `Queued.request` remains the caller's payload, less what a module took out that the person
    /// allowed to change messages. Only the final input belongs in hooks.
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

/// What decides which modules are asked about a message, and what they may do with it. The answers
/// that a message already has count only as long as this is the same: a person who has meanwhile
/// allowed a module to look at the chat, or taken that back, expects it of this message, too.
/// Everything else in the plans may change without another question.
#[derive(Clone, PartialEq)]
pub(crate) struct AskedUnder {
    /// The hooks and the person's grants of the newest accepted plan.
    hooks: [Option<serde_json::Value>; 2],
    declarations: Vec<broca_records::record::FrozenDeclaration>,
    /// The module that compacts the chat, which may shorten messages without a grant.
    compaction_provider: Option<serde_json::Value>,
    scope: Option<broca_protocol::SessionScope>,
}

impl AskedUnder {
    pub fn of(plans: &MessagePlans, scope: Option<broca_protocol::SessionScope>) -> Self {
        // A plan that isn't JSON has no hooks, so nothing is asked under it.
        let read = |plan: &broca_records::record::PlanManifest| {
            serde_json::from_str::<serde_json::Value>(plan.plan.as_json_text()).unwrap_or_default()
        };
        let (hooks, applied) = (read(&plans.hooks), read(&plans.applied));
        Self {
            hooks: ["step_transform_items", "user_grants"].map(|name| hooks.get(name).cloned()),
            declarations: plans.hooks.declarations.clone(),
            compaction_provider: applied.pointer("/compaction_item/provider").cloned(),
            scope,
        }
    }
}

/// The `pre_user` transforms `plans` declare, with the hook plane that calls them.
/// `None` when they declare no step transforms, so the input goes on as sent and nothing
/// is recorded about it. A plan whose transforms can't be read, or that has no plane to call
/// them, is refused.
pub(crate) fn input_transforms(
    plans: &MessagePlans,
    plane: Option<Arc<dyn broca_core::HookPlane>>,
) -> Result<Option<InputTransforms>, SendOutcome> {
    let MessagePlans { hooks, applied } = plans;
    if !broca_core::hooks::has_transforms(&hooks.plan) {
        return Ok(None);
    }
    let plan = HookPlan::of(hooks, applied).map_err(SendOutcome::Error)?;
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
///
/// The modules that the person allowed to change messages are asked first, about all messages, and
/// what they leave counts as the input from then on (`PreparedInput::kept`). When one of them
/// refuses, the messages may still hold what it would have taken out. So the send is refused as a
/// whole, and nothing of it is stored.
pub(crate) async fn transform_input(
    runtime: HookRuntime<'_>,
    run_id: Option<&broca_protocol::RunId>,
    delivery: broca_protocol::Delivery,
    mut prepared: PreparedInput,
    abandon: impl std::future::Future<Output = SendOutcome>,
) -> Result<PreparedInput, SendOutcome> {
    prepared.asked = true;
    let at_ms = prepared.at_ms;
    let mut trace = Trace::default();
    let mut changed_by = Vec::new();
    // The hook contract carries `delivery` as an open string; broca sends the wire
    // spelling of the mode this input was delivered in. The sender's mark is
    // intentionally absent.
    let subject_of = |blocks| Subject::PreUser {
        blocks,
        mark: None,
        delivery: Some(delivery.as_str().to_owned()),
        at_ms,
    };
    let not_applied = |error: AnswerProblem| {
        tracing::warn!(session = ?runtime.bind, run_id = ?run_id, error = ?error, "could not apply input hook operation");
        SendOutcome::Error(
            "The input hook returned an operation broca could not apply. Retrying won't help."
                .into(),
        )
    };
    tokio::pin!(abandon);
    if runtime.plan.changes_messages() {
        let input = prepared.input.iter_mut();
        for message in input.filter(|message| message.role == Role::User) {
            let mut held = HookedMessage::new(
                texts(message).collect(),
                |text| Some(text),
                runtime.plan.reduction_owner(),
            );
            let earlier = trace.ops.len();
            let subject = subject_of(held.blocks_for_hook());
            let output = tokio::select! {
                biased;
                outcome = &mut abandon => return Err(outcome),
                output = runtime.pre_user_chain(subject, trace, true) => output,
            };
            if let Some((provider, error, unavailable)) = output.refusal {
                tracing::warn!(session = ?runtime.bind, run_id = ?run_id, %provider, ?error, unavailable, "a module that may change messages refused the send");
                return Err(SendOutcome::PreUserUnavailable { provider });
            }
            trace = output.trace;
            // The trace has one entry for each operation, which names its module.
            for (op, by) in output.operations.iter().zip(&trace.ops[earlier..]) {
                apply_to_message(&mut held, &by.module, std::slice::from_ref(op))
                    .map_err(not_applied)?;
            }
            let finished = held.finish();
            changed_by.push(finished.changed_by);
            let blocks = message.content.iter_mut().filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text),
                _ => None,
            });
            for (text, finished) in blocks.zip(finished.parts) {
                if **text != *finished {
                    *text = finished.into();
                }
            }
        }
        prepared.kept = Some(prepared.input.clone());
    }
    let original = serde_json::to_value(&prepared.input).expect("message JSON");
    for message in prepared
        .input
        .iter_mut()
        .filter(|message| message.role == Role::User)
    {
        let subject = subject_of(texts(message).collect());
        let output = tokio::select! {
            biased;
            outcome = &mut abandon => return Err(outcome),
            output = runtime.pre_user_chain(subject, trace, false) => output,
        };
        trace = output.trace;
        broca_core::hooks::apply_message_ops(&mut message.content, &output.operations)
            .map_err(not_applied)?;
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
    if let Some(hooks) = prepared.hooks.as_mut() {
        if changed_by.iter().any(|modules| !modules.is_empty()) {
            hooks.changed_by = changed_by;
        }
    }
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
        // Without a final value, a message that a module changed is the input itself.
        if hooks.final_value.is_some() || hooks.changed_by.is_empty() {
            hooks.original = Some(serde_json::to_value(input).expect("message JSON"));
        }
        hooks
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `original` says that a module changed the message after the ones that the person allowed. When
    /// only those changed it, the run that takes the queued send must not claim that there was
    /// another text.
    #[test]
    fn a_queued_message_has_an_original_only_when_a_later_module_changed_it() {
        let input = [Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "my key is [x]".into(),
            }],
        )];
        let started = |changed_by: serde_json::Value, last: Option<&str>| {
            let mut hooks = serde_json::json!({"ops": []});
            if !changed_by.is_null() {
                hooks["changed_by"] = changed_by;
            }
            let mut hooks: broca_records::record::Hooks = serde_json::from_value(hooks).unwrap();
            hooks.final_value = last.map(|last| serde_json::json!(last));
            let run = drained_hooks(Some(Box::new(hooks)), &input).unwrap();
            (run.original, run.final_value)
        };
        let stored = Some(serde_json::json!(input));
        let by_key_guard = serde_json::json!([["key-guard"]]);
        assert_eq!(started(by_key_guard.clone(), None), (None, None));
        let last = Some(serde_json::json!("noted"));
        assert_eq!(started(by_key_guard, Some("noted")), (stored.clone(), last));
        assert_eq!(started(serde_json::Value::Null, None), (stored, None));
    }

    #[test]
    fn a_joining_send_keeps_its_system_message_apart_from_what_was_changed() {
        let message =
            |role, words: &str| Message::new(role, vec![ContentBlock::Text { text: words.into() }]);
        let mut input = vec![
            message(Role::System, "rules"),
            message(Role::User, "one secret"),
            message(Role::User, "two"),
        ];
        let mut title = Some("Login broken".to_owned());
        let words = SentWords::joining(&mut input, &mut title);
        assert_eq!(words.to_transform().len(), 2);
        let kept = [message(Role::User, "one [x]"), message(Role::User, "two")];
        assert!(words.keep_only(Some(&kept)));
        assert_eq!(title, None);
        assert_eq!(
            input,
            [
                message(Role::System, "rules"),
                kept[0].clone(),
                kept[1].clone()
            ]
        );
        let mut title = Some("A title".to_owned());
        assert!(!SentWords::joining(&mut input, &mut title).keep_only(Some(&kept)));
        assert!(!SentWords::joining(&mut input, &mut title).keep_only(None));
        assert_eq!(title.as_deref(), Some("A title"), "nothing was changed");
    }
}
