//! Derive the provider's model-order facts from the open tool batch without recording new state.

use super::*;
use broca_core::tool_plane::ToolOpenGuard;
use cortexkit_role_tool_provider::call::{validate_call_key, CallStep};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

pub(super) struct Positions {
    message_id: Arc<str>,
    indices: HashMap<ToolCallId, u32>,
    siblings: Arc<Mutex<Vec<Sibling>>>,
}

struct Sibling {
    module: Option<String>,
    sent_or_planned: bool,
    done: bool,
}

impl Positions {
    pub(super) async fn read<W: Writer>(
        writer: &W,
        recorded_targets: &HashMap<ToolCallId, Option<String>>,
    ) -> Result<Option<Self>, LoopError> {
        let run = run_state(writer);
        let Some((id, batch)) = run.step_mid.as_deref().zip(run.open_batch.as_ref()) else {
            // Older sessions can lack the assistant's announced id. Do not invent a position.
            return Ok(None);
        };
        let Some(assistant) = writer.conversation().open_tool_turn() else {
            return Ok(None);
        };
        // The batch is planned in message order, including calls omitted from dispatch because
        // the model's output was cut off or a durable result is already recorded.
        if !assistant
            .content
            .iter()
            .filter_map(|block| match block {
                broca_protocol::ContentBlock::ToolCall(call) => Some(&call.tool_call_id),
                _ => None,
            })
            .eq(batch.calls.iter().map(|call| &call.id))
        {
            return Ok(None);
        }
        let message_id: Arc<str> = if validate_call_key(id).is_ok() {
            id.into()
        } else {
            format!("sha256:{:x}", Sha256::digest(id.as_bytes())).into()
        };
        let mut siblings = Vec::with_capacity(batch.calls.len());
        let mut indices = HashMap::new();
        let mut seen = HashSet::new();
        for (index, call) in batch.calls.iter().enumerate() {
            let first = seen.insert(&call.id);
            let sent_or_planned = first
                && call.intent
                && call.terminal != Some(CallOutcome::NotDispatched)
                && !writer.tool_proved_unsent(&batch.batch_id, &call.id)
                && !matches!(recorded_targets.get(&call.id), Some(None));
            let module = if sent_or_planned {
                if let Some(key) = &call.key {
                    writer
                        .tool_intent(key)
                        .await?
                        .and_then(|intent| intent.module_id)
                } else {
                    None
                }
            } else {
                None
            };
            if first {
                let Ok(index) = u32::try_from(index) else {
                    return Ok(None);
                };
                indices.insert(call.id.clone(), index);
            }
            siblings.push(Sibling {
                module,
                sent_or_planned,
                done: call.terminal.is_some(),
            });
        }
        Ok(Some(Self {
            message_id,
            indices,
            siblings: Arc::new(Mutex::new(siblings)),
        }))
    }

    pub(super) fn guard(&self, id: &ToolCallId, base: &ToolOpenGuard) -> ToolOpenGuard {
        let Some(&index) = self.indices.get(id) else {
            return base.clone();
        };
        let message_id = self.message_id.clone();
        let siblings = self.siblings.clone();
        base.clone().with_call_step(move || {
            let siblings = siblings.lock().unwrap();
            let module = siblings[index as usize].module.as_deref();
            let mut earlier = Vec::new();
            let mut done = Vec::new();
            for (position, sibling) in (0..index).zip(&siblings[..index as usize]) {
                if sibling.sent_or_planned
                    && module
                        .zip(sibling.module.as_deref())
                        .is_some_and(|(a, b)| broca_protocol::same_module(a, b))
                {
                    earlier.push(position);
                    if sibling.done {
                        done.push(position);
                    }
                }
            }
            CallStep::new(message_id.as_ref(), index, earlier, done)
        })
    }

    /// Called only after the outcome append has synced, including when a held call closes.
    pub(super) fn terminal<W: Writer>(
        &self,
        writer: &W,
        batch: &str,
        id: &ToolCallId,
        outcome: CallOutcome,
    ) {
        if let Some(&index) = self.indices.get(id) {
            let mut siblings = self.siblings.lock().unwrap();
            let sibling = &mut siblings[index as usize];
            sibling.done = true;
            // An intent followed by a Completed outcome can also be a local refusal. If the
            // records don't prove it was unsent, keep it in both lists so no provider waits on it.
            if outcome == CallOutcome::NotDispatched || writer.tool_proved_unsent(batch, id) {
                sibling.sent_or_planned = false;
            }
        }
    }
}
