//! Status exposes only calls the operational fold still waits for, in held-record order.

use broca_protocol::content::ContentBlock;
use broca_protocol::ToolCallId;
use broca_session_store::fold::operations::{CallState, Run};
use broca_session_store::record::Record;
use cortexkit_role_llm_runner::run::HeldCall;

/// What the run's records say about its provider-held calls, gathered record by record. The fold
/// keeps the held metadata but not the tools' display names; the assistant and intent records
/// supply those, so no other copy of them is stored.
#[derive(Clone, Default)]
pub(super) struct Calls {
    /// The names of the calls of the run's latest assistant message.
    named: Vec<(ToolCallId, String)>,
    /// The names intents recorded since that message, each with its batch.
    intended: Vec<(String, ToolCallId, String)>,
    /// The calls the run's providers held since its latest batch started, each with its batch, in
    /// held order. Only an open batch's calls are waited for, and that is the latest one.
    held: Vec<(String, ToolCallId)>,
}

impl Calls {
    pub(super) fn record(&mut self, record: &Record) {
        match record {
            Record::Assistant(assistant) => {
                self.intended.clear();
                self.named = assistant
                    .message
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        ContentBlock::ToolCall(call) => {
                            Some((call.tool_call_id.clone(), call.tool_name.clone()))
                        }
                        _ => None,
                    })
                    .collect();
            }
            Record::ToolIntent(intent) => {
                if let Some(name) = &intent.tool_name {
                    self.intended.push((
                        intent.batch_id.clone(),
                        intent.tool_call_id.clone(),
                        name.clone(),
                    ));
                }
            }
            Record::BatchStart(_) => self.held.clear(),
            Record::ToolHeld(held) => {
                self.held
                    .push((held.batch_id.clone(), held.tool_call_id.clone()));
            }
            _ => {}
        }
    }

    /// The calls `run`, the session's latest, still waits for in its open batch.
    pub(super) fn waiting(self, run: Option<&Run>) -> Vec<HeldCall> {
        let Some(batch) = run.and_then(|run| run.open_batch.as_ref()) else {
            return Vec::new();
        };
        let mut names: std::collections::HashMap<_, _> = self.named.into_iter().collect();
        for (batch_id, call, name) in self.intended {
            if batch_id == batch.batch_id {
                names.entry(call).or_insert(name);
            }
        }
        let mut order = Vec::new();
        for (batch_id, call) in self.held {
            if batch_id == batch.batch_id && !order.contains(&call) {
                order.push(call);
            }
        }
        order
            .into_iter()
            .filter_map(|id| {
                let position =
                    (0..batch.calls.len()).find(|position| batch.id(*position) == &id)?;
                if batch.state(position) != CallState::ProviderHeld {
                    return None;
                }
                let held = batch.held_reply(position)?;
                Some(HeldCall::new(
                    held.call_key.clone(),
                    names.remove(&id).unwrap_or_default(),
                    held.module.clone(),
                    held.reason.clone(),
                    held.held_at_ms,
                ))
            })
            .collect()
    }

    /// What the gathered calls hold on the heap.
    pub(super) fn heap_bytes(&self) -> usize {
        let named = self
            .named
            .iter()
            .map(|(call, name)| call.0.len() + name.len());
        let intended = self
            .intended
            .iter()
            .map(|(batch, call, name)| batch.len() + call.0.len() + name.len());
        let held = self
            .held
            .iter()
            .map(|(batch, call)| batch.len() + call.0.len());
        named.chain(intended).chain(held).sum::<usize>()
            + self.named.capacity() * std::mem::size_of::<(ToolCallId, String)>()
            + self.intended.capacity() * std::mem::size_of::<(String, ToolCallId, String)>()
            + self.held.capacity() * std::mem::size_of::<(String, ToolCallId)>()
    }
}
