//! A long chat as the store holds one: many short runs whose history was sealed as the chat grew,
//! so its open log and window stay the size of one compaction window whatever the chat's length.
//! The cost measurements read it at several lengths to tell work that follows the window from
//! work that follows the whole chat.

use std::collections::HashMap;

use broca_protocol::content::EncryptedReasoningFormat;
use broca_protocol::InputTransformation;
use serde_json::json;

use super::*;
use crate::session::Carry;

/// The shape of a long chat.
#[derive(Debug, Clone)]
pub struct Long {
    /// Messages to write, about: the chat is whole runs.
    pub messages: usize,
    /// Messages of one run, about.
    pub run_messages: usize,
    /// Messages a seal leaves in the window, about. The next seal comes when the window has
    /// grown to twice as many.
    pub window: usize,
    /// Whether a seal may fall inside a run, as a cut applied between a run's steps does. The
    /// sealed part of that run then keeps its reasoning, which a seal prunes from ended runs.
    pub seal_in_run: bool,
    /// The sizes of each message's content. `messages` and `runs` are not read.
    pub shape: Shape,
}

impl Long {
    /// A chat of `messages` messages in runs of forty, sealed down to a window of a thousand,
    /// with messages of about a kilobyte: small enough to write half a million of them in a
    /// test, with as many records for each message as a real step writes.
    pub fn new(messages: usize) -> Self {
        Self {
            messages,
            run_messages: 40,
            window: 1_000,
            seal_in_run: false,
            shape: Shape {
                tool_result_bytes: 1_200,
                assistant_text_bytes: 300,
                input_text_bytes: 400,
                ..Shape::production(messages)
            },
        }
    }
}

/// Appends a chat of the shape `long` to `session`, after whatever it holds, and syncs it.
/// `change` may add to or replace the records of each batch before it is written, but must keep
/// the messages it places: a test adds what its own measurement reads, such as a provider's
/// report on an attempt.
///
/// Every message carries the id the run loop would mint for it, so a lookup by id finds it.
pub async fn write_long<B: SessionBackend>(
    session: &mut Session<B>,
    long: &Long,
    mut change: impl FnMut(&mut Vec<Record>),
) -> Result<Written, SessionError> {
    let mut writer = Writer {
        text: Text::new(0x5eed),
        ordinal: session.conversation.placed,
        written: Written::default(),
        shape: long.shape.clone(),
    };
    if session.conversation.render_key.is_none() {
        // The setup its first run would record. Runs of one setup, as a chat's runs mostly are:
        // a seal keeps the settings of a run only where they differ from the run before it.
        let setup = Record::SetupStub(crate::record::SetupStub {
            parts: Vec::new(),
            model: model(),
            tool_names: Vec::new(),
            render_key: Some(Digest([1; 32])),
        });
        session.append(&[setup], false).await?;
    }
    let mut run = 0;
    while writer.written.messages < long.messages {
        let mut minted = HashMap::new();
        for mut batch in writer.run(run, long.run_messages.max(4)) {
            change(&mut batch);
            mint_ids(session, &mut batch, &mut minted);
            writer.written.records += batch.len();
            session.append(&batch, false).await?;
            if long.seal_in_run {
                seal_down(session, long.window, writer.now()).await?;
            }
        }
        run += 1;
        seal_down(session, long.window, writer.now()).await?;
    }
    session.sync().await?;
    Ok(writer.written)
}

/// Seals the history of a window grown to twice `window` messages, so that about `window` stay.
async fn seal_down<B: SessionBackend>(
    session: &mut Session<B>,
    window: usize,
    now_ms: u64,
) -> Result<(), SessionError> {
    let conversation = &session.conversation;
    let (window, placed) = (window as u64, conversation.placed);
    if placed + 1 - conversation.window_start() < 2 * window
        || conversation.open_tool_turn().is_some()
    {
        return Ok(());
    }
    session
        .seal_at_entry(placed - window, &Carry::default(), now_ms)
        .await
        .map(drop)
}

/// The reasoning item the assistant message at step `step` of run `run_id` carries.
pub fn reasoning_id(run_id: &str, step: u64) -> String {
    format!("rs_{run_id}_{step}")
}

/// Gives each assistant message a Responses reasoning item, and every tenth step's attempt a
/// report that the provider removed the item of the step before it, as a chat on the Responses
/// API that keeps losing some of its reasoning records it.
pub fn with_reasoning(batch: &mut Vec<Record>) {
    for record in batch {
        match record {
            Record::Assistant(assistant) => {
                let id = reasoning_id(&assistant.run_id, assistant.step_id);
                let item = json!({
                    "type": "reasoning",
                    "summary": [],
                    "encrypted_content": format!("{}:{id}", "gAAAA".repeat(120)),
                    "id": id,
                });
                std::sync::Arc::make_mut(&mut assistant.message)
                    .content
                    .insert(
                        0,
                        ContentBlock::RedactedReasoning {
                            data: item.to_string().into(),
                            provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
                        },
                    );
            }
            Record::Attempt(attempt) => {
                let removed = (attempt.step_id % 10 == 0)
                    .then(|| InputTransformation {
                        kind: Some("reasoning".into()),
                        path: None,
                        id: Some(reasoning_id(&attempt.run_id, attempt.step_id - 1)),
                        action: Some("removed".into()),
                        reason: Some("prefix_mismatch".into()),
                    })
                    .into_iter()
                    .collect::<Vec<_>>();
                attempt.telemetry = Some(
                    json!({"content_type": "text/event-stream", "input_transformations": removed})
                        .into(),
                );
            }
            _ => {}
        }
    }
}

/// Gives each message of `batch` the id the run loop mints for it: from the seq of the step's or
/// batch's start that announces it, or, for a message nothing announced, of its own facts.
/// `minted` holds the ids announced so far in the run.
fn mint_ids<B: SessionBackend>(
    session: &Session<B>,
    batch: &mut [Record],
    minted: &mut HashMap<String, String>,
) {
    for (offset, record) in batch.iter_mut().enumerate() {
        let id = session.message_id(offset as u64);
        match record {
            Record::StepStart(StepStart { mid: Some(mid), .. })
            | Record::BatchStart(BatchStart { mid: Some(mid), .. }) => {
                minted.insert(std::mem::replace(mid, id.clone()), id);
            }
            Record::EntryFacts(facts) => {
                let facts = std::sync::Arc::make_mut(facts);
                facts.mid = minted.remove(&facts.mid).unwrap_or(id);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{MemoryBackend, SessionAddr};
    use crate::head::SessionTriple;
    use crate::keys::DeploymentKey;

    /// A long chat keeps a bounded window whatever its length, and every message in it, sealed or
    /// not, is found by its id.
    #[test]
    fn a_long_chat_is_sealed_as_it_grows_and_its_ids_resolve() {
        futures::executor::block_on(async {
            let backend = MemoryBackend::default();
            let mut session = Session::create(
                &backend,
                SessionAddr("5e55105e55105e55".into()),
                SessionTriple {
                    project_root: "/synthetic".into(),
                    harness: "long".into(),
                    session: "s1".into(),
                },
                &DeploymentKey::new(1, &[7; 32]),
                false,
            )
            .await
            .unwrap();
            let long = Long {
                window: 100,
                ..Long::new(600)
            };
            let written = write_long(&mut session, &long, |_| {}).await.unwrap();
            let placed = session.conversation.placed;
            assert_eq!(placed, written.messages as u64);
            assert!(placed >= 600, "{placed}");
            let start = session.conversation.window_start();
            assert!(placed - start <= 2 * 100, "window {start}..={placed}");
            assert!(start > 100, "history was sealed");
            for ordinal in [1, 2, 3, start - 1, start, placed] {
                let entry = session.entries(ordinal, 1).await.unwrap().remove(0);
                let mid = entry.state.facts.as_ref().unwrap().mid.clone();
                assert_eq!(session.find_message(&mid).await.unwrap(), Some(ordinal));
            }
        });
    }
}
