//! A send whose message is in the chat already, because it reached the session that the chat ran
//! in before. Its sender didn't hear back and repeats it here. Only this session's own records
//! say what was sent to it, so without a look at the messages that came with the chat the same
//! words would run twice.
//!
//! The message is known by the id its app gave it and by the module that sent it. A session of a
//! chat that never moved has neither such messages nor earlier parts, and asks nothing.

use std::collections::HashMap;
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::{BindPrincipal, Delivery, RunFinishReason, RunId, SubmissionRequest};
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::imported_display::joined_sends;
use broca_session_store::record::EntryFacts;
use broca_session_store::session::{SessionError, StoredEntry};
use cortexkit_role_llm_runner::send::{delivered_as, Delivered};

use super::{warn_refusal, StoreActor};
use crate::actor::{SendKey, SendOutcome};
use crate::store_open::PART_STORE;

/// The messages that came with the chat and have an app's id: for each id, their numbers here.
/// Kept from the first send that needs them, for one history version: an undo takes messages away.
#[derive(Debug, Clone)]
pub(super) struct CameWithChat {
    history_version: u64,
    by_app_id: Arc<HashMap<String, Vec<u64>>>,
}

/// A message found for a send.
struct Found {
    mid: String,
    run_id: String,
    ended: RunFinishReason,
    /// Whether it says what the send does.
    same_text: bool,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The answer to a send whose message came with the chat, or is in an earlier session of the
    /// chat here. `None` for every other send, which goes on as if nothing had been asked.
    pub(super) async fn sent_before(
        &mut self,
        request: &SubmissionRequest,
        delivery: Delivery,
        key: &SendKey,
    ) -> Option<SendOutcome> {
        let app_id = request.client_message_id.as_deref()?;
        self.session.session_start()?;
        let Some(BindPrincipal::Reserved { module_id: sender }) = &request.principal else {
            return None;
        };
        let found = match self.came_with_chat(app_id, sender, request).await {
            Ok(None) => match key.send_id() {
                Some(send_id) => {
                    self.in_earlier_session(send_id, app_id, sender, request)
                        .await
                }
                None => None,
            },
            Ok(found) => found,
            Err(error) => {
                warn_refusal(
                    &self.key,
                    None,
                    "look for the message of a repeated send",
                    error,
                );
                return Some(SendOutcome::Transient(
                    "broca could not read the messages that came with this chat. Try again.".into(),
                ));
            }
        }?;
        let run_id = RunId(found.run_id);
        // Only somebody who may send to the session learns what is in it.
        if let Err(refused) = self
            .send_scope(&run_id, request, delivery, false, false)
            .await
        {
            return Some(refused);
        }
        if !found.same_text {
            return Some(SendOutcome::SendIdReuse {
                differing: "client_message_id",
            });
        }
        Some(SendOutcome::Finished {
            run_id,
            reason: found.ended,
            delivered: Some(Delivered::new(delivered_as::STEP).with_ref(found.mid)),
        })
    }

    async fn came_with_chat(
        &mut self,
        app_id: &str,
        sender: &str,
        request: &SubmissionRequest,
    ) -> Result<Option<Found>, SessionError> {
        let history_version = self.session.operations.history_version;
        let kept = self.came_with_chat.as_ref();
        let kept = kept.filter(|kept| kept.history_version == history_version);
        let by_app_id = match kept {
            Some(kept) => Arc::clone(&kept.by_app_id),
            None => {
                let by_app_id = Arc::new(self.messages_that_came().await?);
                self.came_with_chat = Some(CameWithChat {
                    history_version,
                    by_app_id: Arc::clone(&by_app_id),
                });
                by_app_id
            }
        };
        let ordinals = by_app_id.get(app_id).cloned().unwrap_or_default();
        for ordinal in ordinals {
            let entries = self.session.entries(ordinal, SPLIT_LOOKAHEAD).await?;
            let Some((entry, after)) = entries.split_first() else {
                continue;
            };
            let Some((facts, said)) = sent_in(entry, app_id, sender) else {
                continue;
            };
            let split = matches!(said, Said::Message(_))
                && after.first().is_some_and(|next| continues(entry, next));
            let run_id = self
                .session
                .import_receipt()
                .await?
                .map(|receipt| receipt.import_id);
            return Ok(Some(Found {
                mid: facts.mid.clone(),
                run_id: crate::store_import::seed_run_id(&run_id.unwrap_or_default()),
                ended: RunFinishReason::Completed,
                same_text: split || said.by(request),
            }));
        }
        Ok(None)
    }

    /// Reads the messages that the import wrote.
    async fn messages_that_came(&self) -> Result<HashMap<String, Vec<u64>>, SessionError> {
        let mut by_app_id = HashMap::<String, Vec<u64>>::new();
        let count = match self.session.import_receipt().await? {
            Some(receipt) => usize::try_from(receipt.imported_messages).unwrap_or(usize::MAX),
            None => 0,
        };
        let first = self.session.first_ordinal();
        for entry in self.session.entries(first, count).await? {
            // After an undo a run's own messages can have these numbers.
            let facts = entry.state.facts.as_ref();
            let facts = facts.filter(|facts| facts.run_id.is_none() && !facts.native);
            let Some(facts) = facts else {
                continue;
            };
            let joined = joined_sends(facts).into_iter();
            let joined = joined.filter_map(|send| send.client_message_id);
            for app_id in facts.client_message_id.clone().into_iter().chain(joined) {
                let ordinals = by_app_id.entry(app_id).or_default();
                if ordinals.last() != Some(&entry.ordinal) {
                    ordinals.push(entry.ordinal);
                }
            }
        }
        Ok(by_app_id)
    }

    /// Looks the send up in the sessions of this module that the chat ran in before, by their
    /// index of send ids. A part of another module has none, and nobody reads it through for this.
    async fn in_earlier_session(
        &self,
        send_id: &str,
        app_id: &str,
        sender: &str,
        request: &SubmissionRequest,
    ) -> Option<Found> {
        let own: Vec<EarlierPart> = self
            .session
            .head()
            .earlier()
            .iter()
            .rev()
            .filter(|part| part.store == PART_STORE)
            .cloned()
            .collect();
        if own.is_empty() {
            return None;
        }
        let stores = self.registry.as_ref()?.store_runtime()?;
        for part in own {
            let sent = match crate::chat_parts::opened(&stores, &part).await {
                Ok(open) => open.part.sent_message(send_id, app_id).await,
                Err(error) => Err(error),
            };
            let sent = match sent {
                Ok(sent) => sent,
                Err(error) => {
                    // A chat goes on whether or not its sealed messages can be read.
                    tracing::warn!(session = ?self.key, reason = error.reason(),
                        "an earlier part of the chat can't be asked for a repeated send");
                    continue;
                }
            };
            let Some(sent) = sent else {
                continue;
            };
            let Some((facts, said)) = sent_in(&sent.entry, app_id, sender) else {
                continue;
            };
            return Some(Found {
                mid: facts.mid.clone(),
                run_id: facts.run_id.as_deref().unwrap_or_default().to_owned(),
                ended: sent.ended.unwrap_or(RunFinishReason::Completed),
                same_text: said.by(request),
            });
        }
        None
    }
}

/// The message and the one after it.
const SPLIT_LOOKAHEAD: usize = 2;

/// Where a message says what a send said.
enum Said<'a> {
    /// In all its texts.
    Message(&'a Message),
    /// In a range of one of them: a host wrote several sends into the message.
    Words(&'a str),
}

/// The send with the id `app_id` from `sender` in `entry`, with the facts of the message. A message
/// that holds several sends lists them all, and its own ids are only those of one.
fn sent_in<'a>(
    entry: &'a StoredEntry,
    app_id: &str,
    sender: &str,
) -> Option<(&'a EntryFacts, Said<'a>)> {
    let facts = entry.state.facts.as_deref()?;
    let is_it = |from: &str, id: Option<&str>| from == sender && id == Some(app_id);
    let mut joined = joined_sends(facts).into_iter();
    let joined = joined.find(|send| is_it(&send.sender, send.client_message_id.as_deref()));
    if let Some(words) = joined.and_then(|send| send.words_in(&entry.message)) {
        return Some((facts, Said::Words(words)));
    }
    let own = facts.sender.as_deref()?;
    is_it(own, facts.client_message_id.as_deref()).then_some((facts, Said::Message(&entry.message)))
}

/// Whether `next` holds a further text of the message `entry`. A runner whose harness stores one
/// text for each message of a person writes every further one as a message right after the first,
/// which has the same facts but no ids.
fn continues(entry: &StoredEntry, next: &StoredEntry) -> bool {
    let (Some(facts), Some(more)) = (&entry.state.facts, &next.state.facts) else {
        return false;
    };
    next.message.role == Role::User
        && more.run_id.is_none()
        && more.client_message_id.is_none()
        && more.send_id.is_none()
        && more.sender.is_some()
        && (&more.sender, more.created_at_ms, &more.delivery_mode)
            == (&facts.sender, facts.created_at_ms, &facts.delivery_mode)
}

impl Said<'_> {
    /// Whether `request` says the same. Files are no part of it: each upload of the same file has
    /// another id. A send whose text is made only when it is delivered can't be compared.
    fn by(&self, request: &SubmissionRequest) -> bool {
        fn texts(message: &Message) -> impl Iterator<Item = &str> {
            message.content.iter().filter_map(|block| match block {
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    Some(&**text)
                }
                _ => None,
            })
        }
        let mut sent = request.input.iter().flat_map(texts).peekable();
        if sent.peek().is_none() {
            return true;
        }
        match self {
            Self::Message(message) => texts(message).eq(sent),
            Self::Words(words) => holds_only(words, sent),
        }
    }
}

/// Whether `words` are `texts` in their order. Between two of them stands what the host joined them
/// with, which is white space or nothing.
fn holds_only<'a>(words: &str, texts: impl Iterator<Item = &'a str>) -> bool {
    let mut rest = Some(words);
    for (nth, text) in texts.enumerate() {
        rest = rest.and_then(|rest| {
            let joined = (nth > 0).then(|| rest.trim_start());
            let exact = rest.strip_prefix(text);
            exact.or_else(|| joined?.strip_prefix(text))
        });
    }
    rest == Some("")
}
