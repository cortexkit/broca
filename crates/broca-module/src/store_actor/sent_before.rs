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
use broca_session_store::idindex::IdKind;
use broca_session_store::imported_display::joined_sends;
use broca_session_store::record::{EntryFacts, Record};
use broca_session_store::session::{PartError, SealedPart, SessionError, StoredEntry};
use cortexkit_role_llm_runner::send::{delivered_as, Delivered};

use super::{warn_refusal, StoreActor};
use crate::actor::SendOutcome;
use crate::chat_parts::opened::OpenPart;
use crate::store_open::PART_STORE;

/// The messages that came with the chat and have an app's id: for each id, their numbers here.
/// Kept from the first send that needs them. They stay: an undo only goes back to a message that
/// was sent to this session.
pub(super) type CameWithChat = Arc<HashMap<String, Vec<u64>>>;

/// How far from the import, on either side, a send and its message can lie. A message is only sent
/// again from an app's list of unanswered sends, and after that long nobody waits for the answer.
const REPEATED_WITHIN_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// How many messages of the earlier session are looked at, from its newest one back.
const LOOKED_AT: u64 = 4_096;

/// How many messages' facts are read at a time.
const FACTS_READ: u64 = 256;

/// The sends that reached the chat in its last earlier session here. Read by the first send that
/// asks, and kept: a sealed part never changes.
#[derive(Debug)]
pub(super) struct SentToEarlier {
    /// From then on no send is looked for any more.
    until_ms: u64,
    /// By the app's id, newest first.
    pub(super) by_app_id: HashMap<String, Vec<EarlierSend>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EarlierSend {
    pub(super) ordinal: u64,
    mid: String,
    sender: String,
    run_id: String,
}

/// Why the messages of the chat can't be read now. The same send may be answered later.
#[derive(Debug)]
#[expect(dead_code, reason = "the log says which one")]
enum Unread {
    /// Those of this session.
    Here(SessionError),
    /// Those of an earlier one.
    Earlier(PartError),
}

impl From<SessionError> for Unread {
    fn from(error: SessionError) -> Self {
        Self::Here(error)
    }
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
    ) -> Option<SendOutcome> {
        let app_id = request.client_message_id.as_deref()?;
        self.session.session_start()?;
        let Some(BindPrincipal::Reserved { module_id: sender }) = &request.principal else {
            return None;
        };
        let found = match self.came_with_chat(app_id, sender, request).await {
            Ok(None) => self.in_earlier_session(app_id, sender, request).await,
            found => found.map_err(Unread::from),
        };
        let found = match found {
            Ok(found) => found?,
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
        };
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
        let by_app_id = match &self.came_with_chat {
            Some(kept) => Arc::clone(kept),
            None => {
                let by_app_id = Arc::new(self.messages_that_came().await?);
                self.came_with_chat.insert(by_app_id).clone()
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
                same_text: split || !facts.changed_by.is_empty() || said.by(request),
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
            let facts = entry.state.facts.as_ref();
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

    /// Looks for the message in the last session of this module that the chat ran in before. Its
    /// app sends it again under another send id, so only the id that the app gave the message finds
    /// it, and no index has that one.
    async fn in_earlier_session(
        &mut self,
        app_id: &str,
        sender: &str,
        request: &SubmissionRequest,
    ) -> Result<Option<Found>, Unread> {
        let Some(part) = last_own(self.session.head().earlier()).cloned() else {
            return Ok(None);
        };
        let Some(sent) = self.sent_to_earlier(&part).await? else {
            return Ok(None);
        };
        if (self.now_ms)() >= sent.until_ms {
            return Ok(None);
        }
        let mut sends = sent.by_app_id.get(app_id).into_iter().flatten();
        let Some(send) = sends.find(|send| send.sender == sender) else {
            return Ok(None);
        };
        let found = self.message_of(&part, send, request).await;
        found.or_else(|error| self.passed_over(error))
    }

    /// The sends in the sealed messages `part`. `None` when nobody can read them any more.
    async fn sent_to_earlier(
        &mut self,
        part: &EarlierPart,
    ) -> Result<Option<Arc<SentToEarlier>>, Unread> {
        if let Some(kept) = &self.sent_to_earlier {
            return Ok(Some(Arc::clone(kept)));
        }
        let Some(receipt) = self.session.import_receipt().await? else {
            return Ok(None);
        };
        let run_id = crate::store_import::seed_run_id(&receipt.import_id);
        let start = self.session.find_run_start(&run_id).await?;
        let Some(imported_at) = start.and_then(|start| start.ts_ms) else {
            return Ok(None);
        };
        let until_ms = imported_at.saturating_add(REPEATED_WITHIN_MS);
        let by_app_id = if (self.now_ms)() >= until_ms {
            HashMap::new()
        } else {
            let since_ms = imported_at.saturating_sub(REPEATED_WITHIN_MS);
            let sends = async { sends_in(&self.open_part(part).await?.part, since_ms).await };
            match sends.await {
                Ok(sends) => sends,
                Err(error) => return self.passed_over(error),
            }
        };
        let sent = Arc::new(SentToEarlier {
            until_ms,
            by_app_id,
        });
        self.sent_to_earlier = Some(Arc::clone(&sent));
        Ok(Some(sent))
    }

    async fn message_of(
        &self,
        part: &EarlierPart,
        send: &EarlierSend,
        request: &SubmissionRequest,
    ) -> Result<Option<Found>, PartError> {
        let open = self.open_part(part).await?;
        let Some(entry) = open.part.entry(send.ordinal).await? else {
            return Ok(None);
        };
        let of_run = open.part.records_by_id(IdKind::RunId, &send.run_id).await?;
        let ended = of_run.into_iter().find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end.reason),
            _ => None,
        });
        Ok(Some(Found {
            mid: send.mid.clone(),
            run_id: send.run_id.clone(),
            ended: ended.unwrap_or(RunFinishReason::Completed),
            same_text: changed(&entry) || Said::Message(&entry.message).by(request),
        }))
    }

    async fn open_part(&self, part: &EarlierPart) -> Result<Arc<OpenPart>, PartError> {
        let registry = self.registry.as_ref();
        let stores = registry.and_then(|registry| registry.store_runtime());
        let stores = stores.ok_or(PartError::Io)?;
        crate::chat_parts::opened(&stores, part).await
    }

    /// A chat goes on when its sealed messages are lost, so the send counts as new then. When they
    /// can only not be read now, the send waits: counted as new, it might run a second time.
    fn passed_over<T>(&self, error: PartError) -> Result<Option<T>, Unread> {
        let passes = match error {
            // Without a key that is still being read, nothing says that this one ever comes, and
            // the chat would take no message for a week.
            PartError::KeyUnavailable => {
                let registry = self.registry.as_ref();
                let stores = registry.and_then(|registry| registry.store_runtime());
                stores.is_some_and(|stores| stores.deployment().has_pending_keys())
            }
            error => error.retryable(),
        };
        if passes {
            return Err(Unread::Earlier(error));
        }
        tracing::warn!(session = ?self.key, reason = error.reason(),
            "an earlier part of the chat can't be asked for a repeated send");
        Ok(None)
    }
}

/// The part that the last session of this module left, if the chat ran here before. What another
/// module wrote, this one didn't record, and nobody reads it through for a send.
fn last_own(earlier: &[EarlierPart]) -> Option<&EarlierPart> {
    earlier.iter().rev().find(|part| part.store == PART_STORE)
}

/// The sends whose messages `part` holds, by the app's id, newest first: of its newest
/// [`LOOKED_AT`] messages those that weren't written before `since_ms`. A message that came into
/// that session with an import was sent to another one, and none of its runs has it.
///
/// So each message here is one send, whose words are all its texts. Only an import writes a message
/// that lists several, and the store refuses such a list on a message of a run.
pub(super) async fn sends_in<B: SessionBackend>(
    part: &SealedPart<B>,
    since_ms: u64,
) -> Result<HashMap<String, Vec<EarlierSend>>, PartError> {
    let reference = part.reference();
    let mut last = reference.through.ordinal;
    let oldest = reference.first.max((last + 1).saturating_sub(LOOKED_AT));
    let recent = |facts: &&Arc<EntryFacts>| facts.written_at_ms.is_none_or(|at| at >= since_ms);
    let mut sends = HashMap::<String, Vec<EarlierSend>>::new();
    while last >= oldest {
        let count = (last + 1 - oldest).min(FACTS_READ);
        let read = part.facts_back(last, count as usize).await?;
        for facts in read.iter().rev().filter(recent) {
            let ids = (&facts.client_message_id, &facts.sender, &facts.run_id);
            if let (Some(app_id), Some(sender), Some(run_id)) = ids {
                sends.entry(app_id.clone()).or_default().push(EarlierSend {
                    ordinal: facts.ordinal,
                    mid: facts.mid.clone(),
                    sender: sender.to_string(),
                    run_id: run_id.to_string(),
                });
            }
        }
        // Messages are written in order, so those before a page of old ones are old too.
        if !read.iter().any(|facts| recent(&facts)) {
            break;
        }
        last -= count;
        // Files are read without ever waiting, and other tasks share this thread.
        tokio::task::yield_now().await;
    }
    Ok(sends)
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

/// Whether a module changed the message before it was stored. Its words then can't be compared with
/// those that its sender repeats.
fn changed(entry: &StoredEntry) -> bool {
    let facts = entry.state.facts.as_ref();
    facts.is_some_and(|facts| !facts.changed_by.is_empty())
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

#[cfg(test)]
mod tests {
    use broca_session_store::session::{PartRef, PartThrough};

    use super::*;

    #[test]
    fn only_the_last_part_of_this_module_is_asked() {
        let part = |store: &str, first: u64| EarlierPart {
            store: store.into(),
            part: PartRef {
                locator: "l".into(),
                incarnation: "i".into(),
                position: "p".into(),
                first,
                tag_before: 0,
                through: PartThrough {
                    ordinal: first,
                    mid: "m".into(),
                    tag_checkpoint: 0,
                },
            },
        };
        let other = "another-store";
        let mixed = [
            part(PART_STORE, 1),
            part(other, 2),
            part(PART_STORE, 3),
            part(other, 4),
        ];
        assert_eq!(last_own(&mixed), Some(&mixed[2]));
        assert_eq!(last_own(&mixed[1..2]), None);
        assert_eq!(last_own(&[]), None);
    }
}
