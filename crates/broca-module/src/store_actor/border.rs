//! Views and the border: a session that continues a chat holds none of the messages before its
//! first one, and no view of it may cut before the last of them. Whether an id is an older
//! message's is asked of the chat's earlier parts, and only when neither the session nor its head
//! knows the id. So a part that can't be read never holds up a cut at the border or after it.

use broca_core::compaction_v2::{protocol::view::View, views::cut_through};
use broca_session_store::{backend::SessionBackend, session::SessionError};
use cortexkit_role_llm_runner::errors::{SealedHistoryRefusal, SEALED_PART_UNREADABLE};
use futures::future::BoxFuture;

use super::{send_preview::SendPhases, StoreActor};
use crate::chat_border::{message_before, EarlierMessages};
use crate::store_import::ImportRefusal;

/// Why a view's cut was refused before the view was checked against the session's entries.
#[derive(Debug)]
pub(super) enum CutRefusal {
    /// The view has no cut, or one before this message, the last of the earlier parts.
    BeforeBorder(String),
    /// The cut may name an older message, but the part that would tell can't be read.
    Unreadable(SealedHistoryRefusal),
    /// The session's own messages can't be read.
    Storage(String),
}

impl<B: SessionBackend> StoreActor<B> {
    /// Looks up older messages of the sessions' chats through `earlier`. Without it, an id that
    /// may be an older message's is refused as one whose part can't be read now.
    pub fn with_earlier_messages(mut self, earlier: std::sync::Arc<dyn EarlierMessages>) -> Self {
        self.earlier_messages = Some(earlier);
        self
    }

    /// The number of the chat's message `mid` before the session's first. It doesn't borrow the
    /// actor, which can go on serving while a part is read.
    pub(super) fn message_before(
        &self,
        mid: &str,
    ) -> BoxFuture<'static, Result<Option<u64>, SealedHistoryRefusal>> {
        let earlier = self.earlier_messages.clone();
        let parts = self.session.earlier().to_vec();
        let mid = mid.to_owned();
        Box::pin(async move { message_before(earlier.as_deref(), &parts, &mid).await })
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Answers a run whether message `mid` is, or may be, in an earlier part of the chat. The part
    /// is read beside the actor, which goes on serving: only the run waits for the answer.
    pub(super) fn answer_in_earlier_part(
        &self,
        mid: &str,
        reply: tokio::sync::oneshot::Sender<Result<bool, SessionError>>,
    ) {
        let older = self.message_before(mid);
        let key = self.key.clone();
        tokio::spawn(async move {
            let older = older.await;
            if let Err(refusal) = &older {
                super::warn_refusal(
                    &key,
                    None,
                    "look for a view's cut in the chat's earlier parts",
                    refusal,
                );
            }
            let _ = reply.send(Ok(!matches!(older, Ok(None))));
        });
    }

    /// Refuses `view` when the session continues a chat and the view doesn't cut at the border or
    /// after it. A cut through an id that nobody knows passes: the view's own check refuses it by
    /// that id.
    pub(super) async fn check_cut(&mut self, view: &View) -> Result<(), CutRefusal> {
        let Some(border) = self.session.border().map(|border| border.mid.clone()) else {
            return Ok(());
        };
        let Some(through) = cut_through(view) else {
            return Err(CutRefusal::BeforeBorder(border));
        };
        if through == border {
            return Ok(());
        }
        let own = self.session.find_message(through).await;
        if own
            .map_err(|error| CutRefusal::Storage(format!("{error:?}")))?
            .is_some()
        {
            return Ok(());
        }
        let older = self.message_before(through);
        let older = self
            .while_serving_run(older, None, &mut SendPhases::default())
            .await;
        match older.map_err(CutRefusal::Unreadable)? {
            Some(_) => Err(CutRefusal::BeforeBorder(border)),
            None => Ok(()),
        }
    }
}

/// The refusal of an operation whose answer depends on an earlier part that can't be read.
pub(super) fn unreadable(refusal: SealedHistoryRefusal) -> ImportRefusal {
    let message = if refusal.is_retryable() {
        "broca cannot read this chat's older messages right now. Try again."
    } else {
        "broca cannot read this chat's older messages. Retrying won't help."
    };
    ImportRefusal {
        code: SEALED_PART_UNREADABLE,
        message: message.to_owned(),
        detail: refusal.detail,
    }
}
