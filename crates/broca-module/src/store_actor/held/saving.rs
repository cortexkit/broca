use super::*;
use crate::held_slots::HeldSlots;
use broca_core::tool_media::MediaCapture;
use broca_core::tool_plane::BatchCtx;
use broca_core::UncutResult;
use broca_protocol::{BatchId, ToolResult};
use broca_session_loop::PendingMedia;
use broca_session_store::record::{HarnessHeldResult, HookedHeldResult};

pub(in crate::store_actor) struct ParkedOffer {
    pub(in crate::store_actor) slots: Arc<HeldSlots>,
    pub(in crate::store_actor) registration: LateResultRegistration,
    pub(in crate::store_actor) tool_call_id: ToolCallId,
    pub(in crate::store_actor) event_id: String,
    pub(in crate::store_actor) run_id: String,
    pub(in crate::store_actor) batch_id: String,
    pub(in crate::store_actor) module: String,
}

pub(in crate::store_actor) struct ParkedAnswer {
    result: ToolResult,
    hooked: Option<HookedHeldResult>,
    has_files: bool,
    media: Option<Arc<PendingMedia>>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) async fn settle_parked_offer(
        &mut self,
        offer: &ParkedOffer,
        mut result: UncutResult,
        mailbox: Option<&mut Commands>,
    ) -> Result<ParkedAnswer, String> {
        let has_files = result.has_files();
        let sleeping = self.session_hold_on();
        let (hooks, media, replaced) = if sleeping {
            let capture = Arc::new(PendingMedia::default());
            let start = Writer::run_start(&self.session, &offer.run_id)
                .await
                .map_err(|error| format!("the held run's start: {error:?}"))?
                .ok_or("the chat has no start for the held run")?;
            let scope = start
                .scope
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| format!("the held run's scope: {error}"))?;
            let batch = BatchCtx {
                batch_id: BatchId(offer.batch_id.clone()),
                bind: self.key.clone(),
                run_id: RunId(offer.run_id.clone()),
                scope,
                media_capture: Some(capture.clone()),
            };
            result = match result.capture_files(&batch).await.outcome_unknown() {
                Ok(result) => {
                    return Ok(ParkedAnswer {
                        result,
                        hooked: None,
                        has_files,
                        media: None,
                    });
                }
                Err(result) => result,
            };
            let replaced = result
                .enforce_provenance(&capture.captured_for(&batch.batch_id, &offer.tool_call_id));
            (
                self.late_hooks_for(&offer.registration.call_key, Some(&batch))
                    .await?,
                Some(capture),
                replaced,
            )
        } else {
            (
                self.late_hooks(&offer.registration.call_key).await?,
                None,
                false,
            )
        };
        // A runner-authored result may need no hook but still has to replay in its settled form.
        // An unknown outcome cannot replay as a completed answer.
        let hooked = !result.is_outcome_unknown()
            && (hooks.subscribed() || (sleeping && (has_files || replaced)));
        let unanswered = !result.answered_by_provider();
        let work = async move {
            if sleeping {
                hooks.settle_checked(result).await
            } else {
                hooks.settle(result).await
            }
        };
        let settled = self
            .while_serving_run(work, mailbox, &mut Default::default())
            .await?;
        Ok(ParkedAnswer {
            result: settled.result,
            hooked: hooked.then(|| HookedHeldResult {
                reason: settled.reason,
                hooks: settled.hooks.map(|hooks| {
                    serde_json::to_value(hooks)
                        .expect("hook metadata serializes")
                        .into()
                }),
                unanswered: unanswered.then_some(true),
            }),
            has_files,
            media,
        })
    }

    /// Recheck the parked call and the gates after the hooks, before writing any captured media.
    /// A stop can close the call while the hooks answer. The provider keeps the unacknowledged
    /// result on its late-results feed.
    pub(in crate::store_actor) async fn save_parked_answer(
        &mut self,
        offer: ParkedOffer,
        answer: ParkedAnswer,
    ) -> Result<HeldIntakeDecision, String> {
        let kept = self.freeze_keeps_run();
        if offer.registration.bind != self.key
            || self.session.poisoned()
            || self.run.is_some()
            || !self.waiting_on_hold()
        {
            return Err("the held call was closed while its hooks were asked".into());
        }
        let (run, _, _) = self
            .matching_held_call(&offer.registration, &offer.tool_call_id)
            .filter(|(run, call, held)| {
                run.run_id == offer.run_id
                    && held.batch_id == offer.batch_id
                    && held.module == offer.module
                    && call.saved_held_result.is_none()
                    && run.cancel.is_none()
            })
            .ok_or("the held call was closed while its hooks were asked")?;
        let sleeping = self.session_hold_on();
        if !sleeping {
            if !kept {
                return Err("the session hold was lifted before saving the held answer".into());
            }
            if answer.has_files {
                return Err(crate::held_slots::HELD_UNTIL_THAW.into());
            }
        }
        if !super::super::recovery_decision::waits_on_hold(run, kept) {
            return Err("the held batch is not eligible to save an answer".into());
        }
        let record = Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
            run_id: offer.run_id,
            batch_id: offer.batch_id,
            tool_call_id: offer.tool_call_id.clone(),
            module: offer.module,
            call_key: offer.registration.call_key.clone(),
            event_id: offer.event_id,
            result: answer.result,
            hooked: answer.hooked,
            media: Vec::new(),
        }));
        self.session
            .require_saved_held_result()
            .await
            .map_err(|error| format!("{error:?}"))?;
        let saved = if let Some(media) = answer.media.filter(|_| sleeping) {
            self.append_parked_media(&media, record).await
        } else {
            self.append_own(record).await
        };
        if saved.is_ok() || self.session.poisoned() {
            // The saved record takes precedence over an earlier result offered to the live
            // batch, even if a failed sync is later recovered.
            offer
                .slots
                .discard_deposit(&offer.registration, &offer.tool_call_id);
        }
        saved?;
        offer
            .slots
            .close_call_release(&offer.registration.module, &offer.registration.call_key);
        Ok(HeldIntakeDecision::Saved)
    }

    async fn append_parked_media(
        &mut self,
        media: &PendingMedia,
        record: Record,
    ) -> Result<(), String> {
        // Like an ordinary actor append, setup parts must be durable before the record.
        broca_session_loop::durable::store_unstored(&mut self.parts, self.storage.as_ref())
            .await
            .map_err(|error| format!("{error:?}"))?;
        let appended = media.append(&mut self.session, &[record], true).await;
        self.absorb_media();
        appended.map(drop).map_err(|error| format!("{error:?}"))
    }
}
