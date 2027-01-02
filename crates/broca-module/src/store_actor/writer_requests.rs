use super::{send_preview::PreviewPhases, Commands, Record, StoreActor};
use broca_protocol::RunId;
use broca_session_loop::shared::Request;
use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{
    EnrollmentOverlay, SessionError, StoredEntry, SEALED_ENTRIES_IN_MEMORY,
};
use tokio::sync::oneshot;

#[cfg(test)]
mod tests;

type EntriesReply = oneshot::Sender<Result<Vec<StoredEntry>, SessionError>>;

struct AccountStartCheck {
    current: bool,
    expires_at: Option<u64>,
    gate_closed: bool,
    follows_drain: bool,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves one request from the active run.
    pub(super) async fn serve_request(&mut self, request: Request) {
        self.serve_request_with_preview(request, None, &mut PreviewPhases::default())
            .await;
    }

    pub(super) async fn serve_request_with_preview(
        &mut self,
        request: Request,
        mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) {
        if let Request::RidingRefresh { candidate, reply } = request {
            let _ = reply.send(Ok(Box::pin(
                self.riding_refresh(candidate, mailbox, phases),
            )
            .await));
            return;
        }
        if let Request::InEarlierPart { mid, reply } = request {
            self.answer_in_earlier_part(&mid, reply);
            return;
        }
        if let Request::AnswerEvidence { query, reply } = request {
            if !reply.is_closed() {
                let _ = reply
                    .send(broca_session_loop::Writer::answer_evidence(&self.session, query).await);
            }
            return;
        }
        let request = match request {
            Request::EntriesBetween {
                from,
                through,
                reply,
            } => match self.read_beside(from, through, reply).await {
                Some(reply) => Request::EntriesBetween {
                    from,
                    through,
                    reply,
                },
                None => return,
            },
            request => request,
        };
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if matches!(request, Request::Append { .. } | Request::Hold { .. })
            && self
                .unfinished_run()
                .is_some_and(|run| run.cancel.is_some())
        {
            super::restart::end_held_for_test(&self.key.session).await;
        }
        // A seal's own deletions come due a grace period after it, but earlier ones may be due.
        let seals = matches!(request, Request::Seal { .. });
        let may_start = match &request {
            Request::Append { records, .. } => {
                records.iter().any(|r| matches!(r, Record::RunStart(_)))
            }
            Request::Hold { .. } => true,
            _ => false,
        };
        if may_start {
            if let Some(permit) = self.run.as_mut().and_then(|run| run.folder_permit.as_mut()) {
                if permit.before_append().is_err() {
                    use broca_session_store::{backend::BackendError, session::SessionError};
                    let error = SessionError::Backend(BackendError::Fenced);
                    match request {
                        Request::Append { reply, .. } => {
                            let _ = reply.send(Err(error));
                        }
                        Request::Hold { reply, .. } => {
                            let _ = reply.send(Err(error));
                        }
                        _ => unreachable!("checked the start request"),
                    }
                    return;
                }
            }
        }
        let retry = self.serve_run_writer(Some(request)).await;
        if let Some(run) = retry {
            if self.terminal_spending.verified_end(&run) {
                self.close_releases_of_closing_run();
                // Held-call cleanup is outside the writer and may not return before shutdown.
                // Settle a verified end now, without waiting to drain the queue.
                self.release_finished_budget(&run).await;
                self.bill_owed().await;
            }
            return;
        }
        self.close_releases_of_closing_run();
        self.answer_admission();
        if may_start && !self.session.poisoned() {
            if let Some(permit) = self.run.as_mut().and_then(|run| run.folder_permit.as_mut()) {
                // The write request ended without applying RunStart. The actor can still
                // have a tentative run while its executor handles the refusal.
                permit.append_refused();
            }
        }
        self.refresh_warm_config();
        if seals {
            self.collect_due = true;
        }
    }

    pub(super) async fn close_run_payer_lane(&mut self, cancelled: bool) {
        let Some(active) = &mut self.run else { return };
        if cancelled {
            active.link.discard_payer_lane();
        } else if active.link.close_payer_lane() {
            self.serve_run_writer(None).await;
        }
    }

    /// Serves `request`, or closes the payer lane without one. Both compare accepted observations
    /// on the same writer. Answers the run when its task only saves the end again.
    async fn serve_run_writer(&mut self, mut request: Option<Request>) -> Option<RunId> {
        if let Some(Request::ModelBudget { budget, .. }) = &request {
            self.track_model_budget(budget.clone());
        }
        if let Some(Request::ModelSending { sending, .. }) = &mut request {
            sending.now_ms = (self.now_ms)();
        }
        let storage_class = self.storage_class();
        let account_start = match &request {
            Some(request) => self.account_start_check(request).await,
            None => None,
        };
        // RunEnd clears pending prepaid refusal evidence. Remember the restriction before
        // serving the writer, but carry it to spending cleanup only for a committed cancellation.
        let marked_before_write = self
            .unfinished_run()
            .is_some_and(broca_session_loop::inert::held_run);
        let disputed = self
            .run
            .as_ref()
            .is_some_and(|active| self.budget_disputed(&active.run_id));
        let active = self
            .run
            .as_mut()
            .expect("a request comes from the active run");
        let mut account_allows = |now| {
            let check = account_start.as_ref().expect("checked account start");
            // Queue changes need this actor, but shutdown and drain can start independently
            // while the run builds a held batch. Recheck them at the actual start write.
            let blocked = check.gate_closed
                || self.seal.is_cancelled()
                || self.registry.as_ref().is_some_and(|registry| {
                    registry.is_stopping() || (check.follows_drain && registry.is_accepting_drain())
                });
            if blocked {
                active
                    .account_attempt
                    .as_mut()
                    .expect("checked account attempt")
                    .gate_refused_start = true;
            }
            !blocked && check.current && check.expires_at.is_none_or(|at| now < at)
        };
        let retry = active.terminal_retry.is_some();
        let terminal = self
            .executor
            .spending_cards()
            .filter(|_| !disputed)
            .map(|controller| crate::spend_card::terminal::Writer {
                controller,
                storage_class,
                state: &mut self.terminal_spending,
                carried: active.terminal_retry.clone(),
            });
        let parts = self.parts.clone();
        let start_by = active.start_by.and_then(|latest_ms| {
            let submission = &active.submission.as_ref()?.0;
            Some(crate::store_media::StartBy {
                submission,
                latest_ms,
                now_ms: self.now_ms.as_ref(),
                bind: &self.key,
                account_allows: account_start
                    .is_some()
                    .then_some(&mut account_allows as &mut _),
                queued_start: match &mut request {
                    Some(
                        Request::Append { queued_start, .. } | Request::Hold { queued_start, .. },
                    ) => queued_start.take(),
                    _ => None,
                },
                selected: active.selected_start.as_mut(),
            })
        });
        let mut appends = crate::store_media::RunAppends {
            session: &mut self.session,
            // A result's media is stored with the result that names it.
            tool_media: &active.tool_media,
            index: &mut self.media,
            parts: &parts,
            restart_continued: (self.restart_admitting && !retry)
                .then_some(&mut self.restart_continued),
            ended_spend_pause: (!retry && !disputed).then_some(&mut self.ended_spend_pause),
            terminal,
            start_by,
        };
        let mut writer = broca_session_loop::durable::Durable {
            writer: &mut appends,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            // The run's start names the media of the send it places, which are stored with it.
            media: (!retry).then_some(&mut self.held),
        };
        if let Some(request) = request {
            active.link.serve(&mut writer, request).await;
        } else {
            active.link.drain_payer_lane(&mut writer).await;
        }
        if marked_before_write
            && self.session.operations.run.as_ref().is_some_and(|run| {
                run.run_id == active.run_id.0
                    && run.finished == Some(broca_protocol::caller::RunFinishReason::Cancelled)
            })
        {
            self.marked_cancelled_run = Some(active.run_id.clone());
        }
        retry.then(|| active.run_id.clone())
    }

    async fn account_start_check(&self, request: &Request) -> Option<AccountStartCheck> {
        let active = self.run.as_ref().filter(|active| !active.started)?;
        let attempt = active.account_attempt?;
        let submission = &active.submission.as_ref()?.0;
        match request {
            Request::Append { records, .. }
                if records.iter().any(|record| {
                    matches!(record, Record::RunStart(start)
                    if start.submission_id.as_ref() == Some(submission))
                }) => {}
            Request::Hold { .. } => {}
            _ => return None,
        }
        let current = self.queued_opted_in(submission).is_some()
            && !self.ambiguous_queued_ids().contains(submission.as_str())
            && matches!(self.queued_record(submission).await, Ok(Some((seq, _))) if seq == attempt.queued_seq);
        Some(AccountStartCheck {
            current,
            expires_at: self.queued_account_expiry_at(submission),
            gate_closed: self.account_queue_blocked(),
            follows_drain: !crate::completion_session::is_completion_session(&self.key),
        })
    }

    /// Reads the sealed messages from `from` to `through` for the run on a blocking thread and
    /// answers `reply` from there, so the actor goes on serving the session meanwhile. The read
    /// is pinned to the sealed history as it stands, which no run changes but by adding to it.
    /// Gives `reply` back for a read the actor serves itself: a short one, one that reaches the
    /// window, or any when the session has no reader of its own.
    pub(super) async fn read_beside(
        &self,
        from: u64,
        through: u64,
        reply: EntriesReply,
    ) -> Option<EntriesReply> {
        let window = self.session.conversation.window_start();
        let count = (through + 1).saturating_sub(from);
        if count <= SEALED_ENTRIES_IN_MEMORY as u64 || through >= window {
            return Some(reply);
        }
        let Some(readers) = &self.readers else {
            return Some(reply);
        };
        let overlay = match self.session.enrollment().await {
            Ok(overlay) => overlay,
            Err(error) => {
                let _ = reply.send(Err(error));
                return None;
            }
        };
        let records = self.session.stored_records(readers());
        let rules = self.session.sealed_conversation();
        tokio::task::spawn_blocking(move || {
            futures::executor::block_on(async {
                let read = records
                    .sealed_entries(rules, window, from, count as usize)
                    .await
                    .map(|entries| EnrollmentOverlay::serve(overlay.as_ref(), entries));
                let _ = reply.send(read);
            })
        });
        None
    }
}
