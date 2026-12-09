use super::StoreActor;
use broca_session_loop::shared::Request;
use broca_session_store::backend::SessionBackend;

#[cfg(test)]
mod tests;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves one request from the active run.
    pub(super) async fn serve_request(&mut self, request: Request) {
        match request {
            Request::CachePredecessor { reply } => {
                let _ = reply.send(self.cache_predecessor().await);
                return;
            }
            Request::RidingRefresh { candidate, reply } => {
                let _ = reply.send(Ok(self.riding_refresh(candidate).await));
                return;
            }
            Request::HoldStepFrames {
                run_id,
                step,
                replayed_stamp,
                reply,
            } => {
                let operations = &self.session.operations;
                let active = operations
                    .run
                    .as_ref()
                    .filter(|run| run.run_id == run_id && run.finished.is_none());
                let waiting = active.is_some_and(|run| {
                    (replayed_stamp.is_some()
                        && step > 1
                        && run.start.as_ref().is_some_and(
                            broca_session_store::record::RunStart::declares_mid_run_apply,
                        ))
                        || broca_session_loop::run::tests_mid_run_refresh(operations, step)
                });
                if !waiting {
                    // A refresh accepted since the run last read its folds can leave nothing
                    // to decide at this step. No frames have been held in that case.
                    let _ = reply.send(Ok(None));
                    return;
                }
                let hold = match &self.fanout {
                    Some(fanout) => fanout.hold_step_frames(run_id.clone(), step),
                    None => Ok(broca_session_loop::writer::StepFrameHold::new(|_| {})),
                };
                if let Err(error) = &hold {
                    tracing::warn!(session = %self.key.session, %run_id, step, ?error, "the step's live frame reservation failed; no plan change was applied");
                }
                let _ = reply.send(hold.map(|hold| Some(hold.with_durable_stamp(replayed_stamp))));
                return;
            }
            _ => {}
        }
        // A seal's own deletions come due a grace period after it, but earlier ones may be due.
        let seals = matches!(request, Request::Seal { .. });
        let active = self
            .run
            .as_mut()
            .expect("a request comes from the active run");
        let parts = self.parts.clone();
        let mut appends = crate::store_media::RunAppends {
            session: &mut self.session,
            // A result's media is stored with the result that names it.
            tool_media: &active.tool_media,
            index: &mut self.media,
            parts: &parts,
        };
        let mut writer = broca_session_loop::durable::Durable {
            writer: &mut appends,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            // The run's start names the media of the send it places, which are stored with it.
            media: Some(&mut self.held),
        };
        active.link.serve(&mut writer, request).await;
        self.close_releases_of_closing_run();
        self.answer_admission();
        self.refresh_warm_config();
        if seals {
            self.collect_due = true;
        }
    }
}
