use super::StoreActor;
use broca_session_loop::shared::Request;
use broca_session_store::backend::SessionBackend;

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
                reply,
            } => {
                let operations = &self.session.operations;
                let waiting = operations
                    .run
                    .as_ref()
                    .is_some_and(|run| run.run_id == run_id && run.finished.is_none())
                    && broca_session_loop::run::tests_mid_run_refresh(operations, step);
                let hold = if waiting {
                    match &self.fanout {
                        Some(fanout) => fanout.hold_step_frames(run_id, step),
                        None => Some(broca_session_loop::writer::StepFrameHold::new(|_| {})),
                    }
                } else {
                    None
                };
                let _ = reply.send(Ok(hold));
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
