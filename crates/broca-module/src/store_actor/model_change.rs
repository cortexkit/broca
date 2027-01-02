use super::StoreActor;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{ModelChange, ModelChangePhase, Record};
use std::sync::Arc;

#[cfg(test)]
mod tests;

pub(super) struct Release {
    asked: ModelChange,
    task: tokio::task::JoinHandle<bool>,
}

pub(super) async fn released(release: &mut Option<Release>) -> bool {
    match release {
        Some(release) => (&mut release.task).await.unwrap_or(false),
        None => std::future::pending().await,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn release_unstarted_model(&mut self) {
        if self.model_release.is_some() {
            return;
        }
        if crate::model_change::changes_model_in_a_run()
            && self
                .unfinished_run()
                .is_some_and(|run| run.cancel.is_none())
        {
            return;
        }
        let Some(asked) = self
            .session
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.model_change())
            .filter(|change| change.phase == ModelChangePhase::Asked)
        else {
            return;
        };
        let Ok(Some(question)) = asked.validated_question(true) else {
            return;
        };
        let executor = Arc::clone(&self.executor);
        let session = self.key.clone();
        let writer = crate::model_change::changes_model_in_a_run();
        self.model_release = Some(Release {
            asked: asked.clone(),
            task: tokio::spawn(async move {
                if writer {
                    executor
                        .release_unanswered_model_admission(&session, question)
                        .await
                } else {
                    executor
                        .release_model_admission(&question.admission.params.admission_id)
                        .await
                }
            }),
        });
    }

    pub(super) async fn model_release_finished(&mut self, answered: bool) {
        let Some(release) = self.model_release.take().filter(|_| answered) else {
            return;
        };
        if self
            .session
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.model_change())
            != Some(&release.asked)
        {
            return;
        }
        // Asked is the durable obligation. A cut before Dropped retries the same id,
        // which routing can release only once. The model loop does not wait for this.
        let dropped = ModelChange {
            phase: ModelChangePhase::Dropped,
            at_ms: (self.now_ms)(),
            question: None,
            ..release.asked
        };
        if let Err(error) = self
            .append_own(Record::ModelChange(Box::new(dropped)))
            .await
        {
            tracing::warn!(%error, "could not record release of an unused model admission");
        }
    }
}
