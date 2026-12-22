use super::*;
use crate::refusal::Route;
use broca_core::refusal_fallback::{self, StepRoute};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    session::Session,
};

mod recovery;

struct ConfiguredFallback {
    selected: std::sync::Mutex<StepRoute>,
    sent: std::sync::Mutex<Vec<StepRoute>>,
    client: Option<refusal_fallback::ClientPlan>,
    legacy: Option<ModelHandle>,
}

#[async_trait::async_trait]
impl Provider for ConfiguredFallback {
    async fn step(
        &self,
        _: StepId,
        _: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<broca_protocol::NormalizedEvent> {
        self.sent
            .lock()
            .unwrap()
            .push(*self.selected.lock().unwrap());
        tokio::sync::mpsc::channel(1).1
    }

    fn refusal_fallback_model(&self) -> Option<ModelHandle> {
        self.legacy.clone()
    }

    fn refusal_fallback_plan(&self) -> Option<refusal_fallback::ClientPlan> {
        self.client.clone()
    }

    fn set_step_route(&self, route: StepRoute) {
        *self.selected.lock().unwrap() = route;
    }
}

#[tokio::test]
async fn applying_the_plan_restores_a_fallback_blocked_by_its_notes() {
    let mut writer = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "s".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        true,
    )
    .await
    .unwrap();
    let provider = ConfiguredFallback {
        selected: std::sync::Mutex::new(StepRoute::Source),
        sent: Default::default(),
        client: None,
        legacy: Some(ModelHandle::new("anthropic", "fallback")),
    };
    let primary = ModelHandle::new("anthropic", "primary");
    let fallback = provider.refusal_fallback_model().unwrap();
    let schedule = refusal_fallback::on_source_refusal(None, &primary, &fallback, Some(1));
    assert_eq!(
        refusal_fallback::route(Some(&schedule), true),
        StepRoute::Fallback
    );
    writer.operations.refusal_schedule = Some(serde_json::to_value(schedule).unwrap());
    let mut route =
        Route::decide(&writer, &provider, 2, false, &[], &[], Default::default).unwrap();
    assert!(
        route.fallback.is_none(),
        "the fallback could not carry the pending plan's notes"
    );
    route.refresh_legacy_resend(&writer, &provider, true);
    let opts = CallOptions::new(vec![]);
    provider.step(StepId(2), &opts).await;
    assert_eq!(
        *provider.sent.lock().unwrap(),
        [StepRoute::Source],
        "the first request must use the route the riding test compared"
    );

    let refusal = AssistantMessage {
        message_id: broca_protocol::MessageId("refused".into()),
        content: vec![],
    };
    assert_eq!(route.resend_to(&refusal, true), Some(&fallback));
    route.reroute(&provider);
    provider.step(StepId(2), &opts).await;
    assert_eq!(
        *provider.sent.lock().unwrap(),
        [StepRoute::Source, StepRoute::Fallback]
    );
}
