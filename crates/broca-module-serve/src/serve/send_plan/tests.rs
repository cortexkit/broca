use super::*;
use broca_core::run::CatalogWithdrawn;
use broca_module::fanout::Delivery;
use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SendRequest, SendResponse,
    SessionReadRequest, SessionReadResponse, StatusResponse, SubscribeFrom,
};
use broca_module::LineageKey;
use serde_json::json;
use tokio::sync::mpsc;

/// A session without a run, which holds the send `known`. No other send may use the model list.
struct NoList;

#[async_trait::async_trait]
impl ServeHandler for NoList {
    async fn plan_state(&self, _: &LineageKey) -> PlanState {
        PlanState::NotAdmitted
    }
    async fn check_creating_send_list(
        &self,
        _: &LineageKey,
        send_id: Option<&str>,
        _: Option<&BindPrincipal>,
        _: &SendScope,
        _: &broca_module::SendListWait,
    ) -> Result<bool, ServeError> {
        if send_id == Some("known") {
            return Ok(true);
        }
        assert_eq!(send_id, Some("first"));
        Err(ServeError::CatalogWithdrawn(CatalogWithdrawn {
            cause: None,
        }))
    }
    async fn check_creating_plan_selection(&self, _: &serde_json::Value) -> CreatingPlanSelection {
        panic!("the plan's model was looked up in a list the send may not use")
    }
    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        unreachable!()
    }
    async fn retract(
        &self,
        _: &LineageKey,
        _: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        unreachable!()
    }
    async fn subscribe(
        &self,
        _: &LineageKey,
        _: SubscribeFrom,
        _: mpsc::Sender<Delivery>,
    ) -> Result<(), ServeError> {
        unreachable!()
    }
    async fn read(&self, _: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        unreachable!()
    }
    async fn cancel(
        &self,
        _: &LineageKey,
        _: broca_protocol::RunId,
    ) -> Result<CancelResponse, ServeError> {
        unreachable!()
    }
    async fn status(&self, _: &LineageKey) -> Result<StatusResponse, ServeError> {
        unreachable!()
    }
    async fn run_status(
        &self,
        _: &LineageKey,
        _: broca_protocol::RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        unreachable!()
    }
}

/// The model a first send takes from its plan is checked against the model list, so the send is
/// refused for the list first. A send without a plan has nothing to check here.
#[tokio::test]
async fn a_first_sends_plan_waits_for_a_list_it_may_use() {
    let session = LineageKey::new("/project", "test", "session");
    let selected = |params: serde_json::Value| {
        let session = session.clone();
        async move {
            creating_plan_selection(
                &NoList,
                &session,
                &params,
                None,
                &SendScope::Unstamped,
                &Default::default(),
            )
            .await
        }
    };
    let planned = json!({"send_id": "first", "plan": {"model": {"provider": "p", "model": "m"}}});
    let refused = selected(planned).await;
    assert!(
        matches!(&refused, Err(ServeError::CatalogWithdrawn(refusal)) if refusal.cause.is_none()),
        "{refused:?}"
    );
    assert!(matches!(
        selected(json!({"send_id": "first"})).await,
        Ok(Ok(None))
    ));
}

/// A send whose id the session already holds is compared with the earlier one, so its plan's model
/// is taken as named, whether or not a list could be asked about it.
#[tokio::test]
async fn a_repeated_first_sends_plan_is_not_looked_up() {
    let session = LineageKey::new("/project", "test", "session");
    let named = json!({"provider": "p", "model": "m", "variant": "high", "service_tier": "fast"});
    let params = json!({"send_id": "known", "plan": {"model": named}});
    let scope = SendScope::Unstamped;
    let selected = creating_plan_selection(
        &NoList,
        &session,
        &params,
        None,
        &scope,
        &Default::default(),
    )
    .await;
    let model = selected.unwrap().unwrap().unwrap();
    assert_eq!((&*model.provider, &*model.model), ("p", "m"));
    assert_eq!(model.variant.as_deref(), Some("high"));
}
