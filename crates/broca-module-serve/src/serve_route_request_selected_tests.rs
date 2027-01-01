use super::*;
use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SendRequest, SendResponse,
    SessionReadRequest, SessionReadResponse, StatusResponse,
};
use broca_module::SubscribeFrom;
use cortexkit_role_llm_runner::selected_turn::Request;
use serde_json::{json, Value};

struct Routes {
    selected: bool,
}

fn ended() -> ServeError {
    ServeError::SendEnded {
        submission_id: "sub-selected-run".into(),
        outcome: "not_delivered",
        reason: Some("selection_changed"),
        cause: None,
        detail: None,
    }
}

#[async_trait::async_trait]
impl ServeHandler for Routes {
    fn selected_turn_enabled(&self) -> bool {
        self.selected
    }

    async fn send_selected(
        &self,
        req: SendRequest,
        selected: Request,
    ) -> Result<SendResponse, ServeError> {
        assert_eq!(selected.send_id(), "chosen");
        assert_eq!(selected.replaces().send_id, "earlier");
        assert_eq!(req.request.model.model_id, selected.model().model);
        Err(ended())
    }

    async fn send_status(
        &self,
        _: &BrocaBindIdentity,
        id: &str,
        _: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<broca_wire::SendReplyWire, ServeError> {
        assert_eq!(id, "chosen");
        Err(ended())
    }

    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        panic!("a selected turn must not use the ordinary send path")
    }
    async fn retract(
        &self,
        _: &BrocaBindIdentity,
        _: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        unreachable!()
    }
    async fn subscribe(
        &self,
        _: &BrocaBindIdentity,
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
        _: &BrocaBindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<CancelResponse, ServeError> {
        unreachable!()
    }
    async fn status(&self, _: &BrocaBindIdentity) -> Result<StatusResponse, ServeError> {
        unreachable!()
    }
    async fn run_status(
        &self,
        _: &BrocaBindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        unreachable!()
    }
}

fn send() -> Value {
    json!({
        "prompt":"try again",
        "delivery":"selected_turn",
        "send_id":"chosen",
        "replaces":{"send_id":"earlier"},
        "model":{"provider":"stub", "model":"another"}
    })
}

async fn request(selected: bool, method: &str, params: Value) -> Frame {
    let (writer, mut frames) = broca_diagnostics::channel(1, Arc::default());
    let session = BrocaBindIdentity::new(
        broca_protocol::session::UNSCOPED_SESSION_ROOT,
        "runner",
        "selected-wire",
    );
    execute_route_request_inner(
        serde_json::from_value(json!({"method":method,"params":params})).unwrap(),
        &writer,
        PROTOCOL_VERSION,
        7,
        3,
        11,
        &session,
        &BindObservation {
            principal: Some(broca_protocol::BindPrincipal::Direct),
            ..Default::default()
        },
        &Arc::new(Routes { selected }),
        None,
    )
    .await
    .unwrap();
    frames.recv().await.unwrap()
}

#[tokio::test]
async fn selected_turn_repeat_and_send_status_serve_the_same_not_delivered_receipt() {
    let send = request(true, OP_SEND, send()).await;
    let status = request(true, OP_SEND_STATUS, json!({"send_id":"chosen"})).await;
    for (method, frame) in [(OP_SEND, send), (OP_SEND_STATUS, status)] {
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "{method}: {}",
            String::from_utf8_lossy(&frame.body)
        );
        assert_eq!(frame.body.as_slice(), br#"{"result":{"state":"not_delivered","run_id":"selected-run","submission_id":"sub-selected-run","reason":"selection_changed"}}"#);
    }
}

#[tokio::test]
async fn selected_turn_off_is_refused_and_on_names_its_own_malformed_members() {
    let legacy = request(false, OP_SEND, send()).await;
    assert_eq!(legacy.header.ty, FrameType::Error);
    let body: ErrorBody = serde_json::from_slice(&legacy.body).unwrap();
    assert_eq!(body.code, "invalid_params");
    assert_eq!(body.detail, Some(json!({"field":"delivery"})));

    let mut malformed = send();
    malformed.as_object_mut().unwrap().remove("replaces");
    let refused = request(true, OP_SEND, malformed).await;
    assert_eq!(refused.header.ty, FrameType::Error);
    let body: ErrorBody = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(body.code, "invalid_params");
    assert_eq!(body.detail, Some(json!({"field":"replaces"})));
}
