use cortexkit_role_llm_runner::selected_turn::Request;

use super::{send_response, SendRequest, SendResponse, ServeError};
use crate::registry::{LineageRegistry, OpenError};
use crate::session_cmd::{ActorSend, SendKey};

pub(super) async fn send(
    registry: &LineageRegistry,
    req: SendRequest,
    selected: Request,
) -> Result<SendResponse, ServeError> {
    if !registry.runs_selected_turns() {
        return Err(ServeError::InvalidParams {
            field: "delivery".into(),
            message: "unknown delivery mode selected_turn".into(),
        });
    }
    if req
        .request
        .budget
        .as_ref()
        .is_some_and(|budget| budget.max_input_tokens.is_some())
    {
        return Err(ServeError::InvalidParams {
            field: "budget.max_input_tokens".into(),
            message: "broca keeps no input-token budget (input_token_cap is not declared)".into(),
        });
    }
    let uploads = crate::uploads::NamedUploads::of(registry, &req);
    let predecessor = selected.replaces().send_id.clone();
    let send = ActorSend {
        list_wait: req.list_wait,
        session_class: req.session_class,
        retention: req.retention,
        stop_sequences_named: req.stop_sequences_named,
        conversation_key: req.conversation_key,
        title: req.title,
        run_id: None,
        request: req.request,
        opening_agent_id: req.opening_agent_id,
        kind: req.kind,
        key: SendKey::SelectedTurn(Box::new(selected)),
        skip_materialization: req.skip_materialization,
        delivery: broca_protocol::Delivery::Queue,
        plan: None,
        order: None,
    };
    match registry
        .route_waiting_submission(&req.session, &send, None, (false, None))
        .await
    {
        Ok(Some(outcome)) => {
            uploads.note(&outcome).await;
            send_response(outcome)
        }
        Ok(None) | Err(OpenError::UnknownSession) => {
            registry
                .check_first_send_scope(
                    &req.session,
                    send.request.principal.as_ref(),
                    &send.request.scope,
                )
                .await?;
            Err(ServeError::ReplacedSendUnproven {
                send_id: predecessor,
            })
        }
        Err(error) => Err(error.into()),
    }
}
