//! `session.promote`: a queued send is moved into the running turn.

use super::*;
use broca_module::promote::{Ask, PromoteError};

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_promote<H: ServeHandler + 'static>(
    writer: &EgressSender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    session: &BrocaBindIdentity,
    bind: &BindObservation,
    handler: &H,
    params: &serde_json::Value,
) -> Result<(), ServeIoError> {
    let answer = if broca_protocol::send_promote_served() {
        let request = match params.as_object() {
            Some(params) => cortexkit_role_llm_runner::promote::check_request(params).map_err(Some),
            None => Err(None),
        };
        let request = match request {
            Ok(request) => request,
            Err(field) => {
                let message = "session.promote takes a send_id, and a request_id of 1 to 128 \
                               printable ASCII characters";
                return send_invalid_params(writer, ver, channel, epoch, corr, field, message)
                    .await;
            }
        };
        let ask = Ask {
            principal: bind.principal.clone(),
            scope: bind.scope.clone(),
            request,
        };
        handler.promote(session, ask).await
    } else {
        // llm-runner defines the operation, so a runner that doesn't declare `send_promote` answers
        // `unsupported`, whatever the request holds, and never `unknown_method`.
        Err(PromoteError::Unsupported)
    };
    let error = match answer {
        Ok(reply) => return send_json_response(writer, ver, channel, epoch, corr, &reply).await,
        Err(error) => error,
    };
    match error.refusal() {
        Ok((code, message, detail)) => {
            let mut body = ErrorBody::new(code, message);
            if let Some(detail) = detail {
                body = body.with_detail(detail);
            }
            send_error_body(writer, ver, channel, epoch, corr, body).await
        }
        Err(error) => send_serve_error(writer, ver, channel, epoch, corr, error).await,
    }
}
