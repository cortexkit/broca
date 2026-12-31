//! `session.stop_all`: ends the running turn and everything it started.

use super::*;
use broca_module::stop_all::{check_params, StopAllError, SUPERSEDED, TURN_NOT_ENDED};

pub(super) async fn serve_stop_all<H: ServeHandler + 'static>(
    writer: &EgressSender<Frame>,
    (ver, channel, epoch, corr): (u8, u16, u32, u64),
    session: &BrocaBindIdentity,
    bind: &BindObservation,
    handler: &H,
    params: &serde_json::Value,
) -> Result<(), ServeIoError> {
    let answer = match check_params(params) {
        Ok(request) => {
            handler
                .stop_all(session, request, bind.principal.as_ref(), &bind.scope)
                .await
        }
        Err(error) => Err(error.into()),
    };
    match answer {
        Ok(reply) => send_json_response(writer, ver, channel, epoch, corr, &reply).await,
        Err(refusal) => send_refusal(writer, (ver, channel, epoch, corr), refusal).await,
    }
}

/// Answers a request that failed with `error` before its handler was asked, while its caller or the
/// chat was checked. A request to stop everything is refused in the words of its handler: such an
/// error can pass, and it must not invite a repeat then unless the request's turn is on record.
pub(super) async fn refuse_early<H: ServeHandler>(
    writer: &EgressSender<Frame>,
    (ver, channel, epoch, corr): (u8, u16, u32, u64),
    session: &BrocaBindIdentity,
    handler: &H,
    (method, params): (&str, &serde_json::Value),
    error: ServeError,
) -> Result<(), ServeIoError> {
    if !stops_everything(method) {
        return send_serve_error(writer, ver, channel, epoch, corr, &error).await;
    }
    let request_id = params
        .get("request_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let refusal = handler.refuse_stop_all(session, request_id, error).await;
    send_refusal(writer, (ver, channel, epoch, corr), refusal).await
}

async fn send_refusal(
    writer: &EgressSender<Frame>,
    (ver, channel, epoch, corr): (u8, u16, u32, u64),
    refusal: StopAllError,
) -> Result<(), ServeIoError> {
    let (code, class, message) = match refusal {
        StopAllError::Serve(error) => {
            return send_serve_error(writer, ver, channel, epoch, corr, &error).await
        }
        StopAllError::TurnNotEnded => (
            TURN_NOT_ENDED,
            "transient",
            "the running turn did not end in time, so nothing else was stopped; send the same \
             request again",
        ),
        StopAllError::Superseded => (
            SUPERSEDED,
            "permanent",
            "A later turn has begun. Stop it with a new request.",
        ),
        // Nothing is known about a later turn.
        StopAllError::Unconfirmed => (
            SUPERSEDED,
            "permanent",
            "Model Runner could not confirm which turn to stop. Choose Stop everything again to \
             make a new request.",
        ),
    };
    let body = ErrorBody::new(code, message).with_detail(serde_json::json!({ "class": class }));
    send_error_body(writer, ver, channel, epoch, corr, body).await
}
