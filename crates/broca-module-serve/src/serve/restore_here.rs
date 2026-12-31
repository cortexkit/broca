use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_restore::answer::codes;
use cortexkit_restore::run::{HereReply, HereSinceRequest};

use super::*;
use crate::store_replacement::{here_since, CheckError};

pub(super) const METHOD: &str = HereSinceRequest::METHOD;

pub(super) async fn answer(
    writer: &EgressSender<Frame>,
    (ver, channel, epoch, corr): (u8, u16, u32, u64),
    frame: Frame,
    bind: BindObservation,
    registry: LineageRegistry,
) -> Result<(), ServeIoError> {
    if !matches!(bind.principal, Some(BindPrincipal::Direct))
        || matches!(bind.scope, SendScope::Stamped(_))
    {
        return send_error(
            writer,
            ver,
            channel,
            epoch,
            corr,
            "operator_required",
            "restore.here_since requires an unscoped direct management route",
        )
        .await;
    }
    let request: RouteRequest =
        serde_json::from_slice(&frame.body).map_err(|error| ServeIoError(error.to_string()))?;
    let params: HereSinceRequest = match serde_json::from_value(request.params.clone()) {
        Ok(params) => params,
        Err(error) => {
            let field = broca_wire::failing_field::<HereSinceRequest>(&request.params, &error);
            return send_invalid_params(
                writer,
                ver,
                channel,
                epoch,
                corr,
                field,
                &error.to_string(),
            )
            .await;
        }
    };
    let reply = tokio::task::spawn_blocking(move || {
        let state = match registry.store_runtime() {
            Some(runtime) => Ok(runtime.state_root().to_owned()),
            None => crate::state_root::resolve_state_root(),
        };
        let rows = state
            .map_err(|_| CheckError::Refused(codes::NO_DESTINATION))
            .and_then(|state| here_since(&state, params.since_ms, crate::bus_events::now_ms()));
        match rows {
            Ok(rows) => HereReply::rows(rows),
            Err(CheckError::Refused(code)) => HereReply::refused(code, Default::default()),
            Err(CheckError::NotFinished) => {
                HereReply::refused(codes::HERE_UNREADABLE, Default::default())
            }
        }
    })
    .await
    .map_err(|error| ServeIoError(error.to_string()))?;
    send_json_response(writer, ver, channel, epoch, corr, &reply).await
}
