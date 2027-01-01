use super::*;
use broca_module::{adopt::AdoptError, executor::CreatingPlanSelectionError};
use cortexkit_role_llm_runner::{adopt::AdoptRequest, session_retention::RetentionPolicy};

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_adopt<H: ServeHandler + 'static>(
    writer: &EgressSender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    session: &BrocaBindIdentity,
    bind: &BindObservation,
    handler: &H,
    params: serde_json::Value,
) -> Result<(), ServeIoError> {
    let request: AdoptRequest = match serde_json::from_value(params.clone()) {
        Ok(request) => request,
        Err(error) => {
            let field = params
                .get("retention_policy")
                .filter(|p| !p.is_null())
                .and_then(|p| RetentionPolicy::from_value(p).err())
                .or_else(|| broca_wire::failing_field::<AdoptRequest>(&params, &error))
                .or_else(|| {
                    params
                        .get("plan")
                        .filter(|plan| !plan.is_object())
                        .map(|_| "plan".into())
                })
                .or_else(|| {
                    params
                        .get("send_id")
                        .filter(|id| !id.is_string())
                        .map(|_| "send_id".into())
                });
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
    let scope = match handler
        .adopt_open_scope(session, bind.principal.as_ref(), &bind.scope)
        .await
    {
        Ok(scope) => scope,
        Err(error) => return send_adopt_error(writer, ver, channel, epoch, corr, &error).await,
    };
    let output_refs = handler
        .plan_admitter()
        .is_some_and(|admitter| admitter.admits_output_refs());
    if request.send_id.is_empty() {
        return send_invalid_params(
            writer,
            ver,
            channel,
            epoch,
            corr,
            Some("send_id".into()),
            "an adoption requires a non-empty send_id",
        )
        .await;
    }
    let opening = if let Some(scope) = &scope {
        if let Some(detail) =
            execute_class_root_refusal(session, bind.stamped_project.as_ref()).await
        {
            return send_error(
                writer,
                ver,
                channel,
                epoch,
                corr,
                "invalid_project_root",
                &detail,
            )
            .await;
        }
        if let Err(error) = broca_module::adopt::check_output_refs(&request, output_refs) {
            return send_serve_error(writer, ver, channel, epoch, corr, &error).await;
        }
        if let Err(field) =
            cortexkit_role_llm_runner::attribution::check_plan(&request.plan, &[] as &[&str])
        {
            return send_invalid_params(
                writer,
                ver,
                channel,
                epoch,
                corr,
                Some(field),
                "the opening plan carries an unsupported member",
            )
            .await;
        }
        if let Err(error) = broca_module::reader_admission::check_plan(&request.plan, true) {
            return send_serve_error(writer, ver, channel, epoch, corr, &error).await;
        }
        let plan = serde_json::Value::Object(request.plan.clone());
        let selection = match handler.check_creating_plan_selection(&plan).await {
            Ok(selection) => selection,
            Err(CreatingPlanSelectionError::Invalid(problem)) => {
                return send_error_body(
                    writer,
                    ver,
                    channel,
                    epoch,
                    corr,
                    send_plan::invalid_plan_selection(problem),
                )
                .await
            }
            Err(CreatingPlanSelectionError::CredentialsUnavailable) => {
                return send_serve_error(
                    writer,
                    ver,
                    channel,
                    epoch,
                    corr,
                    &ServeError::CredentialsUnavailable,
                )
                .await
            }
        };
        let model = selection.map(|selection| crate::wire::ModelParams {
            provider: selection.provider,
            model: selection.model,
            variant: selection.variant,
        });
        match admit_send_plan(
            handler,
            session,
            &params,
            &plan,
            (Some(&scope.value), None),
            model.as_ref(),
            |_, _| Ok(()),
        )
        .await
        {
            Ok((plan, _)) => plan.manifest.map(|manifest| scope.with(manifest)),
            Err(refusal) => {
                return send_error_body(writer, ver, channel, epoch, corr, refusal.wire_body())
                    .await
            }
        }
    } else {
        None
    };
    match handler
        .session_adopt(
            session,
            bind.principal.clone(),
            bind.scope.clone(),
            request,
            opening,
            output_refs,
        )
        .await
    {
        Ok(reply) => send_json_response(writer, ver, channel, epoch, corr, &reply).await,
        Err(error) => send_adopt_error(writer, ver, channel, epoch, corr, &error).await,
    }
}

async fn send_adopt_error(
    writer: &EgressSender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    error: &AdoptError,
) -> Result<(), ServeIoError> {
    match error {
        AdoptError::Serve(error @ ServeError::SendIdReuse { differing }) => {
            let body = ErrorBody::new(
                cortexkit_role_llm_runner::errors::SEND_ID_REUSE,
                error.to_string(),
            )
            .with_detail(serde_json::json!({"field": differing}));
            send_error_body(writer, ver, channel, epoch, corr, body).await
        }
        AdoptError::Serve(error) => {
            send_serve_error(writer, ver, channel, epoch, corr, error).await
        }
        AdoptError::NoOwner => {
            send_error(
                writer,
                ver,
                channel,
                epoch,
                corr,
                "scope_owner_mismatch",
                "session.adopt requires the session's attested owner principal",
            )
            .await
        }
    }
}
