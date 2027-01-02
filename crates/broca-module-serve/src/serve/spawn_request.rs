//! Runs one request of a route beside the connection's reader, in the order the session's requests
//! came in.

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn spawn_route_request<H>(
    prepared: PreparedRouteRequest,
    dispatch_ticket: DispatchTicket,
    terminal: Arc<RequestTerminal>,
    writer: &EgressSender<Frame>,
    handler: &Arc<H>,
    serves: &Arc<crate::serves::Source>,
    conn_cancel: &CancellationToken,
    request_slots: &Arc<Semaphore>,
    request_tasks: &mut JoinSet<Result<(), ServeIoError>>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    session: BrocaBindIdentity,
    bind: BindObservation,
) -> Result<(), ServeIoError>
where
    H: ServeHandler + 'static,
{
    let request_slots = request_slots.clone();
    let writer = writer.clone();
    let handler = handler.clone();
    let conn_cancel = conn_cancel.clone();
    let describe =
        matches!(&prepared, PreparedRouteRequest::Request(req) if req.method == OP_ROLE_DESCRIBE);
    let serves = matches!(&prepared, PreparedRouteRequest::Request(req)
        if describe && crate::serves::requested(&req.params))
    .then(|| Arc::clone(serves));
    let frees_turn = matches!(&prepared, PreparedRouteRequest::Request(req)
        if is_fork_operation(&req.method)
            || req.method == cortexkit_role_llm_runner::ops::SESSION_MEDIA_READ);
    let costs_by = matches!(&prepared, PreparedRouteRequest::Request(req)
        if req.method == broca_module::model_change::COSTS_METHOD
            && broca_module::model_change::changes_model_in_a_run())
    .then(|| tokio::time::Instant::now() + std::time::Duration::from_secs(1));

    request_tasks.spawn(reply_on_panic(
        writer.clone(),
        (ver, channel, epoch, corr),
        terminal,
        async move {
            let timeout_writer = costs_by.map(|_| writer.clone());
            let method = match &prepared {
                PreparedRouteRequest::Request(req) => req.method.as_str(),
                PreparedRouteRequest::Subscribe { .. } => OP_SUBSCRIBE,
            };
            let operation = if method == OP_STATUS {
                std::borrow::Cow::Borrowed(OP_STATUS)
            } else {
                std::borrow::Cow::Owned(method.to_owned())
            };
            let phase = if method == OP_SUBSCRIBE {
                "open"
            } else {
                "reply"
            };
            let request =
                log_served_request(&operation, &session, caller_module(&bind), phase, async {
                    use broca_module::store_reads::media_timing::Phase;
                    let wait_timing = Phase::Wait.start();
                    // Authorization can read durable history, and permits can be held by slow calls.
                    // Neither wait belongs on the frame reader: it must still answer PING and GOODBYE.
                    let turn = dispatch_ticket.wait().await;
                    // A fork operation reads its head without waiting on it and may hold a model call for
                    // seconds: it gives the session's turn back once it has started, so the head's own
                    // requests, and the fork's other operations, are never queued behind it. A media read
                    // may search the whole history for seconds: its turn makes it see every request before
                    // it, and no later one waits for it.
                    let turn = (!frees_turn).then_some(turn);
                    // Right after the start the keys are still on their way. The wait holds no permit,
                    // so what needs no key is answered meanwhile.
                    if !describe {
                        handler.first_keys_for(&session).await;
                    }
                    let _permit = request_slots
                        .acquire_owned()
                        .await
                        .map_err(|_| ServeIoError("request concurrency limiter closed".into()))?;
                    drop(wait_timing);
                    if describe {
                        trace_describe("permit_acquired", channel, epoch, corr);
                    }
                    let method = match &prepared {
                        PreparedRouteRequest::Request(req) => req.method.as_str(),
                        PreparedRouteRequest::Subscribe { .. } => OP_SUBSCRIBE,
                    };
                    let params = match &prepared {
                        PreparedRouteRequest::Request(req) => &req.params,
                        PreparedRouteRequest::Subscribe { params, .. } => params,
                    };
                    let recovery_deadline = ended_link::read_deadline(&bind, method);
                    // Until here the request only waited for its turn and a permit, so a CANCEL stops it
                    // with nothing applied. A read may be stopped at any point. Any other operation may
                    // change durable state from here on, so it finishes and answers normally.
                    if !(describe || only_reads(method)) && !commit_request() {
                        return Ok(());
                    }
                    // Only the operator's own connection reads a session's tag map or its request bodies, or
                    // deletes a session, refused before anything reads the session. The refused request is
                    // counted, as every management operation's is.
                    if matches!(method, OP_TAG_MAP | OP_REQUEST_DUMP | OP_SESSION_DELETE)
                        && !matches!(bind.principal, Some(broca_protocol::BindPrincipal::Direct))
                    {
                        count_management_operation(method);
                        return send_error(
                            &writer,
                            ver,
                            channel,
                            epoch,
                            corr,
                            "operator_required",
                            &format!("{method} is for the operator only"),
                        )
                        .await;
                    }
                    let authorization = {
                        let _timing = Phase::Authorize.start();
                        let authorize = Box::pin(authorize_route_request(
                            handler.as_ref(),
                            &session,
                            &bind,
                            method,
                            params,
                        ));
                        ended_link::read(recovery_deadline, authorize).await
                    };
                    if let Err(error) = authorization {
                        if method == OP_RETRACT {
                            log_refused_retract(
                                &session,
                                retract_submission_id(params),
                                &refused_send_code(&error),
                            );
                        }
                        return Box::pin(serve_stop_all::refuse_early(
                            &writer,
                            (ver, channel, epoch, corr),
                            &session,
                            handler.as_ref(),
                            (method, params),
                            error,
                        ))
                        .await;
                    }
                    let write = matches!(
                        method,
                        OP_SEND
                            | OP_WARM
                            | OP_IMPORT
                            | OP_INSTALL_VIEW
                            | OP_CANCEL
                            | OP_RETRACT
                            | OP_ADOPT
                            | OP_REFRESH
                            | OP_REFRESH_POLICY
                            | OP_FLUSH_PREFIX
                            | OP_RELEASE
                    );
                    let write = write
                        || matches!(
                            method,
                            "session.upload_begin"
                                | "session.upload_append"
                                | "session.upload_commit"
                        )
                        || promotes(method)
                        || stops_everything(method);
                    let session_read = is_session_read(method);
                    if write || session_read {
                        let migration = {
                            let _timing = Phase::Migration.start();
                            if method == OP_RELEASE {
                                handler.check_release_migration(&session).await
                            } else {
                                check_access(handler.as_ref(), &session, method, write).await
                            }
                        };
                        if let Err(error) = migration {
                            if method == OP_RETRACT {
                                log_refused_retract(
                                    &session,
                                    retract_submission_id(params),
                                    &refused_send_code(&error),
                                );
                            }
                            return Box::pin(serve_stop_all::refuse_early(
                                &writer,
                                (ver, channel, epoch, corr),
                                &session,
                                handler.as_ref(),
                                (method, params),
                                error,
                            ))
                            .await;
                        }
                    }
                    count_management_operation(method);
                    if let Some(op) = crate::session_readers::operation(method) {
                        crate::session_readers::record(
                            bind.reader_principal.as_ref(),
                            op,
                            handler.cached_session_owner(&session, bind.principal.as_ref()),
                        );
                    }
                    if describe {
                        trace_describe("task_started", channel, epoch, corr);
                    }
                    // The connection keeps reading while requests run, but actor-bound work for one session
                    // takes its turn in wire-arrival order. Separate sessions use separate lanes and remain
                    // concurrent; replies may still arrive out of order because correlation ids disambiguate them.
                    let request = async {
                        match prepared {
                            PreparedRouteRequest::Request(req) => {
                                if describe {
                                    trace_describe("turn_acquired", channel, epoch, corr);
                                }
                                let execute = execute_route_request(
                                    req,
                                    &writer,
                                    ver,
                                    channel,
                                    epoch,
                                    corr,
                                    &session,
                                    &bind,
                                    &handler,
                                    serves.as_deref(),
                                );
                                tokio::select! {
                                    _ = conn_cancel.cancelled() => Ok(()),
                                    result = ended_link::read(recovery_deadline, execute) => result,
                                }
                            }
                            PreparedRouteRequest::Subscribe { params, slot } => {
                                let (from, limits, mode) = match subscribe_from(&params) {
                                    Ok(from) => from,
                                    Err((field, message)) => {
                                        return send_invalid_params(
                                            &writer, ver, channel, epoch, corr, field, &message,
                                        )
                                        .await;
                                    }
                                };
                                // Only an authorized, well-formed replacement may stop the previous stream.
                                let cancel = slot.replace();
                                tokio::select! {
                                    _ = conn_cancel.cancelled() => Ok(()),
                                    result = start_subscribe_stream(
                                        writer,
                                        ver,
                                        channel,
                                        epoch,
                                        corr,
                                        session.clone(),
                                        from,
                                        limits,
                                        mode,
                                        handler,
                                        cancel,
                                        slot.route.clone(),
                                        caller_module(&bind).map(str::to_owned),
                                        read_access(&bind, OP_SUBSCRIBE, &params),
                                        bind.keys_exhausted_detail,
                                    ) => result,
                                }
                            }
                        }
                    };
                    dispatch_lane::run_in_turn(turn, &operation, request).await
                });
            if let Some((deadline, writer)) = costs_by.zip(timeout_writer) {
                match tokio::time::timeout_at(deadline, request).await {
                    Ok(result) => result,
                    Err(_) => {
                        let late = ServeError::Transient(
                            "the session did not answer the model-cost read in time".into(),
                        );
                        send_serve_error(&writer, ver, channel, epoch, corr, &late).await
                    }
                }
            } else {
                request.await
            }
        },
    ));
    Ok(())
}
