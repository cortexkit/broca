use broca_session_loop::{settle_restored, LoopError};
use broca_session_store::backend::{SessionAddr, SessionBackend};
use broca_session_store::head::Head;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Record;
use broca_session_store::session::Session;

use super::repair::classify_session_error;
use super::{check_features, PrepareError, RootParts};

pub(super) async fn settle<B: SessionBackend>(
    backend: &B,
    addr: &SessionAddr,
    checked: &Head,
    deployment: &DeploymentKey,
    parts: &RootParts,
    at_ms: u64,
) -> Result<Head, PrepareError> {
    let mut session = Box::pin(Session::load(
        backend,
        addr.clone(),
        &checked.triple,
        deployment,
    ))
    .await
    .map_err(classify_session_error)?;
    if session.operations.released_at_ms.is_some() {
        return Err(PrepareError::UnrestorableChat);
    }
    let parts = parts.for_cipher(session.head().cipher());
    let first = session.next_seq();
    settle_restored(&mut session, parts, at_ms)
        .await
        .map_err(classify_loop_error)?;
    close_and_prove(session, deployment, first, at_ms).await
}

async fn close_and_prove<B: SessionBackend>(
    session: Session<&B>,
    deployment: &DeploymentKey,
    first: u64,
    at_ms: u64,
) -> Result<Head, PrepareError> {
    let backend = *session.backend();
    let addr = session.address().clone();
    let triple = session.head().triple.clone();
    session.close().await.map_err(classify_session_error)?;

    let view = Session::view(backend, addr, &triple, deployment)
        .await
        .map_err(classify_session_error)?;
    prove(&view, first, at_ms).await?;
    check_features(view.head())?;
    Ok(view.head().clone())
}

async fn prove<B: SessionBackend>(
    view: &Session<&B>,
    first: u64,
    at_ms: u64,
) -> Result<(), PrepareError> {
    let ops = &view.operations;
    if ops.run.as_ref().is_some_and(|run| run.finished.is_none())
        || !ops.queue.is_empty()
        || !ops.billing_owed.is_empty()
        || ops.last_send_run.is_some()
        || ops.last_cache_send.is_some()
        || ops.last_cache_attempt_digest.is_some()
    {
        return Err(PrepareError::UnrestorableChat);
    }

    // A ledger gap can hide a later transcript message. Stop at a gap or at the first
    // non-writer record, without searching older history for a matching boundary.
    let mut next = view.next_seq();
    let mut matched = false;
    view.ledger_tail_until_at(|seq, record| {
        if seq < first || seq.checked_add(1) != Some(next) {
            return true;
        }
        next = seq;
        matched = matches!(record, Record::RestoreBoundary(boundary) if boundary.at_ms == at_ms);
        !matches!(record, Record::WriterOpened(_))
    })
    .await
    .map_err(classify_session_error)?;
    if !matched {
        return Err(PrepareError::UnrestorableChat);
    }
    Ok(())
}

fn classify_loop_error(error: LoopError) -> PrepareError {
    match error {
        LoopError::Session(error) => match classify_session_error(error) {
            io @ PrepareError::Io(_) => io,
            _ => PrepareError::UnrestorableChat,
        },
        _ => PrepareError::UnrestorableChat,
    }
}

#[cfg(test)]
mod tests;
