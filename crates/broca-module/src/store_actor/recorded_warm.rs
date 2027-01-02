//! Rebuild the request before a recorded tool turn, never the next request after its results.

use broca_core::RecordedRequest;
use broca_protocol::BindIdentity;
pub(crate) use broca_session_loop::recorded_request::Through;
use broca_session_loop::recorded_request::{rebuild, RebuildError};
use broca_session_loop::{parts::Parts, writer::Writer};
use broca_session_store::record::Record;
use std::sync::Arc;

/// Build the request of run `run_id`'s last recorded attempt, or of its last attempt for step
/// `step` when one is named, from a snapshot: the actor and the running loop must keep the
/// complete conversation. `records` must contain the session's history through the attempt.
#[cfg(test)]
pub(crate) async fn request<W: Writer>(
    writer: &W,
    records: &[(u64, Record)],
    parts: &dyn Parts,
    bind: &BindIdentity,
    run_id: &str,
    step: Option<u64>,
) -> Result<RecordedRequest, String> {
    rebuild(writer, records, parts, bind, run_id, step, Through::Request).await
}

pub(crate) struct RequestReplay {
    pub request: RecordedRequest,
    pub attempt_seq: u64,
    pub media: Option<MediaReplay>,
    has_refrozen_auth: bool,
}

pub(crate) struct MediaReplay {
    /// The media renderer sees the index before the transport's attempt is recorded.
    pub before_attempt: u64,
    pub render_tags: bool,
}

/// Build the request step `step` of run `run_id` sent, as the session stood when it sent it, for
/// a step that may be long past: the views it renders with and the session's other state are
/// folded from `records`, which must be the session's whole history through the step's attempt,
/// not taken from the session as it stands now. Only the conversation comes from `writer`, cut
/// before the step's tool turn. A view applied since, or a seal since that moved the step's
/// records out of the open log, therefore doesn't change the rebuild.
pub(crate) async fn request_as_of<W: Writer>(
    writer: &W,
    records: &[(u64, Record)],
    parts: &dyn Parts,
    bind: &BindIdentity,
    run_id: &str,
    step: u64,
) -> Result<RecordedRequest, String> {
    rebuild(
        writer,
        records,
        parts,
        bind,
        run_id,
        Some(step),
        Through::Request,
    )
    .await
}

/// The request `session` last sent for run `run_id` (for its step `step`, when one is named),
/// rebuilt from the session's records: its open log when that holds the step's start and the
/// attempt, else the sealed log that holds the start and the logs after it, read through
/// `readers`, the backend of the root holding them. The history before that log is not read,
/// however long it is: the log starts from a checkpoint of it. With [`Through::Answer`], the
/// step's reply follows the request. Writes nothing.
pub(crate) async fn recorded_request<B, R>(
    session: &broca_session_store::session::Session<B>,
    readers: Option<R>,
    parts: &dyn Parts,
    bind: &BindIdentity,
    run_id: &str,
    step: Option<u64>,
    through: Through,
) -> Result<RequestReplay, String>
where
    B: broca_session_store::backend::SessionBackend,
    R: broca_session_store::backend::SessionBackend,
{
    Box::pin(recorded_request_classified(
        session, readers, parts, bind, run_id, step, through,
    ))
    .await
    .map_err(|error| error.to_string())
}

async fn recorded_request_classified<B, R>(
    session: &broca_session_store::session::Session<B>,
    readers: Option<R>,
    parts: &dyn Parts,
    bind: &BindIdentity,
    run_id: &str,
    step: Option<u64>,
    through: Through,
) -> Result<RequestReplay, RebuildError>
where
    B: broca_session_store::backend::SessionBackend,
    R: broca_session_store::backend::SessionBackend,
{
    let mut records = session
        .open_log_records()
        .await
        .map_err(|error| format!("read the recorded request: {error:?}"))?;
    let attempt = records.iter().rev().find_map(|(seq, record)| match record {
        Record::Attempt(attempt)
            if broca_session_loop::writer::is_cut_attempt(record)
                && attempt.run_id == run_id
                && step.is_none_or(|step| attempt.step_id == step) =>
        {
            Some((*seq, attempt.step_id))
        }
        _ => None,
    });
    let start = records
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) if start.run_id == run_id => Some(start.as_ref().clone()),
            _ => None,
        })
        .or_else(|| {
            session
                .operations
                .run
                .as_ref()
                .filter(|run| run.run_id == run_id)
                .and_then(|run| run.start.clone())
        });
    let start = if start.is_none() {
        Writer::run_start(session, run_id)
            .await
            .map_err(|error| format!("read the recorded request's run start: {error:?}"))?
    } else {
        start
    };
    let mut checkpoint = None;
    // Older sessions hold seals made between a step's start and its attempt, which left only the
    // attempt in the tail.
    let open_step = attempt.filter(|(seq, step)| records.iter().any(|(at, record)| at < seq && matches!(record, Record::StepStart(start) if start.run_id == run_id && start.step_id == *step && start.mid.is_some())));
    if let Some((seq, _)) = open_step {
        if records.first().is_none_or(|(seq, _)| *seq != 1) {
            checkpoint = Some(Box::new(
                Box::pin(session.from_log_holding(seq, seq))
                    .await
                    .map_err(|error| format!("read the open request's checkpoint: {error:?}"))?
                    .checkpoint,
            ));
        }
    } else if let Some((seq, names_message)) = sealed_step_start(session, run_id, step).await? {
        let readers = readers.ok_or("the recorded request's sealed history cannot be read")?;
        let history = session.stored_records(readers);
        let last = session.next_seq().saturating_sub(1);
        if names_message {
            let log = Box::pin(history.from_log_holding(seq, last))
                .await
                .map_err(|error| format!("read the recorded request's log: {error:?}"))?;
            // The session's first log starts from no history, so its records are all there is.
            checkpoint = (log.checkpoint.covers_through > 0).then(|| Box::new(log.checkpoint));
            records = log.records;
        } else {
            // A step recorded before its start named the message it answers.
            records = Box::pin(history.records_between(1, last))
                .await
                .map_err(|error| format!("read the recorded request's history: {error:?}"))?;
        }
    }
    let refrozen_at_checkpoint = checkpoint.as_ref().is_some_and(|checkpoint| {
        checkpoint
            .operational
            .run
            .as_ref()
            .is_some_and(|run| run.run_id == run_id && run.refrozen_auth.is_some())
    });
    let request = Box::pin(broca_session_loop::recorded_request::rebuild_at(
        session, &records, parts, bind, run_id, step, through, checkpoint,
    ))
    .await?;
    let attempt_seq = records
        .iter()
        .rev()
        .find_map(|(seq, record)| match record {
            Record::Attempt(attempt)
                if broca_session_loop::writer::is_cut_attempt(record)
                    && attempt.run_id == run_id
                    && attempt.step_id == request.step_id.0 =>
            {
                Some(*seq)
            }
            _ => None,
        })
        .ok_or("the recorded request has no attempt")?;
    let media = if request
        .opts
        .prompt
        .iter()
        .any(|message| !broca_session_store::session::message_media(message).is_empty())
    {
        let start = start
            .as_ref()
            .or_else(|| {
                records.iter().find_map(|(_, record)| match record {
                    Record::RunStart(start) if start.run_id == run_id => Some(start.as_ref()),
                    _ => None,
                })
            })
            .ok_or("the recorded media run has no start")?;
        let render_tags = request.config.render_tags
            || broca_session_loop::run::frozen_manifest(start, parts)
                .map_err(|error| format!("the recorded run's plan: {error:?}"))?
                .as_deref()
                .is_some_and(broca_core::tags::plan_renders_tags);
        Some(MediaReplay {
            before_attempt: attempt_seq.saturating_sub(1),
            render_tags,
        })
    } else {
        None
    };
    Ok(RequestReplay {
        request,
        attempt_seq,
        media,
        has_refrozen_auth: refrozen_at_checkpoint
            || records.iter().any(|(seq, record)| {
                *seq < attempt_seq
                    && matches!(record, Record::AuthRefrozen(auth) if auth.run_id == run_id)
            }),
    })
}

/// The seq of the start of the step whose request run `run_id` last sent, or of step `step` when
/// one is named, and whether that start names the step's message. The ledger is read back from its
/// end, no further than that start or the run's own. `None` when the session holds no such request.
async fn sealed_step_start<B: broca_session_store::backend::SessionBackend>(
    session: &broca_session_store::session::Session<B>,
    run_id: &str,
    step: Option<u64>,
) -> Result<Option<(u64, bool)>, String> {
    let mut sent = None;
    let mut found = None;
    let tail = session
        .ledger_tail_until(|record| match record {
            Record::Attempt(attempt) => {
                if sent.is_none()
                    && broca_session_loop::writer::is_cut_attempt(record)
                    && attempt.run_id == run_id
                    && step.is_none_or(|step| attempt.step_id == step)
                {
                    sent = Some(attempt.step_id);
                }
                false
            }
            Record::StepStart(start) => {
                if start.run_id == run_id && Some(start.step_id) == sent {
                    found = Some(start.mid.is_some());
                }
                found.is_some()
            }
            Record::RunStart(start) => start.run_id == run_id,
            _ => false,
        })
        .await
        .map_err(|error| format!("find the recorded request's step: {error:?}"))?;
    Ok(found.and_then(|names_message| Some((tail.last()?.0, names_message))))
}

impl<B: broca_session_store::backend::SessionBackend + Send + Sync + 'static> super::StoreActor<B> {
    pub(super) async fn recorded_warm_request(&self) -> Result<RecordedRequest, String> {
        Box::pin(self.recorded_warm_classified())
            .await
            .map_err(|error| error.to_string())
    }

    pub(super) async fn recorded_warm_classified(&self) -> Result<RecordedRequest, RebuildError> {
        let run_id = self
            .session
            .operations
            .run
            .as_ref()
            .ok_or("no recorded run")?
            .run_id
            .clone();
        Box::pin(recorded_request_classified(
            &self.session,
            self.readers.as_ref().map(|readers| readers()),
            &self.parts,
            &self.key,
            &run_id,
            None,
            Through::Request,
        ))
        .await
        .and_then(|replay| {
            // Only a recorded account change before the source attempt can explain a
            // serving decision different from the one the caller originally chose.
            let config = &replay.request.config;
            if !replay.has_refrozen_auth
                && config.route_decision_id.as_deref().is_some_and(|decision| {
                    config
                        .auth_selection
                        .as_ref()
                        .and_then(|auth| auth.account_decision.as_ref())
                        .and_then(|grant| grant.decision_id.as_deref())
                        != Some(decision)
                })
            {
                return Err("the recorded request has no grant for its caller's decision".into());
            }
            Ok(replay.request)
        })
    }
}

/// Share the run's media delivery with a warm that rebuilds one recorded request: both render
/// from the same session index, and neither changes it.
pub(super) fn media(
    wait: &mut Option<crate::store_media::StoreRunMediaWait>,
) -> Result<Arc<crate::store_media::LazyRenderer>, String> {
    let original = wait
        .take()
        .ok_or("the resumed run has no media readiness wait")?;
    let (live, live_wait) = tokio::sync::oneshot::channel();
    let (recorded, recorded_wait) = tokio::sync::oneshot::channel();
    *wait = Some(live_wait);
    tokio::spawn(async move {
        if let Ok(media) = original.await {
            let _ = recorded.send(media.clone());
            let _ = live.send(media);
        }
    });
    Ok(crate::store_media::LazyRenderer::new(
        recorded_wait,
        Box::new(|media| Ok(media.renderer())),
    ))
}
