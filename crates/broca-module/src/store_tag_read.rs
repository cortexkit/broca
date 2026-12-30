//! `session.read {tag, call_key, window?}` for a session kept in the session store: the part
//! numbered `tag` when the runner rendered the model request that produced `call_key`.
//!
//! The call fixes which request is meant. Its dispatch intent (found through the id index by its
//! call key) names its run and batch, and the batch's start recorded the part numbers the request
//! whose answer planned the batch showed (`BatchStart::shown_tags`). The default window only
//! admits those numbers. The history window also admits parts below any compaction cut, but
//! not parts written after the request was rendered.
//!
//! The number itself never names another part: numbers are given once per session from each
//! message's recorded base and never reused, including after an undo, so the session's own
//! numbering (`Session::compaction_tagged_entry`, projected as `session.entries`
//! projects it) finds the part the request showed under it.
//!
//! A chat keeps its part numbers and its call keys when it moves between runners, so both the call
//! and the part can lie in an earlier part of the chat (see `chat_parts`). What a request showed
//! is recorded only by the runner that sent it: a call that another runner made resolves numbers
//! in the history window alone.
//!
//! The read runs over a read-only view of the session as stored, as `session.tag_map` does: it
//! never takes the session's lease, and an open actor only makes its records durable first.

use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Record, TagRange, ToolIntent};
use broca_session_store::session::{NumberLookup, Session, SessionError};
use cortexkit_role_llm_runner::errors::{UNKNOWN_CALL, UNKNOWN_TAG};
use cortexkit_role_llm_runner::tag_read::{TagReadRequest, TagWindow};

use crate::chat_parts::{Earlier, PartRows, Rows};
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;

/// Where a citation resolves: the stored ordinal of the message holding the part, and the part's
/// zero-based index among the message's stored blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resolved {
    pub ordinal: u64,
    pub part: u32,
}

/// The call that cites a part number.
struct Citing {
    /// The number of the message that made it.
    ordinal: u64,
    /// The part numbers its request showed, when this module sent the request.
    shown: Option<Vec<TagRange>>,
}

/// Resolves the part number in the selected window of the citing call's request. `store` finds
/// the earlier parts of the session's chat.
pub(crate) async fn resolve<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&StoreRuntime>,
    request: &TagReadRequest,
) -> Result<Resolved, ServeError> {
    let tag = request.tag;
    let call_key = &request.call_key;
    let failed = |error| crate::store_read::read_failed(&session.head().triple, None, error);
    let earlier = Earlier::of(session, store).map_err(failed)?;
    let citing = match (own_call(session, call_key).await?, earlier) {
        (Some(citing), _) => Some(citing),
        (None, Some(earlier)) => earlier_call(earlier, call_key).await?,
        (None, None) => None,
    };
    let citing =
        citing.ok_or_else(|| refused(UNKNOWN_CALL, format!("no call has key {call_key}")))?;
    let history = request.window == Some(TagWindow::History);
    let shown = citing.shown.as_deref().unwrap_or_default();
    if !history && !TagRange::holds(shown, tag) {
        return Err(refused(
            UNKNOWN_TAG,
            format!("the request that made call {call_key} didn't show part number {tag}"),
        ));
    }
    let own = part_numbered(session, tag).await?;
    let resolved = match (own, earlier) {
        (None, Some(earlier)) => part_numbered_earlier(earlier, tag).await?,
        (own, _) => own,
    };
    let resolved = resolved.ok_or_else(|| {
        refused(
            UNKNOWN_TAG,
            format!("no part of the session has number {tag}"),
        )
    })?;
    // Part numbers aren't reassigned. The surviving answer's ordinal bounds the history that
    // existed at render time: neither the answer itself nor later messages were in that history.
    if history && resolved.ordinal >= citing.ordinal {
        return Err(refused(
            UNKNOWN_TAG,
            format!(
                "part number {tag} was not assigned when call {call_key}'s request was rendered"
            ),
        ));
    }
    // An imported message's numbers are another runner's, which the contract never resolves. A
    // chat that moved here and kept its parts goes on with its own numbers.
    if session.earlier().is_empty() {
        if let Some(receipt) = session.import_receipt().await.map_err(failed)? {
            // The import wrote the session's first messages.
            if resolved.ordinal < session.first_ordinal() + receipt.imported_messages {
                return Err(refused(
                    UNKNOWN_TAG,
                    format!("part number {tag} is on a message the session imported"),
                ));
            }
        }
    }
    Ok(resolved)
}

/// The call that the session dispatched under `call_key`. A call that never took a dispatch
/// intent (an imported call, a call refused before dispatch, a key no call had) is unknown.
async fn own_call<B: SessionBackend>(
    session: &Session<B>,
    call_key: &str,
) -> Result<Option<Citing>, ServeError> {
    let failed = |error| crate::store_read::read_failed(&session.head().triple, None, error);
    let dispatch = crate::chat_border::call_by_key(session, call_key).await;
    let Some((seq, intent)) = dispatch.map_err(failed)? else {
        return Ok(None);
    };
    let failed =
        |error| crate::store_read::read_failed(&session.head().triple, Some(&intent.run_id), error);
    let citing = dispatched(session, call_key, seq, &intent, &failed);
    citing.await.map(Some)
}

/// The call that `rows` hold the dispatch `intent` of, written at `seq`. `failed` is the refusal
/// for rows that can't be read.
async fn dispatched(
    rows: &impl Rows,
    call_key: &str,
    seq: u64,
    intent: &ToolIntent,
    failed: &impl Fn(SessionError) -> ServeError,
) -> Result<Citing, ServeError> {
    let (shown, call_mid) = request_of(rows, seq, intent, failed).await?;
    // An undo that removed the call's message removed the request's answer with it: the call
    // is no longer part of the session's history.
    let answer = rows
        .by_mid(&call_mid)
        .await
        .map_err(failed)?
        .ok_or_else(|| {
            refused(
                UNKNOWN_CALL,
                format!("call {call_key}'s message is no longer in the session"),
            )
        })?;
    Ok(Citing {
        ordinal: answer.ordinal,
        shown: Some(shown),
    })
}

/// The call with key `call_key` in the chat's earlier parts, the newest part first.
async fn earlier_call(earlier: Earlier<'_>, call_key: &str) -> Result<Option<Citing>, ServeError> {
    let mut unread = None;
    for named in earlier.newest_first() {
        let found = match earlier.open(named).await {
            Ok(rows) => {
                let found = call_in_part(&rows, call_key).await;
                found.map_err(|error| rows.refusal().unwrap_or(error))
            }
            Err(refused) => Err(refused),
        };
        match found {
            Ok(None) => {}
            Ok(Some(citing)) => return Ok(Some(citing)),
            Err(error @ ServeError::SealedPartUnreadable { .. }) => {
                unread.get_or_insert(error);
            }
            Err(error) => return Err(error),
        }
    }
    unread.map_or(Ok(None), Err)
}

/// The call with key `call_key` that a message of one earlier part made.
async fn call_in_part(rows: &PartRows, call_key: &str) -> Result<Option<Citing>, ServeError> {
    if !rows.closed {
        let named = rows.records_by_id(IdKind::CallKey, call_key).await;
        let intent = named
            .map_err(unread)?
            .into_iter()
            .find_map(|(seq, record)| match record {
                Record::ToolIntent(intent) => Some((seq, intent)),
                _ => None,
            });
        if let Some((seq, intent)) = intent {
            return match dispatched(rows, call_key, seq, &intent, &unread).await {
                // The dispatch of a message that lies after the part.
                Err(ServeError::TagReadRefused { .. }) => Ok(None),
                citing => citing.map(Some),
            };
        }
    }
    match rows.callers(call_key).await.map_err(unread)?[..] {
        [] => Ok(None),
        [ordinal] => Ok(Some(Citing {
            ordinal,
            shown: None,
        })),
        _ => Err(refused(
            UNKNOWN_CALL,
            format!("more than one call of the chat has key {call_key}"),
        )),
    }
}

/// A read of a part's rows that failed. The part's own refusal, which says why, replaces it.
fn unread(error: SessionError) -> ServeError {
    damaged(format!("{error:?}"))
}

/// How many seqs before a call's intent are read first for its batch's start and its step's. Both
/// are normally among them, however long the call's run is.
const REQUEST_SEQS: u64 = 64;

/// The part numbers the request that produced `intent`'s call showed, and the id of the
/// assistant message its answer made. Reads back from the intent, never past the start of the
/// call's run: the call's batch start recorded the numbers, and names the step whose start names
/// the message.
async fn request_of(
    rows: &impl Rows,
    intent_seq: u64,
    intent: &ToolIntent,
    failed: &impl Fn(SessionError) -> ServeError,
) -> Result<(Vec<TagRange>, String), ServeError> {
    let run_start = rows
        .records_by_id(IdKind::RunId, &intent.run_id)
        .await
        .map_err(failed)?
        .into_iter()
        .find_map(|(seq, record)| matches!(record, Record::RunStart(_)).then_some(seq))
        .ok_or_else(|| damaged(format!("run {} has no start", intent.run_id)))?;
    let mut span = REQUEST_SEQS;
    loop {
        let first = intent_seq.saturating_sub(span).max(run_start);
        let records = rows
            .records_between(first, intent_seq)
            .await
            .map_err(failed)?;
        match request_in(records, intent) {
            Err(_) if first > run_start => span = span.saturating_mul(8),
            found => return found,
        }
    }
}

/// [`request_of`] from `records`, which end with the intent.
fn request_in(
    records: Vec<(u64, Record)>,
    intent: &ToolIntent,
) -> Result<(Vec<TagRange>, String), ServeError> {
    let mut records = records.into_iter().rev().map(|(_, record)| record);
    let batch = records
        .by_ref()
        .find_map(|record| match record {
            Record::BatchStart(batch)
                if batch.run_id == intent.run_id && batch.batch_id == intent.batch_id =>
            {
                Some(batch)
            }
            _ => None,
        })
        .ok_or_else(|| damaged(format!("batch {} has no start", intent.batch_id)))?;
    let mid = records
        .find_map(|record| match record {
            Record::StepStart(step)
                if step.run_id == intent.run_id && step.step_id == batch.step_id =>
            {
                Some(step.mid)
            }
            _ => None,
        })
        .flatten()
        .ok_or_else(|| damaged(format!("step {} named no message", batch.step_id)))?;
    Ok((batch.shown_tags, mid))
}

/// The message and part the session numbers `tag`, as `session.entries` numbers them.
async fn part_numbered<B: SessionBackend>(
    session: &Session<B>,
    tag: u64,
) -> Result<Option<Resolved>, ServeError> {
    let found = Rows::by_number(session, tag)
        .await
        .map_err(|error| crate::store_read::read_failed(&session.head().triple, None, error))?;
    found.map(resolved_at).transpose()
}

/// [`part_numbered`] for the earlier part of the chat that gave `tag`, if one did.
async fn part_numbered_earlier(
    earlier: Earlier<'_>,
    tag: u64,
) -> Result<Option<Resolved>, ServeError> {
    let Some(named) = earlier.numbering(tag) else {
        return Ok(None);
    };
    let rows = earlier.open(named).await?;
    match rows.lookup_number(tag).await.map_err(|_| rows.refused())? {
        NumberLookup::Found(at) => resolved_at(at).map(Some),
        NumberLookup::Absent => Ok(None),
        NumberLookup::NumbersUnknown => Err(ServeError::TagReadRefused {
            code: UNKNOWN_TAG,
            message: format!("the session cannot establish which part had number {tag}"),
            cause: Some("numbers_unknown"),
        }),
    }
}

fn resolved_at((ordinal, block): (u64, usize)) -> Result<Resolved, ServeError> {
    let part = u32::try_from(block)
        .map_err(|_| damaged(format!("message {ordinal} has too many blocks")))?;
    Ok(Resolved { ordinal, part })
}

/// Refuses `scope_owner_mismatch` unless the caller is the session's owner on a plain route:
/// `principal`, as the daemon attests it, is the owner the session's history records (the
/// owner of the scope its runs froze, or else the principal of its first run), and the route's
/// stamp, if any, is neither a flow's nor an agent run's. A reader the plan lists is no owner.
pub(crate) async fn check_owner(
    registry: &crate::LineageRegistry,
    session: &crate::LineageKey,
    request: &TagReadRequest,
    principal: Option<&broca_protocol::BindPrincipal>,
    scope: &broca_protocol::SendScope,
) -> Result<(), ServeError> {
    use cortexkit_role_llm_runner::scope_admission::ScopeKind;
    let ownership = registry
        .bind_checks(session)
        .await
        .map_err(|error| damaged(format!("the session's owner: {error}")))?
        .owner;
    let owner = ownership
        .scope
        .map(|scope| scope.owner)
        .or(ownership.first_principal);
    let stamped = match scope {
        broca_protocol::SendScope::Stamped(stamp) => Some(&stamp.scope),
        _ => None,
    };
    let kind = match stamped.map(|scope| (scope.flow_id.as_deref(), scope.run_id.as_deref())) {
        Some((Some(flow_id), _)) => ScopeKind::Flow { flow_id },
        Some((None, Some(run_id))) => ScopeKind::Run { run_id },
        _ => ScopeKind::Plain,
    };
    // Canonical spellings, so a module's two ids across a rename compare as one owner.
    let sender = principal
        .map(broca_protocol::BindPrincipal::canonical_owner_string)
        .unwrap_or_default();
    let owner = owner.map(|owner| owner.canonical_owner_string());
    request
        .check_owner(owner.as_deref(), &sender, kind)
        .map_err(|code| {
            refused(
                code,
                "only the session's owner, on its own session route, resolves a part number".into(),
            )
        })
}

fn refused(code: &'static str, message: String) -> ServeError {
    ServeError::TagReadRefused {
        code,
        message,
        cause: None,
    }
}

/// A refusal for records the session holds that can't be read as written.
fn damaged(message: impl std::fmt::Display) -> ServeError {
    ServeError::Open(
        format!("the call's request can't be read back: {message}"),
        Some(broca_protocol::ErrorClass::Permanent),
    )
}

#[cfg(test)]
mod request_tests;
