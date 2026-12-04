//! Access to a move's sealed request before the destination starts its first run.

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::compaction_v2::protocol::wire::{not_permitted_reasons, Refusal};
use broca_session_store::{backend::SessionBackend, record::SealedMove, session::Session};
use broca_wire::head_import::{MoveListPageParams, MoveListPageReply, MOVE_LIST_PAGE_MAX};
use serde_json::value::{to_raw_value, RawValue};

pub(crate) fn gone() -> Refusal {
    Refusal::new(
        "harness_move_list_gone",
        "The sealed harness move list is not available on this session.",
        None,
    )
}

async fn available<B: SessionBackend>(session: &Session<B>) -> Result<Option<SealedMove>, Refusal> {
    let operations = &session.operations;
    if operations.released_at_ms.is_some() || !operations.owner.awaiting_import_admission() {
        return Ok(None);
    }
    session
        .import_receipt()
        .await
        .map(|receipt| receipt.and_then(|receipt| receipt.sealed_move))
        .map_err(|error| super::internal(format!("read the sealed move receipt: {error:?}")))
}

fn admit(list: &SealedMove, caller: Option<&str>) -> Result<(), Refusal> {
    if caller == Some(list.reader.as_str()) {
        Ok(())
    } else {
        Err(Refusal::compaction_not_permitted(
            not_permitted_reasons::PROVIDER_MISMATCH,
        ))
    }
}

/// A pending move has no applied plan, so its receipt is the authority for opening the route.
/// That grant authorizes only list pages, not the ordinary compaction methods.
pub(super) async fn admit_bind<B: SessionBackend>(
    session: Option<&Session<B>>,
    caller: Option<&str>,
) -> Result<bool, Refusal> {
    if let Some(session) = session {
        if let Some(list) = available(session).await? {
            admit(&list, caller)?;
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) async fn page<B: SessionBackend>(
    session: Option<&Session<B>>,
    caller: Option<&str>,
    params: &RawValue,
) -> Result<Box<RawValue>, Refusal> {
    let request: MoveListPageParams = serde_json::from_str(params.get())
        .map_err(|error| Refusal::invalid_params("", error.to_string()))?;
    let session = session.ok_or_else(gone)?;
    let list = available(session)
        .await?
        .filter(|list| list.id == request.list_id)
        .ok_or_else(gone)?;
    admit(&list, caller)?;
    if request.limit == 0 {
        return Err(Refusal::invalid_params("limit", "limit must be positive"));
    }
    if request.offset > list.bytes {
        return Err(Refusal::invalid_params(
            "offset",
            "offset is past the end of the sealed list",
        ));
    }
    let end = request
        .offset
        .saturating_add(request.limit.min(MOVE_LIST_PAGE_MAX))
        .min(list.bytes);
    let bytes = session
        .import_move_bytes(&list, request.offset, end)
        .await
        .map_err(|error| super::internal(format!("read a sealed move list page: {error:?}")))?;
    to_raw_value(&MoveListPageReply {
        list_id: request.list_id,
        offset: request.offset,
        data_base64: STANDARD.encode(bytes),
        next_offset: (end < list.bytes).then_some(end),
    })
    .map_err(|error| super::internal(error.to_string()))
}
