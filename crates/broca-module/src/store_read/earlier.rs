//! `session.read` pages of a chat that has earlier parts.
//!
//! The first message of a page decides where it comes from, and the page ends where that place
//! does. `next_from_ordinal` leads on over the border, so a caller that follows it reads the
//! whole chat and never needs to know where a border is.

use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{PageDirection, Session, StoredEntry};

use super::parked_page::PageSource;
use super::{check_history_version, page_from, read_failed};
use crate::chat_border::Served;
use crate::chat_parts::{message_by_id, Earlier, PartRows, Rows};
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;
use crate::store_reads::{PageAnswer, PageRequest};

/// [`super::page`] for a session whose head names earlier parts.
pub(super) async fn page<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    store: Option<&StoreRuntime>,
    request: &PageRequest,
    stream_head: Option<Option<broca_core::Cursor>>,
) -> Result<PageAnswer, ServeError> {
    let source = PageSource::Folded(session);
    let head = session.head();
    let served_version = crate::store_exposure::display_history_version(
        head.history_version,
        source.clean_imports(),
    );
    check_history_version(request, served_version)?;
    let failed = |error| read_failed(&head.triple, None, error);
    let mut request = request.clone();
    if let Some(mid) = &request.after_mid {
        if source.find_message(mid).await.map_err(failed)?.is_none() {
            let Some(earlier) = Earlier::of(session, store).map_err(failed)? else {
                return Err(ServeError::UnknownMid(mid.clone()));
            };
            let Some(ordinal) = message_by_id(earlier, mid).await? else {
                return Err(ServeError::UnknownMid(mid.clone()));
            };
            request.after_mid = None;
            request.from_ordinal = Some(ordinal + 1);
        }
    }
    let served = Served::of(session);
    // The newest page of a chat whose messages all lie before this session is the last part's:
    // an empty one would show the chat without its messages.
    let newest = request.after_mid.is_none() && request.from_ordinal.is_none();
    let from = match request.from_ordinal {
        Some(from) => from.max(1),
        None if newest && served.last_ordinal().is_none() => served.newest,
        None => served.first,
    };
    if from >= served.first {
        return Box::pin(page_from(&source, parts, &request, stream_head)).await;
    }
    let Some(earlier) = Earlier::of(session, store).map_err(failed)? else {
        return Box::pin(page_from(&source, parts, &request, stream_head)).await;
    };
    let named = earlier.holding(from).ok_or_else(|| {
        ServeError::Open(
            format!("no earlier part of the chat holds message {from}"),
            Some(broca_protocol::ErrorClass::Permanent),
        )
    })?;
    if !request.include_sealed {
        if let Some(through) = earlier.closed_through(from) {
            return Err(ServeError::SealedHistoryNotRequested { through });
        }
    }
    let rows = earlier.open(named).await?;
    let source = PageSource::Part {
        chat: session,
        rows: &rows,
        setup: earlier.setup(&rows),
        next_run: match reaches_end(&rows, from, newest, request.limit) {
            true => run_after(session, earlier, rows.served().newest + 1).await,
            false => None,
        },
    };
    Box::pin(page_from(&source, parts, &request, stream_head))
        .await
        .map_err(|error| rows.refusal().unwrap_or(error))
}

/// Whether the page holds the part's last message.
fn reaches_end(rows: &PartRows, from: u64, newest: bool, limit: Option<u64>) -> bool {
    let limit = limit
        .unwrap_or(broca_core::SESSION_READ_DEFAULT_LIMIT)
        .clamp(1, broca_core::SESSION_READ_MAX_LIMIT);
    newest || from.saturating_add(limit) > rows.served().newest
}

/// The run that wrote message `ordinal`, the first one after a part. A chat can move between two
/// messages of a run, and then the last message before the border isn't the run's last. When the
/// message can't be read, nothing says that the run went on.
async fn run_after<B: SessionBackend>(
    session: &Session<B>,
    earlier: Earlier<'_>,
    ordinal: u64,
) -> Option<String> {
    let forward = PageDirection::Forward;
    let entries = match earlier.holding(ordinal) {
        Some(named) => {
            earlier
                .open(named)
                .await
                .ok()?
                .entries(ordinal, forward, 1)
                .await
        }
        None => Rows::entries(session, ordinal, forward, 1).await,
    };
    run_of(entries.ok()?.first()?)
}

/// The run that wrote `entry`, whichever runner it ran on.
fn run_of(entry: &StoredEntry) -> Option<String> {
    let facts = entry.state.facts.as_ref()?;
    if let Some(run) = &facts.run_id {
        return Some(run.to_string());
    }
    let display = facts.imported_display.as_ref()?.parse();
    Some(display.get("run")?.get("run_id")?.as_str()?.to_owned())
}
