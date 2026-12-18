//! `auth.watch_scoped`: the vault's held notice that this caller's scoped inventory changed.
//!
//! The watch is an ordinary request held open on a management route of its own, so ending it
//! (dropping the [`ScopedWatch`]) closes that route without touching the route the credential
//! reads share. Each notice carries only digests (`view` for the `credential.list_scoped` view,
//! `keys` for the signing and KEM rows), never the inventory itself: a caller that learns of a
//! change reads the listing again. The notice decoder and the tracker that says when to re-read
//! are claustrum's own client types, re-exported here so broca has one copy of each.
//!
//! The ways a watch ends, as the vault's contract sets them out:
//!
//! - a terminal `RESPONSE` carrying a `credential.list_scoped` refusal: this caller may not
//!   watch, and must not reopen for that refusal ([`ScopedWatchEvent::Refused`]);
//! - an `ERROR` with code `unknown_method`: a vault that predates the watch, so the caller
//!   keeps polling the listing instead ([`ScopedWatchEvent::Unsupported`]);
//! - `STREAM_END`: the vault ended the watch (a drain, a shutdown, a replacing watch), so the
//!   caller re-reads the listing and watches again ([`ScopedWatchEvent::Ended`]);
//! - anything else (a lost route or connection, a full local queue, a notice or reply that
//!   doesn't decode): the caller reconnects, re-reads and watches again
//!   ([`ScopedWatchEvent::Lost`]).

use super::*;
use crate::connection::SubscribeEvent;

pub use cortexkit_claustrum_client::{WatchAction, WatchNotice, WatchTracker};

const WATCH_SCOPED_OP: &str = "auth.watch_scoped";

/// One event of a scoped-inventory watch. Every event but `Notice` ends the watch.
#[derive(Debug)]
pub enum ScopedWatchEvent {
    Notice(WatchNotice),
    /// The vault refused the watch with the same body it refuses `credential.list_scoped`.
    Refused(VaultError),
    /// The vault doesn't serve `auth.watch_scoped`.
    Unsupported,
    /// The vault ended the watch.
    Ended,
    /// The watch broke for a reason on broca's side of the vault; the text says which.
    Lost(String),
}

/// A held `auth.watch_scoped` request and the route dedicated to it. Dropping it closes the
/// route, which also stops the watch on the vault and frees its slot there.
pub struct ScopedWatch {
    conn: Arc<dyn VaultConnection>,
    route: RouteHandle,
    stream: Option<crate::connection::SubscribeStream>,
    ended: bool,
}

impl ScopedWatch {
    fn new(
        conn: Arc<dyn VaultConnection>,
        route: RouteHandle,
        stream: crate::connection::SubscribeStream,
    ) -> Self {
        Self {
            conn,
            route,
            stream: Some(stream),
            ended: false,
        }
    }

    /// The next event. After any event but a notice, the watch is over and every later call
    /// answers `Lost`.
    pub async fn next(&mut self) -> ScopedWatchEvent {
        let Some(stream) = self.stream.as_mut().filter(|_| !self.ended) else {
            return ScopedWatchEvent::Lost("the watch already ended".into());
        };
        let event = match stream.next_event().await {
            Ok(SubscribeEvent::Data(body)) => match WatchNotice::decode(&body) {
                Ok(notice) => return ScopedWatchEvent::Notice(notice),
                // The notice's bytes are not echoed: nothing about them is useful in a log.
                Err(_) => ScopedWatchEvent::Lost("a watch notice did not decode".into()),
            },
            Ok(SubscribeEvent::Response(body)) => refusal(&body),
            Ok(SubscribeEvent::Error(error)) if error.code() == "unknown_method" => {
                ScopedWatchEvent::Unsupported
            }
            Ok(SubscribeEvent::Error(error)) => {
                ScopedWatchEvent::Lost(format!("the watch was refused: {error}"))
            }
            Ok(SubscribeEvent::End) => ScopedWatchEvent::Ended,
            Err(error) => ScopedWatchEvent::Lost(error.to_string()),
        };
        self.ended = true;
        event
    }
}

/// A terminal `RESPONSE` on the watch: a refusal when it decodes as `credential.list_scoped`'s
/// refusal, and contract drift otherwise.
fn refusal(body: &[u8]) -> ScopedWatchEvent {
    let refused = decode_reply_json(body)
        .ok()
        .filter(|reply| reply.get("result").and_then(|r| r.get("error")).is_some())
        .and_then(|reply| decode_list_scoped_reply(&reply).err());
    match refused {
        Some(error) => ScopedWatchEvent::Refused(error),
        None => ScopedWatchEvent::Lost("the watch was answered with an unexpected reply".into()),
    }
}

impl Drop for ScopedWatch {
    fn drop(&mut self) {
        let Some(stream) = self.stream.take() else {
            return;
        };
        if !stream.is_finished() {
            // Dropping a stream whose request is still held sends the route's GOODBYE itself.
            drop(stream);
            return;
        }
        // The request ended, but its route is still open on the daemon: close it. The stream
        // is dropped only after the close, since dropping it forgets the route locally.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let conn = Arc::clone(&self.conn);
        let route = self.route;
        runtime.spawn(async move {
            let _ = conn.route_close(&route).await;
            drop(stream);
        });
    }
}

impl VaultClient {
    /// Open `auth.watch_scoped` on a management route of its own, with the module and bind
    /// identity every other vault call uses. Refused locally, with nothing sent, when this
    /// process has no consumer identity, as [`Self::list_scoped`] is: an anonymous watch would
    /// cover no grant.
    pub async fn watch_scoped(&self) -> Result<ScopedWatch, VaultError> {
        self.require_consumer_identity("(every credential: auth.watch_scoped)")?;
        let body = serde_json::to_vec(&serde_json::json!({
            "method": WATCH_SCOPED_OP,
            "params": {},
        }))
        .map_err(|e| VaultError::Protocol(format!("encode {WATCH_SCOPED_OP}: {e}")))?;
        let route = self.resolve_route().await?;
        match self.conn.subscribe(&route, body).await {
            Ok(stream) => Ok(ScopedWatch::new(Arc::clone(&self.conn), route, stream)),
            Err(error) => {
                if !route_failure_is_known_dead(&error) {
                    self.close_route_best_effort(route);
                }
                Err(map_conn_err(error))
            }
        }
    }
}

#[cfg(test)]
#[path = "scoped_watch_tests.rs"]
mod tests;
