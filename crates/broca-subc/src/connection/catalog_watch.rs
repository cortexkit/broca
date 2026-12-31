//! Following the daemon's catalog generation, so `catalog.list` is read only when the catalog
//! changed.
//!
//! The daemon's `catalog.watch` pushes only a generation number: the current one first, then
//! each later one, possibly skipping some. It never carries the catalog itself, and it ends with
//! the socket. A connection that follows the catalog ([`SubcConnection::follow_catalog`]) keeps
//! its last `catalog.list` reply with that reply's generation and serves the reply again while
//! the latest pushed generation is the same and the socket that read it is still the current
//! one. Anything else reads `catalog.list` again: no push yet, a newer push, a reconnect, a
//! connection that doesn't follow the catalog, or a daemon that refuses the watch.
//!
//! A registered module's readiness can change without a new generation, so a held reply's
//! `ready` members may be old. Nothing broca reads from the catalog depends on them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use subc_control::{
    CatalogEntry, CatalogListReply, CatalogWatchRequest, CatalogWatchResponse, ClientControlRequest,
};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority, FLAG_SUBSCRIPTION};
use tokio::sync::{mpsc, watch};

use super::{
    catalog_entry_is_present, control_flags, ConnError, ConnResult, ConnToken, PendingRegistration,
    SubcConnection,
};
use crate::provider_catalog::ProviderCatalog;

/// The first wait before watching again after a watch ended or could not start.
const WATCH_RETRY_FIRST: Duration = Duration::from_millis(500);
/// The longest wait between attempts, reached when the daemon keeps refusing the watch.
const WATCH_RETRY_MAX: Duration = Duration::from_secs(60);

pub struct CatalogInstallation {
    pub entries: Vec<CatalogEntry>,
    pub installed: bool,
    pub complete: Option<bool>,
    pub instances: BTreeMap<String, String>,
}

/// A catalog generation on one authenticated socket. Two equal values name the same catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CatalogGeneration {
    conn: ConnToken,
    generation: u64,
}

impl CatalogGeneration {
    #[cfg(test)]
    pub(crate) fn for_test(generation: u64) -> Self {
        Self {
            conn: ConnToken(0),
            generation,
        }
    }
}

/// The last `catalog.list` reply and the generation the daemon last pushed.
#[derive(Default)]
pub(super) struct CatalogMemo {
    /// Set once [`SubcConnection::follow_catalog`] starts. Until then reads run side by side as
    /// they always did, with no shared read to wait for.
    following: AtomicBool,
    state: Mutex<MemoState>,
    /// One `catalog.list` read at a time, so callers that find the reply stale together share
    /// the next read instead of each sending one.
    read: tokio::sync::Mutex<()>,
    changes: watch::Sender<()>,
}

#[derive(Default)]
struct MemoState {
    /// The socket and generation of the latest push, while that socket's watch is open.
    pushed: Option<(ConnToken, u64)>,
    /// The last `catalog.list` reply, with the socket that read it and its generation.
    /// The reply contains parsed JSON schemas, shared through the `Arc` instead of copied.
    held: Option<(ConnToken, u64, Arc<ProviderCatalog>)>,
}

impl CatalogMemo {
    /// The held reply, when it matches the last push and no newer list has been read.
    fn current(&self, observed: Option<CatalogGeneration>) -> Option<Arc<ProviderCatalog>> {
        let observed = observed?;
        let state = self.state.lock().unwrap();
        match (&state.pushed, &state.held) {
            (Some((pushed_on, pushed)), Some((read_on, read, entries)))
                if *pushed_on == observed.conn
                    && *read_on == observed.conn
                    && pushed == read
                    && *read >= observed.generation =>
            {
                Some(Arc::clone(entries))
            }
            _ => None,
        }
    }

    fn hold(&self, read_on: ConnToken, generation: u64, entries: Arc<ProviderCatalog>) {
        self.state.lock().unwrap().held = Some((read_on, generation, entries));
    }

    fn pushed(&self, on: ConnToken, generation: u64) {
        let mut state = self.state.lock().unwrap();
        if state.pushed.replace((on, generation)) != Some((on, generation)) {
            self.changes.send_replace(());
        }
    }

    /// The watch on `on` ended: its pushes say nothing about the catalog any more.
    fn watch_ended(&self, on: ConnToken) {
        let mut state = self.state.lock().unwrap();
        if state.pushed.is_some_and(|(pushed_on, _)| pushed_on == on) {
            state.pushed = None;
        }
    }
}

impl SubcConnection {
    /// Notifications are hints to refresh a listing, not installation evidence themselves.
    pub fn catalog_changes(&self) -> watch::Receiver<()> {
        self.shared.catalog.changes.subscribe()
    }

    /// `catalog.list`: registered providers and their tools. On a connection that follows the
    /// catalog, the last reply while its generation is still current, shared rather than
    /// copied; otherwise read now.
    pub async fn catalog_list(&self) -> ConnResult<Arc<Vec<CatalogEntry>>> {
        Ok(self.provider_catalog().await?.entries())
    }

    /// An uncached roster read, including installed modules which are not running. A caller
    /// deciding whether an owner was removed must distinguish stopped from absent.
    pub async fn catalog_roster(&self) -> ConnResult<Vec<CatalogEntry>> {
        let deadline = tokio::time::Instant::now() + super::RESPONSE_TIMEOUT;
        self.read_during_upgrade(deadline, "catalog.list", || async {
            self.read_catalog_entries()
                .await
                .map(|(_, _, entries)| entries)
        })
        .await
    }

    /// Read the installation facts from the same unfiltered reply as the owner
    /// lookup. A restarting process may inherit the previous process's routing
    /// declarations, but those do not say what is now installed or enabled.
    /// The last value says whether this list can establish absence of the
    /// capability. `None` identifies older services that don't report completeness.
    pub async fn catalog_installation(
        &self,
        capability: &str,
    ) -> ConnResult<(Vec<CatalogEntry>, bool, Option<bool>)> {
        let roster = self.installation(capability, false).await?;
        Ok((roster.entries, roster.installed, roster.complete))
    }

    /// Also keep process identities from the unfiltered listing, before catalog history can
    /// supply declarations from a previous start. The catalog crate does not expose `instance`.
    pub async fn catalog_installation_with_instances(
        &self,
        capability: &str,
    ) -> ConnResult<CatalogInstallation> {
        self.installation(capability, true).await
    }

    async fn installation(
        &self,
        capability: &str,
        with_instances: bool,
    ) -> ConnResult<CatalogInstallation> {
        let deadline = tokio::time::Instant::now() + super::RESPONSE_TIMEOUT;
        self.read_during_upgrade(deadline, "catalog.list", || async {
            let (on, frame) = self.request_catalog_frame().await?;
            let mut reply = decode_listing(&frame.body)?;
            let instances = if with_instances {
                listed_instances(&frame.body)
            } else {
                BTreeMap::new()
            };
            let mut unknown = false;
            let installed = reply.modules.iter().any(|entry| {
                if entry.configured_enabled == Some(false) {
                    return false;
                }
                // Only startup can still supply a missing declaration. An unrelated
                // failed or stopped module must not delay every spending check.
                unknown |=
                    super::catalog_history::is_transitioning(entry) && entry.capabilities.is_none();
                crate::catalog_entry_provides(entry, capability)
            });
            let complete = reply
                .catalog_complete
                .map(|all| all && (installed || !unknown));
            self.observe_roster(on, &mut reply, true)?;
            Ok(CatalogInstallation {
                entries: reply.modules,
                installed,
                complete,
                instances,
            })
        })
        .await
    }

    pub(crate) async fn provider_catalog(&self) -> ConnResult<Arc<ProviderCatalog>> {
        // A model can finish its step while the tool consumer is still authenticating its
        // replacement socket.
        // Batch setup reads the catalog before opening a tool route, so that read also needs
        // to outwait the switch. Never substitute an empty catalog for the lost socket.
        let deadline = tokio::time::Instant::now() + super::RESPONSE_TIMEOUT;
        self.read_during_upgrade(deadline, "catalog.list", || self.catalog_list_once())
            .await
    }

    async fn catalog_list_once(&self) -> ConnResult<Arc<ProviderCatalog>> {
        let memo = &self.shared.catalog;
        if !memo.following.load(Ordering::Acquire) {
            return self
                .read_catalog()
                .await
                .map(|(_, _, entries)| Arc::new(entries));
        }
        if let Some(entries) = memo.current(self.observed_catalog_generation()) {
            return Ok(entries);
        }
        let _read = memo.read.lock().await;
        if let Some(entries) = memo.current(self.observed_catalog_generation()) {
            return Ok(entries);
        }
        let (read_on, generation, entries) = self.read_catalog().await?;
        let entries = Arc::new(entries);
        memo.hold(read_on, generation, Arc::clone(&entries));
        Ok(entries)
    }

    /// Follow the daemon's catalog generation for as long as this connection lives, so
    /// [`Self::catalog_list`] reads the catalog again only when it changed. A watch that ends
    /// (a reconnect, a refusal, a daemon without `catalog.watch`) is opened again after a wait
    /// that grows to a minute; until then every `catalog_list` reads, as it does on a connection
    /// that doesn't follow.
    pub fn follow_catalog(self: &Arc<Self>) {
        if self.shared.catalog.following.swap(true, Ordering::AcqRel) {
            return;
        }
        let connection = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut retry = WATCH_RETRY_FIRST;
            // The watch holds the connection only while it opens and while it records a push,
            // so the connection still closes when its last owner drops it, which ends the watch.
            while let Some(ended) = Self::watch_catalog(&connection).await {
                match ended {
                    // A watch that delivered pushes was working: the next one starts soon.
                    Ok(true) => retry = WATCH_RETRY_FIRST,
                    Ok(false) => {}
                    Err(error) => {
                        tracing::debug!(target: "subc.catalog", %error, "catalog watch ended")
                    }
                }
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(WATCH_RETRY_MAX);
            }
        });
    }

    /// One `catalog.watch` on the current socket, recording each pushed generation until the
    /// feed ends. True when the feed delivered at least one push; `None` once the connection is
    /// gone.
    async fn watch_catalog(connection: &Weak<Self>) -> Option<ConnResult<bool>> {
        let (on, _registration, mut rx) = match connection.upgrade()?.open_catalog_watch().await {
            Ok(opened) => opened,
            Err(error) => return Some(Err(error)),
        };
        let mut delivered = false;
        let ended = loop {
            // The registration is dropped with the socket, which ends this read with `None`.
            let Some(frame) = rx.recv().await else {
                break Ok(delivered);
            };
            let owner = connection.upgrade()?;
            match frame.header.ty {
                FrameType::Response => {
                    match serde_json::from_slice::<CatalogWatchResponse>(&frame.body) {
                        Ok(push) => {
                            owner.shared.catalog.pushed(on, push.generation);
                            delivered = true;
                        }
                        Err(error) => {
                            break Err(ConnError::Protocol(format!(
                                "decode catalog.watch push: {error}"
                            )))
                        }
                    }
                    if frame.header.flags.is_last() {
                        break Ok(delivered);
                    }
                }
                FrameType::Error => {
                    let refusal = serde_json::from_slice::<ErrorBody>(&frame.body)
                        .map(|body| format!("{}: {}", body.code, body.message))
                        .unwrap_or_else(|_| "undecodable refusal".into());
                    break Err(ConnError::Protocol(format!(
                        "catalog.watch refused: {refusal}"
                    )));
                }
                _ => break Ok(delivered),
            }
        };
        connection.upgrade()?.shared.catalog.watch_ended(on);
        Some(ended)
    }

    /// Send `catalog.watch` on the current socket: the socket, and the registration and
    /// receiver its pushes arrive on.
    async fn open_catalog_watch(
        &self,
    ) -> ConnResult<(
        ConnToken,
        PendingRegistration,
        mpsc::UnboundedReceiver<Frame>,
    )> {
        let body = serde_json::to_vec(&CatalogWatchRequest::new())
            .map_err(|e| ConnError::Transport(e.to_string()))?;
        let corr = self.next_corr();
        let (runtime, registration, rx) = self.register_subscription((0, 0, corr))?;
        let flags = Flags(Flags::new(false, Priority::Passive, false).0 | FLAG_SUBSCRIPTION);
        let frame = Frame::build(FrameType::Request, flags, 0, 0, corr, body)
            .map_err(|e| ConnError::Transport(e.to_string()))?;
        self.send(&runtime, frame).await?;
        Ok((runtime.conn, registration, rx))
    }

    /// Read `catalog.list` now, with the socket that answered and the reply's generation.
    async fn read_catalog(&self) -> ConnResult<(ConnToken, u64, ProviderCatalog)> {
        let (conn, generation, mut modules) = self.read_catalog_entries().await?;
        modules.retain(catalog_entry_is_present);
        Ok((
            conn,
            generation,
            ProviderCatalog::observe(modules, Arc::clone(&self.shared.route_declarations)),
        ))
    }

    async fn read_catalog_entries(&self) -> ConnResult<(ConnToken, u64, Vec<CatalogEntry>)> {
        let (on, mut reply) = self.read_catalog_frame().await?;
        self.observe_roster(on, &mut reply, false)?;
        Ok((on, reply.generation, reply.modules))
    }

    fn observe_roster(
        &self,
        on: ConnToken,
        reply: &mut CatalogListReply,
        require_current: bool,
    ) -> ConnResult<()> {
        let mut current = self.shared.current.lock().unwrap();
        if current.runtime.conn != on || !current.active {
            return Err(ConnError::Transport(
                "catalog.list reply arrived on a disconnected socket".into(),
            ));
        }
        if require_current && reply.generation < current.catalog_history.generation() {
            return Err(ConnError::Transport(
                "a newer catalog.list reply arrived first".into(),
            ));
        }
        current
            .catalog_history
            .observe(reply.generation, &mut reply.modules);
        Ok(())
    }

    async fn read_catalog_frame(&self) -> ConnResult<(ConnToken, CatalogListReply)> {
        let (on, frame) = self.request_catalog_frame().await?;
        Ok((on, decode_listing(&frame.body)?))
    }

    async fn request_catalog_frame(&self) -> ConnResult<(ConnToken, Frame)> {
        let body = serde_json::to_vec(&ClientControlRequest::CatalogList { module_id: None })
            .map_err(|e| ConnError::Transport(e.to_string()))?;
        let corr = self.next_corr();
        let (runtime, registration, mut rx) = self.register_control((0, 0, corr), false)?;
        let frame = Frame::build(FrameType::Request, control_flags(), 0, 0, corr, body)
            .map_err(|e| ConnError::Transport(e.to_string()))?;
        let frame = self
            .control_exchange(
                &runtime,
                registration,
                &mut rx,
                frame,
                super::RESPONSE_TIMEOUT,
            )
            .await?;
        Ok((runtime.conn, frame))
    }

    /// The newest catalog read on the socket new requests go to now.
    fn observed_catalog_generation(&self) -> Option<CatalogGeneration> {
        let current = self.shared.current.lock().unwrap();
        current.active.then_some(CatalogGeneration {
            conn: current.runtime.conn,
            generation: current.catalog_history.generation(),
        })
    }

    /// The latest catalog generation reported by the watch or a newer list on the same socket.
    /// Without a live watch that has pushed, a list's generation alone can't vouch for a cache.
    pub(crate) fn catalog_generation(&self) -> Option<CatalogGeneration> {
        let memo = &self.shared.catalog;
        if !memo.following.load(Ordering::Acquire) {
            return None;
        }
        let observed = self.observed_catalog_generation()?;
        let pushed = memo.state.lock().unwrap().pushed;
        pushed
            .filter(|(on, _)| *on == observed.conn)
            .map(|(conn, generation)| CatalogGeneration {
                conn,
                generation: generation.max(observed.generation),
            })
    }
}

fn decode_listing(bytes: &[u8]) -> ConnResult<CatalogListReply> {
    serde_json::from_slice(bytes)
        .map_err(|error| ConnError::Protocol(format!("decode catalog.list: {error}")))
}

fn listed_instances(bytes: &[u8]) -> BTreeMap<String, String> {
    #[derive(serde::Deserialize)]
    struct Roster {
        modules: Vec<Module>,
    }
    #[derive(serde::Deserialize)]
    struct Module {
        module_id: String,
        instance: Option<serde_json::Value>,
    }
    let Ok(roster) = serde_json::from_slice::<Roster>(bytes) else {
        return BTreeMap::new();
    };
    roster
        .modules
        .into_iter()
        .filter_map(|row| {
            let instance = row.instance?;
            match instance {
                serde_json::Value::String(ref id) if !id.is_empty() => {}
                serde_json::Value::Number(_) => {}
                _ => return None,
            }
            Some((row.module_id, instance.to_string()))
        })
        .collect()
}

#[test]
fn spend_check_damaged_instance_identity_comes_from_the_current_raw_listing() {
    let raw = br#"{"modules":[{"module_id":"tracker","instance":"one"},{"module_id":"missing"},{"module_id":"nonsense","instance":{}},{"module_id":"reuse","instance":12}]}"#;
    assert_eq!(
        listed_instances(raw),
        BTreeMap::from([
            ("tracker".into(), "\"one\"".into()),
            ("reuse".into(), "12".into()),
        ])
    );
    assert!(listed_instances(br#"{"modules":[{"module_id":"tracker"}]}"#).is_empty());
}

#[cfg(test)]
#[path = "catalog_watch_tests.rs"]
mod tests;
