//! Bounded observations of Model Catalog trust, independent of catalog refresh.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_protocol::BindIdentity;
use broca_subc::{RouteHandle, SubcConnection};
use fusiform_protocol::{
    catalog_trust_path, read_catalog_trust, CatalogTrust, CatalogTrustStatus, StatusResponse,
};
use serde_json::Value;
use tokio::sync::{oneshot, Semaphore};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::catalog_refresh::{unwrap_tool_response, FUSIFORM_MODULE_ID};
use crate::state_root::data_home_with;

/// Whether the served program stops requests, runs and sends whose model list isn't trusted. This
/// one switch covers every such check, so that no build enforces only part of them: a person
/// must never be refused before the waiting, the retries and the error texts for it are there.
/// Every request to a provider, every new send and every queued send whose turn has come ask their
/// check already. Before this is turned on, a fork must refuse a question whose list was replaced,
/// System One must read its prices again from the new list, and the test rigs that start the real
/// daemon need a verified trust record, because without one every model call is refused.
pub const ENFORCED: bool = false;

const STATUS_TOOL: &str = "catalog.status";
const FILE_BUDGET: Duration = Duration::from_millis(100);
const FILE_RETRY_INTERVAL: Duration = Duration::from_millis(10);
const STATUS_BUDGET: Duration = Duration::from_millis(800);
const CHECK_WINDOW: Duration = Duration::from_secs(1);

type FileRead = dyn Fn(&Path) -> io::Result<CatalogTrust> + Send + Sync;
static FILE_SLOT: OnceLock<Arc<Semaphore>> = OnceLock::new();

/// A raw observation. Only a genuine status with no trust field can confirm legacy use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TrustObservation {
    Record(CatalogTrust),
    Legacy,
    InvalidStatus,
    NoAnswer,
    WithdrawalRefusal,
}

#[async_trait::async_trait]
trait StatusRequest: Send + Sync {
    async fn request(&self, deadline: Instant) -> Option<Value>;
}

struct SubcStatus {
    connection: Arc<SubcConnection>,
    identity: BindIdentity,
    route: Mutex<Option<RouteHandle>>,
}

#[async_trait::async_trait]
impl StatusRequest for SubcStatus {
    async fn request(&self, deadline: Instant) -> Option<Value> {
        let cached = *self.route.lock().unwrap();
        let route = match cached.filter(|route| self.connection.route_is_open(route)) {
            Some(route) => route,
            None => {
                let route = self
                    .connection
                    .route_open(FUSIFORM_MODULE_ID, &self.identity)
                    .await
                    .ok()?;
                if Instant::now() >= deadline {
                    return None;
                }
                *self.route.lock().unwrap() = Some(route);
                route
            }
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        // This is a module operation, not a model's tool call. It has no provider-minted id.
        self.connection
            .tool_call_with_deadline(&route, STATUS_TOOL, &serde_json::json!({}), None, remaining)
            .await
            .ok()
    }
}

pub(crate) struct CatalogTrustSource {
    path: Option<PathBuf>,
    file_read: Arc<FileRead>,
    file_slot: Arc<Semaphore>,
    status: Box<dyn StatusRequest>,
}

impl CatalogTrustSource {
    /// Resolve the file path without reading it or opening a status route.
    pub(crate) fn new(connection: Arc<SubcConnection>, identity: BindIdentity) -> Self {
        Self {
            path: trust_path_with(|key| std::env::var_os(key)),
            file_read: Arc::new(read_catalog_trust),
            file_slot: FILE_SLOT
                .get_or_init(|| Arc::new(Semaphore::new(1)))
                .clone(),
            status: Box::new(SubcStatus {
                connection,
                identity,
                route: Mutex::new(None),
            }),
        }
    }

    /// Observe the file first, then make at most one status request. `started_at` is the
    /// monotonic start of this check, including when there is no usable file path.
    pub(crate) async fn observe(&self, started_at: Instant) -> TrustObservation {
        if let Some(record) = self.read_file(started_at + FILE_BUDGET).await {
            return TrustObservation::Record(record);
        }
        let now = Instant::now();
        let deadline = (now + STATUS_BUDGET).min(started_at + CHECK_WINDOW);
        if now >= deadline {
            return TrustObservation::NoAnswer;
        }
        let observation = timeout_at(deadline, async {
            self.status
                .request(deadline)
                .await
                .map_or(TrustObservation::NoAnswer, decode_status)
        })
        .await;
        // A ready reply can win over the timer if both become ready before we are polled.
        if Instant::now() >= deadline {
            return TrustObservation::NoAnswer;
        }
        observation.unwrap_or(TrustObservation::NoAnswer)
    }

    async fn read_file(&self, deadline: Instant) -> Option<CatalogTrust> {
        let path = self.path.as_ref()?;
        while Instant::now() < deadline {
            // Contention means another call may be stuck. Do not queue behind it or start
            // another, even if the check that launched it already gave up waiting.
            let slot = self.file_slot.clone().try_acquire_owned().ok()?;
            let (send, receive) = oneshot::channel();
            let read = Arc::clone(&self.file_read);
            let path = path.clone();
            // An uninterruptible file read must not keep Tokio's blocking pool alive at shutdown.
            broca_owner_only::thread::spawn_named("catalog-trust-read", move || {
                let result = read(&path);
                drop(slot);
                // A check that timed out has dropped its receiver. The late result is discarded.
                let _ = send.send(result);
            })
            .ok()?;
            let result = timeout_at(deadline, receive).await.ok()?.ok()?;
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            if let Ok(record) = result {
                return Some(record);
            }
            sleep_until((now + FILE_RETRY_INTERVAL).min(deadline)).await;
        }
        None
    }
}

fn trust_path_with(env: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let (data_home, _) = data_home_with(&env)?;
    data_home
        .is_absolute()
        .then(|| catalog_trust_path(&data_home.join("cortexkit")))
}

fn decode_status(value: Value) -> TrustObservation {
    if value.get("code").is_some() {
        return TrustObservation::NoAnswer;
    }
    let Ok((mut body, false)) = unwrap_tool_response(value, STATUS_TOOL) else {
        return TrustObservation::NoAnswer;
    };
    let Some(object) = body.as_object_mut() else {
        return TrustObservation::NoAnswer;
    };
    if object.contains_key("code") {
        return TrustObservation::NoAnswer;
    }
    // Validate the status shape independently: null is a present trust member even
    // though StatusResponse by itself decodes it the same way as an absent member.
    let raw_trust = object.remove("trust");
    if serde_json::from_value::<StatusResponse>(body).is_err() {
        return TrustObservation::NoAnswer;
    }
    match raw_trust {
        None => TrustObservation::Legacy,
        Some(value) => match serde_json::from_value::<CatalogTrustStatus>(value) {
            Ok(status) => TrustObservation::Record(status.trust),
            Err(_) => TrustObservation::InvalidStatus,
        },
    }
}

mod decision;
mod reader;
mod send_check;
mod send_list;
mod store;
#[cfg(any(test, feature = "test-clock"))]
mod test_trust;
#[cfg(test)]
mod tests;

pub(crate) use decision::{CatalogData, DataUse, TrustDecision};
pub use reader::CatalogTrustReader;
pub(crate) use reader::TrustCheck;
pub use send_check::{next_request_withdrawn, ForkListCheck, FrozenListId};
pub use send_list::{ListSource, SendList};
#[cfg(any(test, feature = "test-clock"))]
pub use test_trust::{TestTrust, TestTrustSave};
