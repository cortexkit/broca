//! Durable state separate from the catalog copy. A staged file is never a saved observation.

use super::*;
use std::io::{BufReader, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};

use broca_records::fs_ops;
use broca_session_store::durable;
use futures::stream::{FuturesUnordered, StreamExt as _};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

pub(super) const FILE: &str = "catalog-trust-state.json";
const RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_STAGING: usize = 2;
const CLOSED: u64 = u64::MAX;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
enum Format {
    #[default]
    #[serde(rename = "broca-catalog-trust-state/v1")]
    V1,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum LastTrust {
    #[default]
    Unobserved,
    Record(CatalogTrust),
    WithdrawalRefusal,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct SavedTrust {
    format: Format,
    pub last_trust: LastTrust,
    pub legacy_confirmed: bool,
    pub ever_observed: bool,
    pub remembered_withdrawal: bool,
}

#[derive(Clone)]
struct Save {
    revision: u64,
    value: SavedTrust,
}

#[cfg(test)]
type BeforePublish = dyn Fn(&SavedTrust) -> io::Result<()> + Send + Sync;

pub(super) struct DiskStore {
    root: PathBuf,
    // Only writers acquire this mutex, so checking trust never waits behind a disk sync.
    publish: Mutex<()>,
    wanted: AtomicU64,
    #[cfg(test)]
    pub before_publish: Box<BeforePublish>,
}

impl DiskStore {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            publish: Mutex::new(()),
            wanted: AtomicU64::new(0),
            #[cfg(test)]
            before_publish: Box::new(|_| Ok(())),
        }
    }

    pub fn load(&self) -> io::Result<SavedTrust> {
        let file = match broca_owner_only::OpenOptions::new()
            .read(true)
            .open(self.root.join(FILE))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(SavedTrust::default())
            }
            Err(error) => return Err(error),
        };
        serde_json::from_reader(BufReader::new(file)).map_err(io::Error::other)
    }

    fn write(&self, save: &Save, durable: &watch::Sender<u64>) -> io::Result<bool> {
        static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
        let temp = self.root.join(format!(
            ".{FILE}.{}.{}.tmp",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        let result = (|| {
            let bytes = serde_json::to_vec(&save.value).map_err(io::Error::other)?;
            file.write_all(&bytes)?;
            durable::sync(&file)?;
            drop(file);
            #[cfg(test)]
            (self.before_publish)(&save.value)?;
            let _publishing = self.publish.lock().unwrap();
            if self.wanted.load(Ordering::Acquire) != save.revision {
                return Ok(false);
            }
            fs_ops::rename(&temp, self.root.join(FILE))?;
            durable::sync_dir(&self.root)?;
            // Confirm before releasing the publication slot, so an observation after this
            // commit sees the durable revision without waiting for the retry task to run.
            durable.send_replace(save.revision);
            Ok(true)
        })();
        if !matches!(result, Ok(true)) {
            let _ = fs_ops::remove_file(temp);
        }
        result
    }
}

pub(super) struct StoreWriter {
    disk: Arc<DiskStore>,
    saves: watch::Sender<Option<Save>>,
    durable: watch::Receiver<u64>,
    task: tokio::task::JoinHandle<()>,
}

impl StoreWriter {
    pub fn start(disk: Arc<DiskStore>) -> Self {
        let (saves, requested) = watch::channel(None);
        let (complete, durable) = watch::channel(0);
        let task = tokio::spawn(write_loop(disk.clone(), requested, complete));
        Self {
            disk,
            saves,
            durable,
            task,
        }
    }

    pub fn save(&self, revision: u64, value: SavedTrust) {
        self.disk.wanted.store(revision, Ordering::Release);
        self.saves.send_replace(Some(Save { revision, value }));
    }

    pub fn durable_revision(&self) -> u64 {
        *self.durable.borrow()
    }

    pub fn completions(&self) -> watch::Receiver<u64> {
        self.durable.clone()
    }
}

impl Drop for StoreWriter {
    fn drop(&mut self) {
        self.disk.wanted.store(CLOSED, Ordering::Release);
        self.task.abort();
    }
}

async fn write_loop(
    disk: Arc<DiskStore>,
    mut requested: watch::Receiver<Option<Save>>,
    durable: watch::Sender<u64>,
) {
    let mut writes = FuturesUnordered::new();
    let mut attempted = 0;
    let mut retry_at = None;
    loop {
        let latest = requested.borrow_and_update().clone();
        if writes.len() < MAX_STAGING {
            if let Some(save) = latest.filter(|save| save.revision != attempted) {
                attempted = save.revision;
                retry_at = None;
                writes.push(write_once(disk.clone(), save, durable.clone()));
            }
        }
        tokio::select! {
            changed = requested.changed() => {
                if changed.is_err() { return; }
            }
            Some((revision, result)) = writes.next() => match result {
                Ok(_) => {} // Either committed or superseded before publication.
                Err(error) if attempted == revision => {
                    log_catalog_trust_save_failed(&error);
                    retry_at = Some(Instant::now() + RETRY_DELAY);
                }
                Err(_) => {}
            },
            () = sleep_until(retry_at.unwrap_or_else(Instant::now)), if retry_at.is_some() => {
                attempted = 0;
                retry_at = None;
            }
        }
    }
}

async fn write_once(
    disk: Arc<DiskStore>,
    save: Save,
    durable: watch::Sender<u64>,
) -> (u64, io::Result<bool>) {
    let revision = save.revision;
    let (send, receive) = oneshot::channel();
    let result = match broca_owner_only::thread::spawn_named("catalog-trust-write", move || {
        let _ = send.send(disk.write(&save, &durable));
    }) {
        Ok(_) => receive
            .await
            .unwrap_or_else(|_| Err(io::Error::other("catalog trust writer stopped"))),
        Err(error) => Err(error),
    };
    (revision, result)
}

/// Kept outside `tokio::select!` because the log-manifest scanner skips macro token streams.
fn log_catalog_trust_save_failed(error: &std::io::Error) {
    tracing::warn!(target: "catalog", %error, "could not save catalog trust state; retrying");
}
