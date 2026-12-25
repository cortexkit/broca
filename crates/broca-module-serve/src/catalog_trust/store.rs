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
/// The wait before a failed save is tried again. It doubles up to `MAX_RETRY_DELAY` while saves
/// keep failing: each failure writes a log line, and the usual cause is a full disk.
const RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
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
    /// Set while a process that enforces trust runs, and cleared only by its clean shutdown.
    /// A start that finds it knows that the last process may have seen a withdrawal it could
    /// not save.
    #[serde(default)]
    pub process_open: bool,
    /// Only a list that is current on a verified record may be used. A crash or an unreadable
    /// store sets this, and it lasts until a verified record permits the saved list.
    #[serde(default)]
    pub verification_required: bool,
}

impl SavedTrust {
    /// What replaces a store that could not be read: nothing is known, so nothing is permitted
    /// without a verified record.
    pub fn after_unreadable_store() -> Self {
        Self {
            verification_required: true,
            ..Default::default()
        }
    }
}

#[derive(Clone)]
struct Save {
    revision: u64,
    value: SavedTrust,
}

#[cfg(any(test, feature = "test-clock"))]
type BeforePublish = dyn Fn(&SavedTrust) -> io::Result<()> + Send + Sync;

pub(super) struct DiskStore {
    root: PathBuf,
    // Only writers acquire this mutex, so checking trust never waits behind a disk sync.
    publish: Mutex<()>,
    wanted: AtomicU64,
    #[cfg(any(test, feature = "test-clock"))]
    pub before_publish: Box<BeforePublish>,
    /// Runs once the new file is in place but not yet synced.
    #[cfg(any(test, feature = "test-clock"))]
    pub before_dir_sync: Box<BeforePublish>,
}

impl DiskStore {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            publish: Mutex::new(()),
            wanted: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-clock"))]
            before_publish: Box::new(|_| Ok(())),
            #[cfg(any(test, feature = "test-clock"))]
            before_dir_sync: Box::new(|_| Ok(())),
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
            #[cfg(any(test, feature = "test-clock"))]
            (self.before_publish)(&save.value)?;
            let _publishing = self.publish.lock().unwrap();
            if self.wanted.load(Ordering::Acquire) != save.revision {
                return Ok(false);
            }
            fs_ops::rename(&temp, self.root.join(FILE))?;
            #[cfg(any(test, feature = "test-clock"))]
            (self.before_dir_sync)(&save.value)?;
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

    /// Save `value` before any reader uses this root, so that a test starts with its state on
    /// disk without passing through the store's test hooks.
    #[cfg(any(test, feature = "test-clock"))]
    pub fn save_before_start(&self, value: SavedTrust) {
        let save = Save { revision: 0, value };
        let disk = Self::new(self.root.clone());
        assert!(disk.write(&save, &watch::channel(0).0).unwrap());
    }
}

pub(super) struct StoreWriter {
    disk: Arc<DiskStore>,
    saves: watch::Sender<Option<Save>>,
    durable: watch::Receiver<u64>,
    /// Write attempts whose thread has not ended, including those a newer save has overtaken.
    running: watch::Receiver<usize>,
    task: tokio::task::JoinHandle<()>,
}

impl StoreWriter {
    pub fn start(disk: Arc<DiskStore>) -> Self {
        let (saves, requested) = watch::channel(None);
        let (complete, durable) = watch::channel(0);
        let (count, running) = watch::channel(0);
        let task = tokio::spawn(write_loop(disk.clone(), requested, complete, count));
        Self {
            disk,
            saves,
            durable,
            running,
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

    pub fn running(&self) -> watch::Receiver<usize> {
        self.running.clone()
    }

    /// The newest state handed over to be written, whether or not a write of it has begun.
    #[cfg(test)]
    pub fn requested(&self) -> Option<SavedTrust> {
        self.saves.borrow().as_ref().map(|save| save.value.clone())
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
    running: watch::Sender<usize>,
) {
    let mut writes = FuturesUnordered::new();
    let mut attempted = 0;
    let mut retry_at = None;
    let mut retry_delay = RETRY_DELAY;
    loop {
        let latest = requested.borrow_and_update().clone();
        if writes.len() < MAX_STAGING {
            if let Some(save) = latest.filter(|save| save.revision != attempted) {
                attempted = save.revision;
                retry_at = None;
                writes.push(write_once(disk.clone(), save, durable.clone()));
            }
        }
        running.send_replace(writes.len());
        tokio::select! {
            changed = requested.changed() => {
                if changed.is_err() { return; }
            }
            Some((revision, result)) = writes.next() => match result {
                Ok(committed) => {
                    // Otherwise a newer save overtook this one before publication.
                    if committed {
                        retry_delay = RETRY_DELAY;
                    }
                }
                Err(error) if attempted == revision => {
                    log_catalog_trust_save_failed(&error);
                    retry_at = Some(Instant::now() + retry_delay);
                    retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A disk that stays full must not be filled further by broca's own log, which gets a line
    /// for each failed save. The first tries stay quick, so a short fault costs nothing. Once the
    /// disk has room again the save comes within half a minute, however long the disk was full,
    /// and the next fault starts with quick tries again.
    #[tokio::test(start_paused = true)]
    async fn a_save_that_keeps_failing_is_tried_less_and_less_often() {
        let root = broca_test_support::scratch_root()
            .join(format!("catalog-trust-retry-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let (attempts, mut attempted) = watch::channel(0_u32);
        let full = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut disk = DiskStore::new(root.clone());
        disk.before_publish = Box::new({
            let full = full.clone();
            move |_| {
                attempts.send_modify(|count| *count += 1);
                if full.load(Ordering::SeqCst) {
                    return Err(io::Error::from(io::ErrorKind::StorageFull));
                }
                Ok(())
            }
        });
        let writer = StoreWriter::start(Arc::new(disk));
        let began = Instant::now();
        writer.save(1, SavedTrust::default());
        attempted.wait_for(|count| *count >= 3).await.unwrap();
        assert!(began.elapsed() < Duration::from_secs(1));
        attempted.wait_for(|count| *count >= 12).await.unwrap();
        assert!(
            began.elapsed() > Duration::from_secs(80),
            "twelve tries took only {:?}",
            began.elapsed()
        );

        while began.elapsed() < Duration::from_secs(60 * 60) {
            let tried = *attempted.borrow_and_update();
            attempted.wait_for(|count| *count > tried).await.unwrap();
        }
        full.store(false, Ordering::SeqCst);
        let room = Instant::now();
        let mut saved = writer.completions();
        saved.wait_for(|revision| *revision == 1).await.unwrap();
        assert!(
            room.elapsed() <= Duration::from_secs(30),
            "the save came {:?} after there was room",
            room.elapsed()
        );

        // The writer has to have seen its success before the next fault begins.
        let mut running = writer.running();
        running.wait_for(|count| *count == 0).await.unwrap();
        full.store(true, Ordering::SeqCst);
        let tried = *attempted.borrow_and_update();
        let again = Instant::now();
        writer.save(2, SavedTrust::default());
        attempted
            .wait_for(|count| *count >= tried + 3)
            .await
            .unwrap();
        assert!(
            again.elapsed() < Duration::from_secs(1),
            "three tries of a new fault took {:?}",
            again.elapsed()
        );
        drop(writer);
        let _ = std::fs::remove_dir_all(root);
    }
}
