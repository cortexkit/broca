//! The daemon clock the retention and fork cases move, and the check that an expired session is
//! gone from the session store.

use super::*;
use std::io;

/// How long a clock move waits for the retention pass to delete a session that came due.
const DELETION_WAIT: Duration = Duration::from_secs(60);
const DELETION_POLL_INTERVAL: Duration = Duration::from_millis(25);

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(windows)]
async fn replace_clock_with_retry(
    mut rename: impl FnMut() -> std::io::Result<()>,
) -> std::io::Result<()> {
    // The daemon opens test-clock with std's default delete sharing, but Windows can still
    // refuse a replacement while a handle is open. Retry only the atomic rename, so each
    // reader sees a complete control file even when replacement has to wait for a handle.
    const ACCESS_DENIED: i32 = 5;
    const SHARING_VIOLATION: i32 = 32;
    for _ in 0..10 {
        match rename() {
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(ACCESS_DENIED | SHARING_VIOLATION)
                ) =>
            {
                sleep(Duration::from_millis(10)).await;
            }
            result => return result,
        }
    }
    rename()
}

/// How many lines across the daemon's log files under `logs` contain `text`.
fn log_count(logs: &Path, text: &str) -> usize {
    std::fs::read_dir(logs)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| std::fs::read_to_string(entry.path()).ok())
        .map(|log| log.lines().filter(|line| line.contains(text)).count())
        .sum()
}

impl BrocaSubject {
    pub(super) async fn advance_retention(
        &self,
        session: &str,
        milliseconds: u64,
    ) -> Result<(), HarnessError> {
        self.advance_session_clock(session, milliseconds, true)
            .await
    }

    pub(super) async fn advance_fork_time(
        &self,
        session: &str,
        milliseconds: u64,
    ) -> Result<(), HarnessError> {
        self.advance_session_clock(session, milliseconds, false)
            .await
    }

    /// Move the daemon's clock `milliseconds` past where it reads now, and wait for a retention
    /// pass that ran after the move. When `retained` and the session's retention comes due by
    /// then, also wait until the pass has deleted it.
    async fn advance_session_clock(
        &self,
        session: &str,
        milliseconds: u64,
        retained: bool,
    ) -> Result<(), HarnessError> {
        let state = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .ok_or_else(|| HarnessError::new("retention session has no daemon state root"))?;
        let logs = state
            .parent()
            .unwrap()
            .join("data-home/cortexkit/broca/logs");
        let before = log_count(&logs, "retention sweep complete");
        let control: Value = std::fs::read(state.join("test-clock"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or(json!({}));
        let now = control["now_ms"].as_u64().unwrap_or_else(|| {
            (wall_ms() as i64 + control["offset_ms"].as_i64().unwrap_or(0)) as u64
        });
        let target = now
            .checked_add(milliseconds)
            .ok_or_else(|| HarnessError::new("retention clock overflow"))?;
        let key = self.bind_identity(session);
        let due = retained
            && broca_module::retention::store::store_policy(
                &stored_log::stored_log_records(&state, &key).await,
            )
            .and_then(|(_, _, deadline)| deadline)
            .is_some_and(|deadline| deadline <= target);
        let mut pulse = control["offset_ms"].as_i64().unwrap_or(0);
        let deadline = Instant::now() + DELETION_WAIT;
        let mut next_pulse = Instant::now();
        let mut last_probe_error = None;
        loop {
            if Instant::now() >= next_pulse {
                pulse = if pulse == 0 { 1 } else { 0 };
                let temp = state.join("test-clock.tmp");
                std::fs::write(
                    &temp,
                    json!({"now_ms":target,"offset_ms":pulse}).to_string(),
                )
                .map_err(|error| {
                    HarnessError::new(format!("writing {}: {error}", temp.display()))
                })?;
                let clock = state.join("test-clock");
                let rename = || std::fs::rename(&temp, &clock);
                #[cfg(windows)]
                let replaced = replace_clock_with_retry(rename).await;
                #[cfg(not(windows))]
                let replaced = rename();
                replaced.map_err(|error| {
                    HarnessError::new(format!("replacing {}: {error}", clock.display()))
                })?;
                // Toggling the clock control's offset_ms wakes another deletion pass after
                // an expiring actor releases its lease. now_ms fixes the daemon's actual time
                // at the requested target, so these notifications do not advance it further.
                next_pulse = Instant::now() + Duration::from_secs(1);
            }
            if log_count(&logs, "retention sweep complete") > before
                && (!due
                    || poll_deletion(&state, &key, &mut last_probe_error).map_err(|error| {
                        HarnessError::new(format!("checking deletion of {session}: {error}"))
                    })?)
            {
                if retained {
                    self.shared
                        .retention_clock_deadlines
                        .lock()
                        .unwrap()
                        .insert(session.to_owned(), deadline);
                }
                return Ok(());
            }
            if Instant::now() >= deadline {
                let mut message =
                    format!("retention clock did not complete due daemon deletion of {session}");
                if let Some(error) = last_probe_error {
                    message.push_str(&format!(": checking deletion: {error}"));
                }
                return Err(HarnessError::new(message));
            }
            sleep(DELETION_POLL_INTERVAL).await;
        }
    }
}

impl BrocaSubject {
    /// Kills ck-broca at a retention deletion's recovery boundary: the session's expiry marker
    /// durable and the session still whole. Deletion writes the marker before it renames the
    /// session head, so blocking that rename leaves the content intact without fabricating a marker.
    pub(super) async fn kill_retention(
        &self,
        mut handle: Live,
        point: &KillPoint,
        mut trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let session = self
            .shared
            .last_session
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| HarnessError::new("retention kill has no written session"))?;
        let key = self.bind_identity(&session);
        let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(&key));
        let root =
            broca_records::session_storage::StorageClass::Ephemeral.store_root(&handle.state_root);
        let heads = root.join("heads").join(&addr.0);
        let head = heads.join("head");
        let triple = broca_session_store::head::SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness.clone(),
            session: key.session.clone(),
        };
        #[cfg(unix)]
        let set_mode = |mode| {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(&heads, std::fs::Permissions::from_mode(mode))
                .map_err(|error| HarnessError::new(format!("{}: {error}", heads.display())))
        };
        #[cfg(unix)]
        set_mode(0o500)?;
        #[cfg(windows)]
        let barrier = block_head_rename(&head)
            .map_err(|error| HarnessError::new(format!("{}: {error}", head.display())))?;
        let reached = tokio::time::timeout(DELETION_WAIT, async {
            loop {
                let markers = broca_session_store::expired::read(
                    &root,
                    &addr,
                    &triple,
                    &broca_session_store::keys::DeploymentKey::unloaded(1),
                )
                .map_err(|error| HarnessError::new(format!("{error:?}")))?;
                if !markers.is_empty() {
                    return if head.is_file() {
                        Ok(())
                    } else {
                        Err(HarnessError::new(
                            "retention cut did not preserve the session",
                        ))
                    };
                }
                sleep(Duration::from_millis(10)).await;
            }
        });
        let result = tokio::select! {
            () = &mut trigger => Err(HarnessError::new("retention trigger finished before the expiry marker")),
            result = reached => result.unwrap_or_else(|_| Err(HarnessError::new("the retention expiry marker was not reached"))),
        };
        let killed = handle.kill_all();
        drop(handle);
        #[cfg(unix)]
        set_mode(0o700)?;
        #[cfg(windows)]
        drop(barrier);
        result?;
        if !killed {
            return Err(HarnessError::new("no ck-broca process was found to kill"));
        }
        Ok(KillReport {
            point: point.clone(),
            mechanism: KillMechanism::ProcessSignal,
        })
    }
}

#[cfg(windows)]
fn block_head_rename(head: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    // Allow reads and writes but deny delete sharing, which Windows also requires for rename.
    const SHARE_READ_WRITE: u32 = 0x01 | 0x02;
    std::fs::OpenOptions::new()
        .read(true)
        .share_mode(SHARE_READ_WRITE)
        .open(head)
}

#[cfg(windows)]
#[test]
fn head_rename_waits_until_the_windows_cut_barrier_is_released() {
    let root = broca_test_support::scratch_root().join("retention-rename-barrier");
    std::fs::create_dir(&root).unwrap();
    let head = root.join("head");
    let deleting = root.join("deleting");
    std::fs::write(&head, b"session head").unwrap();
    let barrier = block_head_rename(&head).unwrap();
    assert!(std::fs::rename(&head, &deleting).is_err());
    assert_eq!(std::fs::read(&head).unwrap(), b"session head");
    drop(barrier);
    std::fs::rename(&head, &deleting).unwrap();
    assert_eq!(std::fs::read(&deleting).unwrap(), b"session head");
    broca_test_support::remove_rig_dir(root);
}

#[cfg(windows)]
#[tokio::test]
async fn clock_replacement_retries_after_a_conflicting_reader_closes() {
    let root = broca_test_support::scratch_root().join("clock-rename-contention");
    std::fs::create_dir(&root).unwrap();
    let clock = root.join("test-clock");
    let temp = root.join("test-clock.tmp");
    let old = br#"{"now_ms":100}"#;
    let new = br#"{"now_ms":200}"#;
    std::fs::write(&clock, old).unwrap();
    std::fs::write(&temp, new).unwrap();

    let mut reader = Some(block_head_rename(&clock).unwrap());
    let mut attempts = 0;
    replace_clock_with_retry(|| {
        attempts += 1;
        let result = std::fs::rename(&temp, &clock);
        if let Some(reader) = reader.take() {
            assert!(result.is_err(), "the held reader denies replacement");
            assert_eq!(std::fs::read(&clock).unwrap(), old);
            drop(reader);
        }
        result
    })
    .await
    .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(std::fs::read(&clock).unwrap(), new);
    assert!(!temp.exists());
    broca_test_support::remove_rig_dir(root);
}

#[cfg(windows)]
#[test]
fn deletion_poll_waits_for_a_windows_delete_pending_address() {
    use broca_records::session_storage::{session_storage_head, StorageClass};
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::{AsRawHandle, RawHandle};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetFileInformationByHandle(
            file: RawHandle,
            class: i32,
            info: *const u32,
            size: u32,
        ) -> i32;
    }

    let root = broca_test_support::scratch_root().join("retention-delete-pending-address");
    let key = broca_protocol::BindIdentity::new(&root, "broca", "retained");
    let head = session_storage_head(
        &root,
        StorageClass::Ephemeral,
        &broca_core::session_addr(&key),
    );
    let folder = head.parent().unwrap();
    std::fs::create_dir_all(folder).unwrap();
    std::fs::write(&head, b"session head").unwrap();

    // Retention renames the head before removing the address directory. Hold the directory's
    // deletion handle between the disposition call used by remove_dir_all and handle close,
    // so the test probes the otherwise brief window before the name disappears.
    let deleting = folder.join("head.deleting");
    std::fs::rename(&head, &deleting).unwrap();
    std::fs::remove_file(deleting).unwrap();
    const DELETE: u32 = 0x0001_0000;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_DISPOSITION_INFO_EX: i32 = 21;
    const DELETE_WITH_POSIX_SEMANTICS: u32 = 0x01 | 0x02 | 0x10;
    let directory = std::fs::OpenOptions::new()
        .access_mode(DELETE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(folder)
        .unwrap();
    // SAFETY: the live directory handle has DELETE access, and FileDispositionInfoEx
    // reads one u32 of flags from the supplied buffer.
    let set = unsafe {
        SetFileInformationByHandle(
            directory.as_raw_handle(),
            FILE_DISPOSITION_INFO_EX,
            &DELETE_WITH_POSIX_SEMANTICS,
            4,
        )
    };
    assert_ne!(
        set,
        0,
        "marking directory: {}",
        std::io::Error::last_os_error()
    );
    let raw_code = std::fs::metadata(&head).unwrap_err().raw_os_error();
    assert!(matches!(raw_code, Some(5 | 303)), "{raw_code:?}");

    let mut last_probe_error = None;
    assert!(!poll_deletion(&root, &key, &mut last_probe_error)
        .expect("a delete-pending address must not fail the clock advance"));
    assert_eq!(last_probe_error.as_ref().unwrap().raw_os_error(), raw_code);

    drop(directory);
    assert!(poll_deletion(&root, &key, &mut last_probe_error).unwrap());
    assert!(last_probe_error.is_none());
    broca_test_support::remove_rig_dir(root);
}

#[test]
fn deletion_poll_refuses_a_session_in_two_classes() {
    use broca_records::session_storage::{session_storage_head, SessionInTwoClasses, StorageClass};

    let root = broca_test_support::scratch_root().join("retention-deletion-conflicting-heads");
    let key = broca_protocol::BindIdentity::new(&root, "broca", "retained");
    let address = broca_core::session_addr(&key);
    for class in [StorageClass::Ephemeral, StorageClass::Durable] {
        let head = session_storage_head(&root, class, &address);
        std::fs::create_dir_all(head.parent().unwrap()).unwrap();
        std::fs::write(head, b"session head").unwrap();
    }
    let mut last_probe_error = None;
    let error = poll_deletion(&root, &key, &mut last_probe_error).unwrap_err();
    assert!(SessionInTwoClasses::of(&error).is_some(), "{error}");
    assert!(last_probe_error.is_none());
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(start_paused = true)]
async fn deletion_inspection_retries_windows_access_denied_until_absent() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut probes = [Err(io::Error::from_raw_os_error(5)), Ok(true)].into_iter();
    assert!(
        inspect_deletion(Some(deadline), true, || probes.next().unwrap())
            .await
            .unwrap()
    );
    assert!(probes.next().is_none());
}

#[tokio::test(start_paused = true)]
async fn deletion_inspection_does_not_retry_other_errors() {
    for (windows, error) in [
        (false, io::Error::from_raw_os_error(5)),
        (true, io::Error::from(io::ErrorKind::PermissionDenied)),
        (true, io::Error::from_raw_os_error(32)),
        (true, io::Error::from_raw_os_error(303)),
    ] {
        let expected = (error.kind(), error.raw_os_error());
        let mut error = Some(error);
        let deadline = Instant::now() + Duration::from_secs(1);
        let actual = inspect_deletion(Some(deadline), windows, || {
            Err(error.take().expect("a terminal error must not be retried"))
        })
        .await
        .unwrap_err();
        assert_eq!((actual.kind(), actual.raw_os_error()), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn deletion_inspection_stops_at_the_clock_deadline() {
    let deadline = Instant::now() + Duration::from_millis(40);
    let mut probes = 0;
    let error = inspect_deletion(Some(deadline), true, || {
        assert!(Instant::now() < deadline);
        probes += 1;
        Err(io::Error::from_raw_os_error(5))
    })
    .await
    .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(5));
    assert_eq!(probes, 2);
}

#[tokio::test(start_paused = true)]
async fn deletion_inspection_without_time_left_is_one_shot() {
    for deadline in [None, Some(Instant::now())] {
        let mut error = Some(io::Error::from_raw_os_error(5));
        let actual = inspect_deletion(deadline, true, || {
            Err(error.take().expect("no retry budget remains"))
        })
        .await
        .unwrap_err();
        assert_eq!(actual.raw_os_error(), Some(5));
    }
}

pub(super) async fn inspect_deletion(
    deadline: Option<Instant>,
    windows: bool,
    mut probe: impl FnMut() -> io::Result<bool>,
) -> io::Result<bool> {
    loop {
        let mut last_probe_error = None;
        let finished = classify_deletion_probe(probe(), windows, false, &mut last_probe_error)?;
        let Some(error) = last_probe_error else {
            return Ok(finished);
        };
        let now = Instant::now();
        let Some(deadline) = deadline.filter(|deadline| now < *deadline) else {
            return Err(error);
        };
        tokio::time::sleep_until((now + DELETION_POLL_INTERVAL).min(deadline)).await;
        if Instant::now() >= deadline {
            return Err(error);
        }
    }
}

fn poll_deletion(
    state: &Path,
    key: &broca_protocol::BindIdentity,
    last_probe_error: &mut Option<io::Error>,
) -> io::Result<bool> {
    classify_deletion_probe(
        deletion_finished(state, key),
        cfg!(windows),
        true,
        last_probe_error,
    )
}

fn classify_deletion_probe(
    result: io::Result<bool>,
    windows: bool,
    during_clock_advance: bool,
    last_probe_error: &mut Option<io::Error>,
) -> io::Result<bool> {
    const ACCESS_DENIED: i32 = 5;
    const DELETE_PENDING: i32 = 303;
    *last_probe_error = None;
    match result {
        Err(error)
            if windows
                && (error.raw_os_error() == Some(ACCESS_DENIED)
                    || (during_clock_advance && error.raw_os_error() == Some(DELETE_PENDING))) =>
        {
            // Windows can refuse a head lookup while the session's directory is pending
            // deletion. That refusal does not prove that the head is gone.
            *last_probe_error = Some(error);
            Ok(false)
        }
        result => result,
    }
}

/// Whether `key`'s session is gone from the session store: no class holds its head.
pub(super) fn deletion_finished(
    state: &Path,
    key: &broca_protocol::BindIdentity,
) -> std::io::Result<bool> {
    broca_records::session_storage::session_storage_class(state, &broca_core::session_addr(key))
        .map(|class| class.is_none())
}
