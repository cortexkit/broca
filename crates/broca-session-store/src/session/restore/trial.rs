use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Range;
use std::sync::Mutex;

use broca_records::floor::{KNOWN_FEATURES, ROUTING_ADMISSION_FEATURE};

use super::{check_version, replacement_publishes, RestoreError, RestoreMode, Stop};
use crate::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend, Version};
use crate::codec::Id128;
use crate::head::{self, Head, HeadError, Residence};
use crate::keys::DeploymentKey;
use crate::log::LogEnd;

/// Facts to recheck before opening a real writer on a detached replacement copy.
#[derive(Debug, PartialEq, Eq)]
pub struct MoveTrialEvidence {
    pub addr: SessionAddr,
    pub cut: String,
    pub inventoried_version: Version,
    pub abort_version: Version,
    pub effective_version: Version,
    /// Formats the chat's records need and its head didn't name yet.
    pub added_formats: Vec<&'static str>,
}

/// Models aborting the inventoried computer move and opening its current history for restore.
/// An ineligible head or one needing history repair returns `None`; no source files are changed.
/// The caller must exclusively own the detached copy and use a fresh backend from
/// [`LocalBackend::for_state_root`] for this address. The returned backend is only for the trial;
/// drop it and the source backend before moving on to another session.
pub async fn trial_for_replacement<'a>(
    store: &'a LocalBackend,
    addr: &SessionAddr,
    inventoried: &Head,
    inventoried_version: Version,
    deployment: &DeploymentKey,
) -> Result<Option<(ReplacementTrial<'a>, MoveTrialEvidence)>, RestoreError> {
    let Some((bytes, version)) = store.read_stored_head(addr)? else {
        return Ok(None);
    };
    if version != inventoried_version {
        return Ok(None);
    }
    let (mut current, key) = match head::open(&bytes, deployment) {
        Ok(opened) => opened,
        Err(HeadError::NotLoaded | HeadError::NoKey) => return Err(RestoreError::KeyUnavailable),
        Err(_) => return Ok(None),
    };
    if current != *inventoried {
        return Ok(None);
    }
    let Residence::Moving(cut) = &current.residence else {
        return Ok(None);
    };
    if cut.is_empty() || !known_features(current.features.iter().map(String::as_str)) {
        return Ok(None);
    }

    let kept = store.head_versions(addr)?;
    let Some(abort_version) = version.checked_add(1) else {
        return Ok(None);
    };
    if kept.contains(&abort_version) {
        return Ok(None);
    }
    let highest = kept.last().copied().unwrap_or(version).max(abort_version);
    // Reserve room for a restore publication above any kept version, then for opening
    // the writer and for each feature the closing append might introduce.
    let Some(publish_version) = highest.checked_add(1) else {
        return Ok(None);
    };
    if publish_version
        .checked_add(1 + KNOWN_FEATURES.len() as u64)
        .is_none()
    {
        return Ok(None);
    }

    // A feature list that can't be read stops the trial, also when the chat needs no format.
    store.has_feature(ROUTING_ADMISSION_FEATURE)?;
    let Some(log) = current.open_log.as_ref().map(|open| open.change) else {
        return Ok(None);
    };
    let end = store.log_end(addr, &log).await?;
    let log_bytes = store.read_log(addr, &log, 0..end).await?;
    let cut = cut.clone();
    current.residence = Residence::Local(());
    let aborted = head::seal(&current, &key);
    let mut trial = ReplacementTrial {
        source: store,
        addr: addr.clone(),
        log,
        state: Mutex::new(TrialState {
            head: (aborted.clone(), abort_version),
            log: log_bytes,
            objects: BTreeMap::new(),
            features: BTreeSet::new(),
        }),
    };
    let mut complete = match check_version(
        &trial,
        addr,
        deployment,
        &aborted,
        (abort_version, true),
        None,
        RestoreMode::Replacement,
    )
    .await
    {
        Ok(complete) => complete,
        Err(Stop::Found(_)) => return Ok(None),
        Err(Stop::Error(error)) => return Err(error),
    };
    if !complete.log.as_ref().is_some_and(|log| {
        log.read.end == LogEnd::Clean
            && log.read.complete_through == log.end
            && log.lacking.is_none()
    }) {
        return Ok(None);
    }

    let added_formats: Vec<_> = complete.missing_formats.iter().copied().collect();
    let state = trial.state.get_mut().unwrap();
    for name in complete.required_formats(RestoreMode::Replacement) {
        if !store.has_feature(name)? {
            state.features.insert(name.to_owned());
        }
    }
    complete.name_missing_formats();
    if replacement_publishes(abort_version, highest, !added_formats.is_empty()) {
        state.head = (head::seal(&complete.head, &complete.key), publish_version);
    }
    let evidence = MoveTrialEvidence {
        addr: addr.clone(),
        cut,
        inventoried_version,
        abort_version,
        effective_version: state.head.1,
        added_formats,
    };
    Ok(Some((trial, evidence)))
}

/// The would-be local session: writes cannot reach its source. Sealed history and setup
/// are read from the source rather than copied into the trial.
pub struct ReplacementTrial<'a> {
    source: &'a LocalBackend,
    addr: SessionAddr,
    log: Id128,
    state: Mutex<TrialState>,
}

struct TrialState {
    head: (Vec<u8>, Version),
    log: Vec<u8>,
    objects: BTreeMap<String, Vec<u8>>,
    features: BTreeSet<String>,
}

impl ReplacementTrial<'_> {
    fn check_address(&self, addr: &SessionAddr) -> Result<(), BackendError> {
        if *addr != self.addr {
            return Err(BackendError::Fenced);
        }
        Ok(())
    }

    fn check_log(&self, addr: &SessionAddr, log: &Id128) -> Result<(), BackendError> {
        self.check_address(addr)?;
        if *log != self.log {
            return Err(BackendError::NoSuchLog);
        }
        Ok(())
    }
}

fn known_features<'a>(features: impl IntoIterator<Item = &'a str>) -> bool {
    features
        .into_iter()
        .all(|name| KNOWN_FEATURES.contains(&name))
}

fn unsupported_mutation() -> BackendError {
    BackendError::Corrupt("the replacement trial cannot simulate this write")
}

fn copy_range(bytes: &[u8], range: Range<u64>) -> Result<Vec<u8>, BackendError> {
    let start = usize::try_from(range.start).ok();
    let end = usize::try_from(range.end).ok();
    start
        .zip(end)
        .and_then(|(start, end)| bytes.get(start..end))
        .map(<[u8]>::to_vec)
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof).into())
}

impl SessionBackend for ReplacementTrial<'_> {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        if !known_features(features.iter().copied()) {
            return Err(BackendError::Corrupt(
                "the trial cannot admit an unknown feature",
            ));
        }
        // Looking up one feature verifies that the state root's feature list is readable.
        // Settlement can add a missing name before writing the record or head that needs it.
        self.source.has_feature(ROUTING_ADMISSION_FEATURE)?;
        self.state
            .lock()
            .unwrap()
            .features
            .extend(features.iter().map(|name| (*name).to_owned()));
        Ok(())
    }

    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.check_address(s)?;
        Ok(Some(self.state.lock().unwrap().head.clone()))
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.check_address(s)?;
        let mut state = self.state.lock().unwrap();
        if Some(state.head.1) != expected || next <= state.head.1 {
            return Err(BackendError::Fenced);
        }
        state.head = (head.to_vec(), next);
        Ok(next)
    }

    async fn create_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.check_log(s, log)?;
        copy_range(&self.state.lock().unwrap().log, range)
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.check_log(s, log)?;
        Ok(self.state.lock().unwrap().log.len() as u64)
    }

    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        _barrier: bool,
    ) -> Result<u64, BackendError> {
        self.check_log(s, log)?;
        let mut state = self.state.lock().unwrap();
        if state.head.1 != at || state.log.len() as u64 != expected_end {
            return Err(BackendError::Fenced);
        }
        state.log.extend_from_slice(bytes);
        Ok(state.log.len() as u64)
    }

    async fn truncate_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: u64,
        _: u64,
        _: Version,
    ) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn delete_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.check_address(s)?;
        let mut state = self.state.lock().unwrap();
        if state.head.1 != at {
            return Err(BackendError::Fenced);
        }
        state.objects.insert(name.to_owned(), bytes.to_vec());
        Ok(())
    }

    async fn sync_objects(
        &self,
        s: &SessionAddr,
        _: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.check_address(s)?;
        if self.state.lock().unwrap().head.1 != at {
            return Err(BackendError::Fenced);
        }
        Ok(())
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.check_address(s)?;
        if let Some(bytes) = self.state.lock().unwrap().objects.get(name).cloned() {
            return Ok(Some(bytes));
        }
        self.source.get_object(s, name).await
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.check_address(s)?;
        if let Some(bytes) = self.state.lock().unwrap().objects.get(name) {
            return copy_range(bytes, range).map(Some);
        }
        self.source.get_object_range(s, name, range).await
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        self.check_address(s)?;
        if let Some(bytes) = self.state.lock().unwrap().objects.get(name) {
            return Ok(Some(bytes.len() as u64));
        }
        self.source.object_size(s, name).await
    }

    async fn delete_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: Version,
    ) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn delete_change(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn delete_session(&self, _: &SessionAddr, _: Version) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn put_setup(&self, _: &str, _: &[u8]) -> Result<(), BackendError> {
        Err(unsupported_mutation())
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.source.get_setup(name).await
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.source.list_setup().await
    }
}

#[cfg(test)]
mod tests;
