use super::{folder, read_marker, sync_dir, DeploymentKey, Error, SessionAddr, SessionTriple};
use std::collections::{BTreeSet, HashSet};
use std::io;
use std::path::{Path, PathBuf};

/// Select the first `limit` names after `after`. Directory enumeration is unordered, so keep
/// only the smallest names seen in this window. Listing does not open any marker or stat any
/// candidate; a large expired directory costs a name walk, not a walk of its subdirectories.
pub fn forget_candidates(
    root: &Path,
    after: &str,
    limit: usize,
    stopping: impl Fn() -> bool,
) -> io::Result<Vec<String>> {
    let entries = match std::fs::read_dir(root.join("expired")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = BTreeSet::new();
    for entry in entries {
        if stopping() {
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name > after && broca_records::part_names::is_address(name) {
            if names.len() == limit
                && names
                    .last()
                    .is_none_or(|last: &String| name >= last.as_str())
            {
                continue;
            }
            names.insert(name.to_owned());
            if names.len() > limit {
                names.pop_last();
            }
        }
    }
    Ok(names.into_iter().collect())
}

/// The marker files and their eligibility at an address. The caller reads this again under
/// the lease if it first needed a marker to identify which lease to take.
pub struct ForgetMarkers {
    dir: PathBuf,
    files: Vec<PathBuf>,
    last: Option<Witness>,
    pub triple: Option<SessionTriple>,
    newest_ms: u64,
    runs: HashSet<String>,
}

struct Witness {
    path: PathBuf,
    sequence: u64,
    release: bool,
}

impl ForgetMarkers {
    pub fn read(
        root: &Path,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<Self, Error> {
        let mut found = Self {
            dir: folder(root, addr)?,
            files: Vec::new(),
            last: None,
            triple: None,
            newest_ms: 0,
            runs: HashSet::new(),
        };
        match std::fs::symlink_metadata(&found.dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(Error::Damaged("expiry address is not a directory".into())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(found),
            Err(error) => return Err(error.into()),
        }
        for entry in std::fs::read_dir(&found.dir)? {
            found.add(entry?, addr, deployment)?;
        }
        Ok(found)
    }

    fn add(
        &mut self,
        entry: std::fs::DirEntry,
        addr: &SessionAddr,
        keys: &DeploymentKey,
    ) -> Result<(), Error> {
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| Error::Damaged("expiry name".into()))?;
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            return Err(Error::Damaged("expiry entry is not a file".into()));
        }
        let path = entry.path();
        if name
            .strip_prefix('.')
            .and_then(|name| name.strip_suffix(".tmp"))
            .is_some_and(valid_id)
        {
            self.files.push(path);
            return Ok(());
        }
        if !valid_id(name) {
            return Err(Error::Damaged("expiry name is not a session id".into()));
        }
        // The format requires both sequence and time. A file's modification time can't
        // replace a missing sequence: forgetting it could reuse a run ID and lose its spend.
        let marker = read_marker(&path, addr, name, keys)?;
        if self
            .triple
            .as_ref()
            .is_some_and(|triple| triple != &marker.triple)
        {
            return Err(Error::Damaged("expiry session identity".into()));
        }
        self.triple = Some(marker.triple);
        self.runs.extend(marker.runs);
        self.newest_ms = self.newest_ms.max(marker.expired_at_ms);
        let sequence = marker.seq;
        let release = marker.released_at_ms.is_some();
        if self
            .last
            .as_ref()
            .is_none_or(|before| sequence > before.sequence)
        {
            if let Some(before) = self.last.replace(Witness {
                path,
                sequence,
                release,
            }) {
                self.files.push(before.path);
            }
        } else {
            self.files.push(path);
        }
        Ok(())
    }

    /// Lack of a readable time is not evidence that the grace period passed. A release only
    /// retires older incarnations; a later chat can have its own timed grace period.
    pub fn due(&self, cutoff_ms: Option<u64>) -> bool {
        self.last.as_ref().is_some_and(|last| {
            last.release || cutoff_ms.is_some_and(|cutoff| self.newest_ms <= cutoff)
        })
    }

    pub fn sequence(&self) -> u64 {
        self.last.as_ref().map_or(0, |last| last.sequence)
    }

    pub fn runs(&self) -> &HashSet<String> {
        &self.runs
    }

    /// Remove the evidence only after the index commit. Keep the newest marker until earlier
    /// removals are durable, so a crash cannot expose lower counters or lose a newer release.
    pub fn remove(self, forgotten: u64) -> Result<(), Error> {
        if self.sequence() > forgotten {
            return Err(Error::Damaged(
                "marker sequence is ahead of the forgotten counter".into(),
            ));
        }
        for path in self.files {
            std::fs::remove_file(path)?;
        }
        if let Some(last) = self.last {
            sync_dir(&self.dir)?;
            std::fs::remove_file(last.path)?;
        }
        std::fs::remove_dir(&self.dir)?;
        if let Some(parent) = self.dir.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn last_for_test(&self) -> Option<&Path> {
        self.last.as_ref().map(|last| last.path.as_path())
    }
}

fn valid_id(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
