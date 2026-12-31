use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use broca_session_store::durable::{sync, sync_dir};
use serde::{Deserialize, Serialize};

use super::super::{paths, tree};
use super::files::{self, Bounded, Record};
use super::return_record::exact_name;
use super::{CheckResult, TreeKind, DAMAGED};

const PREFIX: &str = "return-owner-";
const MAX_BYTES: usize = 1024;

pub(in crate::store_replacement) type Identity = (u64, u64);

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::store_replacement) struct Owner {
    pub attempt: String,
    pub process: [u8; 16],
    pub transaction: [u8; 32],
    pub private: Identity,
    pub work: Identity,
    pub class: Identity,
}

#[derive(PartialEq, Eq)]
pub(super) struct Stamp {
    pub(super) id: Identity,
    pub(super) links: u64,
}

#[derive(PartialEq, Eq)]
pub(in crate::store_replacement) struct Observed {
    pub owner: Owner,
    stamp: Stamp,
}

/// Only a published receipt identifies an attempt to check. A temporary file alone does not.
pub(in crate::store_replacement) fn committed_attempt(name: &OsStr) -> CheckResult<Option<&str>> {
    let bytes = name.as_encoded_bytes();
    if bytes.len() < PREFIX.len() + 5
        || !bytes[..PREFIX.len()].eq_ignore_ascii_case(PREFIX.as_bytes())
        || !bytes[bytes.len() - 5..].eq_ignore_ascii_case(b".json")
    {
        return Ok(None);
    }
    let attempt = name
        .to_str()
        .and_then(|name| name.strip_prefix(PREFIX)?.strip_suffix(".json"))
        .filter(|id| id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .ok_or(DAMAGED)?;
    Ok(Some(attempt))
}

pub(in crate::store_replacement) fn read(
    private: &Path,
    attempt: &str,
    volume: u64,
) -> CheckResult<Observed> {
    let path = name(private, attempt, "json");
    let (file, stamp) = open(&path, volume)?;
    if !matches!(stamp.links, 1 | 2) {
        return Err(paths::UNSAFE_PATH);
    }
    let Bounded::Bytes(bytes) = files::read_bounded_file(&file, MAX_BYTES)? else {
        return Err(DAMAGED);
    };
    let Record::Present(owner) = files::decode_record::<Owner>(&bytes) else {
        return Err(DAMAGED);
    };
    if owner.attempt != attempt {
        return Err(DAMAGED);
    }
    Ok(Observed { owner, stamp })
}

impl Observed {
    pub fn has_publication_link(&self) -> bool {
        self.stamp.links == 2
    }

    pub fn require_single(&self, private: &Path) -> CheckResult<()> {
        if self.stamp.links != 1 || paths::metadata(&self.temp(private))?.is_some() {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(())
    }

    /// Finish publication only after the caller has verified the owners of the empty layout.
    pub fn finish_link(self, private: &Path) -> CheckResult<Self> {
        let temporary = self.temp(private);
        let volume = self.owner.private.0;
        let (_, temp_stamp) = open(&temporary, volume)?;
        let attempt = &self.owner.attempt;
        if self.stamp.links != 2
            || temp_stamp != self.stamp
            || read(private, attempt, volume)? != self
        {
            return Err(paths::UNSAFE_PATH);
        }
        // Commit the final name before unlinking the other name for the synced file.
        sync_dir(private)?;
        fs::remove_file(temporary)?;
        sync_dir(private)?;
        let committed = read(private, attempt, volume)?;
        committed.require_single(private)?;
        if committed.owner != self.owner || committed.stamp.id != self.stamp.id {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(committed)
    }

    pub fn retire(&self, private: &Path) -> CheckResult<()> {
        let attempt = &self.owner.attempt;
        let current = read(private, attempt, self.owner.private.0)?;
        current.require_single(private)?;
        if &current != self {
            return Err(paths::UNSAFE_PATH);
        }
        fs::remove_file(name(private, attempt, "json"))?;
        sync_dir(private)?;
        Ok(())
    }

    pub fn path(&self, private: &Path) -> PathBuf {
        name(private, &self.owner.attempt, "json")
    }

    pub fn temp(&self, private: &Path) -> PathBuf {
        name(private, &self.owner.attempt, "tmp")
    }
}

pub(in crate::store_replacement) fn publish(private: &Path, owner: Owner) -> CheckResult<Observed> {
    let temporary = name(private, &owner.attempt, "tmp");
    let committed = name(private, &owner.attempt, "json");
    let bytes = files::encode_record(&owner)?;
    let mut file = tree::create_file(&temporary)?;
    #[cfg(test)]
    super::super::transaction_tests::at("return owner temporary created")?;
    file.write_all(&bytes)?;
    sync(&file)?;
    drop(file);
    fs::hard_link(&temporary, &committed)?;
    #[cfg(test)]
    super::super::transaction_tests::at("return owner linked")?;
    let observed = read(private, &owner.attempt, owner.private.0)?;
    if observed.owner != owner {
        return Err(DAMAGED);
    }
    observed.finish_link(private)
}

fn name(private: &Path, attempt: &str, suffix: &str) -> PathBuf {
    private.join(format!("{PREFIX}{attempt}.{suffix}"))
}

pub(super) fn open(path: &Path, volume: u64) -> CheckResult<(File, Stamp)> {
    let file = tree::open_regular(path, TreeKind::Class)?;
    exact_name(path)?;
    let stamp = stamp(&file)?;
    if stamp.id.0 != volume || paths::identity(path)? != stamp.id {
        return Err(paths::UNSAFE_PATH);
    }
    Ok((file, stamp))
}

#[cfg(unix)]
pub(super) fn stamp(file: &File) -> CheckResult<Stamp> {
    use std::os::unix::fs::MetadataExt;
    let meta = file.metadata()?;
    Ok(Stamp {
        id: (meta.dev(), meta.ino()),
        links: meta.nlink(),
    })
}

#[cfg(windows)]
pub(super) fn stamp(file: &File) -> CheckResult<Stamp> {
    let (volume, index) = broca_owner_only::file_identity(file)?;
    Ok(Stamp {
        id: (u64::from(volume), index),
        links: u64::from(broca_owner_only::file_link_count(file)?),
    })
}
