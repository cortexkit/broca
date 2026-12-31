use std::fs::{self, Metadata};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use broca_records::session_storage::StorageClass;
use broca_session_store::durable::sync_dir;
use sha2::{Digest, Sha256};

use super::super::super::evidence::return_owner::{self, Identity, Observed, Owner};
use super::super::super::{paths, tree};
use super::super::attempts;
use super::{CheckResult, ReturnSources, DAMAGED, STOPPED};

mod cleanup;

pub(super) struct Workspace {
    layout: Layout,
    receipt: Observed,
    retained: bool,
}

struct Layout {
    private: PathBuf,
    root: PathBuf,
    class: PathBuf,
}

impl Workspace {
    pub(super) fn copy(
        sources: &ReturnSources<'_>,
        mut worked: impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<Self> {
        let staged = sources.staged();
        let (original, digest) = staged.original().ok_or(DAMAGED)?;
        let private = original.parent().ok_or(DAMAGED)?;
        let (private_id, protected) = sources.workspace_ids()?;
        let process = process_nonce()?;
        // Bind the receipt to the checked staged record's meaning, not to paths read back
        // from the workspace. A staged record has exactly these source digests and receipt.
        let checked = serde_json::to_vec(&(staged.receipt(), staged.live().1, digest))
            .map_err(|_| DAMAGED)?;
        let transaction = Sha256::digest(checked).into();
        cleanup::reclaim(private, private_id, protected, process, transaction)?;

        let attempt = attempts::fresh_id()?;
        let layout = Layout::new(private, &attempt);
        tree::create_dir(&layout.root)?;
        tree::create_dir(&layout.class)?;
        let owner = Owner {
            attempt,
            process,
            transaction,
            private: private_id,
            work: directory_id(&layout.root)?.ok_or(STOPPED)?,
            class: directory_id(&layout.class)?.ok_or(STOPPED)?,
        };
        layout.check_empty_class(&owner)?;
        // Persist the class entry and the work entry before any bytes can be copied.
        sync_dir(&layout.root)?;
        sync_dir(private)?;
        let receipt = return_owner::publish(private, owner)?;
        let work = Self {
            layout,
            receipt,
            retained: false,
        };
        work.check_identity()?;
        #[cfg(test)]
        super::super::super::transaction_tests::at("return work before copy")?;
        tree::copy_into_class(original, work.class(), |units| {
            #[cfg(test)]
            if units > 1 {
                super::super::super::transaction_tests::at("return work copying data")?;
            }
            worked(units)
        })
        .map_err(super::local_damage)?;
        work.check_identity()?;
        Ok(work)
    }

    pub(super) fn root(&self) -> &Path {
        &self.layout.root
    }

    pub(super) fn class(&self) -> &Path {
        &self.layout.class
    }

    pub(super) fn retain(&mut self) {
        self.retained = true;
    }

    pub(super) fn check_identity(&self) -> CheckResult<()> {
        self.layout
            .require_class(&self.receipt.owner)
            .map_err(|_| STOPPED)
    }

    pub(super) fn check_before_settlement(&self) -> CheckResult<()> {
        self.check_identity()?;
        // Only the copied class should exist after the report. Refuse files that could be
        // mistaken for a preparation marker or a record of the required storage features.
        for child in fs::read_dir(self.root())? {
            if child?.path() != self.class() {
                return Err(STOPPED);
            }
        }
        check_tree(self.class(), true, |_| Ok(()))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if !self.retained {
            let _ = self.layout.remove(&self.receipt, false);
        }
    }
}

impl Layout {
    fn new(private: &Path, attempt: &str) -> Self {
        let root = private.join(format!("return-work-{attempt}"));
        let class = StorageClass::Durable.store_root(&root);
        Self {
            private: private.to_owned(),
            root,
            class,
        }
    }
}

fn process_nonce() -> CheckResult<[u8; 16]> {
    static NONCE: OnceLock<CheckResult<[u8; 16]>> = OnceLock::new();
    *NONCE.get_or_init(|| {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| STOPPED)?;
        Ok(nonce)
    })
}

fn directory_id(path: &Path) -> CheckResult<Option<Identity>> {
    if !paths::real_dir(path)? {
        return Ok(None);
    }
    // Compare the entire path: a linked or aliased ancestor must not redirect cleanup.
    if fs::canonicalize(path)? != path {
        return Err(paths::UNSAFE_PATH);
    }
    paths::identity(path).map(Some)
}

fn check_tree(
    root: &Path,
    single_link: bool,
    check_mount: impl Fn(&Path) -> CheckResult<()>,
) -> CheckResult<()> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        paths::require_same_volume(root, &dir)?;
        for child in fs::read_dir(dir)? {
            let path = child?.path();
            let meta = fs::symlink_metadata(&path)?;
            if broca_owner_only::is_reparse(&meta) || !(meta.is_dir() || meta.is_file()) {
                return Err(paths::UNSAFE_PATH);
            }
            check_mount(&path)?;
            if meta.is_dir() {
                pending.push(path);
            } else if single_link {
                paths::require_same_volume(root, &path)?;
                check_single_link(&path, &meta)?;
            }
        }
    }
    Ok(())
}

fn check_single_link(_path: &Path, _meta: &Metadata) -> CheckResult<()> {
    #[cfg(unix)]
    let links = std::os::unix::fs::MetadataExt::nlink(_meta);
    #[cfg(windows)]
    let links = broca_owner_only::file_link_count(&tree::open_regular(
        _path,
        super::super::super::evidence::TreeKind::Class,
    )?)?;
    // A byte-identical link can pass the class digest but share a file with a source.
    if links != 1 {
        return Err(paths::UNSAFE_PATH);
    }
    Ok(())
}
