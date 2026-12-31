use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use broca_session_store::backend::{LocalBackend, SessionAddr, RESTORE_KEY_ABSENT};
use broca_session_store::durable::sync_dir;
use broca_session_store::keys::DeploymentKey;
use sha2::{Digest, Sha256};

use super::super::evidence::digest_file;
use super::super::paths::{metadata, real_dir, UNSAFE_PATH};
use super::super::tree::{create_dir, open_regular};
use super::{
    address_in_path, digest_tree, referenced_setup, CheckResult, FileList, SetupError, TreeKind,
    BAD_INPUT, STOPPED,
};

pub(super) struct Selection {
    folders: Vec<ChatFolder>,
    retained: Vec<SessionAddr>,
    setup: FileList,
}

struct ChatFolder {
    group: &'static str,
    address: SessionAddr,
    files: FileList,
}

impl Selection {
    /// Hash the selected files before copying the existing durable data into the candidate.
    /// The check before exchange compares the candidate with this list, so a lost file cannot
    /// disappear from both.
    pub(super) fn read<'a>(
        working: &Path,
        addresses: impl IntoIterator<Item = &'a SessionAddr>,
        setup_paths: BTreeSet<String>,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<Self> {
        let mut folders = Vec::new();
        let mut retained = Vec::new();
        for address in addresses {
            for group in ["heads", "logs", "objects"] {
                let parent = working.join(group);
                let source = parent.join(&address.0);
                if !real_dir(&parent)? || !real_dir(&source)? {
                    if group == "heads" {
                        return Err(STOPPED);
                    }
                    continue;
                }
                if group == "heads" {
                    require_regular(&source.join("head"))?;
                    omit_deletion_mark(&source)?;
                }
                let files = digest_tree(&source, TreeKind::Class, &mut *worked)?.files;
                if group == "heads" && !files.contains_key("head") {
                    return Err(STOPPED);
                }
                folders.push(ChatFolder {
                    group,
                    address: address.clone(),
                    files,
                });
            }
            if has_retained(working, address, worked)? {
                retained.push(address.clone());
            }
        }
        let mut setup = FileList::new();
        for relative in setup_paths {
            let (_, source) = setup_source(working, &relative)?;
            let (digest, _) = hash_payload(&source, false, worked)?;
            setup.insert(relative, digest);
        }
        Ok(Self {
            folders,
            retained,
            setup,
        })
    }

    pub(super) fn mark_opaque(
        &mut self,
        working: &Path,
        marked: &BTreeSet<SessionAddr>,
        initial: &FileList,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        if marked.is_empty() {
            return Ok(());
        }
        // Selection normally follows settlement, which can legitimately change files. For an
        // opaque chat no settlement ran: compare every selected file to the verified copy.
        let names: BTreeSet<_> = marked.iter().map(|addr| addr.0.as_str()).collect();
        let mut selected = FileList::new();
        for folder in self
            .folders
            .iter()
            .filter(|folder| marked.contains(&folder.address))
        {
            for (relative, digest) in &folder.files {
                selected.insert(
                    format!("{}/{}/{relative}", folder.group, folder.address.0),
                    digest.clone(),
                );
            }
        }
        for address in self.retained.iter().filter(|addr| marked.contains(*addr)) {
            selected.insert(format!("retained/{}", address.0), sha256(b""));
        }
        let expected = initial.iter().filter(|(path, _)| {
            address_in_path(path).is_some_and(|addr| names.contains(addr))
                && !path.ends_with("/.DS_Store")
                && !path.strip_prefix("heads/").is_some_and(|tail| {
                    tail.split_once('/')
                        .is_some_and(|(_, name)| name == "head.deleting")
                })
        });
        if !selected.iter().eq(expected) {
            return Err(STOPPED);
        }

        let backend = LocalBackend::new(working);
        for folder in self
            .folders
            .iter_mut()
            .filter(|folder| folder.group == "heads" && marked.contains(&folder.address))
        {
            #[cfg(test)]
            super::super::transaction_tests::at("before absent key mark")?;
            backend.mark_restore_key_absent(&folder.address)?;
            let path = working
                .join("heads")
                .join(&folder.address.0)
                .join(RESTORE_KEY_ABSENT);
            folder
                .files
                .insert(RESTORE_KEY_ABSENT.into(), digest_file(&path, &mut *worked)?);
        }
        Ok(())
    }

    pub(super) fn transfer(
        self,
        working: &Path,
        candidate: &Path,
        deployment: &DeploymentKey,
        files: &mut FileList,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> Result<(), SetupError> {
        for folder in self.folders {
            folder
                .transfer(working, candidate, files)
                .map_err(SetupError::Check)?;
        }
        for address in self.retained {
            move_retained(working, candidate, &address, files).map_err(SetupError::Check)?;
        }
        move_setup(working, candidate, self.setup, deployment, files, worked)
    }
}

impl ChatFolder {
    fn transfer(self, working: &Path, candidate: &Path, files: &mut FileList) -> CheckResult<()> {
        let Self {
            group,
            address,
            files: selected,
        } = self;
        let parent = working.join(group);
        let source = parent.join(&address.0);
        if !real_dir(&parent)? || !real_dir(&source)? {
            return Err(STOPPED);
        }
        if group == "heads" {
            require_regular(&source.join("head"))?;
        }
        let target = ensure_dir(candidate, group)?.join(&address.0);
        if metadata(&target)?.is_some() {
            // A new or replaced address must have no local files in the candidate.
            return Err(STOPPED);
        }
        rename(&source, &target)?;
        files.extend(
            selected
                .into_iter()
                .map(|(path, digest)| (format!("{group}/{}/{path}", address.0), digest)),
        );
        Ok(())
    }
}

fn omit_deletion_mark(head: &Path) -> CheckResult<()> {
    let mark = head.join("head.deleting");
    if let Some(info) = metadata(&mark)? {
        if !info.is_file() || broca_owner_only::is_reparse(&info) {
            return Err(UNSAFE_PATH);
        }
        fs::remove_file(mark)?;
    }
    Ok(())
}

fn has_retained(
    working: &Path,
    address: &SessionAddr,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<bool> {
    let parent = working.join("retained");
    if !real_dir(&parent)? {
        return Ok(false);
    }
    let source = parent.join(&address.0);
    let Some(info) = metadata(&source)? else {
        return Ok(false);
    };
    if !regular(&info) || info.len() != 0 {
        return Err(BAD_INPUT);
    }
    let mut file = open_regular(&source, TreeKind::Class)?;
    let mut byte = [0];
    if file.read(&mut byte)? != 0 {
        worked(1)?;
        return Err(BAD_INPUT);
    }
    Ok(true)
}

fn move_retained(
    working: &Path,
    candidate: &Path,
    address: &SessionAddr,
    files: &mut FileList,
) -> CheckResult<()> {
    let parent = working.join("retained");
    let source = parent.join(&address.0);
    if !real_dir(&parent)?
        || !metadata(&source)?.is_some_and(|meta| regular(&meta) && meta.len() == 0)
    {
        return Err(STOPPED);
    }
    let target = ensure_dir(candidate, "retained")?.join(&address.0);
    if let Some(local) = metadata(&target)? {
        if !regular(&local) {
            return Err(UNSAFE_PATH);
        }
        return Ok(());
    }
    rename(&source, &target)?;
    files.insert(format!("retained/{}", address.0), sha256(b""));
    Ok(())
}

fn move_setup(
    working: &Path,
    candidate: &Path,
    setup: FileList,
    deployment: &DeploymentKey,
    files: &mut FileList,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> Result<(), SetupError> {
    for (relative, selected_digest) in setup {
        let (group, source) = setup_source(working, &relative).map_err(SetupError::Check)?;
        let target = ensure_dir(candidate, group)
            .map_err(SetupError::Check)?
            .join(source.file_name().ok_or(SetupError::Check(BAD_INPUT))?);
        if let Some(expected) = files.get(&relative) {
            // Only the local file reaches the candidate in this case. Check the incoming digest
            // now, since comparing the candidate with the list will not check the incoming bytes.
            let (digest, incoming_bytes) =
                hash_payload(&source, true, worked).map_err(SetupError::Check)?;
            if digest != selected_digest {
                return Err(SetupError::Check(STOPPED));
            }
            let (digest, local_bytes) =
                hash_payload(&target, true, worked).map_err(SetupError::Check)?;
            if digest != *expected {
                return Err(SetupError::Check(STOPPED));
            }
            referenced_setup::check_duplicate(
                deployment,
                &relative,
                &local_bytes,
                &incoming_bytes,
                &mut *worked,
            )?;
        } else {
            require_regular(&source).map_err(SetupError::Check)?;
            if metadata(&target).map_err(SetupError::Check)?.is_some() {
                return Err(SetupError::Check(UNSAFE_PATH));
            }
            rename(&source, &target).map_err(SetupError::Check)?;
            files.insert(relative, selected_digest);
        }
    }
    Ok(())
}

fn setup_source<'a>(working: &Path, relative: &'a str) -> CheckResult<(&'a str, PathBuf)> {
    let (group, name) = relative.split_once('/').ok_or(BAD_INPUT)?;
    let parent = working.join(group);
    if !real_dir(&parent)? {
        return Err(STOPPED);
    }
    Ok((group, parent.join(name)))
}

fn require_regular(path: &Path) -> CheckResult<()> {
    match metadata(path)? {
        Some(meta) if regular(&meta) => Ok(()),
        Some(_) => Err(UNSAFE_PATH),
        None => Err(STOPPED),
    }
}

fn regular(meta: &fs::Metadata) -> bool {
    meta.is_file() && !broca_owner_only::is_reparse(meta)
}

fn hash_payload(
    path: &Path,
    capture: bool,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<(String, Vec<u8>)> {
    let mut file = open_regular(path, TreeKind::Class)?;
    let mut bytes = Vec::new();
    let mut hash = Sha256::new();
    let mut chunk = [0; 64 * 1024];
    loop {
        let len = file.read(&mut chunk)?;
        if len == 0 {
            break;
        }
        hash.update(&chunk[..len]);
        if capture {
            bytes.extend_from_slice(&chunk[..len]);
        }
        worked(len as u64)?;
    }
    Ok((format!("{:x}", hash.finalize()), bytes))
}

fn ensure_dir(parent: &Path, name: &str) -> CheckResult<PathBuf> {
    let path = parent.join(name);
    if !real_dir(&path)? {
        create_dir(&path)?;
        sync_dir(parent)?;
    }
    Ok(path)
}

fn rename(source: &Path, target: &Path) -> CheckResult<()> {
    let source_parent = source.parent().ok_or(UNSAFE_PATH)?;
    let target_parent = target.parent().ok_or(UNSAFE_PATH)?;
    broca_owner_only::rename(source, target)?;
    let source_sync = sync_dir(source_parent);
    let target_sync = sync_dir(target_parent);
    source_sync?;
    target_sync?;
    Ok(())
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
