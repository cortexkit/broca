use super::{forget, RetentionService};
use crate::{cut_state::CutStore, store_open::StoreRuntime};
use broca_records::move_fence::{self, hold};
use broca_session_store::{backend::SessionAddr, session::PartSession};
use broca_wire::agent_data::{
    refs::CutId, step::Step, BROCA_SESSION_REF_KIND, SEALED_PART_REF_KIND,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

const CUTS_PER_PASS: usize = 500;

impl RetentionService {
    pub(crate) fn forget_finished_cuts(
        &self,
        runtime: &StoreRuntime,
        now_ms: u64,
        stopping: &CancellationToken,
    ) {
        if stopping.is_cancelled() {
            return;
        }
        let Ok(mut after) = self.store.cut_after.try_lock() else {
            return;
        };
        let store = CutStore::new(runtime.state_root());
        let (mut removed, mut could_not_check) = (0, 0);
        match candidates(&store.directory(), &after) {
            Ok(candidates) if !candidates.is_empty() => {
                if let Some(cutoff) = self
                    .clock_a_day_before(now_ms)
                    .and_then(|then| then.checked_sub(forget::FORGET_AFTER_MS))
                {
                    for cut in candidates {
                        if stopping.is_cancelled() {
                            break;
                        }
                        match self.forget_cut(runtime, &store, &cut, cutoff) {
                            Ok(true) => removed += 1,
                            Ok(false) => {}
                            Err(_) => could_not_check += 1,
                        }
                        *after = cut;
                    }
                }
            }
            Ok(_) => {}
            Err(_) => could_not_check += 1,
        }
        if removed != 0 || could_not_check != 0 {
            tracing::info!(target: "retention", removed, could_not_check,
                "finished move record retention checked files");
        }
    }

    fn forget_cut(
        &self,
        runtime: &StoreRuntime,
        store: &CutStore,
        cut: &str,
        cutoff: u64,
    ) -> Result<bool, String> {
        CutId::new(cut).map_err(|error| error.to_string())?;
        let path = store.path(cut);
        if !is_old(&path, cutoff)? {
            return Ok(false);
        }
        let Some(_cut) = store.try_lock(cut).map_err(|error| error.message)? else {
            return Ok(false);
        };
        // A move may have written this file since the first age check. Use only the state and
        // timestamp seen under the same lease the move uses to write it.
        let state = store.load(cut).map_err(|error| error.message)?;
        if state.intent.is_some()
            || !matches!(state.step, Step::Released | Step::Aborted | Step::Activated)
            || !is_old(&path, cutoff)?
        {
            return Ok(false);
        }

        let root = runtime.state_root();
        let refs = state
            .refs
            .iter()
            .chain(state.others.iter())
            .flat_map(|refs| refs.iter());
        let mut names = BTreeSet::new();
        let mut addresses = BTreeMap::new();
        for key in state.sessions.values() {
            addresses.insert(broca_core::session_addr(key), Some(key));
            names.extend(crate::store_open::left::names_in_moves(key));
        }
        for reference in refs {
            match reference.ref_kind.as_str() {
                BROCA_SESSION_REF_KIND => {
                    names.insert(reference.r#ref.clone());
                }
                SEALED_PART_REF_KIND => {
                    let locator = &reference.r#ref;
                    let addr = PartSession::addr_in(locator).map_err(|error| error.to_string())?;
                    addresses.entry(addr.0).or_insert(None);
                    names.insert(locator.clone());
                }
                _ => {}
            }
        }
        let mut leases = Vec::new();
        for key in addresses.values().filter_map(|key| *key) {
            let Ok(lease) = self.lease(key) else {
                return Ok(false);
            };
            leases.push(lease);
        }
        let Some(_parts) = runtime.try_part_names_exclusively() else {
            return Ok(false);
        };
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        let moves = root.join("session-store-moves");
        if forget::move_refs_remain(root, &names)?
            || has_entry(&moves.join("staging").join(cut), |_| Ok(true))?
        {
            return Ok(false);
        }
        for address in addresses.into_keys() {
            let addr = SessionAddr(address);
            if forget::address_remains(runtime, &addr)?
                || move_files_remain(root, &moves, &addr)?
                || runtime
                    .part_is_named(&addr)
                    .map_err(|error| error.to_string())?
            {
                return Ok(false);
            }
        }
        let activated = if state.step == Step::Activated {
            &names[..]
        } else {
            &[]
        };
        move_fence::remove_finished_cut(root, &path, activated).map_err(|error| error.to_string())
    }
}

fn candidates(directory: &Path, after: &str) -> io::Result<Vec<String>> {
    let Some(entries) = read_dir(directory)? else {
        return Ok(Vec::new());
    };
    // Retry the directory barrier even when a previous pass unlinked the last record but
    // stopped before its sync. No journal or copy of the deleted names is needed.
    move_fence::sync_dir(directory)?;
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(cut) = name.to_str().and_then(|name| name.strip_suffix(".json")) {
            names.push(cut.to_owned());
        }
    }
    names.sort_unstable();
    let start = names.partition_point(|name| name.as_str() <= after);
    let start = if start == names.len() { 0 } else { start };
    Ok(names.into_iter().skip(start).take(CUTS_PER_PASS).collect())
}

fn is_old(path: &Path, cutoff: u64) -> Result<bool, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Err("cut authority is not a regular file".into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.to_string()),
    };
    let modified = metadata.modified().map_err(|error| error.to_string())?;
    Ok(modified <= UNIX_EPOCH + Duration::from_millis(cutoff))
}

fn read_dir(path: &Path) -> io::Result<Option<fs::ReadDir>> {
    match fs::read_dir(path) {
        Ok(entries) => Ok(Some(entries)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn has_entry(
    directory: &Path,
    mut matches: impl FnMut(PathBuf) -> Result<bool, String>,
) -> Result<bool, String> {
    let Some(entries) = read_dir(directory).map_err(|error| error.to_string())? else {
        return Ok(false);
    };
    for entry in entries {
        if matches(entry.map_err(|error| error.to_string())?.path())? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn move_files_remain(root: &Path, moves: &Path, addr: &SessionAddr) -> Result<bool, String> {
    let by_address = |path: PathBuf| {
        Ok(path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name == addr.0
                    || name
                        .strip_prefix(&addr.0)
                        .is_some_and(|suffix| suffix.starts_with('.'))
            }))
    };
    // Even an obsolete hold would become active again if its finished cut disappeared.
    Ok(hold::stored_hold(root, &addr.0)
        .map_err(|error| error.to_string())?
        .is_some()
        || has_entry(&moves.join("streams"), by_address)?
        || has_entry(&moves.join("part-copies"), by_address)?
        || has_entry(&moves.join("staging"), |cut| {
            forget::exists(&cut.join(&addr.0))
        })?)
}
