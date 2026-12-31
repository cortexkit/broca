use std::fs;
use std::num::NonZeroU128;
use std::path::{Path, PathBuf};

use broca_session_store::durable::sync_dir;
use serde::{Deserialize, Serialize};

use super::super::paths;
use super::files::{self, Bounded, Record};
use super::model::is_digest;
use super::return_record::exact_name;
use super::send_checkpoint::exchange_hex;
use super::{check_restore_run, return_owner, CheckResult, Evidence, DAMAGED};

const KEPT: &str = "restore-kept";
pub(in crate::store_replacement) const NAME: &str = "record.json";
pub(in crate::store_replacement) const TEMP: &str = "record.tmp";
pub(in crate::store_replacement) const DISPLACED: &str = "displaced";
pub(in crate::store_replacement) const ORIGINAL: &str = "original";

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::store_replacement) struct KeptReturn {
    pub run: String,
    pub plan_sha256: String,
    #[serde(with = "exchange_hex")]
    pub exchange: NonZeroU128,
    pub exchanged_at_ms: u64,
}

pub(in crate::store_replacement) fn folder(root: &Path, id: NonZeroU128) -> PathBuf {
    root.join(KEPT).join(format!("{:032x}", id.get()))
}

pub(in crate::store_replacement) fn parent(root: &Path) -> CheckResult<PathBuf> {
    let path = root.join(KEPT);
    if paths::real_dir(&path)? {
        exact_name(&path)?;
        paths::require_same_volume(root, &path)?;
        paths::mount::Mount::for_cleanup(root, true)?.check(&path)?;
    }
    Ok(path)
}

pub(in crate::store_replacement) fn publish(
    root: &Path,
    kept: &KeptReturn,
    sentinel: bool,
) -> CheckResult<()> {
    let path = folder(root, kept.exchange);
    match read(root, &path, kept.exchange)? {
        Some(saved) if saved == *kept => Ok(sync_dir(&path)?),
        None if sentinel => files::write_record(&path, NAME, TEMP, kept),
        _ => Err(DAMAGED),
    }
}

impl Evidence<'_> {
    pub(in crate::store_replacement) fn has_kept_return(&self, plan: &str) -> CheckResult<bool> {
        self.check_root()?;
        let kept = parent(self.root())?;
        if !paths::real_dir(&kept)? {
            return Ok(false);
        }
        for entry in fs::read_dir(kept)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(exchange) = name.to_str().and_then(exchange_id) else {
                continue;
            };
            if read(self.root(), &entry.path(), exchange)?
                .is_some_and(|kept| kept.run == self.run && kept.plan_sha256 == plan)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub(in crate::store_replacement) fn exchange_id(id: &str) -> Option<NonZeroU128> {
    if id.len() != 32 || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    NonZeroU128::new(u128::from_str_radix(id, 16).ok()?)
}

pub(in crate::store_replacement) fn read(
    root: &Path,
    folder: &Path,
    exchange: NonZeroU128,
) -> CheckResult<Option<KeptReturn>> {
    if folder != self::folder(root, exchange) {
        return Err(DAMAGED);
    }
    if !paths::real_dir(folder)? {
        return Err(DAMAGED);
    }
    exact_name(folder)?;
    paths::require_same_volume(root, folder)?;
    let path = folder.join(NAME);
    if !files::regular(&path)? {
        return Ok(None);
    }
    let (file, stamp) = return_owner::open(&path, paths::identity(root)?.0)?;
    let Bounded::Bytes(bytes) = files::read_bounded_file(&file, 4096)? else {
        return Err(DAMAGED);
    };
    let Record::Present(kept) = files::decode_record::<KeptReturn>(&bytes) else {
        return Err(DAMAGED);
    };
    if stamp.links != 1
        || kept.exchange != exchange
        || !is_digest(&kept.plan_sha256)
        || check_restore_run(&kept.run).is_err()
    {
        return Err(DAMAGED);
    }
    Ok(Some(kept))
}
