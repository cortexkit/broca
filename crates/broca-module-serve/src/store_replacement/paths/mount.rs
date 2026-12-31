use std::path::Path;

use super::CheckResult;
#[cfg(target_os = "linux")]
use super::UNSAFE_PATH;

pub(in crate::store_replacement) struct Mount {
    #[cfg(target_os = "linux")]
    id: Option<u64>,
}

impl Mount {
    pub(in crate::store_replacement) fn for_cleanup(
        _private: &Path,
        _stale: bool,
    ) -> CheckResult<Self> {
        Ok(Self {
            #[cfg(target_os = "linux")]
            id: if _stale {
                Some(mount_id(_private)?.ok_or(UNSAFE_PATH)?)
            } else {
                None
            },
        })
    }

    pub(in crate::store_replacement) fn check(&self, _path: &Path) -> CheckResult<()> {
        #[cfg(target_os = "linux")]
        if let Some(expected) = self.id {
            require_mount(expected, mount_id(_path)?)?;
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn mount_id(path: &Path) -> CheckResult<Option<u64>> {
    use rustix::fs::{statx, AtFlags, StatxFlags, CWD};
    let meta = statx(
        CWD,
        path,
        AtFlags::SYMLINK_NOFOLLOW | AtFlags::NO_AUTOMOUNT,
        StatxFlags::MNT_ID,
    )
    .map_err(std::io::Error::from)?;
    Ok((meta.stx_mask & StatxFlags::MNT_ID.bits() != 0).then_some(meta.stx_mnt_id))
}

#[cfg(target_os = "linux")]
fn require_mount(expected: u64, actual: Option<u64>) -> CheckResult<()> {
    // Same-device bind mounts can redirect recursive deletion, too.
    if actual != Some(expected) {
        return Err(UNSAFE_PATH);
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod return_chats {
    use super::*;

    #[test]
    fn stale_return_cleanup_requires_a_known_unchanged_mount_id() {
        let unsafe_path = UNSAFE_PATH;
        assert_eq!(require_mount(42, Some(42)), Ok(()));
        assert_eq!(require_mount(42, Some(43)), Err(unsafe_path));
        assert_eq!(require_mount(42, None), Err(unsafe_path));
    }
}
