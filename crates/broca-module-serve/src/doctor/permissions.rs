use std::path::{Path, PathBuf};

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::Finding;

use super::{count, safe_finding};

const QUICK_SUMMARY: &str =
    "Model Runner's data folder or settings can be read by other accounts on this computer.";
const QUICK_STEP: &str = "Make Model Runner's data folder and settings readable only by you.";
const FULL_SUMMARY: &str =
    "Some of Model Runner's saved files can be read by other accounts on this computer.";
const FULL_STEP: &str = "Make them readable only by you.";
const QUICK_TIMEOUT_MS: u64 = 60_000;
const FULL_TIMEOUT_MS: u64 = 600_000;

pub(super) fn quick_checks(root: &Path, settings: &Path) -> Result<Vec<Finding>, CheckError> {
    let targets = quick_targets(root, settings).map_err(|_| CheckError)?;
    let open = open_targets(&targets).map_err(|_| CheckError)?.len();
    if open == 0 {
        return Ok(Vec::new());
    }
    Ok(vec![safe_finding(
        "permissions.not_owner_only",
        QUICK_SUMMARY,
        vec![count("n_paths", open as u64)],
        QUICK_STEP,
        QUICK_TIMEOUT_MS,
    )])
}

pub(super) fn full_checks(root: &Path) -> Result<Vec<Finding>, CheckError> {
    let targets = full_targets(root).map_err(|_| CheckError)?;
    let open = open_targets(&targets).map_err(|_| CheckError)?.len();
    if open == 0 {
        return Ok(Vec::new());
    }
    Ok(vec![safe_finding(
        "permissions.files_not_owner_only",
        FULL_SUMMARY,
        vec![count("n_paths", open as u64)],
        FULL_STEP,
        FULL_TIMEOUT_MS,
    )])
}

pub(super) fn apply(finding: &Finding) -> Result<u64, ()> {
    let id = finding.id();
    let root = doctor_state_root()?;
    let targets = if id.as_str() == "permissions.not_owner_only" {
        quick_targets(
            &root,
            &super::managed_settings_file(doctor_env).map_err(|_| ())?,
        )
        .map_err(|_| ())?
    } else if id.as_str() == "permissions.files_not_owner_only" {
        full_targets(&root).map_err(|_| ())?
    } else {
        return Err(());
    };
    apply_to_targets(&targets)
}

#[cfg(all(test, unix))]
fn apply_at(finding: &Finding, root: &Path, settings: &Path) -> Result<u64, ()> {
    let targets = if finding.id().as_str() == "permissions.not_owner_only" {
        quick_targets(root, settings).map_err(|_| ())?
    } else if finding.id().as_str() == "permissions.files_not_owner_only" {
        full_targets(root).map_err(|_| ())?
    } else {
        return Err(());
    };
    apply_to_targets(&targets)
}

fn apply_to_targets(targets: &[PathBuf]) -> Result<u64, ()> {
    let mut changed = 0_u64;
    for target in targets {
        if tighten_target(target).map_err(|_| ())? {
            changed += 1;
        }
    }
    Ok(changed)
}

fn doctor_state_root() -> Result<PathBuf, ()> {
    broca_module_serve::state_root::resolve_state_root_with(doctor_env)
        .map(broca_module_serve::state_root::follow_link)
        .map_err(|_| ())
}

fn doctor_env(key: &str) -> Option<std::ffi::OsString> {
    match key {
        "XDG_DATA_HOME" | "XDG_CONFIG_HOME" | "HOME" | "LOCALAPPDATA" | "APPDATA"
        | "USERPROFILE" => std::env::var_os(key),
        _ => None,
    }
}

fn quick_targets(root: &Path, settings: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut targets = Vec::new();
    if inspect(root)?.is_some_and(|kind| kind == EntryKind::Directory) {
        targets.push(root.to_owned());
        for entry in std::fs::read_dir(root)? {
            let path = entry?.path();
            if inspect(&path)?.is_some() {
                targets.push(path);
            }
        }
    } else if inspect(root)?.is_some() {
        targets.push(root.to_owned());
    }
    if inspect(settings)?.is_some() {
        targets.push(settings.to_owned());
    }
    Ok(targets)
}

fn full_targets(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut targets = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let Some(kind) = inspect(&path)? else {
            continue;
        };
        targets.push(path.clone());
        if kind == EntryKind::Directory {
            for entry in std::fs::read_dir(&path)? {
                pending.push(entry?.path());
            }
        }
    }
    Ok(targets)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryKind {
    File,
    Directory,
}

/// Inspect without following a link. Links themselves have no portable owner-only mode to repair,
/// and their targets can point outside the two doctor homes.
fn inspect(path: &Path) -> std::io::Result<Option<EntryKind>> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink() || broca_owner_only::is_reparse(&metadata) {
        return Ok(None);
    }
    if metadata.is_dir() {
        Ok(Some(EntryKind::Directory))
    } else if metadata.is_file() {
        Ok(Some(EntryKind::File))
    } else {
        Ok(None)
    }
}

fn open_targets(targets: &[PathBuf]) -> std::io::Result<Vec<PathBuf>> {
    let mut open = Vec::new();
    for target in targets {
        if is_too_open(target)? {
            open.push(target.clone());
        }
    }
    Ok(open)
}

fn is_too_open(path: &Path) -> std::io::Result<bool> {
    if inspect(path)?.is_none() {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        Ok(std::fs::symlink_metadata(path)?.permissions().mode() & 0o077 != 0)
    }
    #[cfg(windows)]
    {
        Ok(!broca_owner_only::is_private(path)?)
    }
}

fn tighten_target(path: &Path) -> std::io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut options = std::fs::OpenOptions::new();
        options
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = match options.open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() && !metadata.is_dir() {
            return Ok(false);
        }
        let mode = metadata.permissions().mode();
        if mode & 0o077 == 0 {
            return Ok(false);
        }
        // fchmod operates on the no-follow handle, not a path that could have been replaced by a
        // link after inspection. Only an object still open to group/other users is changed.
        file.set_permissions(std::fs::Permissions::from_mode(if metadata.is_dir() {
            0o700
        } else {
            0o600
        }))?;
        Ok(true)
    }
    #[cfg(windows)]
    {
        if inspect(path)?.is_none() {
            return Ok(false);
        }
        if broca_owner_only::is_private(path)? {
            return Ok(false);
        }
        // repair reopens the object itself, refuses reparse points, preserves its owner and
        // replaces only the discretionary access-control list with the crate's owner+SYSTEM
        // descriptor.
        broca_owner_only::repair(path)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::doctor::has;
    use crate::doctor::tests::Fixture;
    use crate::doctor::Mode;

    #[test]
    fn quick_and_full_permission_plans_are_safe_and_need_no_stop() {
        let fixture = Fixture::new("permission-plans");
        std::fs::create_dir_all(fixture.state()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(fixture.state(), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
        #[cfg(windows)]
        broca_owner_only::test_support::broaden(&fixture.state());
        let quick = fixture.check(Mode::Quick);
        let quick = quick
            .iter()
            .find(|finding| finding.id().as_str() == "permissions.not_owner_only")
            .unwrap();
        assert_eq!(quick.fix().class(), cortexkit_doctor::FixClass::Safe);
        assert!(!quick.fix().needs_stop());
        assert_eq!(quick.summary(), QUICK_SUMMARY);
        assert_eq!(quick.fix().plan().unwrap().steps(), [QUICK_STEP]);

        let full = fixture.check(Mode::Full);
        let full = full
            .iter()
            .find(|finding| finding.id().as_str() == "permissions.files_not_owner_only")
            .unwrap();
        assert_eq!(full.fix().class(), cortexkit_doctor::FixClass::Safe);
        assert!(!full.fix().needs_stop());
        assert_eq!(full.fix().plan().unwrap().steps(), [FULL_STEP]);
    }

    #[cfg(unix)]
    #[test]
    fn deep_file_is_full_only_while_private_trees_have_no_permission_finding() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = Fixture::new("deep-permissions");
        let deep = fixture.state().join("sessions/example/deep");
        std::fs::create_dir_all(deep.parent().unwrap()).unwrap();
        std::fs::write(&deep, b"session data").unwrap();
        for directory in [
            fixture.state(),
            fixture.state().join("sessions"),
            fixture.state().join("sessions/example"),
        ] {
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        std::fs::set_permissions(&deep, std::fs::Permissions::from_mode(0o644)).unwrap();
        let quick = fixture.check(Mode::Quick);
        assert!(!has(&quick, "permissions.not_owner_only"));
        assert!(!has(&quick, "permissions.files_not_owner_only"));
        let full = fixture.check(Mode::Full);
        assert!(has(&full, "permissions.files_not_owner_only"));

        std::fs::set_permissions(&deep, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(!has(
            &fixture.check(Mode::Full),
            "permissions.files_not_owner_only"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn apply_tightens_only_open_targets_is_idempotent_and_never_follows_links() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let fixture = Fixture::new("permission-apply");
        std::fs::create_dir_all(fixture.state()).unwrap();
        let file = fixture.state().join("run-index.db");
        std::fs::write(&file, b"store").unwrap();
        let private_executable = fixture.state().join("private-tool");
        std::fs::write(&private_executable, b"private").unwrap();
        std::fs::set_permissions(&private_executable, std::fs::Permissions::from_mode(0o700))
            .unwrap();
        std::fs::create_dir_all(fixture.settings().parent().unwrap()).unwrap();
        std::fs::write(fixture.settings(), "{}").unwrap();
        let outside = fixture.root.join("outside");
        std::fs::write(&outside, b"outside").unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o644)).unwrap();
        symlink(&outside, fixture.state().join("linked")).unwrap();
        for path in [&file, &fixture.settings()] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        std::fs::set_permissions(fixture.state(), std::fs::Permissions::from_mode(0o755)).unwrap();

        let finding = fixture
            .check(Mode::Quick)
            .into_iter()
            .find(|finding| finding.id().as_str() == "permissions.not_owner_only")
            .unwrap();
        assert_eq!(
            apply_at(&finding, &fixture.state(), &fixture.settings()).unwrap(),
            3
        );
        assert_eq!(
            apply_at(&finding, &fixture.state(), &fixture.settings()).unwrap(),
            0
        );
        let mode = |path: &Path| {
            std::fs::symlink_metadata(path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode(&fixture.state()), 0o700);
        assert_eq!(mode(&file), 0o600);
        assert_eq!(mode(&fixture.settings()), 0o600);
        assert_eq!(
            mode(&private_executable),
            0o700,
            "private means no group/other access, not stripping owner bits"
        );
        assert_eq!(
            mode(&outside),
            0o644,
            "a link target outside the state root is untouched"
        );
    }
}
