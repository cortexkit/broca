//! Whether Model Runner can write to its data folder. Without that no start gets as far as its
//! own log, so nothing else names the cause.

use std::path::{Path, PathBuf};

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Evidence, EvidenceValue, Finding, PathCategory, Severity};

use super::finding;

// Each sentence is the same on every computer, so that a problem report can carry it: the shell
// that runs the command fills in the person's account and folder.
#[cfg(unix)]
const OTHER_OWNER: &str = "Model Runner can't start: its data folder, or a file in it, belongs to another user. Run: sudo chown -R \"$(id -un)\" \"${XDG_DATA_HOME:-$HOME/.local/share}/cortexkit/broca\"";
#[cfg(unix)]
const NO_RIGHT: &str = "Model Runner can't start: it isn't allowed to write to its own data folder. Run: chmod -R u+rwX \"${XDG_DATA_HOME:-$HOME/.local/share}/cortexkit/broca\"";
#[cfg(unix)]
const READ_ONLY: &str =
    "Model Runner can't start: the disk that holds its data folder can only be read, not written.";
#[cfg(windows)]
const WRONG_DRIVE: &str = "Model Runner can't start: its data folder must be on a drive formatted with NTFS, because other drives can't keep it private to your account. Move the folder to such a drive.";
#[cfg(windows)]
const NO_RIGHT: &str = "Model Runner can't start: Windows doesn't let it write to its data folder. In the folder's Properties, under Security, give your account Full control of it and of everything in it.";

/// The finding, or none when the folder and the files a start opens in it can be written.
/// Nothing is written to find out.
pub(super) fn checks(root: &Path, root_exists: bool) -> Result<Vec<Finding>, CheckError> {
    if !root_exists {
        return Ok(Vec::new());
    }
    #[cfg(windows)]
    if broca_module_serve::state_root_lock::drive_is_open_to_all(root) {
        return Ok(vec![not_writable(root, WRONG_DRIVE)]);
    }
    Ok(targets(root)
        .into_iter()
        .find_map(|path| refusal(&path).map(|summary| (path, summary)))
        .map(|(path, summary)| not_writable(&path, summary))
        .into_iter()
        .collect())
}

fn not_writable(path: &Path, summary: &str) -> Finding {
    let evidence = Evidence::new(
        "path",
        EvidenceValue::Path {
            category: PathCategory::Data,
            path: path.to_string_lossy().into_owned(),
        },
    );
    finding(
        "state.not_writable",
        Severity::Error,
        summary,
        evidence.into_iter().collect(),
    )
}

/// The folder first, then what is directly in it and in its log folder: what one start under
/// `sudo` leaves behind for the other user.
fn targets(root: &Path) -> Vec<PathBuf> {
    let mut targets = vec![root.to_owned()];
    for folder in [root.to_owned(), root.join("logs")] {
        let Ok(entries) = std::fs::read_dir(folder) else {
            continue;
        };
        targets.extend(entries.flatten().map(|entry| entry.path()));
    }
    // A link's target may lie outside the data folder. The Doctor lease is optional for startup.
    let doctor_lease = root.join(broca_module_serve::state_root_lock::DOCTOR_LEASE_FILE);
    targets.retain(|path| {
        path == root
            || (path != &doctor_lease
                && std::fs::symlink_metadata(path)
                    .is_ok_and(|found| found.is_file() || found.is_dir()))
    });
    targets
}

#[cfg(unix)]
fn refusal(path: &Path) -> Option<&'static str> {
    use rustix::fs::{access, Access};
    use std::os::unix::fs::MetadataExt;
    let folder = std::fs::metadata(path).is_ok_and(|found| found.is_dir());
    let wanted = if folder {
        Access::READ_OK | Access::WRITE_OK | Access::EXEC_OK
    } else {
        Access::READ_OK | Access::WRITE_OK
    };
    match access(path, wanted) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => None,
        Err(rustix::io::Errno::ROFS) => Some(READ_ONLY),
        Err(_) => {
            let own = std::fs::symlink_metadata(path)
                .is_ok_and(|found| found.uid() == rustix::process::geteuid().as_raw());
            Some(if own { NO_RIGHT } else { OTHER_OWNER })
        }
    }
}

#[cfg(windows)]
fn refusal(path: &Path) -> Option<&'static str> {
    use std::os::windows::fs::OpenOptionsExt;
    // Opening for these rights changes nothing. A folder needs the flag that lets it be opened.
    const FILE_ADD_FILE: u32 = 0x2;
    const FILE_ADD_SUBDIRECTORY: u32 = 0x4;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let mut options = std::fs::OpenOptions::new();
    if std::fs::metadata(path).is_ok_and(|found| found.is_dir()) {
        options
            .access_mode(FILE_ADD_FILE | FILE_ADD_SUBDIRECTORY)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    } else {
        options.read(true).write(true);
    }
    match options.open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Some(NO_RIGHT),
        _ => None,
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::doctor::tests::Fixture;
    use crate::doctor::Mode;
    use std::os::unix::fs::PermissionsExt;

    fn summary(findings: &[Finding]) -> Option<&str> {
        findings
            .iter()
            .find(|finding| finding.id().as_str() == "state.not_writable")
            .map(Finding::summary)
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// A folder, and a file in it, that can't be written are both named, also when the folder
    /// can't even be listed, which would otherwise fail the doctor's whole check.
    #[test]
    fn a_folder_or_file_that_cannot_be_written_is_named() {
        if rustix::process::geteuid().is_root() {
            // Root may write everything, so there is nothing to find.
            return;
        }
        let fixture = Fixture::new("not-writable");
        let state = fixture.state();
        std::fs::create_dir_all(state.join("logs")).unwrap();
        set_mode(&state, 0o700);
        assert_eq!(summary(&fixture.check(Mode::Full)), None);
        for mode in [0o500, 0o000] {
            set_mode(&state, mode);
            for check in [Mode::Quick, Mode::Full] {
                assert_eq!(summary(&fixture.check(check)), Some(NO_RIGHT), "{mode:o}");
            }
        }
        set_mode(&state, 0o700);
        let lock = state.join("broca.lock");
        std::fs::write(&lock, b"").unwrap();
        set_mode(&lock, 0o400);
        assert_eq!(summary(&fixture.check(Mode::Quick)), Some(NO_RIGHT));
        set_mode(&lock, 0o600);
        assert_eq!(summary(&fixture.check(Mode::Quick)), None);

        let doctor_lease = state.join(broca_module_serve::state_root_lock::DOCTOR_LEASE_FILE);
        std::fs::write(&doctor_lease, b"").unwrap();
        set_mode(&doctor_lease, 0o400);
        assert_eq!(summary(&fixture.check(Mode::Quick)), None);
    }

    /// A folder of root that this user can't write is the case of a start under `sudo`.
    #[test]
    fn a_folder_of_another_user_gets_the_command_that_takes_it_back() {
        if rustix::process::geteuid().is_root() {
            return;
        }
        assert_eq!(refusal(Path::new("/etc")), Some(OTHER_OWNER));
        assert!(OTHER_OWNER.chars().count() <= 200, "{}", OTHER_OWNER.len());
    }
}
