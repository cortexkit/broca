//! Creation-time permissions and native filesystem operations for broca's private state.
#![deny(unsafe_code)]

use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

#[cfg(windows)]
#[allow(unsafe_code)]
mod windows;

#[cfg(windows)]
pub use windows::flush_directory;

#[cfg(all(windows, any(test, feature = "test-support")))]
pub mod test_support;

pub mod thread;

#[cfg(test)]
mod thread_sites_tests;

/// The subset of file-open options used by private state writers.
#[derive(Default)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    append: bool,
    create: bool,
    create_new: bool,
    truncate: bool,
}

impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn read(&mut self, value: bool) -> &mut Self {
        self.read = value;
        self
    }
    pub fn write(&mut self, value: bool) -> &mut Self {
        self.write = value;
        self
    }
    pub fn append(&mut self, value: bool) -> &mut Self {
        self.append = value;
        self
    }
    pub fn create(&mut self, value: bool) -> &mut Self {
        self.create = value;
        self
    }
    pub fn create_new(&mut self, value: bool) -> &mut Self {
        self.create_new = value;
        self
    }
    pub fn truncate(&mut self, value: bool) -> &mut Self {
        self.truncate = value;
        self
    }

    /// Windows supplies a protected owner+SYSTEM DACL to the creating syscall. Existing
    /// files are checked on the opened handle before any truncation or caller IO.
    pub fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        #[cfg(windows)]
        {
            let file = windows::open_file(path.as_ref(), self)?;
            #[cfg(feature = "test-support")]
            test_support::created(path.as_ref());
            Ok(file)
        }
        #[cfg(not(windows))]
        {
            let mut options = std::fs::OpenOptions::new();
            options
                .read(self.read)
                .write(self.write)
                .append(self.append)
                .create(self.create)
                .create_new(self.create_new)
                .truncate(self.truncate);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            options.open(path)
        }
    }
}

/// How long [`rename`] waits on Windows for another program to let go of a file.
#[cfg(windows)]
const RENAME_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Renames `from` over `to`. Windows refuses that while another program has either file open
/// without sharing deletion, as some virus scanners, search indexers and backup programs do for a
/// moment after a file was written. So on Windows such a refusal is tried again for up to a
/// second, on the calling thread; a lasting refusal is returned after that.
pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    #[cfg(windows)]
    {
        const ACCESS_DENIED: i32 = 5;
        const SHARING_VIOLATION: i32 = 32;
        let give_up = std::time::Instant::now() + RENAME_WAIT;
        let mut pause = std::time::Duration::from_millis(5);
        loop {
            match std::fs::rename(&from, &to) {
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(ACCESS_DENIED | SHARING_VIOLATION)
                    ) && std::time::Instant::now() < give_up =>
                {
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(std::time::Duration::from_millis(100));
                }
                result => return result,
            }
        }
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(from, to)
    }
}

pub fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    create_directory(path.as_ref(), false)
}

pub fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    create_directory(path.as_ref(), true)
}

fn create_directory(path: &Path, recursive: bool) -> io::Result<()> {
    #[cfg(windows)]
    {
        windows::create_directory(path, recursive)
    }
    #[cfg(not(windows))]
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(recursive);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)
    }
}

/// Reject unknown or non-private Windows ACLs. Other platforms retain their callers'
/// existing mode-validation policy, rather than acquiring extra open-time restrictions.
pub fn validate(path: impl AsRef<Path>) -> io::Result<()> {
    #[cfg(windows)]
    {
        windows::validate(path.as_ref())
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(windows)]
pub fn validate_inheritable_directory(path: impl AsRef<Path>) -> io::Result<()> {
    windows::validate_inheritable_directory(path.as_ref())
}

/// Return the Windows volume serial number and file index of an opened file.
///
/// Querying the handle keeps identity checks tied to the file being read, even if its
/// path is replaced concurrently. This does not inspect or validate the file's ACL.
#[cfg(windows)]
pub fn file_identity(file: &File) -> io::Result<(u32, u64)> {
    windows::file_identity(file)
}

/// Return the number of hard links to the object named by the open Windows handle.
#[cfg(windows)]
pub fn file_link_count(file: &File) -> io::Result<u32> {
    windows::file_link_count(file)
}

pub fn validate_if_exists(path: impl AsRef<Path>) -> io::Result<()> {
    match validate(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Distinguish an inspectable insecure ACL (false) from an unreadable ACL (an error).
#[cfg(windows)]
pub fn is_private(path: impl AsRef<Path>) -> io::Result<bool> {
    windows::is_private(path.as_ref())
}

/// Repair only this object, preserving its owner. Reparse points are refused, never followed.
#[cfg(windows)]
pub fn repair(path: impl AsRef<Path>) -> io::Result<()> {
    windows::repair(path.as_ref())
}

/// Whether the drive that holds `path`, which must exist, keeps access lists. exFAT and FAT drives
/// keep none, so every account of the computer can read what is on them, and [`validate`] refuses
/// every file there.
#[cfg(windows)]
pub fn drive_keeps_access_lists(path: impl AsRef<Path>) -> io::Result<bool> {
    windows::drive_keeps_access_lists(path.as_ref())
}

/// Names a file by its path, as `std::fs::canonicalize` does.
pub type NamePath<'a> = &'a dyn Fn(&Path) -> io::Result<PathBuf>;

/// Calls `resolve` with `canonicalize`, which it uses for each path it compares with another.
///
/// Some drives on Windows (RAM disks, some cloud and encrypted drives) can't say what a path leads
/// to, and answer "Incorrect function". There `resolve` starts again, with paths that are only made
/// absolute: all of them, so that a folder and what lies in it are always named alike. A junction
/// inside the folder isn't noticed on such a drive, which is acceptable because only somebody who
/// can already write into the folder can make one.
pub fn by_real_path<T>(
    canonicalize: NamePath<'_>,
    resolve: impl Fn(NamePath<'_>) -> io::Result<T>,
) -> io::Result<T> {
    let resolved = resolve(canonicalize);
    #[cfg(windows)]
    {
        const INCORRECT_FUNCTION: i32 = 1;
        if matches!(&resolved, Err(error) if error.raw_os_error() == Some(INCORRECT_FUNCTION)) {
            return resolve(&|path| {
                // As `canonicalize`, it knows no path that doesn't exist.
                std::fs::metadata(path)?;
                std::path::absolute(path)
            });
        }
    }
    resolved
}

/// True for every Windows reparse point, including junctions which are not Rust symlinks.
pub fn is_reparse(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

#[cfg(all(test, unix))]
mod unix_tests {
    use super::*;
    use std::{
        io::Write,
        os::unix::fs::PermissionsExt,
        sync::atomic::{AtomicU64, Ordering},
    };
    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "broca-private-unix-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            Self(path)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }
    #[test]
    fn unix_new_objects_are_owner_only() {
        let fixture = Fixture::new();
        let dir = fixture.0.join("nested/leaf");
        create_dir_all(&dir).unwrap();
        let file = dir.join("file");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)
            .unwrap();
        assert_eq!(mode(&file), 0o600);
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&fixture.0.join("nested")), 0o700);
        assert_eq!(
            mode(&fixture.0),
            0o755,
            "shared ancestor must not be narrowed"
        );
    }
    #[test]
    fn unix_existing_modes_are_not_repaired_on_open() {
        let fixture = Fixture::new();
        let file = fixture.0.join("file");
        std::fs::write(&file, b"old").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        OpenOptions::new()
            .append(true)
            .create(true)
            .open(&file)
            .unwrap()
            .write_all(b"new")
            .unwrap();
        create_dir_all(&fixture.0).unwrap();
        assert_eq!(mode(&file), 0o644);
        assert_eq!(mode(&fixture.0), 0o755);
        assert_eq!(std::fs::read(&file).unwrap(), b"oldnew");
    }
    #[test]
    fn unix_open_options_keep_exclusive_and_truncate_semantics() {
        let fixture = Fixture::new();
        let file = fixture.0.join("file");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)
            .unwrap()
            .write_all(b"original")
            .unwrap();
        assert_eq!(
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&file)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&file)
            .unwrap()
            .write_all(b"new")
            .unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"new");
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use std::{io::Read, io::Write, os::windows::ffi::OsStrExt};
    use test_support::{acl_snapshot, assert_protected_private, broaden, reset_acl, BroadParent};
    #[test]
    fn windows_creation_ignores_broad_parent_acl() {
        let fixture = BroadParent::new("helper");
        let dir = fixture.path.join("nested/leaf");
        create_dir_all(&dir).unwrap();
        let path = fixture.path.join("file");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap()
            .write_all(b"private")
            .unwrap();
        for candidate in [&dir, &fixture.path.join("nested"), &path] {
            assert_protected_private(candidate);
        }
    }
    #[test]
    fn windows_file_open_refuses_before_truncating() {
        let fixture = BroadParent::new("truncate");
        let path = fixture.path.join("file");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap()
            .write_all(b"unchanged")
            .unwrap();
        broaden(&path);
        assert!(OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&path)
            .is_err());
        reset_acl(&path);
        assert_eq!(std::fs::read(&path).unwrap(), b"unchanged");
    }

    /// Another program, such as a virus scanner, has the target open without sharing deletion.
    /// The rename waits until it lets go, and gives the refusal back when it never does.
    #[test]
    fn windows_rename_waits_for_a_program_that_holds_the_target() {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 1;
        let fixture = BroadParent::new("held-rename");
        let (from, to) = (fixture.path.join("new"), fixture.path.join("held"));
        std::fs::write(&from, b"new").unwrap();
        std::fs::write(&to, b"old").unwrap();
        let hold = || {
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(FILE_SHARE_READ)
                .open(&to)
                .unwrap()
        };
        let held = hold();
        std::fs::rename(&from, &to).expect_err("the held target refuses a plain rename");
        rename(&from, &to).expect_err("a target held for good is still refused");
        assert_eq!(std::fs::read(&from).unwrap(), b"new");
        drop(held);
        let held = hold();
        let release = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            drop(held);
        });
        rename(&from, &to).expect("the rename waits for the holder to let go");
        release.join().unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), b"new");
    }

    /// A drive that can't say what a path leads to: every path is then only made absolute, the
    /// ones already resolved, too. Any other error stays one.
    #[test]
    fn windows_drives_without_real_paths_get_absolute_ones() {
        let fixture = BroadParent::new("no-real-paths");
        let (folder, file) = (fixture.path.clone(), fixture.path.join("file"));
        std::fs::write(&file, b"x").unwrap();
        let both = |canonicalize: NamePath<'_>| {
            by_real_path(canonicalize, |name| Ok((name(&folder)?, name(&file)?)))
        };
        let real = both(&|path| std::fs::canonicalize(path)).unwrap();
        assert!(real.0.to_string_lossy().starts_with(r"\\?\"), "{real:?}");

        // Only the file's drive has no answer. The folder would keep its other spelling.
        let half = both(&|path| {
            if path == file {
                Err(io::Error::from_raw_os_error(1))
            } else {
                std::fs::canonicalize(path)
            }
        });
        assert_eq!(half.unwrap(), (folder.clone(), file.clone()));

        let missing = by_real_path(&|_| Err(io::Error::from_raw_os_error(1)), |name| {
            name(&fixture.path.join("missing"))
        });
        assert_eq!(missing.unwrap_err().kind(), io::ErrorKind::NotFound);
        let refused = both(&|_| Err(io::Error::from_raw_os_error(5)));
        assert_eq!(refused.unwrap_err().raw_os_error(), Some(5));
    }

    #[test]
    fn windows_acl_fixture_mutates_only_dacl_and_can_reset_without_acl_read() {
        let fixture = BroadParent::new("dacl-only-fixture");
        let path = fixture.path.join("file");
        std::fs::write(&path, b"fixture bytes").unwrap();
        let before = test_support::acl_snapshot(&path);
        broaden(&path);
        let after = test_support::acl_snapshot(&path);
        assert_eq!(before.split("D:").next(), after.split("D:").next());
        test_support::deny_acl_read(&path);
        reset_acl(&path);
        assert_eq!(std::fs::read(&path).unwrap(), b"fixture bytes");
        assert!(!test_support::acl_snapshot(&path).is_empty());
    }

    struct LongPathFixture {
        root: PathBuf,
        directory: PathBuf,
    }

    impl LongPathFixture {
        fn new(tag: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("broca-long-path-{tag}-{}", std::process::id()));
            create_dir(&root).unwrap();
            let mut directory = root.clone();
            while directory.as_os_str().encode_wide().count() <= 340 {
                directory.push("long-component-".repeat(5));
            }
            Self { root, directory }
        }
    }

    impl Drop for LongPathFixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }

    #[test]
    fn windows_long_paths_preserve_private_creation_open_repair_and_rename() {
        let fixture = LongPathFixture::new("io");
        let root = &fixture.directory;
        assert!(!root.as_os_str().to_string_lossy().starts_with(r"\\?\"));
        create_dir_all(root).unwrap();
        let dir = root.join("leaf");
        create_dir(&dir).unwrap();
        let path = dir.join("private");
        assert!(path.as_os_str().encode_wide().count() > 300);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap()
            .write_all(b"private")
            .unwrap();
        // With create(true), a failed Win32 create must reopen the existing file.
        OpenOptions::new()
            .append(true)
            .create(true)
            .open(&path)
            .unwrap()
            .write_all(b" contents")
            .unwrap();
        let mut contents = Vec::new();
        OpenOptions::new()
            .read(true)
            .open(&path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        assert_eq!(contents, b"private contents");
        validate_inheritable_directory(&dir).unwrap();
        validate(&path).unwrap();
        assert!(is_private(&path).unwrap());
        for candidate in [root, &dir, &path] {
            // PowerShell's independent ACL reader also needs the extended spelling.
            let extended = std::fs::canonicalize(candidate).unwrap();
            assert_protected_private(&extended);
            let before = acl_snapshot(&extended);
            repair(candidate).unwrap();
            assert_eq!(acl_snapshot(&extended), before);
        }
        let renamed = dir.join("renamed");
        test_support::move_file_without_replacing(&path, &renamed).unwrap();
        assert!(!path.exists());
        assert_eq!(std::fs::read(&renamed).unwrap(), b"private contents");
        assert_protected_private(&std::fs::canonicalize(&renamed).unwrap());
        std::fs::remove_file(&renamed).unwrap();
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn windows_long_media_objects_and_writer_markers() {
        let fixture = LongPathFixture::new("staging");
        let upload_id = "f".repeat(64);
        let writer_id = "b".repeat(32);
        let address = "a".repeat(16);
        for relative in [
            PathBuf::from("media-uploads/objects").join(&upload_id),
            PathBuf::from("media-uploads/refs").join(format!("{upload_id}.json.tmp")),
            PathBuf::from("open-writers").join(format!("{address}.{writer_id}.tmp")),
        ] {
            let path = fixture.directory.join(relative);
            assert!(path.as_os_str().encode_wide().count() > 300);
            // std prepares the parents so a raw-path regression fails at the writable open,
            // not at directory creation. The private fixture root supplies the inherited ACL.
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .unwrap();
            file.write_all(b"staged bytes").unwrap();
            file.sync_all().unwrap();
            drop(file);
            let mut contents = Vec::new();
            OpenOptions::new()
                .read(true)
                .open(&path)
                .unwrap()
                .read_to_end(&mut contents)
                .unwrap();
            assert_eq!(contents, b"staged bytes");
            assert_protected_private(&std::fs::canonicalize(&path).unwrap());
        }
    }

    #[test]
    fn windows_long_path_junction_is_still_refused() {
        let fixture = LongPathFixture::new("junction");
        let root = &fixture.directory;
        create_dir_all(root).unwrap();
        let external = fixture.root.join("external");
        std::fs::create_dir(&external).unwrap();
        let marker = external.join("untouched");
        std::fs::write(&marker, b"external marker").unwrap();
        let before = [acl_snapshot(&external), acl_snapshot(&marker)];
        let link = root.join("junction");
        let extended_link = std::fs::canonicalize(root).unwrap().join("junction");
        let result = std::process::Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .arg(&extended_link)
            .arg(&external)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "junction fixture: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(is_reparse(&std::fs::symlink_metadata(&link).unwrap()));
        for candidate in [&link, &extended_link] {
            assert!(validate(candidate)
                .unwrap_err()
                .to_string()
                .contains("reparse"));
            assert!(repair(candidate)
                .unwrap_err()
                .to_string()
                .contains("reparse"));
            assert!(create_dir_all(candidate)
                .unwrap_err()
                .to_string()
                .contains("reparse"));
        }
        assert_eq!([acl_snapshot(&external), acl_snapshot(&marker)], before);
        assert_eq!(std::fs::read(&marker).unwrap(), b"external marker");
        std::fs::remove_dir(&link).unwrap();
    }
}
