use sha2::{Digest, Sha256};
use std::fs::{self, File, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub(super) struct Programs {
    pub daemon: PathBuf,
    pub tracker: PathBuf,
    pub approvals: Option<PathBuf>,
    pub routing: Option<PathBuf>,
}

impl Programs {
    pub(super) fn stage(rig: &Path) -> Self {
        Self::stage_for(rig, false, false)
    }

    pub(super) fn stage_cards(rig: &Path) -> Self {
        Self::stage_for(rig, true, false)
    }

    pub(super) fn stage_key_trial(rig: &Path) -> Self {
        Self::stage_for(rig, false, true)
    }

    fn stage_for(rig: &Path, cards: bool, routing: bool) -> Self {
        let source = PathBuf::from(std::env::var_os("SPEND_WAIT_TRIAL_PROGRAMS").expect(
            "SPEND_WAIT_TRIAL_PROGRAMS must name the directory with Linux x64 packages and digests",
        ));
        let bin = rig.join("bin");
        fs::create_dir(&bin).unwrap();
        Self {
            daemon: extract(&source, &bin, "ck-subc"),
            tracker: extract(&source, &bin, "ck-astrocyte"),
            approvals: cards.then(|| extract(&source, &bin, "ck-cingulate")),
            routing: routing.then(|| extract(&source, &bin, "ck-striatum")),
        }
    }
}

fn extract(source: &Path, bin: &Path, name: &str) -> PathBuf {
    let basename = format!("{name}-linux-x64.zip");
    let archive = source.join(&basename);
    let sidecar = source.join(format!("{basename}.sha256"));
    let expected =
        fs::read_to_string(&sidecar).unwrap_or_else(|e| panic!("{}: {e}", sidecar.display()));
    let mut fields = expected.split_whitespace();
    let digest = fields.next().expect("package SHA-256 digest");
    assert_eq!(fields.next(), Some(basename.as_str()), "{expected:?}");
    assert!(fields.next().is_none(), "{expected:?}");

    let mut file = File::open(&archive).unwrap_or_else(|e| panic!("{}: {e}", archive.display()));
    let mut hasher = Sha256::new();
    io::copy(&mut file, &mut hasher).unwrap();
    assert_eq!(format!("{:x}", hasher.finalize()), digest, "{basename}");

    // Extract the one expected entry into a file we chose, not paths from the archive.
    let executable = bin.join(name);
    let status = Command::new("unzip")
        .arg("-p")
        .arg(archive)
        .arg(name)
        .stdin(Stdio::null())
        .stdout(File::create(&executable).unwrap())
        .status()
        .expect("execute unzip for Linux trial packages");
    assert!(status.success(), "extract {basename}: {status}");
    fs::set_permissions(&executable, Permissions::from_mode(0o700)).unwrap();
    executable
}
