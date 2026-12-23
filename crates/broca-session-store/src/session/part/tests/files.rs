//! Parts in real folders: a reader that may not write, beside an owner that does.

use std::path::{Path, PathBuf};

use futures::executor::block_on;

use super::*;
use crate::backend::LocalBackend;
use crate::codec::hex;
use crate::keys::random_id;

#[cfg(unix)]
cipher_tests!(a_part_reads_from_a_folder_that_refuses_writes);
cipher_tests!(a_part_reads_while_its_owner_holds_the_log);
#[cfg(target_os = "macos")]
cipher_tests!(a_part_reads_in_a_process_that_may_not_write);

/// A folder removed at the end, whatever its files' modes are by then.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let name = format!("broca-sealed-part-{}", hex(&random_id().0));
        let folder = Self(std::env::temp_dir().join(name));
        std::fs::create_dir_all(&folder.0).unwrap();
        folder
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        #[cfg(unix)]
        set_modes(&self.0, 0o700, 0o600);
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(unix)]
fn set_modes(path: &Path, folder: u32, file: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    let set = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    // A folder has to be open while its entries change.
    set(path, 0o700);
    for entry in std::fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            set_modes(&entry.path(), folder, file);
        } else {
            set(&entry.path(), file);
        }
    }
    set(path, folder);
}

/// Every file and folder under `root`, with each file's bytes.
#[cfg(unix)]
fn tree(root: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path.clone());
                found.push((path, None));
            } else {
                let bytes = std::fs::read(&path).unwrap();
                found.push((path, Some(bytes)));
            }
        }
    }
    found.sort();
    found
}

/// Reads two rounds in every way a part is read.
async fn read_everything(root: &Path, cipher: Cipher, part: &PartRef) {
    let opened = open(LocalBackend::new(root), cipher, part).await.unwrap();
    let entries = opened.entries(1, PageDirection::Forward, ALL).await;
    assert_eq!(entries.unwrap().len(), 8);
    let backward = opened.compaction_entries(8, PageDirection::Backward, 3);
    assert_eq!(backward.await.unwrap().len(), 3);
    assert!(opened.entry_by_mid("m2").await.unwrap().is_some());
    assert!(opened.block_by_number(3).await.unwrap().is_some());
    let found = opened.entry_by_call_key(&call_key(1), None).await.unwrap();
    assert!(matches!(found, CallLookup::Found(_)));
    let key = call_key(0);
    let scanned = opened.entry_by_call_key_reading_every_message(&key, None);
    assert!(scanned.await.unwrap().is_some());
    let medium = opened.media(3, 0, Some(1)).await.unwrap().unwrap();
    assert_eq!(medium.bytes, Some(pictures(0).1));
    assert!(opened.tool_output(3, 0).await.unwrap().is_some());
}

#[cfg(unix)]
fn a_part_reads_from_a_folder_that_refuses_writes(cipher: Cipher) {
    let folder = Folder::new();
    block_on(async {
        let session = chat(LocalBackend::new(&folder.0), cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        drop(session);
        set_modes(&folder.0, 0o500, 0o400);
        let before = tree(&folder.0);
        read_everything(&folder.0, cipher, &part).await;
        assert_eq!(tree(&folder.0), before);
    });
}

fn a_part_reads_while_its_owner_holds_the_log(cipher: Cipher) {
    let folder = Folder::new();
    block_on(async {
        let mut session = chat(LocalBackend::new(&folder.0), cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        // The owner has its log open for writing, and keeps writing it between the reads.
        for n in 3..5 {
            round(&mut session, n, "").await;
            read_everything(&folder.0, cipher, &part).await;
        }
        seal_before(&mut session, 4).await;
        read_everything(&folder.0, cipher, &part).await;
    });
}

/// The test runs itself again under the system's sandbox, which denies every write to a file. A
/// process that is in a sandbox already can't start another, so there the test only says that it
/// checked nothing. `BROCA_REQUIRE_SANDBOX=1` makes that a failure.
#[cfg(target_os = "macos")]
fn a_part_reads_in_a_process_that_may_not_write(cipher: Cipher) {
    const FOLDER: &str = "BROCA_SEALED_PART_FOLDER";
    const PART: &str = "BROCA_SEALED_PART_REFERENCE";
    if let Some(root) = std::env::var_os(FOLDER) {
        let probe = Path::new(&root).join("probe");
        assert!(std::fs::write(probe, b"x").is_err(), "the sandbox is on");
        let text = std::env::var(PART).unwrap();
        let mut members = text.split(' ').map(str::to_owned);
        let mut next = || members.next().unwrap();
        let part = PartRef {
            locator: next(),
            incarnation: next(),
            position: next(),
            first: 1,
            tag_before: 0,
            through: PartThrough {
                ordinal: 8,
                mid: "m7".into(),
                tag_checkpoint: 8,
            },
        };
        block_on(read_everything(Path::new(&root), cipher, &part));
        return;
    }
    let folder = Folder::new();
    let part = block_on(async {
        let session = chat(LocalBackend::new(&folder.0), cipher, 2, 1).await;
        session.sealed_part().await.unwrap().unwrap()
    });
    let name = std::thread::current().name().unwrap().to_owned();
    let output = std::process::Command::new("/usr/bin/sandbox-exec")
        .args(["-p", "(version 1)(allow default)(deny file-write*)"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture"])
        .env(FOLDER, &folder.0)
        .env(
            PART,
            [part.locator, part.incarnation, part.position].join(" "),
        )
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    let failed = String::from_utf8_lossy(&output.stderr);
    if failed.contains("sandbox_apply") && std::env::var_os("BROCA_REQUIRE_SANDBOX").is_none() {
        eprintln!("not checked: this process can't start a sandbox: {failed}");
        return;
    }
    assert!(
        output.status.success() && said.contains("1 passed"),
        "{said}{failed}"
    );
}
