use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Keep the daemon's files even when a test first drops the live rig and then checks its store.
pub(super) struct OnFailure<'a> {
    root: &'a Path,
    name: &'a str,
    destination: PathBuf,
}

impl<'a> OnFailure<'a> {
    pub(super) fn new(root: &'a Path, name: &'a str) -> Self {
        let target = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"));
        Self {
            root,
            name,
            destination: target.join("rig-survivors"),
        }
    }

    fn preserve(&self) -> io::Result<()> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let prefix = format!(
            "{}-{}-{}",
            self.name,
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        std::fs::create_dir_all(&self.destination)?;
        let copy = |source: &Path, name: &str| {
            // The Windows native workflow uploads flat *.txt files from rig-survivors.
            let destination = self.destination.join(format!("{prefix}-{name}.txt"));
            match std::fs::copy(source, &destination) {
                Ok(_) => eprintln!("test rig: retained {}", destination.display()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => eprintln!("test rig: could not copy {}: {error}", source.display()),
            }
        };
        copy(&self.root.join("daemon.stderr.log"), "daemon.stderr.log");
        copy(&self.root.join("daemon.stdout.log"), "daemon.stdout.log");
        let logs = self.root.join("data-home/cortexkit/run/logs");
        copy(&logs.join("broca.stderr.log"), "broca.stderr.log");
        let entries = match std::fs::read_dir(logs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(name) = name.to_str() {
                if name.starts_with("subc.") && name.ends_with(".log") {
                    copy(&entry.path(), name);
                }
            }
        }
        Ok(())
    }
}

impl Drop for OnFailure<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Err(error) = self.preserve() {
                eprintln!("test rig: could not retain daemon logs: {error}");
            }
        }
    }
}

#[test]
fn daemon_logs_survive_a_post_shutdown_assertion() {
    let root = broca_test_support::scratch_root().join("daemon-evidence");
    let logs = root.join("data-home/cortexkit/run/logs");
    let destination = root.join("artifacts");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(root.join("daemon.stderr.log"), b"raw stderr\xff\r\n").unwrap();
    std::fs::write(logs.join("subc.2026-01-01.log"), b"daemon startup\n").unwrap();
    std::fs::write(logs.join("subc.2026-01-02.log"), b"daemon exit\n").unwrap();
    std::fs::write(logs.join("unrelated.log"), b"not daemon evidence\n").unwrap();

    let evidence = || OnFailure {
        root: &root,
        name: "post-shutdown",
        destination: destination.clone(),
    };
    drop(evidence());
    assert!(!destination.exists());

    let failed = std::panic::catch_unwind(|| {
        let _evidence = evidence();
        panic!("the stopped rig did not record the expected pause");
    });
    assert!(failed.is_err());

    let mut retained: Vec<_> = std::fs::read_dir(&destination)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            assert_eq!(path.extension().unwrap(), "txt");
            std::fs::read(path).unwrap()
        })
        .collect();
    retained.sort();
    assert_eq!(
        retained,
        [
            b"daemon exit\n".to_vec(),
            b"daemon startup\n".to_vec(),
            b"raw stderr\xff\r\n".to_vec(),
        ]
    );
    broca_test_support::remove_rig_dir(&root);
}
