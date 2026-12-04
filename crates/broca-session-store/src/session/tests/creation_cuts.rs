use std::cell::{Cell, RefCell};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Child;

use broca_test_support::{rig_command, rig_process_logs, wait_until_sync};
use futures::executor::block_on;

use super::{addr, deployment, triple, Session};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::head::{self, Residence};
use crate::keys::Cipher;
use crate::record::Record;

const CHILD_ROOT: &str = "BROCA_TEST_CREATION_CUT_ROOT";
const CHILD_BOUNDARY: &str = "BROCA_TEST_CREATION_CUT_BOUNDARY";
const CHILD_TORN: &str = "BROCA_TEST_CREATION_CUT_TORN";
const CHILD_NAME: &str = "creation";
// The frame's four-byte length and its header, but none of its encrypted payload or tag.
const TORN_PREFIX: usize = 4 + crate::frame::HEADER_LEN;

struct Cut {
    root: PathBuf,
    remaining: usize,
    torn: bool,
}

thread_local! {
    static CUT: RefCell<Option<Cut>> = const { RefCell::new(None) };
    static FILE_SYNC_KIND: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// Stop the child at the selected boundary without handling another store operation.
fn after_boundary(label: impl FnOnce(&Path) -> String) {
    CUT.with(|cut| {
        if let Some(cut) = cut.borrow_mut().as_mut() {
            cut.remaining -= 1;
            if cut.remaining == 0 {
                fs::write(cut.root.join("reached.tmp"), label(&cut.root)).unwrap();
                fs::rename(cut.root.join("reached.tmp"), cut.root.join("reached")).unwrap();
                loop {
                    std::thread::park();
                }
            }
        }
    });
}

pub(crate) fn after_creation_io(kind: &'static str) {
    after_boundary(|_| kind.to_owned());
}

pub(crate) fn after_creation_path_io(kind: &'static str, path: &Path) {
    after_boundary(|root| {
        let relative = path.strip_prefix(root).unwrap_or(path);
        let path = relative
            .components()
            .map(|part| part.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        format!("{kind}: {}", if path.is_empty() { "." } else { &path })
    });
}

pub(crate) fn with_creation_sync_kind<T>(kind: &'static str, action: impl FnOnce() -> T) -> T {
    let previous = FILE_SYNC_KIND.replace(Some(kind));
    let result = action();
    FILE_SYNC_KIND.set(previous);
    result
}

pub(crate) fn after_creation_file_sync() {
    after_boundary(|_| format!("file sync: {}", FILE_SYNC_KIND.get().unwrap_or("unknown")));
}

pub(crate) fn cut_creation_log_write(file: &mut fs::File, bytes: &[u8]) -> io::Result<()> {
    let torn = CUT.with_borrow(|cut| {
        cut.as_ref()
            .is_some_and(|cut| cut.torn && cut.remaining == 1)
    });
    if torn {
        assert!(bytes.len() > TORN_PREFIX);
        file.write_all(&bytes[..TORN_PREFIX])?;
        after_creation_io("torn WriterOpened write");
        unreachable!("the child must park after the torn write");
    }
    Ok(())
}

#[test]
#[ignore = "spawned by the creation-boundary test"]
fn creation_cut_child() {
    let root = PathBuf::from(std::env::var_os(CHILD_ROOT).expect("creation cut fixture"));
    let boundary = std::env::var(CHILD_BOUNDARY).unwrap().parse().unwrap();
    CUT.set(Some(Cut {
        root: root.clone(),
        remaining: boundary,
        torn: std::env::var_os(CHILD_TORN).is_some_and(|value| value == "1"),
    }));
    block_on(Session::create(
        LocalBackend::new(root.join("store")),
        addr(),
        triple(),
        &deployment(Cipher::XChaCha20Poly1305),
        false,
    ))
    .unwrap();
    after_creation_io("creation returned");
}

struct CutChild(Child);

impl Drop for CutChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cut_child(root: &Path, boundary: usize, torn: bool) -> String {
    let name = format!("{}::creation_cut_child", module_path!());
    // libtest's names omit the crate name from module_path!().
    let (_, test) = name.split_once("::").unwrap();
    let mut child = CutChild(
        rig_command(std::env::current_exe().unwrap(), root, CHILD_NAME)
            .unwrap()
            .args(["--exact", test, "--ignored", "--nocapture"])
            .env(CHILD_ROOT, root)
            .env(CHILD_BOUNDARY, boundary.to_string())
            .env(CHILD_TORN, if torn { "1" } else { "0" })
            .spawn()
            .unwrap(),
    );
    let step = wait_until_sync("session creation I/O boundary", || {
        if let Some(exit) = child.0.try_wait().unwrap() {
            panic!(
                "child exited at creation boundary {boundary} with {exit}: {}",
                rig_process_logs(root, CHILD_NAME)
            );
        }
        fs::read_to_string(root.join("reached")).map_err(|error| error.to_string())
    });
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());
    step
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AtCut {
    Missing,
    Creating,
    LocalBeforeWriterOpened,
    LocalWithWriterOpened,
}

/// Read the surviving head before reopening, then check the log survives and the reopened
/// writer only uses a fresh generation. A missing head is only valid before its first rename.
async fn assert_reopens(backend: &impl SessionBackend, at: AtCut) {
    use AtCut::*;

    let deployment = deployment(Cipher::XChaCha20Poly1305);
    let stored = backend.read_head(&addr()).await.unwrap();
    let (prior_head, prior_log) = match (at, stored) {
        (Missing, None) => (None, None),
        (Creating, Some((bytes, 1))) => {
            let (head, _) = head::open(&bytes, &deployment).unwrap();
            let Residence::Creating(log) = head.residence else {
                panic!("the draft log must have a Creating marker");
            };
            (Some(head), Some(log))
        }
        (LocalBeforeWriterOpened | LocalWithWriterOpened, Some((bytes, 2))) => {
            let (head, _) = head::open(&bytes, &deployment).unwrap();
            assert!(matches!(head.residence, Residence::Local(())));
            let open = head.open_log.as_ref().unwrap();
            assert!(open.synced_len > 0);
            let log = open.change;
            (Some(head), Some(log))
        }
        (_, stored) => panic!("at {at:?}, found head version {:?}", stored.map(|(_, v)| v)),
    };
    let session = if at == Missing {
        Session::create(backend, addr(), triple(), &deployment, false).await
    } else {
        Session::load(backend, addr(), &triple(), &deployment).await
    }
    .unwrap();
    let generation = session.head().generation;
    if let Some(log) = prior_log {
        assert_eq!(session.open_log().0, log, "reopen must use the named log");
    }
    if let Some(head) = &prior_head {
        assert_ne!(generation, head.generation, "a generation cannot be reused");
    }
    let mut expected = Vec::new();
    if at == LocalWithWriterOpened {
        expected.push((1, prior_head.unwrap().generation));
    }
    expected.push((expected.len() as u64 + 1, generation));
    let records = session.open_log_records().await.unwrap();
    let opened = records.into_iter().map(|(seq, record)| match record {
        Record::WriterOpened(opened) => (seq, opened.generation),
        other => panic!("unexpected record in initial log: {other:?}"),
    });
    assert_eq!(opened.collect::<Vec<_>>(), expected);
}

fn io(kind: &str, path: &str, state: AtCut) -> (String, AtCut) {
    (format!("{kind}: {path}"), state)
}

fn directory_io(path: &str, state: AtCut) -> (String, AtCut) {
    let kind = if cfg!(any(unix, windows)) {
        "directory sync"
    } else {
        "directory sync skipped"
    };
    io(kind, path, state)
}

fn head_io(head: &str, version: u64, before: AtCut, after: AtCut) -> [(String, AtCut); 12] {
    let versions = format!("{head}/v");
    let kept_tmp = format!("{versions}/.{version}.tmp");
    let head_tmp = format!("{head}/head.tmp");
    [
        io("head temp open", &kept_tmp, before),
        io("head part write", &kept_tmp, before),
        io("head part write", &kept_tmp, before),
        io("file sync", "kept_head_sync", before),
        io("head rename", &format!("{versions}/{version}"), before),
        directory_io(&versions, before),
        io("head temp open", &head_tmp, before),
        io("head part write", &head_tmp, before),
        io("head part write", &head_tmp, before),
        io("file sync", "current_head_sync", before),
        io("head rename", &format!("{head}/head"), after),
        directory_io(head, after),
    ]
}

fn creation_boundaries() -> Vec<(String, AtCut)> {
    use AtCut::*;

    let head = format!("store/heads/{}", addr().0);
    let log_dir = format!("store/logs/{}", addr().0);
    let head_ancestors = [head.as_str(), "store/heads", "store", "."];
    // Pin the I/O order as well as reopening every prefix. Killing a process cannot tell whether
    // the still-running kernel had flushed a write. An omitted or moved barrier must fail even
    // when the write survives in that kernel's cache.
    [io("mkdir", &format!("{head}/v"), Missing)]
        .into_iter()
        .chain(head_ancestors.map(|dir| directory_io(dir, Missing)))
        .chain(head_io(&head, 1, Missing, Creating))
        .chain([
            io("mkdir", &log_dir, Creating),
            directory_io("store/logs", Creating),
            directory_io("store", Creating),
            io("draft log open", &log_dir, Creating),
            directory_io(&log_dir, Creating),
            ("checkpoint write".into(), Creating),
            io("file sync", "checkpoint_sync", Creating),
        ])
        .chain(head_io(&head, 2, Creating, LocalBeforeWriterOpened))
        .chain([
            ("log append write".into(), LocalWithWriterOpened),
            io("file sync", "log_append_sync", LocalWithWriterOpened),
            ("creation returned".into(), LocalWithWriterOpened),
        ])
        .collect()
}

fn scratch_root(label: &str) -> PathBuf {
    broca_test_support::scratch_root().join(format!(
        "session-creation-{label}-{}",
        crate::codec::hex(&crate::keys::random_id().0)
    ))
}

#[test]
fn every_creation_write_and_barrier_survives_a_process_cut() {
    let root = scratch_root("cuts");
    for (index, (step, state)) in creation_boundaries().into_iter().enumerate() {
        let boundary = index + 1;
        let case = root.join(boundary.to_string());
        assert_eq!(
            cut_child(&case, boundary, false),
            step,
            "boundary {boundary}"
        );
        if state == AtCut::Missing {
            assert!(
                !case.join("store/logs").exists(),
                "a draft must have a head"
            );
        }
        block_on(assert_reopens(
            &LocalBackend::new(case.join("store")),
            state,
        ));
        fs::remove_dir_all(case).unwrap();
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn reopening_cuts_a_torn_first_writer_opened_frame_after_local_head() {
    let root = scratch_root("torn-writer-opened");
    let boundary = creation_boundaries()
        .iter()
        .position(|(step, _)| step == "log append write")
        .unwrap()
        + 1;
    assert_eq!(cut_child(&root, boundary, true), "torn WriterOpened write");

    block_on(async {
        let backend = LocalBackend::new(root.join("store"));
        let deployment = deployment(Cipher::XChaCha20Poly1305);
        let (bytes, version) = backend.read_head(&addr()).await.unwrap().unwrap();
        assert_eq!(version, 2);
        let (head, _) = head::open(&bytes, &deployment).unwrap();
        assert!(matches!(head.residence, Residence::Local(())));
        let open = head.open_log.unwrap();
        assert_eq!(
            backend.log_end(&addr(), &open.change).await.unwrap(),
            open.synced_len + TORN_PREFIX as u64,
            "only the first writer frame's prefix may follow the synced checkpoint"
        );
        assert_reopens(&backend, AtCut::LocalBeforeWriterOpened).await;
    });
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn creation_uses_two_head_commits_and_preserves_syncs_after_power_loss() {
    use AtCut::*;

    block_on(async {
        let deployment = deployment(Cipher::XChaCha20Poly1305);
        // After each committed backend operation: Creating, draft, checkpoint, Local, WriterOpened.
        let cuts = [
            Missing,
            Creating,
            Creating,
            Creating,
            LocalBeforeWriterOpened,
            LocalWithWriterOpened,
        ];
        for (cut, state) in cuts.into_iter().enumerate() {
            let backend = MemoryBackend::default();
            backend.crash_after(Some(cut));
            let opened = Session::create(&backend, addr(), triple(), &deployment, false).await;
            assert_eq!(
                opened.is_ok(),
                cut == 5,
                "creation cut after {cut} operations"
            );
            let recovered = backend.power_loss();
            if cut == 2 {
                // Be pessimistic about the unsynced file's existence, not just its contents.
                let (bytes, version) = recovered.read_head(&addr()).await.unwrap().unwrap();
                let (head, _) = head::open(&bytes, &deployment).unwrap();
                let Residence::Creating(log) = head.residence else {
                    panic!("the draft log must have a Creating marker");
                };
                recovered.delete_log(&addr(), &log, version).await.unwrap();
            }
            assert_reopens(&recovered, state).await;
        }
    });
}
