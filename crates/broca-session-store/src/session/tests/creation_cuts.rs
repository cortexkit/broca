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
    static SYNC_COUNTS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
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
    if kind == "directory sync" {
        let (files, dirs) = SYNC_COUNTS.get();
        SYNC_COUNTS.set((files, dirs + 1));
    }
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
    let (files, dirs) = SYNC_COUNTS.get();
    SYNC_COUNTS.set((files + 1, dirs));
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
    CreatingWithWriterOpened,
    Local,
}

/// Read the surviving head before reopening, then check the log survives and the reopened
/// writer only uses a fresh generation. A missing head is only valid before its first rename.
async fn assert_reopens(backend: &impl SessionBackend, at: AtCut) {
    use AtCut::*;

    let deployment = deployment(Cipher::XChaCha20Poly1305);
    let stored = backend.read_head(&addr()).await.unwrap();
    let mut draft_generation = None;
    let (prior_head, prior_log) = match (at, stored) {
        (Missing, None) => (None, None),
        (Creating | CreatingWithWriterOpened, Some((bytes, 1))) => {
            let (head, key) = head::open(&bytes, &deployment).unwrap();
            let Residence::Creating(log) = head.residence else {
                panic!("the draft log must have a Creating marker");
            };
            assert!(matches!(
                Session::view(backend, addr(), &triple(), &deployment).await,
                Err(crate::session::SessionError::Missing)
            ));
            if at == CreatingWithWriterOpened {
                let end = backend.log_end(&addr(), &log).await.unwrap();
                let bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
                let draft = crate::log::read(
                    &bytes,
                    &key.frame_key(),
                    &crate::session::log_bind(&head.session_id, &log),
                    0,
                    |_| Ok(crate::log::ChainBase::default()),
                )
                .unwrap();
                let [(1, Record::WriterOpened(opened))] = draft.records.as_slice() else {
                    panic!("the draft must contain only the first writer announcement");
                };
                draft_generation = Some(opened.generation);
            }
            (Some(head), Some(log))
        }
        (Local, Some((bytes, 2))) => {
            let (head, _) = head::open(&bytes, &deployment).unwrap();
            assert!(matches!(head.residence, Residence::Local(())));
            let open = head.open_log.as_ref().unwrap();
            let log = open.change;
            assert_eq!(
                open.synced_len,
                backend.log_end(&addr(), &log).await.unwrap()
            );
            let view = Session::view(backend, addr(), &triple(), &deployment)
                .await
                .unwrap();
            assert_eq!(opened_generations(&view).await, [(1, head.generation)]);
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
    assert_ne!(
        Some(generation),
        draft_generation,
        "a retry opens a new writer"
    );
    if let Some(log) = prior_log {
        assert_eq!(session.open_log().0, log, "reopen must use the named log");
    }
    if let Some(head) = &prior_head {
        assert_ne!(generation, head.generation, "a generation cannot be reused");
    }
    let mut expected = Vec::new();
    if at == Local {
        expected.push((1, prior_head.unwrap().generation));
    }
    expected.push((expected.len() as u64 + 1, generation));
    assert_eq!(opened_generations(&session).await, expected);
}

async fn opened_generations(
    session: &Session<impl SessionBackend>,
) -> Vec<(u64, crate::codec::Id128)> {
    let records = session.open_log_records().await.unwrap();
    records
        .into_iter()
        .map(|(seq, record)| match record {
            Record::WriterOpened(opened) => (seq, opened.generation),
            other => panic!("unexpected record in initial log: {other:?}"),
        })
        .collect()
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
    [
        io("mkdir", &format!("{head}/v"), Missing),
        io("mkdir", "store/logs", Missing),
    ]
    .into_iter()
    .chain(head_ancestors.map(|dir| directory_io(dir, Missing)))
    .chain(head_io(&head, 1, Missing, Creating))
    .chain([
        io("mkdir", &log_dir, Creating),
        directory_io("store/logs", Creating),
        io("draft log open", &log_dir, Creating),
        directory_io(&log_dir, Creating),
        ("checkpoint write".into(), Creating),
        ("log append write".into(), CreatingWithWriterOpened),
        io("file sync", "log_append_sync", CreatingWithWriterOpened),
    ])
    .chain(head_io(&head, 2, CreatingWithWriterOpened, Local))
    .chain([("creation returned".into(), Local)])
    .collect()
}

fn scratch_root(label: &str) -> PathBuf {
    broca_test_support::scratch_root().join(format!(
        "session-creation-{label}-{}",
        crate::codec::hex(&crate::keys::random_id().0)
    ))
}

#[cfg(any(unix, windows))]
#[test]
fn first_open_syncs_five_files_and_ten_directories() {
    let root = scratch_root("sync-count");
    fs::create_dir_all(&root).unwrap();
    SYNC_COUNTS.set((0, 0));
    block_on(Session::create(
        LocalBackend::new(root.join("store")),
        addr(),
        triple(),
        &deployment(Cipher::XChaCha20Poly1305),
        false,
    ))
    .unwrap();
    let counts = SYNC_COUNTS.get();
    fs::remove_dir_all(root).unwrap();
    assert_eq!(counts, (5, 10), "file and directory sync calls");
}

#[test]
fn every_creation_write_and_barrier_survives_a_process_cut() {
    let root = scratch_root("cuts");
    for (index, (step, state)) in creation_boundaries().into_iter().enumerate() {
        let boundary = index + 1;
        let case = root.join(boundary.to_string());
        let log_dir = case.join("store/logs").join(addr().0);
        assert_eq!(
            cut_child(&case, boundary, false),
            step,
            "boundary {boundary}"
        );
        if state == AtCut::Missing {
            assert!(!log_dir.exists(), "a draft must have a head");
        }
        block_on(assert_reopens(
            &LocalBackend::new(case.join("store")),
            state,
        ));
        assert_eq!(
            fs::read_dir(log_dir).unwrap().count(),
            1,
            "boundary {boundary}"
        );
        fs::remove_dir_all(case).unwrap();
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn reopening_recreates_a_draft_with_a_torn_first_writer_opened_frame() {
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
        assert_eq!(version, 1);
        let (head, _) = head::open(&bytes, &deployment).unwrap();
        let Residence::Creating(log) = head.residence else {
            panic!("a torn writer announcement must be private to the draft");
        };
        let length = backend.read_log(&addr(), &log, 0..4).await.unwrap();
        let checkpoint_len = 4 + u64::from(u32::from_le_bytes(length.try_into().unwrap()));
        assert_eq!(
            backend.log_end(&addr(), &log).await.unwrap(),
            checkpoint_len + TORN_PREFIX as u64,
            "only the first writer frame's prefix may follow the draft checkpoint"
        );
        assert_reopens(&backend, AtCut::Creating).await;
    });
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn creation_uses_two_head_commits_and_preserves_syncs_after_power_loss() {
    use AtCut::*;

    block_on(async {
        let deployment = deployment(Cipher::XChaCha20Poly1305);
        // After each operation: Creating, empty draft, unsynced checkpoint, synced draft,
        // Local. Losing power before Local must not publish the writer even if its log survived.
        let cuts = [
            Missing,
            Creating,
            Creating,
            Creating,
            CreatingWithWriterOpened,
            Local,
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
