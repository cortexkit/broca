//! A process that dies at any write of a freeze, its seal or an abort leaves a chat that is
//! either frozen for that move, and answers the repeated request, or isn't frozen at all.

use std::ops::Range;
use std::sync::atomic::{AtomicI64, Ordering};

use super::*;
use broca_session_store::backend::{BackendError, SessionAddr, Version};
use broca_session_store::codec::Id128;

/// The session's files, until the process has made `left` more writes: from then on it is dead,
/// and nothing it does reaches them.
struct Dying {
    files: LocalBackend,
    left: Arc<AtomicI64>,
    died: Arc<std::sync::atomic::AtomicBool>,
}

impl Dying {
    fn write(&self) -> Result<(), BackendError> {
        if self.left.fetch_sub(1, Ordering::SeqCst) > 0 {
            return Ok(());
        }
        self.died.store(true, Ordering::SeqCst);
        Err(BackendError::Io(std::io::Error::other(
            "the process is gone",
        )))
    }
}

impl SessionBackend for Dying {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        if !features.is_empty() {
            self.write()?;
        }
        self.files.require_features(features)
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.files.read_head(s).await
    }
    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.write()?;
        self.files.write_head(s, head, expected, next).await
    }
    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.create_log(s, log, at).await
    }
    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.files.read_log(s, log, range).await
    }
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.files.log_end(s, log).await
    }
    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError> {
        self.write()?;
        self.files
            .append_log(s, log, bytes, expected_end, at, barrier)
            .await
    }
    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.truncate_log(s, log, to, expected_end, at).await
    }
    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.delete_log(s, log, at).await
    }
    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.write()?;
        self.files.delete_session(s, at).await
    }
    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.put_object(s, name, bytes, at).await
    }
    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.sync_objects(s, change, at).await
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.files.get_object(s, name).await
    }
    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.delete_object(s, name, at).await
    }
    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write()?;
        self.files.delete_change(s, change, at).await
    }
    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.write()?;
        self.files.put_setup(name, bytes).await
    }
    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.files.get_setup(name).await
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.files.list_setup().await
    }
}

/// Serves the session in a process that dies after `writes` more writes, asks `request` of it,
/// and lets it go. Returns whether it died.
async fn dies_after(module: &Module, writes: i64, request: MoveRequest) -> bool {
    let runtime = module.registry.store_runtime().unwrap();
    let left = Arc::new(AtomicI64::new(i64::MAX));
    let died = Arc::<std::sync::atomic::AtomicBool>::default();
    let files = Dying {
        files: runtime.backend(StorageClass::Ordinary),
        left: Arc::clone(&left),
        died: Arc::clone(&died),
    };
    let triple = broca_session_store::head::SessionTriple {
        project_root: module.key.project_root.display().to_string(),
        harness: module.key.harness.clone(),
        session: module.key.session.clone(),
    };
    let addr = SessionAddr(broca_core::session_addr(&module.key));
    let session = Session::load(files, addr, &triple, &runtime.deployment_shared())
        .await
        .unwrap();
    let cipher = session.head().cipher();
    let actor = StoreActor::new(
        module.key.clone(),
        session,
        Arc::new(claude(Vec::new())),
        Box::new(runtime.parts_for(StorageClass::Ordinary, cipher).clone()),
    );
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    until_idle(&commands).await;
    left.store(writes, Ordering::SeqCst);
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::HarnessMove {
        caller: coordinator(),
        request: Box::new(request),
        reply,
    };
    let _ = commands.send(command).await;
    let _ = guarded(answer).await;
    serving.abort();
    let _ = serving.await;
    died.load(Ordering::SeqCst)
}

/// A chat whose provider handed over a view with a cut, so the freeze also applies and seals it.
async fn with_waiting_cut() -> Module {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    drop(chat.close().await);
    module
}

#[tokio::test]
async fn a_crash_at_any_write_of_a_freeze_leaves_it_whole_or_absent() {
    let request = || MoveRequest::Freeze(sealed("one", None));
    let (mut absent, mut frozen) = (0, 0);
    for writes in 0.. {
        assert!(writes < 200, "the freeze never finishes");
        let module = with_waiting_cut().await;
        let died = dies_after(&module, writes, request()).await;
        let session = module.load().await;
        match &session.operations.harness_freeze {
            Some(freeze) => {
                assert_eq!(freeze.move_id(), "move-one");
                frozen += 1;
            }
            None => absent += 1,
        }
        drop(session);
        let chat = Serving::open(&module, Vec::new()).await;
        let answer = freeze(&chat.commands, sealed("one", None)).await;
        let [part] = parts(&answer) else {
            panic!("{writes} writes: {answer:?}")
        };
        assert_eq!(part.through.ordinal, 2, "{writes} writes");
        holds_what_it_names(&module, part).await;
        try_abort(&chat.commands, "one").await.unwrap();
        drop(chat.close().await);
        if !died {
            break;
        }
    }
    assert!(absent > 0 && frozen > 3, "{absent} absent, {frozen} frozen");
}

#[tokio::test]
async fn a_crash_at_any_write_of_an_abort_leaves_the_chat_frozen_or_free() {
    for writes in 0.. {
        assert!(writes < 50, "the abort never finishes");
        let module = with_waiting_cut().await;
        let chat = Serving::open(&module, Vec::new()).await;
        let answer = freeze(&chat.commands, sealed("one", None)).await;
        drop(chat.close().await);
        let abort = MoveRequest::Abort(AbortRequest {
            move_id: "move-one".into(),
            request_key: "abort-one".into(),
        });
        let died = dies_after(&module, writes, abort).await;
        let frozen = module.load().await.operations.harness_freeze.is_some();
        assert_eq!(frozen, died, "{writes} writes");
        let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
        if frozen {
            assert_eq!(freeze(&chat.commands, sealed("one", None)).await, answer);
        }
        try_abort(&chat.commands, "one").await.unwrap();
        let sent = waiting::send(
            &chat.commands,
            "next",
            broca_protocol::Delivery::Queue,
            None,
        );
        let outcome = sent.await;
        assert!(
            matches!(outcome, crate::actor::SendOutcome::Active { .. }),
            "{outcome:?}"
        );
        drop(chat.close().await);
        if !died {
            break;
        }
    }
}

/// The process dies at any write of the freeze that a coordinator repeats with another key once
/// the chat was summarized. The chat stays frozen, the first key names the parts that are there,
/// and the other key asked again ends at the later view's cut.
#[tokio::test]
async fn a_crash_while_the_border_moves_leaves_the_old_or_the_new_one() {
    let mut borders = [0; 2];
    for writes in 0.. {
        assert!(writes < 200, "the freeze never finishes");
        let (module, view, later) = again::three_turns().await;
        let chat = Serving::open(&module, Vec::new()).await;
        accept_view(&chat.commands, &view).await;
        let first = freeze(&chat.commands, sealed("one", None)).await;
        assert_eq!(parts(&first)[0].through.ordinal, 2);
        accept_view(&chat.commands, &later).await;
        drop(chat.close().await);

        let request = MoveRequest::Freeze(again::again("two"));
        let died = dies_after(&module, writes, request).await;
        let chat = Serving::open(&module, Vec::new()).await;
        let known = freeze(&chat.commands, sealed("one", None)).await;
        match parts(&known) {
            [part] if part.through.ordinal == 2 => borders[0] += 1,
            [part] if part.through.ordinal == 4 => borders[1] += 1,
            other => panic!("{writes} writes: {other:?}"),
        }
        let moved = freeze(&chat.commands, again::again("two")).await;
        let [part] = parts(&moved) else {
            panic!("{writes} writes: {moved:?}")
        };
        assert_eq!(part.through.ordinal, 4, "{writes} writes");
        holds_what_it_names(&module, part).await;
        assert_eq!(freeze(&chat.commands, again::again("two")).await, moved);
        drop(chat.close().await);
        if !died {
            break;
        }
    }
    // The seal is the freeze's last write, so the last process died with nothing else done.
    assert!(borders[0] > 3 && borders[1] == 1, "{borders:?}");
}
