//! `activate` installs a cut's sessions only after checking every one of them against what the
//! cut's `import` recorded: the sealed stream the door serves must still be the one the import
//! checked, and every staged file must hold that stream's bytes. One damaged copy installs none,
//! and a refusal changes nothing on this computer.
use super::*;
use broca_module::cut_state::{CutState, CutStore, Intent};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    record::{PartRef, Record},
    session::{moves, Session},
    setup::{SetupReader, SetupStore},
};
use contract::errors::{DriverAction, ErrorBody, RefusalCode};
use std::path::Path;

#[cfg(feature = "test-clock")]
#[path = "forget_finished.rs"]
mod forget_finished;

/// A receiver that imported a cut of two finished sessions, with the cut's params and a mover's
/// connection to it. The sessions are in ref order, the order an activation reaches them, so the
/// second is the last one an activation installs.
struct Imported {
    door: Arc<FakeDoor>,
    receiver: Rig,
    chats: [BindIdentity; 2],
    params: Value,
    to: Wire,
}

async fn imported(tag: &str) -> Imported {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new(&format!("{tag}-source"), door.clone()).await;
    let receiver = Rig::new(&format!("{tag}-receiver"), door.clone()).await;
    let mut chats = [source.session("first"), source.session("second")];
    chats.sort_by_key(|s| {
        contract::session_reference(&s.harness, &s.project_root.to_string_lossy(), &s.session).r#ref
    });
    for chat in &chats {
        source.seed(chat, true).await;
    }
    let params = source.params(CUT, &chats);
    let mut from = Wire::new(&source, entorhinal(), true).await;
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    door.seal(CUT);
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    let reply = to.call("import", params.clone()).await.unwrap();
    assert_eq!(reply["items"].as_array().unwrap().len(), 2);
    for chat in &chats {
        assert!(receiver.stored(chat).is_empty());
    }
    Imported {
        door,
        receiver,
        chats,
        params,
        to,
    }
}

impl Imported {
    fn reference(&self, chat: usize) -> String {
        self.params["refs"][chat]["ref"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    /// The cut's export of `chat`, decoded from the stream the door serves for it.
    fn export(&self, chat: usize) -> moves::Export {
        let stream =
            self.door.sealed.lock().unwrap()[&(CUT.to_owned(), self.reference(chat))].clone();
        moves::Export::decode(
            moves::last_export(&stream).unwrap(),
            &SessionAddr(broca_core::session_addr(&self.chats[chat])),
            &deployment_key(),
        )
        .unwrap()
    }
    /// Where the import staged the cut's file `path` of `chat`.
    fn staged(&self, chat: usize, path: &str) -> PathBuf {
        self.receiver.staged(CUT, &self.chats[chat]).join(path)
    }
    fn head(&self, chat: usize) -> String {
        format!("heads/{}/head", broca_core::session_addr(&self.chats[chat]))
    }
    /// The first of `chat`'s files in the cut whose path contains one of `parts`.
    fn file(&self, chat: usize, parts: &[&str]) -> String {
        self.export(chat)
            .files
            .into_keys()
            .find(|path| parts.iter().any(|part| path.contains(part)))
            .unwrap()
    }
    /// Whether `chat` is live here: its head is published in the store.
    fn live(&self, chat: usize) -> bool {
        durable(&self.receiver).join(self.head(chat)).is_file()
    }
    fn state(&self) -> CutState {
        broca_records::move_fence::read_json(&CutStore::new(&self.receiver.root).path(CUT))
            .unwrap()
            .unwrap()
    }
    fn save_state(&self, state: &CutState) {
        broca_records::move_fence::atomic_json(
            &self.receiver.root,
            &CutStore::new(&self.receiver.root).path(CUT),
            state,
        )
        .unwrap();
    }
    /// Installs `chat` here at the cut, as a computer that already holds the cut's copy does.
    async fn hold_at_cut(&self, chat: usize) {
        let export = self.export(chat);
        let addr = SessionAddr(broca_core::session_addr(&self.chats[chat]));
        let staging = self.receiver.root.join("held-copy-fixture");
        export
            .stage(&staging, &addr, &deployment_key())
            .await
            .unwrap();
        export
            .activate(
                &staging,
                &durable(&self.receiver),
                &addr,
                &deployment_key(),
                &self.receiver.root,
            )
            .unwrap();
        std::fs::remove_dir_all(staging).unwrap();
    }
    /// Renames every staged file of `chat` into place, as an activation that stopped after it
    /// finished that session's files had done.
    fn install(&self, chat: usize) {
        self.export(chat)
            .activate(
                &self.receiver.staged(CUT, &self.chats[chat]),
                &durable(&self.receiver),
                &SessionAddr(broca_core::session_addr(&self.chats[chat])),
                &deployment_key(),
                &self.receiver.root,
            )
            .unwrap();
    }
    /// Records the cut's activation as under way, as a process that stopped mid-activation left
    /// it.
    fn activation_pending(&self) {
        let mut state = self.state();
        state.intent = Some(Intent {
            op: "activate".into(),
            request: self.params.clone(),
        });
        self.save_state(&state);
    }
    /// The same receiver after a restart, its pending cuts reconciled at boot.
    async fn restarted(self) -> Self {
        let receiver = self.receiver.reopen().await;
        receiver.service.reconcile_boot().await.unwrap();
        let to = Wire::new(&receiver, entorhinal(), true).await;
        Self {
            receiver,
            to,
            ..self
        }
    }
    /// The path, reference and plain bytes of the first setup part `chat`'s first run names.
    async fn setup_part(&self, chat: usize) -> (String, PartRef, Vec<u8>) {
        let deployment = deployment_key();
        let export = self.export(chat);
        let addr = SessionAddr(broca_core::session_addr(&self.chats[chat]));
        let memory = export.memory(&addr, &deployment).await.unwrap();
        let view = Session::view(&memory, addr, &export.header.triple, &deployment)
            .await
            .unwrap();
        let part = view
            .records_from(0)
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| match record {
                Record::RunStart(start) => start.setup.first().cloned(),
                _ => None,
            })
            .unwrap();
        let bytes = SetupReader::new(&memory, &deployment, export.header.cipher)
            .get(&part)
            .await
            .unwrap()
            .to_vec();
        let key = deployment.setup_key_for(export.header.cipher).unwrap();
        (format!("setup/{}", key.name(&part.digest)), part, bytes)
    }
    /// Calls `activate`, which must refuse with `code` and the detail `reason`, terminal for the
    /// step, and change no file on this computer.
    async fn refused(&mut self, code: &str, reason: &str, sample: &str) -> Value {
        let before = files(&self.receiver.root);
        let (ty, body) = self.to.call_bytes("activate", self.params.clone()).await;
        assert_eq!(
            changed(&before, &files(&self.receiver.root)),
            Vec::<PathBuf>::new()
        );
        assert_eq!(ty, FrameType::Error, "{}", String::from_utf8_lossy(&body));
        assert_refusal(&body, code, reason, &self.receiver, sample)
    }
}

fn durable(rig: &Rig) -> PathBuf {
    StorageClass::Durable.store_root(&rig.root)
}

/// Writes `bytes` at `path`, creating its folder.
fn put(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// Every file under `root` by path, but the lease files that record who holds a session or cut
/// while a call runs: session files, staging, cut state, marks and the session-ref index.
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.file_name().is_some_and(|name| name == "leases") {
                continue;
            }
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, &mut out);
    out
}

/// The paths whose bytes differ between two snapshots, or that only one of them has.
fn changed(
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) -> Vec<PathBuf> {
    before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Asserts that the served error body `served` is the activation refusal `code` whose optional
/// detail names `reason`, which the driver holds as terminal for the step, and that it names no
/// file of `rig`. Writes its served bytes as a sample named `sample` under
/// `BROCA_ACTIVATION_PREFLIGHT_SAMPLES` when that is set.
fn assert_refusal(served: &[u8], code: &str, reason: &str, rig: &Rig, sample: &str) -> Value {
    let error = assert_code(Err(serde_json::from_slice(served).unwrap()), code);
    let body: ErrorBody = serde_json::from_value(error.clone()).unwrap();
    let found = match body.code {
        RefusalCode::DigestMismatch => body.digest_mismatch_detail().unwrap().unwrap().reason,
        RefusalCode::ParticipantFailed => body.participant_failed_detail().unwrap().unwrap().reason,
        _ => None,
    };
    assert_eq!(found.as_deref(), Some(reason), "{error}");
    assert!(contract::errors::may_refuse(
        contract::Op::Activate,
        &body.code
    ));
    assert_eq!(
        contract::errors::driver_action_for(contract::Op::Activate, &body.code),
        DriverAction::TerminalForStep
    );
    let text = String::from_utf8_lossy(served);
    assert!(!text.contains(&*rig.root.to_string_lossy()), "{text}");
    assert!(!text.contains("broca"), "{text}");
    assert!(
        !text.contains("heads/") && !text.contains("logs/"),
        "{text}"
    );
    if let Some(dir) = std::env::var_os("BROCA_ACTIVATION_PREFLIGHT_SAMPLES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{sample}.json")), served).unwrap();
    }
    error
}

/// A truncated staged head in the last session an activation reaches is found before the first
/// session is installed, and an intact pair installs both.
#[tokio::test]
async fn verify_activation_checks_every_staged_session_before_installing_one() {
    for damage in [false, true] {
        let mut cut = imported("two-activation").await;
        for chat in 0..2 {
            let head = cut.staged(chat, &cut.head(chat));
            assert!(std::fs::metadata(head).unwrap().len() > 8);
        }
        if damage {
            // A truncated staged file in the last session; the sealed stream is untouched.
            std::fs::File::options()
                .write(true)
                .open(cut.staged(1, &cut.head(1)))
                .unwrap()
                .set_len(8)
                .unwrap();
            cut.refused(
                "digest_mismatch",
                "staging_digest_mismatch",
                "staging-digest-mismatch",
            )
            .await;
            let state = cut.state();
            assert_eq!(state.step, contract::step::Step::Imported);
            assert!(state.intent.is_none());
            for chat in 0..2 {
                assert!(cut.receiver.stored(&cut.chats[chat]).is_empty());
                assert!(cut.staged(chat, &cut.head(chat)).is_file());
            }
            // Asking again finds the same damage and still installs nothing.
            cut.refused(
                "digest_mismatch",
                "staging_digest_mismatch",
                "staging-digest-mismatch",
            )
            .await;
        } else {
            let reply = cut.to.call("activate", cut.params.clone()).await.unwrap();
            for chat in 0..2 {
                assert!(cut.live(chat));
                assert!(!cut.staged(chat, &cut.head(chat)).exists());
                cut.receiver
                    .registry
                    .check_move(&cut.chats[chat], true)
                    .unwrap();
            }
            assert_eq!(cut.state().step, contract::step::Step::Activated);
            // A lost reply's retry replays the recorded reply.
            assert_eq!(
                cut.to.call("activate", cut.params.clone()).await.unwrap(),
                reply
            );
        }
    }
}

/// Damage to any staged file of any session, head or not, refuses the whole activation, also
/// when the receiver already holds one of the sessions, whose copy stays as it was. Once the file
/// is repaired, the same activation installs both.
#[tokio::test]
async fn activation_refuses_a_damaged_or_missing_staged_file_of_any_session() {
    #[derive(Clone, Copy, Debug)]
    enum Damage {
        Truncate,
        Remove,
        Replace,
    }
    let cases: [(usize, &[&str], Damage, bool); 5] = [
        (1, &["logs/"], Damage::Truncate, false),
        (0, &["logs/"], Damage::Remove, false),
        (0, &["setup/", "setup-plain/"], Damage::Replace, false),
        // The head version the session's head pins, not the head itself.
        (1, &["/v/"], Damage::Remove, false),
        (1, &["logs/"], Damage::Replace, true),
    ];
    for (chat, parts, damage, held) in cases {
        let mut cut = imported("damaged-staging").await;
        if held {
            cut.hold_at_cut(0).await;
        }
        let path = cut.file(chat, parts);
        let staged = cut.staged(chat, &path);
        let original = std::fs::read(&staged).unwrap();
        match damage {
            Damage::Truncate => put(&staged, &original[..original.len() - 1]),
            Damage::Remove => std::fs::remove_file(&staged).unwrap(),
            Damage::Replace => put(&staged, &vec![0; original.len()]),
        }
        let held_copy = cut.receiver.stored(&cut.chats[0]);
        cut.refused(
            "digest_mismatch",
            "staging_digest_mismatch",
            "staging-digest-mismatch",
        )
        .await;
        assert_eq!(
            cut.receiver.stored(&cut.chats[0]),
            held_copy,
            "{damage:?} {path}"
        );
        assert!(!cut.live(1), "{damage:?} {path}");
        assert_eq!(cut.live(0), held, "{damage:?} {path}");
        put(&staged, &original);
        cut.to.call("activate", cut.params.clone()).await.unwrap();
        assert!(cut.live(0) && cut.live(1), "{damage:?} {path}");
    }
}

/// The import reply the cut keeps is what an activation trusts: a stream that differs from it is
/// a changed cut, and a cut without a reply naming each of its refs exactly once installs
/// nothing. Both are found before anything is decoded or installed.
#[tokio::test]
async fn activation_trusts_only_the_import_receipt_and_the_stream_it_names() {
    let mut cut = imported("import-receipt").await;
    let recorded = cut.state();
    let receipt = recorded.replies["agent_data.import"].value.clone();
    let with_receipt = |value: Option<Value>| {
        let mut state = recorded.clone();
        match value {
            Some(value) => state.replies.get_mut("agent_data.import").unwrap().value = value,
            None => {
                state.replies.remove("agent_data.import");
            }
        }
        state
    };

    // The receipt names another digest for the second session than the door serves.
    let mut changed_digest = receipt.clone();
    changed_digest["items"][1]["digest"] = json!("0".repeat(64));
    cut.save_state(&with_receipt(Some(changed_digest)));
    cut.refused(
        "digest_mismatch",
        "staging_digest_mismatch",
        "receipt-digest-mismatch",
    )
    .await;
    cut.save_state(&recorded);

    // The door now serves the first session's stream for the second: another end and digest.
    let key = (CUT.to_owned(), cut.reference(1));
    let sealed = cut.door.sealed.lock().unwrap()[&key].clone();
    let other = cut.door.sealed.lock().unwrap()[&(CUT.to_owned(), cut.reference(0))].clone();
    cut.door.plant(CUT, &cut.reference(1), other);
    cut.refused(
        "digest_mismatch",
        "staging_digest_mismatch",
        "stream-digest-mismatch",
    )
    .await;
    cut.door.plant(CUT, &cut.reference(1), sealed);

    let mut one_ref = receipt.clone();
    one_ref["items"].as_array_mut().unwrap().pop();
    let mut twice = receipt.clone();
    let first = twice["items"][0].clone();
    twice["items"][1] = first;
    let mut unknown_member = receipt.clone();
    unknown_member["items"][0]["extra"] = json!(1);
    for (name, value) in [
        ("missing", None),
        ("one ref", Some(one_ref)),
        ("one ref twice", Some(twice)),
        ("unknown member", Some(unknown_member)),
        ("not a reply", Some(json!({}))),
    ] {
        cut.save_state(&with_receipt(value));
        let error = cut
            .refused(
                "participant_failed",
                "import_receipt_invalid",
                "import-receipt-invalid",
            )
            .await;
        assert_eq!(
            cut.state().step,
            contract::step::Step::Imported,
            "{name}: {error}"
        );
    }

    cut.save_state(&recorded);
    cut.to.call("activate", cut.params.clone()).await.unwrap();
    assert!(cut.live(0) && cut.live(1));
    assert!(cut.state().replies.contains_key("agent_data.import"));
}

/// A cut that a newer broca imported, and that this broca can't read, refuses activation as a
/// participant fault naming the older reader, not as an import refusal: the import was accepted
/// and its stream is unchanged. Whether or not the receiver already holds the session, nothing
/// here changes.
#[tokio::test]
async fn activation_of_a_cut_a_newer_broca_imported_reports_this_reader_too_old() {
    for held in [false, true] {
        let mut cut = imported("reader-too-old").await;
        let chat = if held {
            cut.hold_at_cut(0).await;
            0
        } else {
            1
        };
        // The same session as a newer broca would export it: a head naming a reader feature
        // this broca doesn't know.
        let mut export = cut.export(chat);
        let head = cut.head(chat);
        let stored = export.files[&head].clone();
        let (version, sealed) = stored.split_at(8);
        let (mut opened, key) = broca_session_store::head::open(sealed, &deployment_key()).unwrap();
        opened.features.push("from-a-newer-broca/v1".into());
        let mut resealed = version.to_vec();
        resealed.extend(broca_session_store::head::seal(&opened, &key));
        let pinned = format!(
            "heads/{}/v/{}",
            broca_core::session_addr(&cut.chats[chat]),
            u64::from_le_bytes(version.try_into().unwrap())
        );
        export.files.insert(head, resealed.clone());
        export.files.insert(pinned, resealed);
        let stream = moves::append_stream(&[], &export);
        // The newer broca imported that stream, and its reply is what the cut keeps.
        let mut state = cut.state();
        let reply = &mut state.replies.get_mut("agent_data.import").unwrap().value;
        reply["items"][chat]["endOffset"] = json!(stream.len());
        reply["items"][chat]["digest"] = json!(broca_records::move_fence::digest(&stream));
        cut.door.plant(CUT, &cut.reference(chat), stream);
        cut.save_state(&state);
        let held_copy = cut.receiver.stored(&cut.chats[0]);
        let error = cut
            .refused("participant_failed", "reader_too_old", "reader-too-old")
            .await;
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("Update Model Runner"),
            "{error}"
        );
        assert_eq!(cut.receiver.stored(&cut.chats[0]), held_copy);
        assert!(!cut.live(1));
    }
}

/// A restart after an activation renamed every file of the first session and one of the second
/// finishes it when the rest of the staging is intact. When the rest is damaged, the activation
/// can't be finished or undone: it stays pending and fenced, refused as a participant fault
/// rather than as a clean digest mismatch, and changes nothing more.
#[tokio::test]
async fn activation_resumed_after_a_valid_prefix_of_renames_finishes_or_stays_fenced() {
    for damage in [false, true] {
        let cut = imported("resumed-activation").await;
        cut.install(0);
        let log = cut.file(1, &["logs/"]);
        let renamed = durable(&cut.receiver).join(&log);
        std::fs::create_dir_all(renamed.parent().unwrap()).unwrap();
        std::fs::rename(cut.staged(1, &log), &renamed).unwrap();
        cut.activation_pending();
        if damage {
            let head = cut.staged(1, &cut.head(1));
            let bytes = std::fs::read(&head).unwrap();
            put(&head, &bytes[..bytes.len() / 2]);
        }

        let mut cut = cut.restarted().await;
        if !damage {
            let state = cut.state();
            assert_eq!(state.step, contract::step::Step::Activated);
            assert!(state.intent.is_none());
            for chat in 0..2 {
                assert!(cut.live(chat));
                cut.receiver
                    .registry
                    .check_move(&cut.chats[chat], true)
                    .unwrap();
            }
            continue;
        }
        assert!(cut.state().intent.is_some());
        cut.refused(
            "participant_failed",
            "partial_activation_mismatch",
            "partial-activation-mismatch",
        )
        .await;
        let state = cut.state();
        assert_eq!(state.step, contract::step::Step::Imported);
        assert!(state.intent.is_some());
        assert!(!cut.live(1));
        // Both refs stay fenced by the pending activation, and the installed session refuses
        // writes.
        for chat in 0..2 {
            assert_eq!(
                broca_records::move_fence::cut_fence(&cut.receiver.root, &cut.reference(chat))
                    .unwrap()
                    .as_deref(),
                Some(CUT)
            );
        }
        assert!(cut
            .receiver
            .registry
            .check_move(&cut.chats[0], true)
            .is_err());
    }
}

/// Once a cut's import is recorded, a staging folder that is gone is missing data, not a passing
/// failure: a fresh activation refuses it like any missing staged file and installs nothing. When
/// resuming, a session whose files were all renamed may have no staging left and still finishes;
/// one with nothing installed and no staging can't be finished.
#[tokio::test]
async fn activation_treats_a_missing_staging_folder_as_missing_data() {
    let mut cut = imported("missing-staging-folder").await;
    std::fs::remove_dir_all(cut.receiver.staged(CUT, &cut.chats[1])).unwrap();
    cut.refused(
        "digest_mismatch",
        "staging_digest_mismatch",
        "missing-staging-folder",
    )
    .await;
    assert!(!cut.live(0) && !cut.live(1));
    let state = cut.state();
    assert_eq!(state.step, contract::step::Step::Imported);
    assert!(state.intent.is_none());

    for finished in [true, false] {
        let cut = imported("resumed-without-staging").await;
        cut.install(0);
        std::fs::remove_dir_all(cut.receiver.staged(CUT, &cut.chats[0])).unwrap();
        if !finished {
            std::fs::remove_dir_all(cut.receiver.staged(CUT, &cut.chats[1])).unwrap();
        }
        cut.activation_pending();
        let mut cut = cut.restarted().await;
        if finished {
            assert_eq!(cut.state().step, contract::step::Step::Activated);
            assert!(cut.live(0) && cut.live(1));
            continue;
        }
        cut.refused(
            "participant_failed",
            "partial_activation_mismatch",
            "partial-activation-missing-staging",
        )
        .await;
        assert!(cut.state().intent.is_some());
        assert!(!cut.live(1));
    }
}

/// Something other than a plain file where activation reads or writes one is found before any
/// session is installed: at a destination it can't be repaired by staging again, so it is a
/// participant fault; in staging it is damaged staging. Once it is gone, the same activation
/// installs both sessions.
#[tokio::test]
async fn activation_refuses_a_wrong_shape_where_a_file_goes_before_installing_any() {
    #[derive(Debug, Clone, Copy)]
    enum Shape {
        FolderAtDestination,
        FileAtDestinationFolder,
        FolderInStaging,
    }
    for shape in [
        Shape::FolderAtDestination,
        Shape::FileAtDestinationFolder,
        Shape::FolderInStaging,
    ] {
        let mut cut = imported("wrong-shape").await;
        let log = cut.file(1, &["logs/"]);
        let destination = durable(&cut.receiver).join(&log);
        let staged = cut.staged(1, &log);
        let original = std::fs::read(&staged).unwrap();
        let obstacle = match shape {
            Shape::FolderAtDestination => {
                std::fs::create_dir_all(&destination).unwrap();
                destination.clone()
            }
            Shape::FileAtDestinationFolder => {
                let folder = destination.parent().unwrap().to_owned();
                put(&folder, b"not a folder");
                folder
            }
            Shape::FolderInStaging => {
                std::fs::remove_file(&staged).unwrap();
                std::fs::create_dir(&staged).unwrap();
                staged.clone()
            }
        };
        let (code, reason, sample) = match shape {
            Shape::FolderInStaging => (
                "digest_mismatch",
                "staging_digest_mismatch",
                "staging-folder-at-file",
            ),
            _ => (
                "participant_failed",
                "destination_invalid",
                "destination-invalid",
            ),
        };
        cut.refused(code, reason, sample).await;
        assert!(!cut.live(0) && !cut.live(1), "{shape:?}");
        assert!(cut.receiver.stored(&cut.chats[0]).is_empty(), "{shape:?}");
        assert!(obstacle.exists(), "{shape:?}");
        let state = cut.state();
        assert_eq!(state.step, contract::step::Step::Imported, "{shape:?}");
        assert!(state.intent.is_none(), "{shape:?}");

        if obstacle.is_dir() {
            std::fs::remove_dir(&obstacle).unwrap();
        } else {
            std::fs::remove_file(&obstacle).unwrap();
        }
        put(&staged, &original);
        cut.to.call("activate", cut.params.clone()).await.unwrap();
        assert!(cut.live(0) && cut.live(1), "{shape:?}");
    }
}

/// A setup part the store already holds is kept rather than replaced by activation. Another valid
/// encryption of the same part is such a copy, and the activation installs both sessions beside
/// it; a damaged copy under the part's name would leave the session unreadable, so activation
/// refuses before installing any session.
#[tokio::test]
async fn activation_keeps_a_live_setup_copy_only_when_it_holds_the_same_part() {
    for damaged in [false, true] {
        let mut cut = imported("live-setup-copy").await;
        let (path, part, plain) = cut.setup_part(1).await;
        let key = deployment_key()
            .setup_key_for(cut.export(1).header.cipher)
            .unwrap();
        let store = LocalBackend::new(durable(&cut.receiver));
        SetupStore::new(&store, &key)
            .put(part.kind, &plain)
            .await
            .unwrap();
        let live = durable(&cut.receiver).join(&path);
        let mut copy = std::fs::read(&live).unwrap();
        assert_ne!(copy, std::fs::read(cut.staged(1, &path)).unwrap());
        if damaged {
            *copy.last_mut().unwrap() ^= 1;
            put(&live, &copy);
            cut.refused(
                "participant_failed",
                "destination_invalid",
                "destination-setup-invalid",
            )
            .await;
            assert!(!cut.live(0) && !cut.live(1));
            assert!(cut.state().intent.is_none());
            assert!(cut.staged(1, &path).is_file());
            continue;
        }
        cut.to.call("activate", cut.params.clone()).await.unwrap();
        assert!(cut.live(0) && cut.live(1));
        assert!(!cut.staged(1, &path).try_exists().unwrap());
        let stage = cut.receiver.staged(CUT, &cut.chats[1]);
        assert!(!stage.parent().unwrap().try_exists().unwrap());
        assert_eq!(std::fs::read(&live).unwrap(), copy);
        let read = SetupReader::new(&store, &deployment_key(), cut.export(1).header.cipher)
            .get(&part)
            .await
            .unwrap();
        assert_eq!(&*read, plain.as_slice());
    }
}

#[tokio::test]
async fn resumed_activation_clears_only_the_finished_sessions_staging() {
    let mut cut = imported("resume-cleanup").await;
    let other = cut.receiver.staged(BACK, &cut.chats[0]).join("setup/other");
    put(&other, b"unrelated import");
    let sibling = cut
        .receiver
        .staged(CUT, &cut.receiver.session("unlisted"))
        .join("other");
    put(&sibling, b"not part of this activation");
    cut.activation_pending();
    cut.install(0);
    // The first chat is installed. A restart can encounter its staging already gone.
    std::fs::remove_dir_all(cut.receiver.staged(CUT, &cut.chats[0])).unwrap();
    let reply = cut.to.call("activate", cut.params.clone()).await.unwrap();
    for chat in &cut.chats {
        assert!(!cut.receiver.staged(CUT, chat).try_exists().unwrap());
        assert!(!cut.receiver.stored(chat).is_empty());
    }
    assert_eq!(
        cut.to.call("activate", cut.params.clone()).await.unwrap(),
        reply
    );
    assert_eq!(std::fs::read(other).unwrap(), b"unrelated import");
    assert_eq!(
        std::fs::read(sibling).unwrap(),
        b"not part of this activation"
    );
}

/// A session that arrives on a computer that never held it can't be started there under the same
/// name while its activation isn't finished, wherever it stopped: the activation would replace
/// what began.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_session_that_arrives_for_the_first_time_refuses_sends_until_its_activation_is_done() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("first-arrival-source", door.clone()).await;
    // A folder that exists, so that nothing but the move stands in the way of a send.
    let project = root("first-arrival-project");
    std::fs::create_dir_all(&project).unwrap();
    let session = BindIdentity::new(project, "broca", "arrives");
    source.seed(&session, true).await;
    let named = source.params(CUT, std::slice::from_ref(&session));
    let root_name = session.project_root.to_string_lossy();
    // A mover may still name the session by its older ref, which was made from the project folder too.
    let mut named_before = named.clone();
    named_before["refs"][0]["ref"] = json!(broca_core::session_refs::legacy_session_ref(
        &session.harness,
        &root_name,
        &session.session
    ));
    let send = json!({"prompt": "hi", "model": {"provider": "stub", "model": "m"}});
    let refused = async |rig: &Rig, at: &str| {
        let before = rig.stored(&session);
        let mut client = Wire::new(rig, Value::Null, false).await;
        client.bind_session(&session).await;
        let sent = client.management("session.send", send.clone()).await;
        assert_eq!(sent.expect_err(at)["code"], "session_moving", "{at}");
        assert!(matches!(
            rig.registry.check_move(&session, true),
            Err(OpenError::SessionMoving { cut_id }) if !cut_id.is_empty()
        ));
        assert!(rig.registry.actor_for(&session).await.is_err(), "{at}");
        assert_eq!(rig.stored(&session), before, "{at}");
    };
    for (cut, mut params) in [(CUT, named), (BACK, named_before)] {
        params["cutId"] = json!(cut);
        let mut from = Wire::new(&source, entorhinal(), true).await;
        from.call("prepare", params.clone()).await.unwrap();
        from.call("export", params.clone()).await.unwrap();
        door.seal(cut);
        from.call("abort", params.clone()).await.unwrap();
        let receiver = Rig::new("first-arrival-receiver", door.clone()).await;
        {
            let mut to = Wire::new(&receiver, entorhinal(), true).await;
            to.call("import", params.clone()).await.unwrap();
        }
        // An import installs nothing yet, but a session started under this name before the
        // activation would be in its way.
        assert!(matches!(
            receiver.registry.check_move(&session, true),
            Err(OpenError::SessionMoving { cut_id }) if cut_id == cut
        ));
        receiver.registry.check_move(&session, false).unwrap();
        let (mut step, mut before_its_head) = (0, 0);
        loop {
            let here = root("first-arrival-stops");
            copy_tree(&receiver.root, &here);
            let mut rig = rig(here, door.clone(), deployment_key()).await;
            moves::stops::after(&rig.root, Some(step));
            let activated = {
                let mut to = Wire::new(&rig, entorhinal(), true).await;
                to.call("activate", params.clone()).await
            };
            moves::stops::after(&rig.root, None);
            let finished = activated.is_ok();
            if let Err(refusal) = activated {
                assert!(
                    refusal.to_string().contains("stopped by a test"),
                    "{refusal}"
                );
                let held = rig.registry.store_runtime().unwrap();
                before_its_head += usize::from(!held.holds(&session).unwrap());
                refused(&rig, &format!("stopped at step {step}")).await;
                rig = rig.reopen().await;
                refused(&rig, &format!("restarted after step {step}")).await;
                rig.service.reconcile_boot().await.unwrap();
            }
            rig.registry.check_move(&session, true).unwrap();
            let read = async |rig: &Rig| {
                let mut client = Wire::new(rig, Value::Null, false).await;
                client.bind_session(&session).await;
                client.management("session.read", json!({})).await.unwrap()["messages"].clone()
            };
            assert_eq!(read(&rig).await, read(&source).await, "step {step}");
            if finished {
                break;
            }
            step += 1;
        }
        assert!(
            before_its_head > 0 && step > before_its_head,
            "{step} steps"
        );
    }
}
