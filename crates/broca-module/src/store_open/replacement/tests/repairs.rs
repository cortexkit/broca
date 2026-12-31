use super::*;

use broca_protocol::content::{
    ContentBlock, MediaKind, MediaRef, Message, Role, ToolOutput, ToolResult,
};
use broca_protocol::ids::ToolCallId;
use broca_records::floor::{self, ROUTING_ADMISSION_FEATURE};
use broca_session_store::codec::hex;
use broca_session_store::record::{
    BatchStart, HarnessFrozen, HarnessHeldResult, Placement, Record, Retention, RetentionEvent,
    ToolHeld, ToolIntent,
};
use broca_session_store::session::{NewInputMedia, SessionView};
use sha2::{Digest, Sha256};

use crate::store_media::tests::{end, input, start, steer};
use crate::store_open::triple;

mod final_checks;
pub(super) mod history_identity;
pub(super) mod settled;

const AT: u64 = 7;
const UNKNOWN: &str = "fixture-feature/v999";

struct Chat {
    rig: Rig,
    addr: SessionAddr,
    bind: BindIdentity,
}

impl Chat {
    async fn new() -> Self {
        let rig = Rig::new();
        let bind = bind(&rig, "history-to-keep");
        let addr = rig.create(&bind, &plain()).await;
        Self { rig, addr, bind }
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(&self.rig.class, &self.rig.root)
    }

    async fn load(&self) -> Session<LocalBackend> {
        Session::load(
            self.backend(),
            self.addr.clone(),
            &triple(&self.bind),
            &plain(),
        )
        .await
        .unwrap()
    }

    async fn view(&self) -> SessionView<LocalBackend> {
        Session::view(
            self.backend(),
            self.addr.clone(),
            &triple(&self.bind),
            &plain(),
        )
        .await
        .unwrap()
    }

    fn current(&self) -> (Head, Version) {
        let (bytes, version) = self
            .backend()
            .read_stored_head(&self.addr)
            .unwrap()
            .unwrap();
        (head::open(&bytes, &plain()).unwrap().0, version)
    }

    fn log(&self, log: Id128) -> PathBuf {
        self.rig
            .class
            .join("logs")
            .join(&self.addr.0)
            .join(hex(&log.0))
    }

    fn kept(&self, version: Version) -> PathBuf {
        self.rig
            .head_path(&self.addr)
            .with_file_name("v")
            .join(version.to_string())
    }

    fn cuts(&self) -> Vec<PathBuf> {
        self.log(Id128([0; 16]))
            .parent()
            .unwrap()
            .read_dir()
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .contains(".restore-cut-")
            })
            .collect()
    }

    async fn check_repair(&self) -> Result<Outcome, PrepareError> {
        repair::check_local(&self.backend(), &self.addr, &self.current().0, &plain(), AT).await
    }

    async fn run(&self) -> (Result<Prepared, PrepareError>, Vec<Progress>) {
        self.rig
            .run(std::slice::from_ref(&self.addr), plain())
            .await
    }
}

pub(super) fn text(text: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }])
}

pub(super) async fn write_message(session: &mut Session<LocalBackend>, run: &str, message: &str) {
    session
        .append(
            &[
                start(run, vec![]),
                input(run, Placement::RunInput, None, text(message)),
                end(run),
            ],
            true,
        )
        .await
        .unwrap();
}

fn truncate(path: &Path, len: u64) {
    let file = fs::File::options().write(true).open(path).unwrap();
    assert!(file.metadata().unwrap().len() > len);
    file.set_len(len).unwrap();
}

fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "old-move".into(),
        request_key: "freeze-1".into(),
    })
}

pub(super) async fn append_missing_medium(
    rig: &Rig,
    session: &mut Session<LocalBackend>,
    suffix: &[Record],
) -> (u64, PathBuf) {
    let bytes = b"fixture media bytes";
    let message = Message::new(
        Role::User,
        vec![ContentBlock::Media(MediaRef {
            kind: MediaKind::Image,
            mime: "image/png".into(),
            byte_size: bytes.len() as u64,
            sha256: hex(&Sha256::digest(bytes)),
            width: Some(1),
            height: Some(1),
        })],
    );
    let objects = rig.class.join("objects");
    let before = if objects.exists() {
        snapshot(&objects)
    } else {
        BTreeMap::new()
    };
    let mut records = vec![steer(vec![message])];
    records.extend_from_slice(suffix);
    let (seq, _) = session
        .append_input_media(
            &records,
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: bytes.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    let added: Vec<_> = snapshot(&objects)
        .into_iter()
        .filter_map(|(path, entry)| {
            (matches!(entry, Entry::File(_)) && !before.contains_key(&path)).then_some(path)
        })
        .collect();
    let [path] = added.try_into().expect("only the steer stored an object");
    (seq, path)
}

#[tokio::test]
async fn a_healthy_admission_fence_is_kept_with_or_without_head_republication() {
    for republish in [false, true] {
        let chat = Chat::new().await;
        let mut writer = chat.load().await;
        write_message(&mut writer, "a", "original message").await;
        let (log, complete) = writer.open_log();
        writer
            .append(&[steer(vec![text("torn batch")])], false)
            .await
            .unwrap();
        drop(writer);
        let physical = complete + 1;
        truncate(&chat.log(log), physical);
        chat.rig.change_head(&chat.addr, &plain(), |head, _| {
            head.features.push(ROUTING_ADMISSION_FEATURE.into());
            head.features.sort_unstable();
        });
        let (original, from) = chat.current();
        let floor = chat.rig.root.join(FEATURE_FLOOR_FILENAME);
        assert!(!floor.exists());
        if republish {
            fs::write(
                chat.kept(from + 2),
                b"newer kept version not needed for repair",
            )
            .unwrap();
        }
        let Outcome::Kept {
            repair: Some(report),
        } = chat.check_repair().await.unwrap()
        else {
            panic!("a healthy history needs a format fence, not a cut");
        };
        assert_eq!(
            (report.from, report.to, report.written),
            (from, from, republish.then_some(from + 3))
        );
        assert_eq!(report.cut, None);
        assert_eq!(report.before, report.after);
        assert_eq!(report.after.open_log_len, physical);
        assert_eq!(chat.view().await.open_log(), (log, complete));
        assert_eq!(chat.current().0, original);
        assert!(floor::read_floor(&floor)
            .unwrap()
            .contains(ROUTING_ADMISSION_FEATURE));
        assert!(chat.cuts().is_empty());
    }
}

/// Remove a sealed ledger segment, which the view does not need to replay the active log.
fn remove_sealed_ledger(chat: &Chat, change: Id128) {
    fs::remove_file(
        chat.rig
            .class
            .join("objects")
            .join(&chat.addr.0)
            .join(hex(&change.0))
            .join("l"),
    )
    .unwrap();
}

#[tokio::test]
async fn rollback_without_a_cut_keeps_messages_and_the_selected_torn_tail() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    write_message(&mut writer, "a", "message in the kept version").await;
    let entries = writer.entries(1, 16).await.unwrap();
    assert_eq!(entries.len(), 1);
    let (selected_log, complete) = writer.open_log();
    let (selected, to) = chat.current();
    let current_log = writer.seal(None, 5).await.unwrap().change;
    write_message(&mut writer, "b", "message after the seal").await;
    writer.close().await.unwrap();
    let (original, from) = chat.current();
    let original_len = fs::metadata(chat.log(current_log)).unwrap().len();
    remove_sealed_ledger(&chat, current_log);
    let physical = complete + 1;
    truncate(&chat.log(selected_log), physical);
    assert_eq!(chat.view().await.conversation.placed, 2);

    let Outcome::Repaired(report) = chat.check_repair().await.unwrap() else {
        panic!("the missing segment requires the older version");
    };
    assert_eq!(
        (report.from, report.to, report.written, report.cut),
        (from, to, Some(from + 1), None)
    );
    assert_eq!(
        report.before,
        HistoryPosition {
            history_version: original.history_version,
            last_ordinal: 2,
            log: current_log,
            open_log_len: original_len,
        }
    );
    let (reopened, _) = chat.current();
    assert_eq!(
        report.after,
        HistoryPosition {
            history_version: reopened.history_version,
            last_ordinal: 1,
            log: selected_log,
            open_log_len: physical,
        }
    );
    assert_ne!(reopened.incarnation, original.incarnation);
    assert!(reopened.history_version > original.history_version);
    assert!(reopened.next_seq >= original.next_seq.max(selected.next_seq));
    let view = chat.view().await;
    assert_eq!(view.open_log(), (selected_log, complete));
    assert_eq!(view.entries(1, 16).await.unwrap(), entries);
    assert!(chat.cuts().is_empty());
}

#[tokio::test]
async fn selected_unknown_feature_refuses_even_when_the_floor_names_it() {
    for in_floor in [false, true] {
        let chat = Chat::new().await;
        let mut writer = chat.load().await;
        write_message(&mut writer, "a", "kept message").await;
        let (mut selected, to) = chat.current();
        let current_log = writer.seal(None, 5).await.unwrap().change;
        writer.close().await.unwrap();
        remove_sealed_ledger(&chat, current_log);
        selected.features.push(UNKNOWN.into());
        let mut bytes = to.to_le_bytes().to_vec();
        bytes.extend(head::seal(&selected, &DataKey::plain()));
        fs::write(chat.kept(to), bytes).unwrap();
        if in_floor {
            floor::raise_floor(&chat.rig.root.join(FEATURE_FLOOR_FILENAME), &[UNKNOWN]).unwrap();
        }
        let logs = chat.rig.class.join("logs");
        let logs_before = snapshot(&logs);
        let (result, events) = chat.run().await;
        assert_eq!(result, Err(PrepareError::UnsupportedFormat));
        assert_eq!(
            events,
            [Progress::HeadChecked {
                addr: chat.addr.clone()
            }]
        );
        let (reopened, version) = chat.current();
        assert!(version > to);
        assert_eq!(reopened.features, selected.features);
        assert_eq!(reopened.open_log, selected.open_log);
        assert_eq!(snapshot(&logs), logs_before);
    }
}

#[tokio::test]
async fn rollback_skips_two_incomplete_versions_and_reports_the_cut_on_its_selected_log() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    write_message(&mut writer, "a", "private message before the selected cut").await;
    let entries = writer.entries(1, 16).await.unwrap();
    let (log, at) = writer.open_log();
    let (record, media) = append_missing_medium(&chat.rig, &mut writer, &[]).await;
    let (_, to) = chat.current();
    let sealed = writer.seal(None, 5).await.unwrap().change;
    writer.close().await.unwrap();
    // Both the published head and its immediate predecessor now name the same sealed segment.
    chat.load().await.close().await.unwrap();
    let (_, from) = chat.current();
    assert!(chat.kept(from - 1).exists() && from - 1 > to);
    let log_bytes = fs::read(chat.log(log)).unwrap();
    remove_sealed_ledger(&chat, sealed);
    fs::remove_file(&media).unwrap();
    drop(chat.view().await);

    let Outcome::Repaired(report) = chat.check_repair().await.unwrap() else {
        panic!("repair should roll back and cut the selected log");
    };
    assert_eq!(
        (report.from, report.to, report.written),
        (from, to, Some(from + 1))
    );
    assert_eq!(
        report.cut,
        Some(RepairCut {
            log,
            record,
            first_cut: record,
            at,
            was: log_bytes.len() as u64
        })
    );
    assert_eq!(report.before.log, sealed);
    assert_eq!(report.after.log, log);
    assert_eq!(report.after.open_log_len, at);
    assert_eq!(chat.view().await.entries(1, 16).await.unwrap(), entries);
    let cuts = chat.cuts();
    assert_eq!(cuts.len(), 1);
    assert_eq!(fs::read(&cuts[0]).unwrap(), log_bytes[at as usize..]);
    let shown = format!("{report:?}");
    assert!(!shown.contains("private message"));
    assert!(!shown.contains(media.to_str().unwrap()));
    assert!(!shown.contains(media.file_name().unwrap().to_str().unwrap()));
    assert!(!shown.contains("restore-cut"));
}

#[tokio::test]
async fn a_missing_sealed_segment_with_no_older_candidate_is_unrestorable() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    write_message(&mut writer, "a", "only message").await;
    let sealed = writer.seal(None, 5).await.unwrap().change;
    writer.close().await.unwrap();
    fs::remove_dir_all(chat.rig.head_path(&chat.addr).with_file_name("v")).unwrap();
    remove_sealed_ledger(&chat, sealed);
    drop(chat.view().await);
    let (result, events) = chat.run().await;
    assert_eq!(result, Err(PrepareError::UnrestorableChat));
    assert_eq!(
        events,
        [Progress::HeadChecked {
            addr: chat.addr.clone()
        }]
    );
    assert!(chat.cuts().is_empty());
}

#[tokio::test]
async fn a_cut_preserves_the_prefix_freeze_and_refuses_a_lost_freeze_or_retention() {
    let retention = Record::Retention(Retention {
        event: RetentionEvent::Set,
        at_ms: 6,
        policy: Some(serde_json::json!({"idle_ms": 60000})),
    });
    for (prefix, suffix) in [
        (Some(freeze()), None),
        (None, Some(freeze())),
        (None, Some(retention)),
    ] {
        let chat = Chat::new().await;
        let mut writer = chat.load().await;
        write_message(&mut writer, "a", "message before the cut").await;
        let entries = writer.entries(1, 16).await.unwrap();
        if let Some(prefix) = prefix {
            writer.append(&[prefix], true).await.unwrap();
        }
        let (_, expected_at) = writer.open_log();
        let (seq, path) = append_missing_medium(&chat.rig, &mut writer, suffix.as_slice()).await;
        writer.close().await.unwrap();
        fs::remove_file(path).unwrap();
        let before = chat.view().await;
        let (version, original_freeze) =
            (chat.current().1, before.operations.harness_freeze.clone());
        assert!(original_freeze.is_some() || before.operations.retention_policy.is_some());
        drop(before);

        let result = chat.check_repair().await;
        let after = chat.view().await;
        assert_eq!(after.entries(1, 16).await.unwrap(), entries);
        assert_eq!(chat.cuts().len(), 1);
        if suffix.is_some() {
            assert_eq!(result, Err(PrepareError::UnrestorableChat));
            assert!(after.operations.harness_freeze.is_none());
            assert!(after.operations.retention_policy.is_none());
        } else {
            let Outcome::Repaired(report) = result.unwrap() else {
                panic!("expected a cut");
            };
            assert_eq!(
                (report.from, report.to, report.written),
                (version, version, Some(version + 1))
            );
            let cut = report.cut.unwrap();
            assert_eq!((cut.record, cut.first_cut, cut.at), (seq, seq, expected_at));
            assert_eq!(report.before.open_log_len, cut.was);
            assert_eq!(report.after.open_log_len, cut.at);
            assert_eq!(after.operations.harness_freeze, original_freeze);
        }
    }
}

#[tokio::test]
async fn a_cut_refuses_losing_a_saved_held_answer_even_with_the_freeze_intact() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    let run_id = "held-run".to_owned();
    let batch_id = "held-batch".to_owned();
    let tool_call_id = ToolCallId("held-call".into());
    writer
        .append(
            &[
                start(&run_id, vec![]),
                Record::BatchStart(BatchStart {
                    run_id: run_id.clone(),
                    batch_id: batch_id.clone(),
                    step_id: 1,
                    planned: vec![tool_call_id.clone()],
                    mid: None,
                    shown_tags: vec![],
                }),
                Record::ToolIntent(ToolIntent {
                    run_id: run_id.clone(),
                    batch_id: batch_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    tool_name: None,
                    module_id: Some("tools".into()),
                    args_digest: broca_session_store::codec::Digest([0; 32]),
                    args: None,
                    call_key: Some("key".into()),
                    approval_digest: None,
                    dispatched_at_ms: None,
                    schema_pin: None,
                    hooks: None,
                    key_derived: None,
                    tool_route: None,
                    wake_at_ms: None,
                }),
                Record::ToolHeld(ToolHeld {
                    batch_id: batch_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    call_key: "key".into(),
                    module: "tools".into(),
                    reason: "waiting".into(),
                    detail_digest: None,
                    held_at_ms: 5,
                    sequential: false,
                }),
                freeze(),
            ],
            true,
        )
        .await
        .unwrap();
    let saved = Arc::new(HarnessHeldResult {
        run_id,
        batch_id,
        tool_call_id: tool_call_id.clone(),
        module: "tools".into(),
        call_key: "key".into(),
        event_id: "answer".into(),
        hooked: None,
        result: ToolResult {
            tool_call_id,
            output: ToolOutput::Parts { parts: vec![] },
            is_error: false,
            cut: None,
            provider_error_code: None,
            refused: false,
        },
    });
    let (_, media) = append_missing_medium(
        &chat.rig,
        &mut writer,
        &[Record::HarnessHeldResult(saved.clone())],
    )
    .await;
    writer.close().await.unwrap();
    fs::remove_file(media).unwrap();
    let before = chat.view().await;
    let batch = |view: &SessionView<LocalBackend>| {
        view.operations
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .as_ref()
            .unwrap()
            .saved_held_result(0)
            .cloned()
    };
    assert_eq!(batch(&before).as_ref(), Some(saved.as_ref()));
    let original_freeze = before.operations.harness_freeze.clone();
    drop(before);

    assert_eq!(
        chat.check_repair().await,
        Err(PrepareError::UnrestorableChat)
    );
    let after = chat.view().await;
    assert_eq!(after.operations.harness_freeze, original_freeze);
    assert_eq!(batch(&after), None);
    assert_eq!(chat.cuts().len(), 1);
}
