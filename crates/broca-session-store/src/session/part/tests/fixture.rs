//! Synthetic sessions with sealed history, and a backend that watches what a reader does.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{
    ContentBlock, MediaRef, Message, Role, ToolOutput, ToolOutputPart, ToolResult,
};
use broca_protocol::ids::{MessageId, ToolCallId};
use sha2::{Digest as _, Sha256};

use crate::backend::{BackendError, SessionAddr, SessionBackend, Version};
use crate::codec::{hex, Digest, Id128};
use crate::head::{self, Head, SessionTriple};
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{
    Assistant, BatchStart, CallFacts, CallOutcome, EntryFacts, ImportReceipt, Input, Placement,
    Record, RunEnd, RunStart, SetupStub, StepStart, ToolIntent, ToolOutcome, ToolReply, TurnFacts,
};
use crate::session::{Carry, NewInputMedia, NewMedia, Session, SessionError};

pub(super) const PROJECT_ROOT: &str = "/Users/somebody/secret-project";
pub(super) const HARNESS: &str = "some-harness";
pub(super) const SESSION: &str = "private-chat-name";

pub(super) fn triple() -> SessionTriple {
    SessionTriple {
        project_root: PROJECT_ROOT.into(),
        harness: HARNESS.into(),
        session: SESSION.into(),
    }
}

pub(super) fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32]).creating(cipher)
}

pub(super) fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

pub(super) async fn create<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap()
}

pub(super) async fn load<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

/// A backend that counts what is read and refuses every write. It can also fail like a disk
/// that can't be read now.
pub(super) struct Watched<B> {
    inner: B,
    pub(super) heads: AtomicUsize,
    /// Objects read, whole or by a range, and looked up for their size.
    pub(super) objects: AtomicUsize,
    pub(super) logs: AtomicUsize,
    pub(super) writes: AtomicUsize,
    pub(super) broken: AtomicBool,
}

impl<B> Watched<B> {
    pub(super) fn new(inner: B) -> Self {
        Self {
            inner,
            heads: AtomicUsize::new(0),
            objects: AtomicUsize::new(0),
            logs: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            broken: AtomicBool::new(false),
        }
    }

    /// The heads and objects read since the last call.
    pub(super) fn take_reads(&self) -> (usize, usize) {
        (
            self.heads.swap(0, Ordering::SeqCst),
            self.objects.swap(0, Ordering::SeqCst),
        )
    }

    /// That nothing was written and no log was opened, measured or read.
    pub(super) fn only_read(&self) {
        assert_eq!(self.writes.load(Ordering::SeqCst), 0, "a reader wrote");
        assert_eq!(self.logs.load(Ordering::SeqCst), 0, "a reader used a log");
    }

    fn read(&self, count: &AtomicUsize) -> Result<(), BackendError> {
        count.fetch_add(1, Ordering::SeqCst);
        if self.broken.load(Ordering::SeqCst) {
            return Err(std::io::Error::other(format!("{PROJECT_ROOT} is gone")).into());
        }
        Ok(())
    }

    fn object(&self) -> Result<(), BackendError> {
        self.read(&self.objects)
    }

    fn write<T>(&self) -> Result<T, BackendError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Err(BackendError::Corrupt("the test refuses writes"))
    }

    fn log<T>(&self) -> Result<T, BackendError> {
        self.logs.fetch_add(1, Ordering::SeqCst);
        Err(BackendError::Corrupt("the test refuses logs"))
    }
}

impl<B: SessionBackend> SessionBackend for Watched<B> {
    fn require_features(&self, _: &[&str]) -> Result<(), BackendError> {
        self.write()
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.read(&self.heads)?;
        self.inner.read_head(s).await
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.object()?;
        self.inner.get_object(s, name).await
    }
    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        self.object()?;
        self.inner.object_size(s, name).await
    }
    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.object()?;
        self.inner.get_object_range(s, name, range).await
    }
    async fn write_head(
        &self,
        _: &SessionAddr,
        _: &[u8],
        _: Option<Version>,
        _: Version,
    ) -> Result<Version, BackendError> {
        self.write()
    }
    async fn create_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        self.log()
    }
    async fn read_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.log()
    }
    async fn log_end(&self, _: &SessionAddr, _: &Id128) -> Result<u64, BackendError> {
        self.log()
    }
    async fn append_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: &[u8],
        _: u64,
        _: Version,
        _: bool,
    ) -> Result<u64, BackendError> {
        self.log()
    }
    async fn truncate_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: u64,
        _: u64,
        _: Version,
    ) -> Result<(), BackendError> {
        self.log()
    }
    async fn delete_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        self.log()
    }
    async fn put_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: &[u8],
        _: Version,
    ) -> Result<(), BackendError> {
        self.write()
    }
    async fn sync_objects(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        self.write()
    }
    async fn delete_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: Version,
    ) -> Result<(), BackendError> {
        self.write()
    }
    async fn delete_change(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        self.write()
    }
    async fn delete_session(&self, _: &SessionAddr, _: Version) -> Result<(), BackendError> {
        self.write()
    }
    async fn put_setup(&self, _: &str, _: &[u8]) -> Result<(), BackendError> {
        self.write()
    }
    async fn get_setup(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.object()?;
        Ok(None)
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        Ok(Vec::new())
    }
}

/// Stores the session's head again as `change` leaves it, as its owner would.
pub(super) async fn rewrite_head<B: SessionBackend>(
    backend: &B,
    deployment: &DeploymentKey,
    change: impl FnOnce(&mut Head),
) {
    let (stored, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (mut head, key) = head::open(&stored, deployment).unwrap();
    change(&mut head);
    let stored = head::seal(&head, &key);
    backend
        .write_head(&addr(), &stored, Some(version), version + 1)
        .await
        .unwrap();
}

/// Stores the head's bytes as `change` leaves them, checked or not.
pub(super) async fn damage_head<B: SessionBackend>(backend: &B, change: impl FnOnce(&mut Vec<u8>)) {
    let (mut stored, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    change(&mut stored);
    backend
        .write_head(&addr(), &stored, Some(version), version + 1)
        .await
        .unwrap();
}

pub(super) fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

pub(super) fn call(id: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {}
    }))
    .unwrap()
}

pub(super) fn result(id: &str, output: &str, picture: Option<&[u8]>) -> ContentBlock {
    let output = match picture {
        None => ToolOutput::Text {
            text: output.into(),
        },
        Some(bytes) => ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text {
                    text: output.to_owned().into(),
                },
                ToolOutputPart::Media {
                    media: image(bytes),
                },
            ],
        },
    };
    ContentBlock::ToolResult(ToolResult {
        tool_call_id: ToolCallId(id.into()),
        output,
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    })
}

pub(super) fn image(bytes: &[u8]) -> MediaRef {
    serde_json::from_value(serde_json::json!({
        "kind": "image", "mime": "image/png", "byte_size": bytes.len(),
        "sha256": hex(&Sha256::digest(bytes)), "width": 1, "height": 1,
    }))
    .unwrap()
}

fn model() -> broca_protocol::request::ModelHandle {
    broca_protocol::request::ModelHandle::new("p", "m")
}

pub(super) fn start(run: &str, seeded: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: model(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: Some(format!("send-{run}")),
        request_identity_digest: None,
        ts_ms: Some(1_000),
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        // An archive takes no import without one.
        compaction_plan_version: seeded.then_some(5),
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: seeded.then_some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
    }))
}

pub(super) fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

pub(super) fn input(run: &str, placement: Placement, message: Message) -> Record {
    Record::Input(Input {
        media: Vec::new(),
        run_id: run.into(),
        placement,
        message: Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

pub(super) fn assistant(run: &str, step_id: u64, content: Vec<ContentBlock>) -> Record {
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id,
        provider_message_id: MessageId("m".into()),
        message: Arc::new(Message::assistant_from(content, model())),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

pub(super) fn facts(ordinal: u64, mid: String, tag_base: u64, native: bool) -> Record {
    Record::EntryFacts(Arc::new(EntryFacts {
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        turn_end_word: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        ordinal,
        written_at_ms: Some(ordinal),
        tag_base,
        notice: None,
        usage: None,
        generated_under: None,
        native,
        render_tags: false,
        clean_reply: false,
        mid,
        run_id: None,
        created_at_ms: Some(2_000 + ordinal),
        delivery_mode: None,
        delivery_tool_call_id: None,
        notices: Vec::new(),
    }))
}

pub(super) fn turn(ordinal: u64, calls: &[(&str, &str, Option<&str>)]) -> Record {
    let calls = calls
        .iter()
        .map(|(id, key, carrier)| CallFacts {
            tool_call_id: ToolCallId((*id).into()),
            call_key: (*key).into(),
            schema_pin: None,
            carrier: carrier.map(Into::into),
            dispatched_to: Some("tools".into()),
            dispatched_at_ms: Some(10),
            finished_at_ms: Some(20),
            unanswered: None,
            tool_route: None,
            display_fact: None,
        })
        .collect();
    Record::TurnFacts(Arc::new(TurnFacts { ordinal, calls }))
}

fn dispatched(run: &str, id: &str, key: &str) -> [Record; 2] {
    [
        Record::BatchStart(BatchStart {
            run_id: run.into(),
            batch_id: "b".into(),
            step_id: 1,
            planned: vec![ToolCallId(id.into())],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: run.into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            tool_name: Some("read".into()),
            module_id: None,
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(key.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
    ]
}

fn answered(run: &str, id: &str, output: &str, picture: Option<&[u8]>) -> [Record; 2] {
    let ContentBlock::ToolResult(result) = result(id, output, picture) else {
        unreachable!("`result` builds a tool result");
    };
    [
        Record::ToolReply(ToolReply {
            run_id: run.into(),
            batch_id: Some("b".into()),
            result,
            finished_at_ms: None,
            tags_v1: None,
            media: Vec::new(),
        }),
        Record::ToolOutcome(ToolOutcome {
            yielded_by: None,
            unsent_intent_key: None,
            run_id: run.into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            outcome: CallOutcome::Completed,
            result_digest: Digest([0; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
            display_fact: None,
            activity_watermark_ms: None,
        }),
    ]
}

/// The setup every later run shares. Without one, a session can't seal many runs: it would have to
/// carry each one's settings.
pub(super) fn setup() -> Record {
    Record::SetupStub(SetupStub {
        parts: Vec::new(),
        model: model(),
        tool_names: Vec::new(),
        render_key: Some(Digest([1; 32])),
    })
}

pub(super) fn step(run: &str, step_id: u64) -> Record {
    Record::StepStart(StepStart {
        run_id: run.into(),
        answer_check: None,
        step_id,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

/// How many messages, and how many part numbers, one round of [`round`] takes.
pub(super) const ROUND: u64 = 4;

/// What round `n` of a run's messages holds: the pictures its question and its tool result carry.
pub(super) fn pictures(n: impl std::fmt::Display) -> (Vec<u8>, Vec<u8>) {
    (
        format!("asked {n}").into_bytes(),
        format!("answered {n}").into_bytes(),
    )
}

pub(super) fn call_key(n: u64) -> String {
    format!("call-key-{n}")
}

/// One run: a question with a picture (number `4n + 1`), a message that calls a tool (`4n + 2`
/// and `4n + 3`), its result with a picture, and an answer (`4n + 4`). Every message has a
/// position-shaped id, so a round written again after a revert has the same ids.
pub(super) async fn round<B: SessionBackend>(session: &mut Session<B>, n: u64, filler: &str) {
    let run = format!("run-{n}");
    let base = n * ROUND;
    let mid = |ordinal: u64| format!("m{}", ordinal - 1);
    let (asked, answer) = pictures(n);
    let question = Message::new(
        Role::User,
        vec![
            text(&format!("question {n}{filler}")),
            ContentBlock::Media(image(&asked)),
        ],
    );
    session
        .append_input_media(
            &[
                start(&run, false),
                input(&run, Placement::RunInput, question),
                facts(base + 1, mid(base + 1), base, true),
            ],
            vec![NewInputMedia {
                record: 1,
                message: 0,
                block: 1,
                part: None,
                bytes: asked,
            }],
            false,
        )
        .await
        .unwrap();
    let id = "same-model-id";
    session
        .append(
            &[
                step(&run, 1),
                assistant(&run, 1, vec![text(&format!("calls {n}{filler}")), call(id)]),
                facts(base + 2, mid(base + 2), base + 1, true),
            ],
            false,
        )
        .await
        .unwrap();
    let key = call_key(n);
    session
        .append(&dispatched(&run, id, &key), false)
        .await
        .unwrap();
    let [reply, outcome] = answered(&run, id, &format!("result {n}{filler}"), Some(&answer));
    session
        .append_media(
            &[
                reply,
                turn(base + 2, &[(id, &key, None)]),
                facts(base + 3, mid(base + 3), base + 3, true),
                outcome,
            ],
            vec![NewMedia {
                record: 0,
                part: 1,
                bytes: answer,
            }],
            false,
        )
        .await
        .unwrap();
    session
        .append(
            &[
                step(&run, 2),
                assistant(&run, 2, vec![text(&format!("answer {n}{filler}"))]),
                facts(base + 4, mid(base + 4), base + 3, true),
                end(&run),
            ],
            true,
        )
        .await
        .unwrap();
}

pub(super) async fn rounds<B: SessionBackend>(
    session: &mut Session<B>,
    range: Range<u64>,
    filler: &str,
) {
    for n in range {
        round(session, n, filler).await;
    }
}

/// Seals every message before round `n`, which must be written: a seal keeps its first message.
pub(super) async fn seal_before<B: SessionBackend>(session: &mut Session<B>, n: u64) {
    session
        .seal_at_entry(n * ROUND + 1, &Carry::default(), 1)
        .await
        .unwrap()
        .expect("messages are sealed");
}

/// A session with `sealed` rounds sealed and `open` more in its log.
pub(super) async fn chat<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    sealed: u64,
    open: u64,
) -> Session<B> {
    let mut session = create(backend, cipher).await;
    rounds(&mut session, 0..sealed + open, "").await;
    seal_before(&mut session, sealed).await;
    session
}

pub(super) const FIRST: u64 = 901;
pub(super) const TAG_BEFORE: u64 = 40;
pub(super) const CARRIER: &str = "thalamus-harness";

pub(super) async fn archive<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::create_at_ordinal(
        backend,
        addr(),
        triple(),
        &deployment(cipher),
        false,
        FIRST,
        TAG_BEFORE,
    )
    .await
    .unwrap()
}

/// Import `n` of an archive: the same four messages as a [`round`], as another runner's rows. The
/// calls of `calls` (key and carrier) are all made by its second message.
pub(super) async fn import<B: SessionBackend>(
    session: &mut Session<B>,
    n: u64,
    calls: &[(&str, Option<&str>)],
) {
    let rows = Rows::of(n, calls, &n.to_string());
    let ids = (FIRST..FIRST + (n + 1) * ROUND)
        .map(|ordinal| (source_id(ordinal), ordinal))
        .collect();
    rows.append(session, ids).await.unwrap();
}

/// An import's records and the media its rows carry.
pub(super) struct Rows {
    pub(super) records: Vec<Record>,
    pub(super) media: Vec<NewInputMedia>,
}

impl Rows {
    pub(super) async fn append<B: SessionBackend>(
        &self,
        session: &mut Session<B>,
        ids: Vec<(String, u64)>,
    ) -> Result<(), SessionError> {
        self.append_with(session, self.media.clone().into(), ids)
            .await
    }

    /// [`Rows::append`] with other media than the rows' own.
    pub(super) async fn append_with<B: SessionBackend>(
        &self,
        session: &mut Session<B>,
        media: crate::session::ImportMedia,
        ids: Vec<(String, u64)>,
    ) -> Result<(), SessionError> {
        session
            .append_import(&self.records, media, ids, &import_receipt())
            .await
            .map(|_| ())
    }

    /// The rows of import `n`, whose texts and pictures say `label`. Another label gives other
    /// messages with the same numbers, ids, part numbers and call keys.
    pub(super) fn of(n: u64, calls: &[(&str, Option<&str>)], label: &str) -> Self {
        import_rows(n, calls, label)
    }
}

fn import_rows(n: u64, calls: &[(&str, Option<&str>)], label: &str) -> Rows {
    let run = format!("import-{n}");
    let (first, base) = (
        FIRST + n * ROUND,
        TAG_BEFORE + imported_before(n, calls.len()),
    );
    let (asked, answer) = pictures(label);
    let model_ids: Vec<String> = (0..calls.len()).map(|at| format!("c{at}")).collect();
    let mut made = vec![text(&format!("calls {label}"))];
    made.extend(model_ids.iter().map(|id| call(id)));
    let results = model_ids
        .iter()
        .enumerate()
        .map(|(at, id)| {
            result(
                id,
                &format!("result {label}"),
                (at == 0).then_some(&answer[..]),
            )
        })
        .collect();
    let messages = [
        Message::new(
            Role::User,
            vec![
                text(&format!("question {label}")),
                ContentBlock::Media(image(&asked)),
            ],
        ),
        Message::new(Role::Assistant, made),
        Message::new(Role::Tool, results),
        Message::new(Role::Assistant, vec![text(&format!("answer {label}"))]),
    ];
    let after_calls = base + 2 + calls.len() as u64;
    let bases = [base, base + 1, after_calls, after_calls];
    let mut records = vec![start(&run, true)];
    for ((at, message), tag_base) in messages.into_iter().enumerate().zip(bases) {
        let ordinal = first + at as u64;
        records.push(input(&run, Placement::Imported, message));
        let mut row = facts(ordinal, source_id(ordinal), tag_base, false);
        if at == 3 {
            // Another runner's rows come with display facts, and only an archive may hold them:
            // a reader of a sealed part must know that it reads one.
            let Record::EntryFacts(facts) = &mut row else {
                unreachable!("`facts` builds entry facts");
            };
            let shown = serde_json::json!({"completed_at": 1_700_000_000_000u64});
            Arc::make_mut(facts).imported_display =
                Some(Box::new(broca_protocol::json::Json::from_value(&shown)));
        }
        records.push(row);
        if at == 1 {
            let named: Vec<_> = model_ids
                .iter()
                .zip(calls)
                .map(|(id, (key, carrier))| (id.as_str(), *key, *carrier))
                .collect();
            records.push(turn(ordinal, &named));
        }
    }
    records.push(end(&run));
    let media = vec![
        NewInputMedia {
            record: 1,
            message: 0,
            block: 1,
            part: None,
            bytes: asked,
        },
        NewInputMedia {
            record: 6,
            message: 0,
            block: 0,
            part: Some(1),
            bytes: answer,
        },
    ];
    Rows { records, media }
}

pub(super) fn import_receipt() -> ImportReceipt {
    ImportReceipt {
        import_id: "import".into(),
        digest: "digest".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: ROUND,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    }
}

/// The part numbers the imports before import `n` took, each with as many `calls`.
pub(super) fn imported_before(n: u64, calls: usize) -> u64 {
    n * (3 + calls as u64)
}

pub(super) fn source_id(ordinal: u64) -> String {
    format!("source/{ordinal}")
}
