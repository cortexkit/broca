//! The session's image index: what a run's writes hand over is applied before the run hears its
//! write went through, an open starts from the saved index and reads no record twice, a session
//! without images keeps no index, and the records only the session store has (an undo, a recovery
//! cut) change the rendered request as their rules say.

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaRef, Message, Role};
use broca_protocol::ids::MessageId;
use broca_protocol::request::ModelHandle;
use broca_session_loop::parts::{MemoryParts, Parts};
use broca_session_loop::Writer as _;
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend as _};
use broca_session_store::codec::Digest;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    Assistant, Attempt, EntryFacts, Input, PartKind, PartRef, Placement, Record, RunEnd, RunStart,
    Steer, StepEnd, StepStart,
};
use broca_session_store::session::{NewInputMedia, Session};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

use super::{RunAppends, SessionIndex};

#[path = "tests/other_copies.rs"]
mod other_copies;

#[path = "tests/spending.rs"]
pub(crate) mod spending;

const ADDR: &str = "0123456789abcdef";

pub(crate) struct Grant(pub u64);
impl broca_session_loop::shared::QueuedStartCheck for Grant {
    fn valid_until_ms(
        &self,
        _: &super::BindIdentity,
        _: &broca_session_store::fold::operations::Pending,
        _: &RunStart,
        _: &dyn Parts,
    ) -> Option<u64> {
        Some(self.0)
    }
}

#[cfg(feature = "test-clock")]
pub(crate) struct BlockedCheck<F>(pub F);

#[cfg(feature = "test-clock")]
impl<F: Fn() + Send + Sync> broca_session_loop::shared::QueuedStartCheck for BlockedCheck<F> {
    fn valid_until_ms(
        &self,
        _: &super::BindIdentity,
        _: &broca_session_store::fold::operations::Pending,
        _: &RunStart,
        _: &dyn Parts,
    ) -> Option<u64> {
        None
    }

    fn check_batch(
        &self,
        _: &super::BindIdentity,
        _: &broca_session_store::fold::operations::Pending,
        start: &RunStart,
        _: &[Record],
        parts: &dyn Parts,
    ) -> broca_session_loop::shared::QueuedStartDecision {
        use broca_session_loop::shared::QueuedStartDecision;
        let render = start
            .setup
            .iter()
            .find(|part| part.kind == PartKind::RenderConfig);
        if !render.is_some_and(|part| parts.get(part).is_ok()) {
            return QueuedStartDecision::Refused;
        }
        (self.0)();
        QueuedStartDecision::Blocked
    }
}

pub(crate) fn account_question(submission: &str) -> Record {
    use broca_session_store::record::{AccountQuestion, AccountQuestionInput, QueuedAdmission};
    let question = AccountQuestion::new(submission, AccountQuestionInput {
        params: serde_json::from_value(json!({"provider":"fixture-provider", "model":"fixture-model",
            "affinity_model":"fixture-model", "conversation_key":"fixture-chat", "admission_id":submission.strip_prefix("sub-").unwrap(),
            "mode":"admit", "caller":{"runner":"broca"}, "initial_input_bytes":1,
            "initial_input_estimated":true, "hold_wait_max_s":0, "candidates":{"view_digest":"fixture-view",
            "accounts":[{"account_id":"fixture-account","credential_id":"fixture-key"}]}})).unwrap(),
        auth_method: broca_protocol::AuthMethod::Oauth,
        conversation_key_source: broca_records::record::ConversationKeySource::Session,
        pinned_credential_id: None,
        base_wire_model_id: None,
        provider: "fixture-provider".into(),
        model: "fixture-model".into(),
        scope: None,
    }).unwrap();
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: submission.into(),
        previous_id: None,
        question: Box::new(question),
    })
}

#[tokio::test]
async fn queued_start_checks_the_grant_after_setup_and_before_either_append() {
    for with_media in [false, true] {
        queued_start_checks_the_grant(with_media).await;
    }
}

async fn queued_start_checks_the_grant(with_media: bool) {
    use super::{BindIdentity, StartBy};
    use broca_session_loop::shared::QueuedStartCheck;
    use broca_session_store::session::SessionError;
    let mut store = Store::new().await;
    store
        .append(
            vec![queued_start_send(), account_question(START_SUBMISSION)],
            true,
        )
        .await;
    let records = [queued_start_record(&store)];
    let bind = BindIdentity::new("/project", "store-actor", "s1");
    let mut writer = store.appends();
    let before = writer.next_seq();
    let log = writer.open_log_records().await.unwrap();
    for end in [None, Some(99), Some(100)] {
        writer.start_by = Some(StartBy {
            submission: START_SUBMISSION,
            latest_ms: u64::MAX,
            now_ms: &|| 100,
            account_allows: None,
            bind: &bind,
            queued_start: end.map(|ms| Arc::new(Grant(ms)) as Arc<dyn QueuedStartCheck>),
            selected: None,
        });
        assert!(matches!(
            append_start(&mut writer, &records, with_media).await,
            Err(SessionError::StartedTooLate)
        ));
        assert_eq!(writer.next_seq(), before);
        assert_eq!(writer.open_log_records().await.unwrap(), log);
        assert_eq!(writer.operations().queue.len(), 1);
    }
    writer.start_by.as_mut().unwrap().queued_start = Some(Arc::new(Grant(101)));
    assert_eq!(
        append_start(&mut writer, &records, with_media)
            .await
            .unwrap(),
        before
    );
    assert!(writer.operations().queue.is_empty());
}

const START_SUBMISSION: &str = "sub-fixture-run";

fn queued_start_send() -> Record {
    use broca_session_store::record::QueuedSend;
    Record::QueuedSend(QueuedSend {
        submission_id: START_SUBMISSION.into(),
        replaces_send_id: None,
        refuse_spend_limit: None,
        send_id: Some("fixture-send".into()),
        wait_for_account: Some(true),
        input: vec![],
        setup: vec![],
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: vec![],
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn queued_start_record(store: &Store) -> Record {
    let mut record = start("fixture-run", vec![store.config.clone()]);
    let Record::RunStart(run) = &mut record else {
        unreachable!()
    };
    run.submission_id = Some(START_SUBMISSION.into());
    run.send_id = Some("fixture-send".into());
    record
}

async fn append_start(
    writer: &mut RunAppends<'_, &'static MemoryBackend>,
    records: &[Record],
    with_media: bool,
) -> Result<u64, broca_session_store::session::SessionError> {
    if with_media {
        writer
            .append_input_media(records, Vec::new(), true)
            .await
            .map(|(first, _)| first)
    } else {
        writer.append(records, true).await
    }
}

#[cfg(feature = "test-clock")]
#[path = "tests/blocked_start.rs"]
mod blocked_start;

pub(crate) fn addr() -> SessionAddr {
    SessionAddr(ADDR.into())
}

pub(crate) fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "store-actor".into(),
        session: "s1".into(),
    }
}

pub(crate) fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// The media profile of a model that takes images.
fn image_profile() -> broca_provider::media_profile::MediaProfile {
    broca_provider::media_profile::select_media_profile(
        broca_provider::spec::WireFamilyId::AnthropicMessages,
        Some(broca_provider::media_profile::MediaQuirk::Anthropic),
        "m",
        broca_provider::spec::InputModalities::from_value(&json!(["text", "image"])),
        Some(200_000),
    )
}

/// The frozen render config of a model that takes images, as its provider freezes it.
pub(crate) fn image_render_config() -> Value {
    let mut config = broca_provider::families::frozen_config_for_family(
        broca_provider::spec::WireFamilyId::AnthropicMessages,
        "m",
    );
    config.media = Some(image_profile());
    serde_json::to_value(config).unwrap()
}

/// A 1x1 PNG.
const PNG: &str = "89504e470d0a1a0a0000000d4948445200000001000000010802000000907753de0000000c49444154789c63f8cfc0000003010100c9fe92ef0000000049454e44ae426082";

/// The bytes of image `n`: the 1x1 PNG with a text chunk naming `n` after its header, so each
/// `n` has its own digest and every one reads back as a PNG.
pub(crate) fn bytes(n: u32) -> Vec<u8> {
    let png: Vec<u8> = (0..PNG.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&PNG[at..at + 2], 16).unwrap())
        .collect();
    // The signature and the header chunk.
    let (head, rest) = png.split_at(8 + 25);
    let text = format!("n\0{n}");
    let mut chunk = b"tEXt".to_vec();
    chunk.extend(text.as_bytes());
    let mut out = head.to_vec();
    out.extend((text.len() as u32).to_be_bytes());
    out.extend(&chunk);
    out.extend(crc(&chunk).to_be_bytes());
    out.extend(rest);
    out
}

/// A PNG chunk's checksum.
fn crc(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

pub(crate) fn reference(n: u32) -> MediaRef {
    let bytes = bytes(n);
    serde_json::from_value(json!({
        "kind": "image", "mime": "image/png", "byte_size": bytes.len(),
        "sha256": format!("{:x}", Sha256::digest(&bytes)), "width": 1, "height": 1,
    }))
    .unwrap()
}

pub(crate) fn said(words: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: words.into() }])
}

/// A person's message with image `n` after its words, at block 1.
pub(crate) fn photo(words: &str, n: u32) -> Message {
    Message::new(
        Role::User,
        vec![
            ContentBlock::Text { text: words.into() },
            ContentBlock::Media(reference(n)),
        ],
    )
}

/// A session being written the way the actor serves a run's writes, with its image index.
pub(crate) struct Store {
    pub(crate) backend: &'static MemoryBackend,
    pub(crate) session: Session<&'static MemoryBackend>,
    pub(crate) index: SessionIndex,
    pub(crate) parts: MemoryParts,
    pub(crate) config: PartRef,
    tool_media: broca_session_loop::PendingMedia,
}

impl Store {
    pub(crate) async fn new() -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let session = crate::chat_start::create(backend, addr(), triple(), &deployment(), false)
            .await
            .unwrap();
        Self::over(backend, session).await
    }

    /// The store over `session`, its index opened as an actor opens it.
    pub(crate) async fn over(
        backend: &'static MemoryBackend,
        mut session: Session<&'static MemoryBackend>,
    ) -> Self {
        let mut parts = MemoryParts::default();
        let config = parts
            .put(PartKind::RenderConfig, &image_render_config())
            .unwrap();
        let mut index = SessionIndex::new(&session, Some(backend));
        index.open(&mut session, &parts).await;
        Self {
            backend,
            session,
            index,
            parts,
            config,
            tool_media: broca_session_loop::PendingMedia::default(),
        }
    }

    fn appends(&mut self) -> RunAppends<'_, &'static MemoryBackend> {
        RunAppends {
            session: &mut self.session,
            tool_media: &self.tool_media,
            index: &mut self.index,
            parts: &self.parts,
            restart_continued: None,
            ended_spend_pause: None,
            terminal: None,
            start_by: None,
        }
    }

    pub(crate) async fn append(&mut self, records: Vec<Record>, barrier: bool) {
        self.appends().append(&records, barrier).await.unwrap();
    }

    /// A run whose input is `message`, with its image's bytes stored, and one step answering
    /// it. Returns the id of the input message.
    pub(crate) async fn run(&mut self, run: &str, message: Message, image: Option<u32>) -> String {
        let mid = self.session.message_id(2);
        let ordinal = self.session.conversation.placed + 1;
        let records = vec![
            start(run, vec![self.config.clone()]),
            input(run, Placement::RunInput, None, message),
            facts(ordinal, mid.clone()),
        ];
        let media = image
            .map(|n| NewInputMedia {
                record: 1,
                message: 0,
                block: 1,
                part: None,
                bytes: bytes(n),
            })
            .into_iter()
            .collect();
        self.appends()
            .append_input_media(&records, media, true)
            .await
            .unwrap();
        self.step(run, 1).await;
        self.append(vec![end(run)], true).await;
        mid
    }

    /// Model step `step` of `run`, answering in text.
    pub(crate) async fn step(&mut self, run: &str, step: u64) {
        self.append(vec![step_start(run, step)], true).await;
        self.append(vec![attempt(run, step)], true).await;
        let ordinal = self.session.conversation.placed + 1;
        let mid = self.session.message_id(2);
        self.append(
            vec![
                assistant(run, step),
                step_end(run, step, 0),
                facts(ordinal, mid),
            ],
            true,
        )
        .await;
    }

    /// The images the index holds, by image number, in capture order.
    fn captured(&self) -> Vec<(u32, Option<u64>, bool)> {
        let Some(index) = self.index.index() else {
            return Vec::new();
        };
        index
            .session()
            .facts()
            .captures
            .into_iter()
            .map(|capture| {
                let n = (0..10_000)
                    .find(|n| reference(*n).sha256 == capture.reference.sha256)
                    .expect("a test image");
                let position = capture.ordinal.map(crate::chat_start::ordinal);
                (n, position, capture.person)
            })
            .collect()
    }

    /// The request a run renders now for the session's transcript, under a model that takes
    /// images.
    fn render(&self) -> Result<String, String> {
        let opts: broca_protocol::request::CallOptions = serde_json::from_value(json!({
            "prompt": self.session.conversation.held_messages().unwrap(),
        }))
        .unwrap();
        rendered(&self.index, &opts)
    }

    /// The names of the saved index objects the session holds.
    pub(crate) fn index_objects(&self) -> Vec<String> {
        self.backend
            .object_names(&addr())
            .into_iter()
            .filter(|name| name.ends_with("/mi"))
            .collect()
    }

    /// Seals the open log, as the run's writer does.
    pub(crate) async fn seal(&mut self) {
        self.index.absorb(&mut self.session, &self.parts);
        self.session.seal(None, 1_000).await.unwrap();
        self.index.absorb(&mut self.session, &self.parts);
    }
}

/// The body `index` renders for `opts`, under a model that takes images.
fn rendered(
    index: &SessionIndex,
    opts: &broca_protocol::request::CallOptions,
) -> Result<String, String> {
    index
        .for_run()
        .render(&image_render_config(), opts, false, None)
        .map(|body| String::from_utf8(body).unwrap())
        .map_err(|error| {
            format!(
                "{}: {}",
                error.provider_code.unwrap_or_default(),
                error.message
            )
        })
}

fn shows(body: &str, n: u32) -> bool {
    body.contains(&STANDARD.encode(bytes(n)))
}

#[tokio::test]
async fn record_location_and_notes_start_with_the_first_capture() {
    #[track_caller]
    fn assert_text_only(index: &SessionIndex) {
        assert!(index.location.is_none());
        let slot = index.slot();
        assert!(slot.index.is_none());
        assert!(slot.location.is_none());
        assert!(slot.notes.is_none());
    }

    let mut store = Store::new().await;
    let unopened = SessionIndex::new(&store.session, Some(store.backend));
    assert_text_only(&unopened);
    assert_text_only(&store.index);
    store.run("first", said("text first"), None).await;
    assert_text_only(&store.index);
    store.seal().await;
    store.run("next", said("still text"), None).await;
    assert_text_only(&store.index);
    let through = store.session.next_seq() - 1;
    let at = SessionIndex::as_of(&store.session, || store.backend, through, &store.parts)
        .await
        .unwrap();
    assert_text_only(&at);
    let history = store.session.media_history(through).await.unwrap();
    let rebuilt = SessionIndex::from_history(
        &store.session,
        store.backend,
        history,
        through,
        &store.parts,
    );
    // A whole-history replay supplies its final scalars even when it never captured media.
    assert!(rebuilt
        .index()
        .unwrap()
        .session()
        .facts()
        .captures
        .is_empty());

    let reads = store.backend.log_reads();
    store
        .run("photo", photo("first attachment", 1), Some(1))
        .await;
    assert_eq!(
        store.backend.log_reads(),
        reads,
        "pinning the record location is not a read"
    );
    let pin = store
        .index
        .pin(&store.session)
        .expect("first capture is pinnable");
    assert!(pin.matches_position(&store.session, store.session.next_seq() - 1));
    assert!(shows(&store.render().unwrap(), 1));
    assert!(super::locked(store.index.slot().notes.as_ref().unwrap())
        .walked_through()
        .is_none());
}

/// A run's write is applied to the index before the run hears it went through, from what the
/// write handed over: no record is read back, so a write costs the same however long the log.
#[tokio::test]
async fn a_runs_writes_reach_the_index_before_it_hears_and_read_no_log() {
    crate::chat_start::at_each_start(
        a_runs_writes_reach_the_index_before_it_hears_and_read_no_log_at,
    )
    .await;
}

async fn a_runs_writes_reach_the_index_before_it_hears_and_read_no_log_at() {
    let mut store = Store::new().await;
    for n in 0..20 {
        store
            .run(&format!("r{n}"), said("no image yet"), None)
            .await;
    }
    assert!(store.index.index().is_none(), "no capture, no index");
    let reads = store.backend.log_reads();
    store.run("photo", photo("look", 1), Some(1)).await;
    assert_eq!(store.backend.log_reads(), reads, "a write read the log");
    assert_eq!(store.captured(), vec![(1, Some(40), true)]);
    let body = store.render().unwrap();
    assert!(shows(&body, 1), "{body}");
}

#[tokio::test]
async fn a_held_batch_stores_both_an_input_photo_and_a_terminal_watermark() {
    use broca_session_loop::durable::{Durable, SetupParts};
    use broca_session_loop::parts::SharedParts;
    use broca_session_loop::shared::ActorWriter;
    use broca_session_store::fold::{conversation::Conversation, operations::Operations};
    use broca_session_store::keys::Cipher;
    use broca_session_store::record::{CallOutcome, OutcomeDisplayFact, ToolOutcome};

    for cipher in Cipher::ALL {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let key = deployment().creating(cipher);
        let session = crate::chat_start::create(backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut store = Store::over(backend, session).await;
        let mut held = broca_session_loop::media::HeldInputMedia::default();
        held.hold(&reference(1), Arc::new(bytes(1)));
        let mut photo_input = input("r", Placement::RunInput, None, photo("look", 1));
        let Record::Input(input) = &mut photo_input else {
            unreachable!()
        };
        input.written_at_ms = Some(50);
        let mut batch = vec![
            start("r", vec![store.config.clone()]),
            photo_input,
            facts(1, store.session.message_id(2)),
            Record::ToolOutcome(ToolOutcome {
                run_id: "r".into(),
                batch_id: String::new(),
                tool_call_id: broca_protocol::ToolCallId("synthetic".into()),
                outcome: CallOutcome::Interrupted,
                result_digest: broca_session_store::codec::Digest([0; 32]),
                is_error: false,
                reason: None,
                finished_at_ms: Some(50),
                detail: None,
                hooks: None,
                call_key: None,
                yielded_by: None,
                unsent_intent_key: None,
                display_fact: Some(OutcomeDisplayFact {
                    finished_at_ms: Some(50),
                    outcome: Some("interrupted".into()),
                    output_bytes: Some(0),
                    unanswered: None,
                }),
                activity_watermark_ms: None,
            }),
        ];
        let (mut writer, mut link) = ActorWriter::new(&store.session, None);
        let mut build = |_: &Conversation, _: &Operations, _: u64| std::mem::take(&mut batch);
        let mut appends = store.appends();
        let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
        let mut durable = Durable {
            writer: &mut appends,
            parts: &mut parts,
            store: None::<&SetupParts<&MemoryBackend>>,
            media: Some(&mut held),
        };
        let (returned, ()) = tokio::join!(writer.append_with(&mut build, true), async {
            let request = link.next().await.unwrap();
            link.serve(&mut durable, request).await;
        });
        let returned = returned.unwrap();
        let Some(Record::ToolOutcome(outcome)) = returned.last() else {
            panic!("the run receives the outcome it appended");
        };
        assert_eq!(outcome.activity_watermark_ms, Some(50), "{cipher:?}");
        assert_eq!(writer.operations().activity_watermark_ms, Some(50));
        assert!(held.is_empty(), "the append consumed the held photo");

        let view = Session::view(backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(view.operations.activity_watermark_ms, Some(50));
        let records = view.open_log_records().await.unwrap();
        assert!(records
            .iter()
            .any(|(_, record)| record == returned.last().unwrap()));
        let body = store.render().unwrap();
        assert!(shows(&body, 1), "{cipher:?}: {body}");
    }
}

/// A session that never captured an image keeps no index after 1,000 steps: none in memory,
/// none saved by a seal, and the store's fold keeps its scalars only.
#[tokio::test]
async fn a_session_without_images_holds_no_index_after_a_thousand_steps() {
    let mut store = Store::new().await;
    let mid = store.session.message_id(2);
    store
        .append(
            vec![
                start("r1", vec![store.config.clone()]),
                input("r1", Placement::RunInput, None, said("go")),
                facts(1, mid),
            ],
            true,
        )
        .await;
    for step in 1..=1_000 {
        store.step("r1", step).await;
    }
    assert!(store.index.index().is_none());
    assert_eq!(store.index.stored(), None, "0 index bytes");
    assert!(!store.session.media_fold().has_captured());
    store.seal().await;
    assert_eq!(store.index_objects(), Vec::<String>::new());
    assert!(store.index.broken().is_none(), "{:?}", store.index.broken());
}

/// A session with 500 images saves an index under 500 KB, with where each image's bytes are.
#[tokio::test]
async fn five_hundred_images_save_an_index_under_500_kb() {
    let mut store = Store::new().await;
    for n in 0..500 {
        store.run(&format!("r{n}"), photo("look", n), Some(n)).await;
    }
    store.seal().await;
    let names = store.index_objects();
    assert_eq!(names.len(), 1, "{names:?}");
    let saved = store
        .backend
        .get_object(&addr(), &names[0])
        .await
        .unwrap()
        .unwrap();
    assert!(saved.len() < 500 * 1024, "{} bytes", saved.len());
    let stored = store.index.stored().unwrap();
    assert_eq!(stored.captures.len(), 500);
    assert_eq!(stored.objects.len(), 500);
}

/// An open of a sealed session starts from its saved index and applies only what the open log's
/// records after it handed over: the index reads no record, and holds what it held at the close.
#[tokio::test]
async fn an_open_of_a_sealed_session_reads_no_record_twice() {
    crate::chat_start::at_each_start(an_open_of_a_sealed_session_reads_no_record_twice_at).await;
}

async fn an_open_of_a_sealed_session_reads_no_record_twice_at() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    store.seal().await;
    store.run("r2", photo("and this", 2), Some(2)).await;
    let held = store.captured();
    let body = store.render().unwrap();
    let backend = store.backend;
    store.session.close().await.unwrap();

    let mut session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let reads = backend.log_reads();
    let mut index = SessionIndex::new(&session, Some(backend));
    index.open(&mut session, &store.parts).await;
    assert_eq!(backend.log_reads(), reads, "the open read records again");
    assert!(index.ready(), "the saved index carried the session");
    let reopened = Store {
        backend,
        session,
        index,
        parts: store.parts,
        config: store.config,
        tool_media: Default::default(),
    };
    assert_eq!(reopened.captured(), held);
    assert_eq!(reopened.render().unwrap(), body);
}

/// The state of `index`, as a session saves it, and where the bytes of its images are.
fn held(index: &SessionIndex) -> String {
    let Some(engine) = index.index() else {
        return "no index".into();
    };
    let state = super::to_stored(&engine, &[]);
    let objects = super::locked(&index.objects);
    let placed: Vec<_> = state
        .captures
        .iter()
        .map(|capture| {
            objects
                .get(&super::Digest::of(&capture.reference.sha256))
                .cloned()
        })
        .collect();
    format!("{:?} {state:?} {placed:?}", index.broken())
}

/// The index as of an earlier record, made from the index its log started from, is the one the
/// session held then, and the one all records through it give: over chats with images, steers,
/// cuts, seals that saved no index and undos. Both render the same requests.
///
/// Before the session captured an image, it holds no index, and all records give one that holds
/// nothing. A request then can still name an image a compaction view inserted.
///
/// Once a run with a steer is undone, only the requests are compared. The record that accepted the
/// steer stays in the ledger and the one that placed it goes, so an index built from all records
/// holds the steer's image with no place, which the session's own index dropped at the undo.
#[tokio::test]
async fn an_index_as_of_a_record_is_the_one_held_then() {
    use broca_session_store::session::Carry;
    let (mut sealed, mut from_saved, mut whole, mut undone) = (0, 0, 0, 0);
    let (mut steers_undone, mut compared, mut before_images) = (0, 0, 0);
    // The request carries the bytes of the first image, as of one a view inserted. The other
    // renders as a marker.
    let mut uncaptured: broca_protocol::request::CallOptions = serde_json::from_value(json!({
        "prompt": [photo("inserted", 98), photo("without bytes", 99)],
    }))
    .unwrap();
    Arc::make_mut(&mut uncaptured.view_media).insert(reference(98).sha256, bytes(98).into());
    for seed in 0..30u64 {
        let mut state = seed;
        let mut pick = move |bound: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % bound
        };
        let mut store = Store::new().await;
        // What the index held after each write, by the last record written.
        let mut then: Vec<(u64, String)> = Vec::new();
        // The ordinal and id of each run's input, and whether the run took a steer.
        let mut inputs: Vec<(u64, String, bool)> = Vec::new();
        let mut steer_undone = false;
        // The first record to compare at.
        let mut first = None;
        for at in 0..14u32 {
            let run = format!("r{at}");
            match pick(10) {
                0..=3 => {
                    let ordinal = store.session.conversation.placed + 1;
                    let mid = store.run(&run, photo("look", at), Some(at)).await;
                    inputs.push((ordinal, mid, false));
                }
                4 => {
                    let ordinal = store.session.conversation.placed + 1;
                    let mid = store.run(&run, said("no image"), None).await;
                    inputs.push((ordinal, mid, false));
                }
                5 => {
                    let ordinal = store.session.conversation.placed + 1;
                    let mid = store.session.message_id(2);
                    inputs.push((ordinal, mid.clone(), true));
                    let started = vec![
                        start(&run, vec![store.config.clone()]),
                        input(&run, Placement::RunInput, None, said("go on")),
                        facts(ordinal, mid),
                    ];
                    store.append(started, true).await;
                    store.append(vec![step_start(&run, 1)], true).await;
                    let steered = store.session.next_seq();
                    let message = photo("and this", at);
                    store.append(vec![steer(vec![message.clone()])], true).await;
                    store.append(vec![attempt(&run, 1)], true).await;
                    let answered = vec![
                        assistant(&run, 1),
                        step_end(&run, 1, 0),
                        facts(ordinal + 1, store.session.message_id(2)),
                    ];
                    store.append(answered, true).await;
                    let placed = vec![
                        input(&run, Placement::Steer, Some(steered), message),
                        facts(ordinal + 2, store.session.message_id(1)),
                    ];
                    store.append(placed, true).await;
                    store.step(&run, 2).await;
                    store.append(vec![end(&run)], true).await;
                }
                6 => store.seal().await,
                7 | 8 => {
                    // A cut at one of the window's later runs.
                    let window = store.session.conversation.window_start();
                    let within: Vec<u64> = inputs
                        .iter()
                        .map(|(ordinal, ..)| *ordinal)
                        .filter(|ordinal| *ordinal > window)
                        .collect();
                    let Some(cut) = within.get(pick(within.len().max(1))) else {
                        continue;
                    };
                    if pick(4) == 0 {
                        // As a change by a build that has no index to save.
                        store.session.set_media_index_source(Box::new(|| None));
                    }
                    let carry = Carry::default();
                    let cut = store.session.seal_at_entry(*cut, &carry, 1_000).await;
                    assert!(cut.unwrap().is_some());
                    store.index.absorb(&mut store.session, &store.parts);
                    sealed += 1;
                }
                _ => {
                    let window = store.session.conversation.window_start();
                    let Some((ordinal, mid, steered)) = inputs
                        .last()
                        .filter(|(ordinal, ..)| *ordinal >= window && *ordinal > 1)
                        .cloned()
                    else {
                        continue;
                    };
                    let mut again = start(&run, vec![store.config.clone()]);
                    if let Record::RunStart(start) = &mut again {
                        start.send_id = Some(run.clone());
                    }
                    let resend = vec![
                        again,
                        input(&run, Placement::RunInput, None, said("instead")),
                        facts(ordinal, "resent".into()),
                    ];
                    store
                        .session
                        .revert(&mid, resend, None, 2_000)
                        .await
                        .unwrap();
                    store.index.absorb(&mut store.session, &store.parts);
                    store.append(vec![end(&run)], true).await;
                    inputs.pop();
                    undone += 1;
                    steer_undone |= steered;
                    steers_undone += usize::from(steered);
                    // An undo drops the records of what it took away.
                    then.clear();
                    first = None;
                }
            }
            let last = store.session.next_seq() - 1;
            first.get_or_insert(last);
            if !steer_undone {
                then.push((last, held(&store.index)));
            }
        }
        let backend = store.backend;
        let records = store.session.stored_records(backend);
        let transcript: broca_protocol::request::CallOptions = serde_json::from_value(json!({
            "prompt": store.session.conversation.held_messages().unwrap(),
        }))
        .unwrap();
        for through in first.unwrap()..store.session.next_seq() {
            let as_of = SessionIndex::as_of(&store.session, || backend, through, &store.parts)
                .await
                .unwrap();
            let history = records.media_history(through).await.unwrap();
            let all =
                SessionIndex::from_history(&store.session, backend, history, through, &store.parts);
            assert_eq!(
                rendered(&as_of, &transcript),
                rendered(&all, &transcript),
                "seed {seed} through {through}"
            );
            let holds_nothing = |index: Arc<crate::store_media::MediaIndex>| {
                index.session().facts().captures.is_empty()
            };
            if as_of.index().is_none() && all.index().is_some_and(holds_nothing) {
                let body = rendered(&as_of, &uncaptured).unwrap();
                assert!(shows(&body, 98) && !shows(&body, 99), "{body}");
                assert_eq!(rendered(&all, &uncaptured), Ok(body));
                before_images += 1;
            } else if !steer_undone {
                assert_eq!(held(&as_of), held(&all), "seed {seed} through {through}");
            }
            if let Some((_, then)) = then.iter().find(|(at, _)| *at == through) {
                assert_eq!(held(&as_of), *then, "seed {seed} through {through}");
                compared += 1;
            }
            match records.media_at(through).await.unwrap().saved {
                broca_session_store::session::SavedIndex::Saved(_) => from_saved += 1,
                broca_session_store::session::SavedIndex::NoCapture => {}
                _ => whole += 1,
            }
        }
    }
    assert!(
        steers_undone > 0 && compared > 100 && before_images > 0,
        "{steers_undone} undone steers, {compared} compared with the session's own index, \
         {before_images} before the first image"
    );
    assert!(
        sealed > 20 && undone > 20 && from_saved > 100 && whole > 100,
        "{sealed} cuts, {undone} undos, {from_saved} from a saved index, {whole} from all records"
    );
}

/// An undo removes the images of the messages from the one it returns to, and a request after it
/// renders the images before that message only.
#[tokio::test]
async fn an_undo_removes_the_images_from_the_message_it_returns_to() {
    crate::chat_start::at_each_start(an_undo_removes_the_images_from_the_message_it_returns_to_at)
        .await;
}

async fn an_undo_removes_the_images_from_the_message_it_returns_to_at() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    let second = store.run("r2", photo("and this", 2), Some(2)).await;
    assert_eq!(
        store.captured(),
        vec![(1, Some(0), true), (2, Some(2), true)]
    );
    store
        .session
        .revert(
            &second,
            vec![
                resend("r3", vec![store.config.clone()]),
                input("r3", Placement::RunInput, None, said("instead")),
                facts(3, "resent".into()),
            ],
            None,
            2_000,
        )
        .await
        .unwrap();
    store.index.absorb(&mut store.session, &store.parts);
    assert_eq!(store.captured(), vec![(1, Some(0), true)]);
    let body = store.render().unwrap();
    assert!(shows(&body, 1), "{body}");
    assert!(!shows(&body, 2), "the undone image is still sent: {body}");
}

/// A recovery cut removes what it may have lost: here an accepted steer's image, whose placing
/// boundary was lost. The index the session builds again after the cut doesn't hold it, and the
/// next request renders the images the session kept.
#[tokio::test]
async fn a_recovery_cut_removes_the_images_it_may_have_lost() {
    crate::chat_start::at_each_start(a_recovery_cut_removes_the_images_it_may_have_lost_at).await;
}

async fn a_recovery_cut_removes_the_images_it_may_have_lost_at() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    let mid = store.session.message_id(2);
    store
        .append(
            vec![
                start("r2", vec![store.config.clone()]),
                input("r2", Placement::RunInput, None, said("go on")),
                facts(3, mid),
            ],
            true,
        )
        .await;
    store.append(vec![step_start("r2", 1)], true).await;
    let steered = store.session.next_seq();
    store
        .append(vec![steer(vec![photo("and this", 2)])], true)
        .await;
    store.append(vec![attempt("r2", 1)], true).await;
    let ordinal = store.session.conversation.placed + 1;
    let mid = store.session.message_id(2);
    store
        .append(
            vec![
                assistant("r2", 1),
                step_end("r2", 1, 0),
                facts(ordinal, mid),
            ],
            true,
        )
        .await;
    assert!(
        store.captured().contains(&(2, None, true)),
        "{:?}",
        store.captured()
    );
    // The boundary that places the steer, not yet acknowledged, is damaged.
    let from = store.session.open_log().1;
    let mid = store.session.message_id(1);
    store
        .append(
            vec![
                input("r2", Placement::Steer, Some(steered), photo("and this", 2)),
                facts(ordinal + 1, mid),
                step_start("r2", 2),
            ],
            false,
        )
        .await;
    let backend = store.backend;
    drop(store.session);
    damage(backend, from + 60).await;
    let recovered = Session::recover(backend, addr(), &triple(), &deployment(), 3_000)
        .await
        .unwrap();
    assert!(matches!(
        recovered,
        broca_session_store::session::Recovery::Recovered(_)
    ));

    let session = Session::load(backend, addr(), &triple(), &deployment())
        .await
        .unwrap();
    let mut store = Store::over(backend, session).await;
    // The recovery saved no index: the session's index is built once from its records.
    let through = store.index.start_build().expect("a build is due");
    let history = store
        .session
        .stored_records(backend)
        .media_history(through)
        .await
        .map_err(|error| format!("{error:?}"));
    let last = store.session.next_seq() - 1;
    store.index.built(history, last, &store.parts);
    store.index.absorb(&mut store.session, &store.parts);
    assert!(store.index.broken().is_none(), "{:?}", store.index.broken());
    assert_eq!(store.captured(), vec![(1, Some(0), true)]);
    let body = store.render().unwrap();
    assert!(shows(&body, 1), "{body}");
    assert!(!shows(&body, 2), "{body}");
}

/// Flips a byte of the open log at `at`, as storage damage would.
pub(crate) async fn damage(backend: &'static MemoryBackend, at: u64) {
    let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (head, _) = broca_session_store::head::open(&stored, &deployment()).unwrap();
    let log = head.open_log.unwrap().change;
    let end = backend.log_end(&addr(), &log).await.unwrap();
    let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
    bytes[at as usize] ^= 0x40;
    backend.set_log(&addr(), &log, bytes);
}

/// A record the index can't take breaks it for the actor's life: a request holding an image is
/// refused, naming why, and one without renders as it always does.
#[tokio::test]
async fn a_record_the_index_cant_take_breaks_it_and_refuses_media_by_name() {
    let mut store = Store::new().await;
    store.run("r1", photo("look", 1), Some(1)).await;
    store
        .append(
            vec![Record::Event(broca_session_store::record::Event {
                name: "compaction_view_applied".into(),
                run_id: None,
                body: Some(json!({})),
            })],
            true,
        )
        .await;
    let reason = store.index.broken().expect("the index broke");
    assert!(reason.contains("first compaction protocol"), "{reason}");
    let refused = store.render().unwrap_err();
    assert!(refused.starts_with("store_media_unavailable"), "{refused}");
}

/// The start of the run an undo sends again, which names the send it repeats.
pub(crate) fn resend(run: &str, setup: Vec<PartRef>) -> Record {
    let mut start = start(run, setup);
    if let Record::RunStart(start) = &mut start {
        start.send_id = Some("resend".into());
    }
    start
}

fn model() -> ModelHandle {
    ModelHandle::new("anthropic", "claude")
}

pub(crate) fn steer(messages: Vec<Message>) -> Record {
    Record::Steer(Steer {
        input: messages,
        written_at_ms: None,
        tags_v1: None,
        receipt: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

pub(crate) fn start(run: &str, setup: Vec<PartRef>) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: model(),
        setup,
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
    }))
}

pub(crate) fn end(run: &str) -> Record {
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

pub(crate) fn input(
    run: &str,
    placement: Placement,
    receipt: Option<u64>,
    message: Message,
) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement,
        message: Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: receipt,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

pub(crate) fn facts(ordinal: u64, mid: String) -> Record {
    Record::EntryFacts(Arc::new(EntryFacts {
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        ordinal,
        written_at_ms: Some(ordinal),
        tag_base: 0,
        notice: None,
        usage: None,
        generated_under: None,
        native: false,
        render_tags: false,
        clean_reply: false,
        mid,
        run_id: None,
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
        turn_end_word: None,
        notices: Vec::new(),
        runner_tag_base: None,
        legacy_view_seq: None,
    }))
}

pub(crate) fn step_start(run: &str, step: u64) -> Record {
    Record::StepStart(StepStart {
        run_id: run.into(),
        answer_check: None,
        step_id: step,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

pub(crate) fn attempt(run: &str, step: u64) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: run.into(),
        step_id: step,
        attempt: 1,
        attempt_id: None,
        outcome: "complete".into(),
        http_status: Some(200),
        request_body_len: 0,
        request_body_sha256: Digest([0; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([0; 32]),
        ts_ms: 1,
        sent_at_ms: None,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    }))
}

pub(crate) fn assistant(run: &str, step: u64) -> Record {
    let content = vec![ContentBlock::Text {
        text: "seen".into(),
    }];
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: step,
        provider_message_id: MessageId(format!("answer{step}")),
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

pub(crate) fn step_end(run: &str, step: u64, calls: u32) -> Record {
    Record::StepEnd(StepEnd {
        run_id: run.into(),
        step_id: step,
        usage: None,
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: calls,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        estimated: Vec::new(),
        stopped: None,
        by_model: Vec::new(),
    })
}

/// A digest keys the objects map in a quarter of its text and gives that text back: a
/// lowercase hex SHA-256 as its bytes, any other text as it is. Keys order as their texts do,
/// which is the order the saved index lists its objects in.
#[test]
fn a_digest_key_gives_its_text_back_and_orders_as_its_text() {
    let texts: Vec<String> = vec![
        "00".repeat(32),
        "ff".repeat(32),
        "0a".repeat(32),
        "AB".repeat(32),
        "g".repeat(64),
        "short".into(),
    ];
    for text in &texts {
        assert_eq!(super::Digest::of(text).text(), *text);
    }
    assert!(matches!(
        super::Digest::of(&"0a".repeat(32)),
        super::Digest::Sha256(_)
    ));
    assert!(matches!(
        super::Digest::of(&"AB".repeat(32)),
        super::Digest::Text(_)
    ));
    let mut keys: Vec<_> = texts.iter().map(|text| super::Digest::of(text)).collect();
    keys.sort();
    let mut sorted = texts.clone();
    sorted.sort();
    assert_eq!(
        keys.iter().map(super::Digest::text).collect::<Vec<_>>(),
        sorted
    );
}
