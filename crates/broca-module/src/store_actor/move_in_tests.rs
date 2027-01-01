//! Taking a chat in, from its package to the session that goes on.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_neutral::package::to_package;
use broca_neutral::{Fetch, NeutralMessage, SignatureForm, Signatures};
use broca_protocol::content::{ContentBlock, Message, ToolOutput};
use broca_protocol::ModelHandle;
use broca_session_loop::parts::{MemoryParts, Parts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::head::{EarlierPart, SessionTriple};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{PartError, Session};
use broca_wire::head_import::SealMoveList;
use cortexkit_role_compaction::read::Cursor;
use cortexkit_role_llm_runner::harness_move::{
    self as package, Attachment, Encoder, Entry, Header, MediaTotals, Part, ResultPart,
};
use cortexkit_role_llm_runner::sealed::{
    ImportPackage, ImportReply, ImportRequest, PartRef, SealedPart, SealedParts, SealedThrough,
};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

use super::StoreActor;
use crate::chat_border::Served;
use crate::executor::{ModelFactsError, RunExecutor};
use crate::move_in::parts::OpenPart;
use crate::move_in::{
    MoveInCommand, PackageSource, Page, PageError, PageRead, PartStores, Project,
};
use crate::store_export::{neutral_messages, tests::signed_by};
use crate::store_exposure::{clean_entry, clean_imports, served_message};
use crate::store_import::{ImportRefusal, MoveSetup, StoreCommand, StoreOutcome};
use crate::store_import_stage::MemoryImportStaging;

mod changed_by;
mod costs;
mod gone_media;
mod list;
mod mixed_results;
mod pages;
mod refusals;
mod reply_cleaning;
mod reply_model;
pub(crate) mod samples;
mod sends;

const ADDR: &str = "0f1e2d3c4b5a6978";
const PROVIDER: &str = "magic-context";
const RUNNER: &str = "example-runner";

pub(crate) fn hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The Setup of a chat that goes on with the model of `request`.
pub(super) fn setup_for(request: &SealMoveList) -> MoveSetup {
    use broca_core::compaction_v2::{conditions, protocol::setup::ModelRef};
    let model = ModelRef::new(&request.model.provider, &request.model.model);
    let facts = conditions::conditions(model, 200_000, 0, false);
    MoveSetup {
        runner: "broca".into(),
        context_window: facts.context_window,
        output_reserve: facts.output_reserve,
        rules: facts.rules,
    }
}

/// Runs no model. It knows every model, and sends its signatures back in one form.
struct Knows(Option<SignatureForm>);

#[async_trait]
impl RunExecutor for Knows {
    async fn move_setup(&self, request: &SealMoveList) -> Result<MoveSetup, ModelFactsError> {
        Ok(setup_for(request))
    }

    async fn signature_form(
        &self,
        _model: &ModelHandle,
    ) -> Result<Option<SignatureForm>, ModelFactsError> {
        Ok(self.0)
    }
}

/// Knows no model, or can't tell yet whether it does.
struct Unanswered(ModelFactsError);

#[async_trait]
impl RunExecutor for Unanswered {
    async fn move_setup(&self, _: &SealMoveList) -> Result<MoveSetup, ModelFactsError> {
        Err(self.0.clone())
    }

    async fn signature_form(
        &self,
        _: &ModelHandle,
    ) -> Result<Option<SignatureForm>, ModelFactsError> {
        Err(self.0.clone())
    }
}

/// What goes wrong with the pages of a package.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The next page can't be read now.
    Once,
    /// The page at an offset has another byte than its digest says, so often.
    Changed { at: u64, times: usize },
    /// A page says that nothing follows.
    Short,
    /// A media page is refused with `invalid_params` rather than a missing-media refusal.
    NoMedia,
    /// The source looked for each medium and has it no more.
    MediaGone,
}

/// A package held in memory, served in small pages.
pub(crate) struct Packed {
    header: Value,
    bytes: Vec<u8>,
    media: BTreeMap<String, Vec<u8>>,
    fault: Mutex<Option<Fault>>,
    /// Each page read: of which medium, and from where.
    reads: Mutex<Vec<(Option<String>, u64)>>,
}

/// Short, so that every package has several pages.
const PAGE: usize = 1_000;

#[async_trait]
impl PackageSource for Packed {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        let named = read.media_ref.map(str::to_owned);
        self.reads.lock().unwrap().push((named, read.offset));
        assert_eq!(read.package_id, self.header["package_id"]);
        let mut fault = self.fault.lock().unwrap();
        let bytes = match read.media_ref {
            Some(_) if *fault == Some(Fault::NoMedia) => {
                return Err(PageError::Refused {
                    code: "invalid_params".into(),
                    message: "no such medium".into(),
                })
            }
            Some(_) if *fault == Some(Fault::MediaGone) => {
                return Err(PageError::Refused {
                    code: cortexkit_role_llm_runner::errors::HARNESS_MOVE_MEDIA_GONE.into(),
                    message: "gone".into(),
                })
            }
            Some(named) => &self.media[named],
            None => &self.bytes,
        };
        let from = read.offset as usize;
        let to = (from + PAGE.min(read.limit as usize)).min(bytes.len());
        let mut page = Page {
            bytes: bytes[from..to].to_vec(),
            sha256: hex(&bytes[from..to]),
            next_offset: (to < bytes.len()).then_some(to as u64),
        };
        match *fault {
            Some(Fault::Once) => {
                *fault = None;
                return Err(PageError::Unavailable("asleep".into()));
            }
            Some(Fault::Changed { at, times }) if at == read.offset && times > 0 => {
                page.bytes[0] ^= 1;
                *fault = Some(Fault::Changed {
                    at,
                    times: times - 1,
                });
            }
            Some(Fault::Short) => page.next_offset = None,
            _ => {}
        }
        Ok(page)
    }
}

impl Packed {
    /// The package of `entries`, which end the chat, unless it has none in use. `media` holds the
    /// media by their digests, and `header` what the first line says besides.
    pub(crate) fn of(entries: &[Entry], media: &BTreeMap<String, Vec<u8>>, header: Value) -> Self {
        let mut named = BTreeMap::new();
        for part in entries.iter().flat_map(|entry| &entry.parts) {
            match part {
                Part::File(file) => {
                    named.insert(file.media_ref.clone(), &file.sha256);
                }
                Part::Tool(tool) => {
                    for file in tool.attachments.iter().flatten() {
                        if let Attachment::File(file) = file {
                            named.insert(file.media_ref.clone(), &file.sha256);
                        }
                    }
                    for file in tool.output_parts.iter().flatten() {
                        if let ResultPart::File(file) = file {
                            named.insert(file.media_ref.clone(), &file.sha256);
                        }
                    }
                }
                _ => {}
            }
        }
        let named = named.into_iter();
        let media: BTreeMap<_, _> = named
            .map(|(named, sha256)| (named, media[sha256].clone()))
            .collect();
        let sealed: Option<SealedParts> = header
            .get("sealed")
            .map(|sealed| serde_json::from_value(sealed.clone()).unwrap());
        let border = sealed.as_ref().and_then(|sealed| sealed.parts.last());
        let through = match entries.last() {
            Some(last) => package::Through::new(last.source_mid.clone(), last.source_entry),
            None => {
                let border = &border.unwrap().through;
                package::Through::new(border.mid.clone(), border.ordinal)
            }
        };
        let model = package::Model::new("provider".into(), "model".into());
        let source = package::Source::new(
            RUNNER.into(),
            "opencode2".into(),
            "source-chat".into(),
            model,
        );
        let totals = {
            let bytes = media.values().map(|bytes| bytes.len() as u64).sum();
            MediaTotals::new(media.len() as u64, bytes)
        };
        let count = entries.len() as u64;
        let mut contract = Header::new("package-1".into(), source, through, count, totals, 1);
        if let Some(sealed) = sealed {
            contract = contract.with_sealed(sealed);
        }
        let mut encoder = Encoder::new(Vec::new(), contract).unwrap();
        for entry in entries {
            encoder.write_entry(entry).unwrap();
        }
        let bytes = encoder.finish().unwrap();
        let end = bytes.iter().position(|byte| *byte == b'\n').unwrap();
        Self::with_header(&bytes[..end], &bytes[end..], media, header)
    }

    /// The package with the first line `line` and the entries `rest`, once `header` is added to it.
    fn with_header(
        line: &[u8],
        rest: &[u8],
        media: BTreeMap<String, Vec<u8>>,
        header: Value,
    ) -> Self {
        let mut whole: Value = serde_json::from_slice(line).unwrap();
        // The recorded packages are from before a package named its session.
        if header.get("sealed").is_some() {
            whole["source"]["session"] = json!("source-session");
        }
        for (name, value) in header.as_object().unwrap() {
            whole[name] = value.clone();
        }
        let mut bytes = serde_json::to_vec(&whole).unwrap();
        bytes.extend_from_slice(rest);
        Self {
            header: whole,
            bytes,
            media,
            fault: Mutex::new(None),
            reads: Mutex::new(Vec::new()),
        }
    }

    /// The package with other parts in its header, and the same entries.
    pub(crate) fn with_parts(&self, parts: &[SealedPart]) -> Self {
        let end = self.bytes.iter().position(|byte| *byte == b'\n').unwrap();
        let header = json!({"sealed": {"parts": parts}});
        Self::with_header(
            &self.bytes[..end],
            &self.bytes[end..],
            self.media.clone(),
            header,
        )
    }

    /// How often the page at `offset` was read.
    pub(crate) fn package_reads(&self, offset: u64) -> usize {
        let reads = self.reads.lock().unwrap();
        reads.iter().filter(|read| **read == (None, offset)).count()
    }

    pub(crate) fn request(&self) -> ImportRequest {
        self.request_for(&ModelHandle::new("provider", "model"))
    }

    fn request_for(&self, model: &ModelHandle) -> ImportRequest {
        let text = |name: &str| self.header[name].as_str().unwrap().to_owned();
        let runner = self.header["source"]["runner_module"].as_str().unwrap();
        let package = ImportPackage::new(
            runner.into(),
            text("package_id"),
            self.bytes.len() as u64,
            hex(&self.bytes),
        );
        let model = package::Model::new(model.provider_module_id.clone(), model.model_id.clone());
        let mut request = ImportRequest::new(
            package,
            "move-0123456".into(),
            "broca".into(),
            model,
            "key-1".into(),
        );
        request.session_name = Some(bind().session);
        request.sealed = self
            .header
            .get("sealed")
            .map(|sealed| serde_json::from_value(sealed.clone()).unwrap());
        request
    }
}

/// Parts that are only told of: every one opens, and holds the messages `mids`.
#[derive(Clone, Default)]
struct Told {
    mids: BTreeSet<String>,
    error: Option<PartError>,
    lookups: Arc<Mutex<Vec<String>>>,
}

struct ToldPart(Told, Cursor);

#[async_trait]
impl PartStores for Told {
    async fn open(&self, part: &EarlierPart) -> Result<Box<dyn OpenPart>, PartError> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let through = &part.part.through;
        let newest = Cursor::new(through.ordinal, &through.mid, "0".repeat(64));
        Ok(Box::new(ToldPart(self.clone(), newest)))
    }

    async fn name_parts(
        &self,
        _parts: &[EarlierPart],
        _naming: &SessionAddr,
    ) -> Result<Box<dyn Send + Sync>, String> {
        Ok(Box::new(()))
    }
}

#[async_trait]
impl OpenPart for ToldPart {
    async fn holds(&self, mid: &str) -> Result<bool, PartError> {
        self.0.lookups.lock().unwrap().push(mid.into());
        Ok(self.0.mids.contains(mid))
    }

    async fn newest(&self) -> Result<Cursor, PartError> {
        Ok(self.1.clone())
    }
}

/// Where the messages in use begin when older ones are sealed, and the highest number before them.
const BORDER: u64 = 900;
const BORDER_TAG: u64 = 40;

/// One part that holds the messages before the ones in use.
fn sealed() -> SealedParts {
    let through = SealedThrough::new(BORDER, "border", BORDER_TAG);
    let part = PartRef::new("broca", "p1.a.b", "c");
    SealedParts::new(vec![SealedPart::new(part, "1", 1, 0, through)])
}

/// `part`, of this module's store, as a move names it.
pub(crate) fn reference(part: &broca_session_store::session::PartRef) -> SealedPart {
    let through = &part.through;
    let through = SealedThrough::new(through.ordinal, &through.mid, through.tag_checkpoint);
    let named = PartRef::new("broca", &part.locator, &part.incarnation);
    SealedPart::new(named, &part.position, part.first, part.tag_before, through)
}

fn header(border: bool) -> Value {
    let mut header = json!({"tag_floor": 5_000});
    if border {
        header["sealed"] = json!(sealed());
    }
    header
}

pub(super) fn bind() -> broca_protocol::BindIdentity {
    broca_protocol::BindIdentity::new("/project", "broca", "new-chat")
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[9; 32])
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "new-chat".into(),
    }
}

type Actor = StoreActor<&'static MemoryBackend>;

/// The actor of an empty session.
async fn empty(form: Option<SignatureForm>) -> Actor {
    empty_with_deployment(form, deployment()).await
}

async fn empty_with_deployment(form: Option<SignatureForm>, deployment: DeploymentKey) -> Actor {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment,
        false,
    )
    .await
    .unwrap();
    StoreActor::new(
        bind(),
        session,
        Arc::new(Knows(form)),
        Box::new(SharedParts::new(Box::new(MemoryParts::default()))),
    )
    .with_import_staging(Arc::new(MemoryImportStaging::new(backend, deployment)))
}

/// A send that says `text`, on the model the packages go on with.
pub(crate) fn said(text: &str) -> broca_protocol::SubmissionRequest {
    let mut request = super::tests::request(text);
    request.model = ModelHandle::new("provider", "model");
    request
}

/// An executor whose model answers each of `texts` in one step, one after the other.
pub(crate) fn answers(texts: &[&str]) -> std::sync::Arc<dyn crate::executor::RunExecutor> {
    let steps = texts.iter().enumerate();
    let steps = steps.map(|(n, text)| super::tests::text_step(&format!("a{n}"), text));
    std::sync::Arc::new(super::tests::executor(steps.collect(), None))
}

/// What an adoption that opens a chat with the plan `identity` records of it, its parts put into
/// `parts`.
pub(crate) fn opening(
    parts: &mut SharedParts,
    identity: &str,
) -> (Vec<broca_session_store::record::PartRef>, Value) {
    let plan = super::tests::plan_manifest(identity, json!({"tool_items": []}));
    let mut setup = Vec::new();
    let rest = broca_session_loop::run::manifest_parts(&plan, parts, &mut setup);
    (setup, rest.unwrap().unwrap())
}

/// Lets an actor of `session` carry `command` out until `cut`, where its process dies.
pub(crate) async fn dies(
    key: broca_protocol::BindIdentity,
    session: Session<broca_session_store::backend::LocalBackend>,
    staging: crate::store_import_stage::FsImportStaging,
    command: MoveInCommand,
    cut: crate::store_import_stage::ImportCut,
) {
    let parts = Box::new(SharedParts::new(Box::new(MemoryParts::default())));
    let actor = StoreActor::new(key, session, Arc::new(Knows(None)), parts)
        .with_import_staging(Arc::new(staging))
        .with_import_cut(2, Some(cut.clone()));
    let (commands, receiver) = tokio::sync::mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let (reply, _answer) = tokio::sync::oneshot::channel();
    let command = StoreCommand::MoveIn(Box::new(command));
    let asked = commands.send(crate::actor::LineageCmd::Store { command, reply });
    assert!(asked.is_ok());
    cut.reached.notified().await;
    served.abort();
    assert!(served.await.is_err_and(|error| error.is_cancelled()));
}

fn command(packed: &Arc<Packed>, request: ImportRequest, parts: Told) -> MoveInCommand {
    MoveInCommand {
        request,
        principal: super::import_tests::core(),
        scope: Some(super::import_tests::scope()),
        project: Some(Project {
            id: "project-1".into(),
            root: "/work/project".into(),
        }),
        now_ms: 9_000,
        packages: Arc::clone(packed) as Arc<dyn PackageSource>,
        parts: Arc::new(parts),
    }
}

async fn asked(actor: &mut Actor, command: MoveInCommand) -> StoreOutcome {
    let command = StoreCommand::MoveIn(Box::new(command));
    let (outcome, retire) = Box::pin(actor.store_command(command)).await;
    assert!(!retire);
    outcome
}

/// Takes `packed` into a new session.
async fn taken_in(packed: Packed, form: Option<SignatureForm>) -> (Actor, ImportReply) {
    let packed = Arc::new(packed);
    let mut actor = empty(form).await;
    let command = command(&packed, packed.request(), Told::default());
    match asked(&mut actor, command).await {
        StoreOutcome::MovedIn(reply) => (actor, reply),
        other => panic!("not taken in: {other:?}"),
    }
}

fn refusal(outcome: StoreOutcome) -> ImportRefusal {
    match outcome {
        StoreOutcome::Refused(refusal) => refusal,
        other => panic!("not refused: {other:?}"),
    }
}

fn unread() -> Fetch {
    crate::store_export::tests::unread()
}

/// The bytes of the media that `exported` names, or `None` when the session doesn't have them all.
async fn media_of<B: SessionBackend>(
    session: &Session<B>,
    exported: &[NeutralMessage],
) -> Option<BTreeMap<String, Vec<u8>>> {
    let mut media = BTreeMap::new();
    for medium in exported.iter().flat_map(|message| &message.media) {
        let digest = medium.bytes.sha256();
        let named = session.named_media(&digest).await.ok()??;
        let bytes = session.named_media_bytes(&named).await.ok()?;
        media.insert(digest, bytes);
    }
    Some(media)
}

/// The messages as a request would send them: with the texts that went out with results.
fn prompt<B: SessionBackend>(session: &Session<B>) -> Vec<Message> {
    let conversation = &session.conversation;
    // A reply can repeat part numbers that its model was shown. A request replaces them with its
    // own, and an export, like every reader, gives the text without them.
    let imports = clean_imports(&session.operations);
    let messages = conversation.messages.iter().zip(&conversation.entries);
    let mut prompt: Vec<_> = messages
        .map(|(message, entry)| {
            let facts = entry.facts.as_ref();
            let clean = facts.and_then(|facts| clean_entry(facts, imports));
            served_message(message.held().unwrap(), clean).into_owned()
        })
        .collect();
    broca_session_loop::entries::render_rides(&mut prompt, conversation, false);
    for message in &mut prompt {
        for block in &mut message.content {
            // Every record of a denied call says that it failed. The tests' own tool doesn't.
            if let ContentBlock::ToolResult(result) = block {
                result.is_error |= matches!(result.output, ToolOutput::Denied { .. });
            }
        }
        // No request sends these, and the converter leaves them out.
        message.content.retain(|block| {
            !matches!(
                block,
                ContentBlock::ProviderItem { .. } | ContentBlock::ProviderFallback { .. }
            )
        });
    }
    prompt
}

/// Moves the messages that `exported` holds into new sessions, through packages, and out again:
/// once as the whole chat, and once after older messages that are sealed. Every check of the
/// import itself runs on the way, and what comes out the second time goes in and out unchanged.
pub(crate) async fn out_and_back<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    exported: &[NeutralMessage],
) {
    let Some(media) = media_of(session, exported).await else {
        return;
    };
    let (form, model) = match signed_by(session, exported).await {
        Signatures::Keep { model, form } => (Some(form), model),
        Signatures::Drop => (None, ModelHandle::new("provider", "model")),
    };
    let first = Served::of(session).first;
    if first == 1 {
        pages::stay_the_same(session, parts, &media, form, &model).await;
    }
    for border in [false, true] {
        let mut messages = exported.to_vec();
        // The chat may begin before or after the message that the border puts it behind.
        let shifted = |number: u64| match border {
            true => number - first + BORDER + 1,
            false => number,
        };
        if first != 1 && !border {
            continue;
        }
        for message in &mut messages {
            message.entry.ordinal = shifted(message.entry.ordinal);
            for place in &mut message.results {
                place.call = shifted(place.call);
            }
        }
        let entries = to_package(&messages).unwrap();
        let once = moved(&entries, &media, border, form, &model).await;
        if first == 1 && !border && crate::store_entries::on_contract(session) {
            same_request(session, &once, form).await;
        }
        let came_out = entries_of(&once.session).await;
        let twice = moved(&came_out, &media, border, form, &model).await;
        assert_eq!(entries_of(&twice.session).await, came_out);
        same_words(&entries, &came_out);
    }
}

async fn moved(
    entries: &[Entry],
    media: &BTreeMap<String, Vec<u8>>,
    border: bool,
    form: Option<SignatureForm>,
    model: &ModelHandle,
) -> Actor {
    let packed = Arc::new(Packed::of(entries, media, header(border)));
    let mut actor = empty(form).await;
    let command = command(&packed, packed.request_for(model), Told::default());
    let outcome = asked(&mut actor, command).await;
    let StoreOutcome::MovedIn(reply) = outcome else {
        panic!("not taken in: {outcome:?}");
    };
    assert_eq!(reply.list, None, "no provider reads a list");
    let contents: BTreeSet<_> = packed.media.values().collect();
    let names = contents.len();
    let reads = packed.reads.lock().unwrap();
    let begun = reads
        .iter()
        .filter(|(medium, at)| medium.is_some() && *at == 0);
    assert_eq!(begun.count(), names, "each medium is read once");
    actor
}

async fn entries_of<B: SessionBackend>(session: &Session<B>) -> Vec<Entry> {
    let newest = Served::of(session).newest;
    let messages = neutral_messages(session, &MemoryParts::default(), 0, newest, &unread()).await;
    to_package(&messages.unwrap()).unwrap()
}

/// A request of the new session sends what the same messages send where they were written.
async fn same_request<B: SessionBackend>(
    session: &Session<B>,
    moved: &Actor,
    form: Option<SignatureForm>,
) {
    use broca_provider::families::{anthropic_apikey_frozen_config, AnthropicMessages};
    use broca_provider::wire::WireFamily;
    if session
        .conversation
        .messages
        .iter()
        .any(|message| message.held().is_none())
        || session.conversation.window_start() != 1
        // A later call with the id of an earlier one in its message gets an id of its own.
        || session.conversation.messages.iter().any(|message| {
            let mut ids = BTreeSet::new();
            let message = message.held().unwrap();
            message.content.iter().any(|block| match block {
                ContentBlock::ToolCall(call) => !ids.insert(&call.tool_call_id.0),
                _ => false,
            })
        })
    {
        return;
    }
    let sent = |mut prompt: Vec<Message>| {
        broca_protocol::content::stamp_ordinals(&mut prompt);
        for message in &mut prompt {
            message.tags = Default::default();
            // The provider's own form decides about the signatures that weren't kept.
            if form != Some(SignatureForm::Anthropic) {
                message.content.retain(|block| {
                    !matches!(
                        block,
                        ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. }
                    )
                });
            }
        }
        let route = anthropic_apikey_frozen_config("claude-opus-5-5");
        let body = AnthropicMessages.render(&route, &broca_protocol::CallOptions::new(prompt));
        String::from_utf8(body).unwrap()
    };
    assert_eq!(sent(prompt(&moved.session)), sent(prompt(session)));
}

/// What a message says, without where its parts stand.
fn words(entry: &Entry) -> Value {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.retain(|name, _| {
                    ![
                        "id",
                        "part",
                        "part_keys",
                        "part_orders",
                        "result_entry",
                        "result_index",
                    ]
                    .contains(&name.as_str())
                });
                members.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut parts = json!(entry.parts);
    let parts = parts.as_array_mut().unwrap();
    // An opaque part, and reasoning that shows nothing and that no request can send back, aren't
    // taken in.
    parts.retain(|part| {
        let hidden = part["kind"] == "reasoning"
            && part.get("signature").is_none()
            && part
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty()
            && part.get("summary").is_none();
        part["kind"] != "opaque" && !hidden
    });
    let mut ids = BTreeSet::new();
    for (at, part) in parts.iter_mut().enumerate() {
        let part = part.as_object_mut().unwrap();
        // A signature says that its part is sealed, whether or not the source said it too.
        if part.contains_key("signature") {
            part.remove("seal");
        }
        // The later one of two calls with one id gets an id made of it.
        if let Some(id) = part.get("call_id").and_then(Value::as_str) {
            let first = id
                .strip_suffix(&format!("-{}", at + 1))
                .unwrap_or(id)
                .to_owned();
            let again = !ids.insert(first.clone());
            part.insert("call_id".into(), json!((first, again)));
        }
        if part["kind"] != "reasoning" {
            continue;
        }
        if part.get("text") == Some(&json!("")) {
            part.remove("text");
        }
    }
    let mut words = json!({"parts": parts, "at_ms": entry.at_ms});
    strip(&mut words);
    words
}

/// Every message of `before` that said something is in `after` under its id and says the same,
/// and nothing was added that does.
fn same_words(before: &[Entry], after: &[Entry]) {
    let by_id: BTreeMap<_, _> = before
        .iter()
        .map(|entry| (&entry.source_mid, entry))
        .collect();
    let mut seen = 0;
    for entry in after {
        match by_id.get(&entry.source_mid) {
            Some(source) => {
                seen += 1;
                assert_eq!(words(entry), words(source), "{}", entry.source_mid);
            }
            None => assert!(entry.parts.is_empty(), "{} was added", entry.source_mid),
        }
    }
    let empty = before.iter().filter(|entry| {
        entry.parts.is_empty() && !after.iter().any(|kept| kept.source_mid == entry.source_mid)
    });
    assert_eq!(seen + empty.count(), before.len());
}
