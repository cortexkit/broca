//! Parts of chats that a cut brings to a computer (`broca-sealed-part`): sessions that the chat
//! has left, which come for the messages they hold. The first of them may be the very session the
//! chat ran in here before it moved away.
use super::*;
use broca_module::move_files::parts::{locator_of, PART_DIFFERS};
use broca_module::serve::{ServeHandler, SessionReadRequest};
use broca_module_serve::agent_data::part;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_records::move_fence::left::{self, Left, LeftSession};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    codec::hex,
    head::{EarlierPart, SessionBeginning, SessionStart},
    idindex::IdKind,
    keys::DeploymentKey,
    placement::entry_facts,
    record::{EntryFacts, Input, Marker, PartKind, Placement, Record, RunEnd, RunStart},
    session::{NewInputMedia, Session},
    setup::SetupStore,
};

#[path = "parts/arrived.rs"]
mod arrived;
#[path = "parts/restored.rs"]
mod restored;
#[path = "parts/source.rs"]
mod source;
#[path = "parts/stream.rs"]
mod stream;
#[path = "parts/whole.rs"]
mod whole;
// Uses the chats that the helpers here write.
#[path = "release_moved.rs"]
mod release_moved;

/// The module that sent the chat's messages, and so owns its sessions.
const OWNER: &str = "prefrontal-core";
pub(super) const PHOTO: &[u8] = b"a picture nobody can open";

fn addr(session: &BindIdentity) -> SessionAddr {
    SessionAddr(broca_core::session_addr(session))
}

fn store(rig: &Rig) -> LocalBackend {
    LocalBackend::for_state_root(StorageClass::Durable.store_root(&rig.root), &rig.root)
}

/// Whether the rig's store holds a head of `session`.
fn holds(rig: &Rig, session: &BindIdentity) -> bool {
    let runtime = rig.registry.store_runtime().unwrap();
    runtime.holds(session).unwrap()
}

async fn open(rig: &Rig, session: &BindIdentity) -> Session<LocalBackend> {
    let runtime = rig.registry.store_runtime().unwrap();
    Session::load(
        store(rig),
        addr(session),
        &triple(session),
        runtime.deployment(),
    )
    .await
    .unwrap()
}

/// A chat's first session, as the module's own run loop wrote it: a question with its answer, and
/// a turn with a call of the tool `read`, whose result is "file contents" with a note on it.
async fn begin(rig: &Rig, session: &BindIdentity) {
    begin_as(
        rig,
        session,
        recorded(include_str!("fixtures/tool_turn.json")),
    )
    .await;
}

/// [`begin`], with the records of `seeded`.
async fn begin_as(rig: &Rig, session: &BindIdentity, mut seeded: Seed) {
    let backend = store(rig);
    let runtime = rig.registry.store_runtime().unwrap();
    let deployment = runtime.deployment();
    let key = deployment.setup_key_for(deployment.new_sessions()).unwrap();
    let setup = SetupStore::new(&backend, &key);
    // The scripted provider that made the recording froze no request form. A move compares the
    // chat's next request, so the runs get the form that the other fixtures' runs have.
    let form = {
        let other = seed_history(true);
        let named = other.records.iter().find_map(|record| match record {
            Record::RunStart(start) => {
                let mut parts = start.setup.iter();
                parts.find(|part| part.kind == PartKind::RenderConfig)
            }
            _ => None,
        });
        other.parts[&named.unwrap().digest].clone()
    };
    for record in &mut seeded.records {
        let named = match record {
            Record::RunStart(start) => &mut start.setup,
            Record::SetupStub(stub) => &mut stub.parts,
            _ => continue,
        };
        for part in named {
            let bytes = match part.kind {
                PartKind::RenderConfig => &form,
                _ => &seeded.parts[&part.digest],
            };
            *part = setup.put(part.kind, bytes).await.unwrap().0;
        }
    }
    let created = Session::create(
        store(rig),
        addr(session),
        triple(session),
        deployment,
        false,
    );
    let mut writer = created.await.unwrap();
    writer.append(&seeded.records, true).await.unwrap();
    writer.close().await.unwrap();
    broca_core::SessionRefIndex::record_session(rig.index.as_ref(), &addr(session).0, session)
        .unwrap();
}

/// The first run of the chat, which every later one is started like.
async fn first_start(session: &Session<LocalBackend>) -> RunStart {
    let found = session.find_id(IdKind::RunId, "r1").await.unwrap();
    let start = found.into_iter().find_map(|(_, record)| match record {
        Record::RunStart(start) => Some(*start),
        _ => None,
    });
    start.unwrap()
}

/// Adds the message `text` to `session`, with a picture when there is one, as a run that was
/// stopped before it answered. `start` is the run it is started like.
pub(super) async fn say(
    rig: &Rig,
    session: &BindIdentity,
    start: &RunStart,
    text: &str,
    photo: bool,
) {
    let mut writer = open(rig, session).await;
    let last = writer.conversation.placed;
    let tag_base = if last < writer.first_ordinal() {
        writer.tag_before()
    } else {
        let entries = writer.compaction_entries(last, 1).await.unwrap();
        let facts = entries[0].state.facts.clone().unwrap();
        facts.tag_base + entries[0].message.content.len() as u64
    };
    let mut start = start.clone();
    start.run_id = text.into();
    start.submission_id = None;
    start.send_id = None;
    start.request_identity_digest = None;
    let mut content = vec![ContentBlock::Text { text: text.into() }];
    let mut media = Vec::new();
    if photo {
        let picture = json!({
            "kind": "image", "mime": "image/png", "byte_size": PHOTO.len(),
            "width": 8, "height": 8, "sha256": broca_records::move_fence::digest(PHOTO),
        });
        content.push(ContentBlock::Media(
            serde_json::from_value(picture).unwrap(),
        ));
        media.push(NewInputMedia {
            record: 1,
            message: 0,
            block: 1,
            part: None,
            bytes: PHOTO.to_vec(),
        });
    }
    let input = Record::Input(Input {
        run_id: text.into(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(Role::User, content)),
        written_at_ms: Some(1),
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    });
    let mid = writer.message_id(2);
    let facts = EntryFacts {
        run_id: Some(text.into()),
        runner_tag_base: Some(tag_base),
        ..entry_facts(&input, last + 1, mid, Some(1), tag_base, true)
    };
    let end = Record::RunEnd(RunEnd {
        run_id: text.into(),
        reason: broca_protocol::RunFinishReason::Cancelled,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    });
    let records = [
        Record::RunStart(Box::new(start)),
        input,
        Record::EntryFacts(Arc::new(facts)),
        end,
    ];
    writer
        .append_input_media(&records, media, true)
        .await
        .unwrap();
    writer.close().await.unwrap();
}

/// Puts what the rig keeps of `session` into the root of `class` instead of the durable one.
fn keep_in(rig: &Rig, session: &BindIdentity, class: StorageClass) {
    let [durable, other] = [StorageClass::Durable, class].map(|class| class.store_root(&rig.root));
    copy_tree(&durable, &other);
    for file in rig.stored(session).into_keys() {
        if file.starts_with(&durable) {
            std::fs::remove_file(file).unwrap();
        }
    }
    let runtime = rig.registry.store_runtime().unwrap();
    assert_eq!(runtime.class_of(session).unwrap(), Some(class));
}

/// Seals what `session` holds before its last message, as the chat's compaction does, and leaves
/// the session. The part that the chat keeps of it.
async fn leave(rig: &Rig, session: &BindIdentity) -> EarlierPart {
    let mut writer = open(rig, session).await;
    let last = writer.conversation.placed;
    let entries = writer.compaction_entries(last, 1).await.unwrap();
    let facts = entries[0].state.facts.clone().unwrap();
    // The last message's own record is the one before its facts, whose seq is in its id.
    let (_, seq) = facts.mid.rsplit_once('.').unwrap();
    let cut = seq.parse::<u64>().unwrap() - 1;
    let marker = Record::Marker(Marker {
        view_version: 0,
        first_kept_mid: facts.mid.clone(),
        first_kept_ordinal: last,
        checkpoint: facts.tag_base,
        harness: Some(session.harness.clone()),
        session: Some(session.session.clone()),
    });
    writer.append(&[marker], true).await.unwrap();
    writer.seal(Some(cut), 1).await.unwrap();
    let part = writer.sealed_part().await.unwrap().unwrap();
    let mark = mark_of(session, &hex(&writer.head().incarnation.0));
    writer.close().await.unwrap();
    left::write_left(&rig.root, &addr(session).0, &mark).unwrap();
    assert_eq!(part.locator, locator_of(session));
    assert_eq!(part.through.ordinal, last - 1);
    EarlierPart {
        store: "broca".into(),
        part,
    }
}

fn mark_of(session: &BindIdentity, incarnation: &str) -> Left {
    Left::new(
        LeftSession {
            project_root: session.project_root.display().to_string(),
            harness: session.harness.clone(),
            session: session.session.clone(),
        },
        format!("the move that left {}", session.session),
        "leave",
        17,
        incarnation,
        true,
    )
}

/// Goes on with the chat of `parts` in `session`, which holds nothing yet.
async fn go_on(rig: &Rig, session: &BindIdentity, parts: &[EarlierPart]) {
    let through = &parts.last().unwrap().part.through;
    let beginning = SessionBeginning {
        start: SessionStart {
            first_ordinal: through.ordinal + 1,
            tag_before: through.tag_checkpoint,
        },
        earlier: parts.to_vec(),
    };
    broca_records::floor::raise_floor(
        &rig.root.join(broca_records::floor::FEATURE_FLOOR_FILENAME),
        &[broca_records::floor::SEALED_IMPORT_FEATURE],
    )
    .unwrap();
    let staging = LocalBackend::new(rig.root.join("empty"));
    let runtime = rig.registry.store_runtime().unwrap();
    let deployment = runtime.deployment();
    let empty = Session::create(staging, addr(session), triple(session), deployment, false);
    let empty = empty.await.unwrap();
    let staged = empty.stage_replacement(store(rig), 1, Some(beginning));
    staged.await.unwrap().close().await.unwrap();
}

/// Moves `session` from one computer to the other, with every step of a finished move.
async fn move_to(from: &Rig, to: &Rig, session: &BindIdentity) {
    let mut source = Wire::new(from, entorhinal(), true).await;
    let mut receiver = Wire::new(to, entorhinal(), true).await;
    let params = from.params(CUT, std::slice::from_ref(session));
    source.call("prepare", params.clone()).await.unwrap();
    source.call("export", params.clone()).await.unwrap();
    from.door.seal(CUT);
    receiver.call("import", params.clone()).await.unwrap();
    receiver.call("activate", params.clone()).await.unwrap();
    let mut release = params;
    release["holder"] = json!("the other computer");
    source.call("release", release).await.unwrap();
}

pub(super) fn part_ref(session: &BindIdentity) -> contract::refs::Ref {
    contract::refs::Ref::new("broca-sealed-part", locator_of(session))
}

pub(super) fn session_ref(session: &BindIdentity) -> contract::refs::Ref {
    let root = session.project_root.to_string_lossy();
    contract::session_reference(&session.harness, &root, &session.session)
}

/// A chat that switched its harness once and never left its computer. It runs in `now`, and its
/// older messages are in the part that `lived` holds.
pub(super) struct SwitchedOnce {
    pub(super) lived: BindIdentity,
    pub(super) now: BindIdentity,
    pub(super) part: EarlierPart,
    /// The run that every later one is started like.
    pub(super) start: RunStart,
}

pub(super) async fn switched_once(rig: &Rig) -> SwitchedOnce {
    let [lived, now] = ["lived", "now"].map(|name| rig.session(name));
    begin(rig, &lived).await;
    let start = first_start(&open(rig, &lived).await).await;
    say(rig, &lived, &start, "look at this", true).await;
    say(rig, &lived, &start, "third", false).await;
    let part = leave(rig, &lived).await;
    go_on(rig, &now, std::slice::from_ref(&part)).await;
    for text in ["third", "fourth"] {
        say(rig, &now, &start, text, false).await;
    }
    whole::known(rig, &now);
    SwitchedOnce {
        lived,
        now,
        part,
        start,
    }
}

/// A chat that began at home, moved away, and switched its harness there twice. It runs in
/// `now`, and its older messages are in the parts that `lived` and `between` hold.
struct Switched {
    home: Rig,
    away: Rig,
    door: Arc<FakeDoor>,
    lived: BindIdentity,
    between: BindIdentity,
    now: BindIdentity,
    parts: Vec<EarlierPart>,
}

async fn switched(tag: &str) -> Switched {
    switched_after(tag, recorded(include_str!("fixtures/tool_turn.json"))).await
}

/// [`switched`], where the chat began with the records of `seeded`.
async fn switched_after(tag: &str, seeded: Seed) -> Switched {
    let door = Arc::new(FakeDoor::default());
    let home = Rig::new(&format!("{tag}-home"), door.clone()).await;
    let away = Rig::new(&format!("{tag}-away"), door.clone()).await;
    let [lived, between, now] = ["lived", "between", "now"].map(|name| home.session(name));
    begin_as(&home, &lived, seeded).await;
    let start = first_start(&open(&home, &lived).await).await;
    say(&home, &lived, &start, "look at this", true).await;
    move_to(&home, &away, &lived).await;

    say(&away, &lived, &start, "third", false).await;
    let first = leave(&away, &lived).await;
    go_on(&away, &between, std::slice::from_ref(&first)).await;
    for text in ["third", "fourth", "fifth"] {
        say(&away, &between, &start, text, false).await;
    }
    let parts = vec![first, leave(&away, &between).await];
    go_on(&away, &now, &parts).await;
    for text in ["fifth", "sixth"] {
        say(&away, &now, &start, text, false).await;
    }
    Switched {
        home,
        away,
        door,
        lived,
        between,
        now,
        parts,
    }
}

impl Switched {
    /// The params of the cut that takes the whole chat home, whose streams the door then serves.
    async fn seal(&self) -> Value {
        for session in [&self.lived, &self.between, &self.now] {
            self.plant(session).await;
        }
        let refs = [
            session_ref(&self.now),
            part_ref(&self.lived),
            part_ref(&self.between),
        ];
        json!({"cutId": BACK, "refs": refs})
    }

    async fn plant(&self, session: &BindIdentity) {
        let runtime = self.away.registry.store_runtime().unwrap();
        let bytes = part::export(&runtime, session).await.unwrap();
        self.door.plant(BACK, &stream_of(self, session), bytes);
    }
}

/// The door's stream for `session` in the cut that takes the chat home.
fn stream_of(chat: &Switched, session: &BindIdentity) -> String {
    let named = if session == &chat.now {
        session_ref(session)
    } else {
        part_ref(session)
    };
    contract::stream_ref(&named.ref_kind, &named.r#ref)
}

/// Every message of the chat, read in small pages over all its parts.
async fn messages(rig: &Rig, session: &BindIdentity) -> Vec<Value> {
    let mut messages = Vec::new();
    let mut from = Some(1);
    while let Some(at) = from {
        let mut request = SessionReadRequest::new(session.clone(), Some(at), Some(2));
        request.include_display_facts = true;
        request.include_tools = true;
        let page = rig.registry.read(request).await.unwrap();
        from = page.next_from_ordinal;
        for message in &page.messages {
            messages.push(serde_json::to_value(message).unwrap());
        }
    }
    messages
}

async fn picture(rig: &Rig, session: &BindIdentity) -> Vec<u8> {
    use base64::Engine as _;
    let sha256 = broca_records::move_fence::digest(PHOTO);
    let request = json!({"sha256": sha256, "offset": 0, "length": PHOTO.len()});
    let read = rig.registry.media_read(session, request).await.unwrap();
    let data = read["data"].as_str().unwrap();
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap()
}

/// What the part number `tag` opens for the call of the chat's tool turn.
async fn numbered(rig: &Rig, session: &BindIdentity, tag: u64, call_key: &str) -> Value {
    let request = json!({"tag": tag, "call_key": call_key, "window": "history"});
    let request = serde_json::from_value(request).unwrap();
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    };
    let answer = rig.registry.tag_read(
        session,
        &request,
        Some(&owner),
        &broca_protocol::SendScope::Unstamped,
    );
    serde_json::to_value(answer.await.unwrap().unwrap()).unwrap()
}

/// The refusal of the import of `params`, and that it changed no session, mark or staged file.
async fn refused(chat: &Switched, params: &Value, code: &str) -> Value {
    let kept = || {
        let sessions = [&chat.lived, &chat.between, &chat.now].map(|key| chat.home.stored(key));
        let marks = left::left_addresses(&chat.home.root).unwrap();
        (sessions, marks)
    };
    let before = kept();
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    let refusal = assert_code(to.call("import", params.clone()).await, code);
    assert_eq!(kept(), before);
    assert!(!chat
        .home
        .root
        .join("session-store-moves/staging")
        .join(BACK)
        .join(addr(&chat.lived).0)
        .exists());
    refusal
}

fn assert_differs(refusal: &Value) {
    assert_eq!(refusal["detail"]["reason"], PART_DIFFERS, "{refusal}");
}

/// The whole chat reads at home as it did away, from the session it lived in before, the one it
/// ran in only there, and the one that goes on.
#[tokio::test]
async fn a_chat_comes_home_with_its_parts_one_of_them_the_session_it_lived_in() {
    let chat = switched("chat-with-parts").await;
    let before = messages(&chat.away, &chat.now).await;
    let ordinals: Vec<_> = before.iter().map(|m| m["ordinal"].as_u64()).collect();
    let newest = chat.parts[1].part.through.ordinal + 2;
    assert_eq!(ordinals, (1..=newest).map(Some).collect::<Vec<_>>());
    let params = chat.seal().await;
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    let refs = params["refs"].clone();
    assert_eq!(
        to.call("diverged", params.clone()).await.unwrap(),
        json!({"refs": [{"state": "at_cut"}, {"state": "at_cut"}, {"state": "at_cut"}]})
    );
    // The mover asks about what the computer held before it brings anything.
    let busy = to.call("busy", json!({"refs": [refs[1]]})).await.unwrap();
    assert_eq!(busy, json!({"refs": [{"state": "idle"}]}));

    let imported = to.call("import", params.clone()).await.unwrap();
    let streams = imported["items"].as_array().unwrap().iter();
    let streams: Vec<_> = streams.map(|item| item["sessionRef"].clone()).collect();
    let expected = [&chat.now, &chat.lived, &chat.between].map(|key| stream_of(&chat, key));
    assert_eq!(streams, expected);
    assert!(streams
        .iter()
        .all(|stream| contract::refs::is_session_ref(stream.as_str().unwrap())));
    assert!(matches!(
        chat.home.registry.check_move(&chat.lived, false),
        Err(OpenError::SessionMoved { .. })
    ));
    assert!(left::left_addresses(&chat.home.root).unwrap().is_empty());

    let reply = to.call("activate", params.clone()).await.unwrap();
    assert_eq!(to.call("activate", params).await.unwrap(), reply);
    for session in [&chat.lived, &chat.between] {
        assert!(matches!(
            chat.home.registry.check_move(session, false),
            Err(OpenError::SessionLeft)
        ));
        let marks = [&chat.home, &chat.away].map(|rig| {
            left::read_left(&rig.root, &addr(session).0)
                .unwrap()
                .unwrap()
        });
        assert_eq!(marks[0], marks[1]);
    }
    chat.home.registry.check_move(&chat.now, true).unwrap();

    assert_eq!(messages(&chat.home, &chat.now).await, before);
    assert_eq!(picture(&chat.home, &chat.now).await, PHOTO);
    let calls = |message: &Value| message["tool_times"].get(0).cloned();
    let call = before.iter().find_map(calls).unwrap();
    let call_key = call["call_key"].as_str().unwrap();
    assert!(before
        .iter()
        .any(|message| message.to_string().contains("file contents")));
    for tag in 1..=3 {
        assert_eq!(
            numbered(&chat.home, &chat.now, tag, call_key).await,
            numbered(&chat.away, &chat.now, tag, call_key).await,
        );
    }
}

/// The provider had signed a call of the chat. The computer it moved to compacted the chat, whose
/// cut takes signatures out of old replies, and the copy that stayed at home still has this one.
/// That says nothing about another chat, so the part takes the place of that copy.
#[tokio::test]
async fn a_chat_comes_home_after_a_cut_away_took_a_signature_out_of_it() {
    let mut seeded = recorded(include_str!("fixtures/tool_turn.json"));
    let mut signed = 0;
    for record in &mut seeded.records {
        let Record::Assistant(reply) = record else {
            continue;
        };
        for block in &mut Arc::make_mut(&mut reply.message).content {
            if let ContentBlock::ToolCall(call) = block {
                call.thought_signature = Some("the provider's signature".into());
                signed += 1;
            }
        }
    }
    assert_eq!(signed, 1);
    let chat = switched_after("part-signature", seeded).await;
    let runtime = chat.away.registry.store_runtime().unwrap();
    let lived = Session::view(
        store(&chat.away),
        addr(&chat.lived),
        &triple(&chat.lived),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let stored = lived.records_from(0).await.unwrap();
    let taken = stored.iter().filter(
        |(_, record)| matches!(record, Record::Assistant(reply) if !reply.pruned.is_empty()),
    );
    assert_eq!(taken.count(), 1, "the cut kept the signature");

    let before = messages(&chat.away, &chat.now).await;
    let params = chat.seal().await;
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    assert_eq!(
        to.call("diverged", params.clone()).await.unwrap(),
        json!({"refs": [{"state": "at_cut"}, {"state": "at_cut"}, {"state": "at_cut"}]})
    );
    to.call("import", params.clone()).await.unwrap();
    to.call("activate", params).await.unwrap();
    assert_eq!(messages(&chat.home, &chat.now).await, before);
}

/// A part that is here already is taken again, and one that isn't what is here is refused before
/// anything is staged.
#[tokio::test]
async fn a_part_that_differs_from_what_is_here_is_refused() {
    let chat = switched("part-differs").await;
    let params = chat.seal().await;
    let only = |session: &BindIdentity| json!({"cutId": BACK, "refs": [part_ref(session)]});
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;

    // Another session took the address of a part that never was here.
    begin(&chat.home, &chat.between).await;
    assert_differs(&refused(&chat, &params, "participant_failed").await);
    let diverged = to.call("diverged", only(&chat.between)).await.unwrap();
    assert_eq!(
        diverged,
        json!({"refs": [{"state": "advanced", "reason": PART_DIFFERS}]})
    );

    // The session it lived in went on here as well.
    let backend = store(&chat.home);
    let at = addr(&chat.lived);
    let (stored, version) = backend.read_stored_head(&at).unwrap().unwrap();
    let (mut head, key) = broca_session_store::head::open(&stored, &deployment_key()).unwrap();
    head.residence = broca_session_store::head::Residence::Local(());
    let sealed = broca_session_store::head::seal(&head, &key);
    use broca_session_store::backend::SessionBackend as _;
    backend
        .write_head(&at, &sealed, Some(version), version + 1)
        .await
        .unwrap();
    // Unchanged, it is still an older state of what arrives.
    let unchanged = to.call("diverged", only(&chat.lived)).await.unwrap();
    assert_eq!(unchanged, json!({"refs": [{"state": "at_cut"}]}));
    let start = first_start(&open(&chat.home, &chat.lived).await).await;
    say(&chat.home, &chat.lived, &start, "said here", false).await;
    assert_differs(&refused(&chat, &only(&chat.lived), "participant_failed").await);
}

/// The same part arrives where it is already, as at a computer where another chat kept it.
#[tokio::test]
async fn a_part_that_is_here_already_is_taken_again() {
    let chat = switched("part-again").await;
    let params = chat.seal().await;
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    for cut in [BACK, "cccccccccccccccccccccccccccccccc"] {
        for session in [&chat.lived, &chat.between, &chat.now] {
            let stream = stream_of(&chat, session);
            let bytes = chat.door.sealed_at(BACK, &stream);
            chat.door.plant(cut, &stream, bytes);
        }
        let params = json!({"cutId": cut, "refs": params["refs"]});
        to.call("import", params.clone()).await.unwrap();
        to.call("activate", params).await.unwrap();
        let kept = [&chat.lived, &chat.between].map(|session| chat.home.stored(session));
        assert!(kept.iter().all(|files| !files.is_empty()));
    }
    assert_eq!(picture(&chat.home, &chat.now).await, PHOTO);
}

#[tokio::test]
async fn a_missing_key_is_refused_before_anything_is_written() {
    let mut chat = switched("part-key").await;
    let params = chat.seal().await;
    let root = root("part-key-other-home");
    chat.home = rig(root, chat.door.clone(), DeploymentKey::new(8, &[5; 32])).await;
    let only = json!({"cutId": BACK, "refs": [params["refs"][1]]});
    let refusal = refused(&chat, &only, "unavailable").await;
    assert_eq!(
        refusal["detail"],
        json!({"reason": "deployment_key_missing", "key_id": 7})
    );
    assert!(!chat.home.root.join("session-store-moves").exists());
}

/// A session that was left can't arrive as one that goes on, nor the other way round, and a
/// locator names one session.
#[tokio::test]
async fn the_stream_has_to_be_what_the_ref_names() {
    let chat = switched("part-ref").await;
    chat.seal().await;
    let bytes = |session| chat.door.sealed_at(BACK, &stream_of(&chat, session));
    let (part, session) = (bytes(&chat.between), bytes(&chat.now));
    let as_session = session_ref(&chat.between);
    let as_part = part_ref(&chat.now);
    for (named, stream) in [
        (as_session, part.clone()),
        (as_part, session),
        (part_ref(&chat.lived), part),
    ] {
        let at = contract::stream_ref(&named.ref_kind, &named.r#ref);
        chat.door.plant(BACK, &at, stream);
        let params = json!({"cutId": BACK, "refs": [named]});
        refused(&chat, &params, "invalid_request").await;
    }
}

#[tokio::test]
async fn an_abort_leaves_what_was_here() {
    let chat = switched("part-abort").await;
    let params = chat.seal().await;
    let before = chat.home.stored(&chat.lived);
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    assert!(chat.home.staged(BACK, &chat.lived).exists());
    to.call("abort", params).await.unwrap();
    for session in [&chat.lived, &chat.between, &chat.now] {
        assert!(!chat.home.staged(BACK, session).exists());
    }
    assert_eq!(chat.home.stored(&chat.lived), before);
    assert!(chat.home.stored(&chat.between).is_empty());
    assert!(left::left_addresses(&chat.home.root).unwrap().is_empty());
}

/// Wherever an activation stops, no session that was left can run, no part is deleted, and the
/// next start finishes it.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_activation_that_stops_anywhere_starts_no_left_session_and_is_finished_later() {
    use broca_session_store::session::moves::stops;
    use cortexkit_role_llm_runner::sealed::ReleasePartRequest;

    let mut chat = switched("activation-stops").await;
    let params = chat.seal().await;
    let before = messages(&chat.away, &chat.now).await;
    {
        let mut to = Wire::new(&chat.home, entorhinal(), true).await;
        to.call("import", params.clone()).await.unwrap();
    }
    let imported = chat.home.root.clone();
    let release = |part: &EarlierPart| -> ReleasePartRequest {
        serde_json::from_value(json!({"request_key": "release", "part": {
            "store": "broca", "locator": part.part.locator, "incarnation": part.part.incarnation,
        }}))
        .unwrap()
    };
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    };
    let parts = chat.parts.clone();
    let sessions = [chat.lived.clone(), chat.between.clone(), chat.now.clone()];
    let nothing_runs = async |rig: &Rig, step: usize| {
        for session in &sessions {
            let refused = rig.registry.check_move(session, true);
            assert!(refused.is_err(), "step {step}: {}", session.session);
            let opened = rig.registry.actor_for(session).await;
            assert!(opened.is_err(), "step {step}: {}", session.session);
        }
        for part in &parts {
            let scope = broca_protocol::SendScope::Unstamped;
            let request = release(part);
            let released = rig.registry.release_part(Some(&owner), &scope, &request);
            let refusal = released.await.unwrap_err();
            assert_eq!(refusal.code(), "transient", "step {step}");
        }
    };
    let mut step = 0;
    let mut stopped_between = false;
    loop {
        let here = root("activation-stops-at");
        copy_tree(&imported, &here);
        let here = rig(here, chat.door.clone(), deployment_key()).await;
        let used = std::mem::replace(&mut chat.home, here);
        if step > 0 {
            remove(used).await;
        }
        stops::after(&chat.home.root, Some(step));
        let activated = {
            let mut to = Wire::new(&chat.home, entorhinal(), true).await;
            to.call("activate", params.clone()).await
        };
        stops::after(&chat.home.root, None);
        let finished = activated.is_ok();
        if !finished {
            let refusal = activated.unwrap_err().to_string();
            assert!(refusal.contains("stopped by a test"), "{refusal}");
            nothing_runs(&chat.home, step).await;
            // The parts are there before the chat that reads them.
            let [lived, between, now] = sessions.each_ref().map(|key| holds(&chat.home, key));
            // The session it lived in had its head here before, so only a part that is new here
            // and the mark tell what the move put in place.
            assert!(!now || between, "step {step}: the chat came first");
            stopped_between |= lived && between && !now;
            // The mark is there before anything else of a session that was left.
            for session in &sessions[..2] {
                let here = !chat.home.stored(session).is_empty();
                let marked = left::read_left(&chat.home.root, &addr(session).0).unwrap();
                assert!(
                    marked.is_some() || step < 2,
                    "step {step}: {here}, {}",
                    session.session
                );
            }
            chat.home = chat.home.reopen().await;
            nothing_runs(&chat.home, step).await;
            chat.home.service.reconcile_boot().await.unwrap();
        }
        for session in &sessions[..2] {
            assert!(matches!(
                chat.home.registry.check_move(session, true),
                Err(OpenError::SessionLeft)
            ));
        }
        chat.home.registry.check_move(&chat.now, true).unwrap();
        assert_eq!(messages(&chat.home, &chat.now).await, before, "step {step}");
        if finished {
            break;
        }
        step += 1;
    }
    assert!(stopped_between, "no stop between the parts and the chat");
    // Two marks, three names, and every file of three sessions.
    assert!(step > 20, "only {step} steps");
}
