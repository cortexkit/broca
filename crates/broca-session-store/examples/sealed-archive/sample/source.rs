//! What a sample's archives hold, before any of it is stored. All of it is made up.
//!
//! Every archive starts at message 901 of a longer chat, whose earlier messages took part numbers up
//! to 40. The first two hold the same two imports. Only the last message differs: one archive ends
//! with listed part numbers, the other with unknown ones, because a reference to all of an archive
//! says up to which number it goes. The other two hold what a build that knows only the first version
//! of the format can't read, so each is an archive of its own.

use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, Message, Role};
use broca_protocol::ids::ToolCallId;
use broca_protocol::request::ModelHandle;
use broca_session_store::backend::SessionAddr;
use broca_session_store::head::SessionTriple;
use broca_session_store::imported_display;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::placement::entry_facts;
use broca_session_store::record::{
    CallFacts, EntryFacts, ImportReceipt, Input, Placement, Record, RideNotice, RunEnd, RunStart,
    TurnFacts, Unanswered,
};
use broca_session_store::session::NewInputMedia;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

use super::manifest::{to_hex, Outcome};

/// The first message's number in the whole chat, and the highest part number before it.
pub const FIRST: u64 = 901;
pub const TAG_BEFORE: u64 = 40;
/// When the first import is sealed, in Unix milliseconds.
pub const SEALED_AT_MS: u64 = 1_700_001_000_000;
/// When the first message was written.
const WRITTEN_AT_MS: u64 = 1_700_000_000_000;
/// The program that ran the tools of the chat and gave each call its key.
const CARRIER: &str = "sample-runner";

pub struct Archive {
    /// Its folder in the sample's.
    pub store: &'static str,
    pub cipher: Cipher,
    pub address: SessionAddr,
    pub triple: SessionTriple,
    pub key_id: u16,
    pub secret: [u8; 32],
    pub imports: Vec<Import>,
}

impl Archive {
    pub fn encrypted(&self) -> bool {
        self.cipher != Cipher::None
    }

    pub fn deployment_key(&self) -> DeploymentKey {
        DeploymentKey::new(self.key_id, &self.secret).creating(self.cipher)
    }
}

/// One import: messages that are appended together, or not at all.
pub struct Import {
    pub name: &'static str,
    pub rows: Vec<Row>,
}

pub struct Row {
    pub message: Message,
    pub media: Vec<Medium>,
    pub facts: EntryFacts,
    pub turn: Option<TurnFacts>,
}

pub struct Medium {
    pub block: u32,
    /// For a medium in a tool result: its position in the result's parts.
    pub part: Option<u32>,
    pub bytes: Vec<u8>,
}

/// The archives of the sample.
pub fn archives() -> Outcome<Vec<Archive>> {
    let archive = |store, cipher, address: &str, key_id, imports| -> Outcome<Archive> {
        Ok(Archive {
            store,
            cipher,
            address: SessionAddr(address.into()),
            triple: SessionTriple {
                project_root: "/sample/project".into(),
                harness: "sample".into(),
                session: format!("sample-{store}"),
            },
            key_id,
            secret: [key_id as u8; 32],
            imports,
        })
    };
    Ok(vec![
        archive(
            "plain",
            Cipher::None,
            "0123456789abcdef",
            3,
            imports(
                json!({"part_numbers": [65, null, 70], "completed_at": WRITTEN_AT_MS + 11_500}),
            )?,
        )?,
        archive(
            "encrypted",
            Cipher::XChaCha20Poly1305,
            "fedcba9876543210",
            4,
            imports(json!({"numbers_unknown": true, "completed_at": WRITTEN_AT_MS + 11_500}))?,
        )?,
        archive("left-out", Cipher::None, "0f1e2d3c4b5a6978", 5, left_out()?)?,
        archive(
            "joined-sends",
            Cipher::None,
            "69788796a5b4c3d2",
            6,
            joined_sends()?,
        )?,
    ])
}

fn imports(last: Value) -> Outcome<Vec<Import>> {
    let mut rows = Rows { ordinal: FIRST };
    let first = vec![
        rows.shown(
            TAG_BEFORE,
            question(vec![
                text("<w>What is on this picture?</w>"),
                medium("image", "image/png", LAMP),
            ]),
            json!({
                "completed_at": WRITTEN_AT_MS,
                "part_keys": ["0", "1"],
                "part_numbers": [42, null],
                "host_frames": [
                    {"part": 0, "code": "mid_turn", "head_bytes": 3, "tail_bytes": 4},
                ],
            }),
        )?
        .with_medium(1, None, LAMP),
        // Two calls under one id, each answered by the block after it.
        rows.calling(
            42,
            answer(vec![
                text("Let me look."),
                call("look", "look"),
                result("look", json!({"kind": "text", "text": "a lamp"})),
                text("And once more, closer."),
                call("look", "look"),
                result("look", json!({"kind": "json", "value": {"lit": true}})),
            ]),
            vec![
                made("look", "look/1", None),
                CallFacts {
                    dispatched_to: Some("camera".into()),
                    dispatched_at_ms: Some(WRITTEN_AT_MS + 1_100),
                    finished_at_ms: Some(WRITTEN_AT_MS + 1_900),
                    ..made("look", "look/2", None)
                },
            ],
            json!({
                "run": {"run_id": "sample-run", "episode": "2", "final": true},
                "model_fallback": {
                    "requested": "acme/one", "answered": "acme/two",
                    "by": "provider", "cause": "round", "category": "busy",
                },
                "part_orders": [
                    {"part": "0", "order": 0}, {"part": "1", "order": 2},
                    {"part": "3", "order": 3}, {"part": "4", "order": 7},
                ],
                "tools": [
                    {"part": 1, "name": "camera.look", "provider_executed": true},
                    {"part": 5, "output_format": "json"},
                ],
            }),
        )?,
        // Two calls answered in the next message, and one that never got an answer.
        rows.calling(
            46,
            answer(vec![
                text("There are three files."),
                call("read-1", "read"),
                call("read-2", "read"),
                call("read-3", "read"),
            ]),
            vec![
                made("read-1", "read/1", None),
                made("read-2", "read/2", None),
                made("read-3", "read/3", Some(Unanswered::Interrupted)),
            ],
            json!({
                "tools": [{"part": 3, "name": "files.read", "indeterminate": true}],
            }),
        )?,
        rows.noticed(
            50,
            Message::new(
                Role::Tool,
                vec![
                    result("read-2", json!({"kind": "text", "text": "the second file"})),
                    result(
                        "read-1",
                        json!({"kind": "parts", "parts": [
                            {"kind": "text", "text": "a drawing"},
                            {"kind": "media", "media": reference("image", "image/png", DRAWING)},
                        ]}),
                    ),
                ],
            ),
            vec![
                notice("read/2", "The person is waiting."),
                notice("read/1", "Ten minutes have passed."),
            ],
            json!({"notice_modes": [null, "turn_system"]}),
        )?
        .with_medium(1, Some(1), DRAWING),
        rows.calling(
            50,
            answer(vec![
                ContentBlock::RedactedReasoning {
                    data: "made up, but kept as it is".into(),
                    provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
                },
                text("Which one is it?"),
                call("ask", "ask"),
            ]),
            vec![made("ask", "ask/1", None)],
            json!({"omitted": [0]}),
        )?,
        // A person's message that also carries a result.
        rows.shown(
            52,
            question(vec![
                result("ask", json!({"kind": "text", "text": "the first"})),
                text("It's the first one. Here is the plan."),
                medium("document", "image/svg+xml", PLAN),
            ]),
            json!({
                "host_parts": [{"part": "1", "host_code": "answer_prefix"}],
                "file_names": [{"part": 2, "name": "Grundriß – Küche.svg"}],
            }),
        )?
        .with_medium(2, None, PLAN),
        // No display facts, and a base in the runner's own numbering.
        Row {
            facts: EntryFacts {
                runner_tag_base: Some(53),
                ..rows.facts(53)
            },
            message: answer(vec![text("Then the lamp hangs in the kitchen.")]),
            media: Vec::new(),
            turn: None,
        },
    ];
    let second = vec![
        rows.shown(
            54,
            question(vec![text("The run was stopped.")]),
            json!({
                "runner_entry": {"code": "host_stopped"},
                "listed": false,
                "numbers_unknown": true,
            }),
        )?,
        rows.shown(
            54,
            question(vec![
                text("Try again, with this list."),
                medium("document", "application/pdf", LIST),
            ]),
            json!({
                "part_numbers": [60, null],
                "file_names": [{"part": 1, "name": "list.pdf"}],
            }),
        )?
        .with_medium(1, None, LIST),
        // One call refused, with the text the runner wrote for the model, and one never run.
        rows.calling(
            60,
            answer(vec![
                call("delete", "delete"),
                result(
                    "delete",
                    json!({"kind": "denied", "reason": "nobody allowed it"}),
                ),
                call("write", "write"),
            ]),
            vec![
                made("delete", "delete/1", Some(Unanswered::Denied)),
                made("write", "write/1", Some(Unanswered::NotExecuted)),
            ],
            json!({
                "tools": [{"part": 2, "name": "files.write", "unanswered": "arguments_incomplete"}],
            }),
        )?,
        rows.shown(
            62,
            answer(vec![
                text("I couldn't write the list."),
                ContentBlock::Reasoning {
                    text: "Say what is left to do.".into(),
                    signature: Some("made up too".into()),
                },
                text("Everything else is done."),
            ]),
            last,
        )?,
    ];
    Ok(vec![
        Import {
            name: "first",
            rows: first,
        },
        Import {
            name: "second",
            rows: second,
        },
    ])
}

/// Replies with thinking that their runner showed beside them. The row holds it, because it has no
/// other place for it, and says which blocks were never in the message.
fn left_out() -> Outcome<Vec<Import>> {
    let mut rows = Rows { ordinal: FIRST };
    let rows = vec![
        rows.shown(
            TAG_BEFORE,
            question(vec![text("Which lamp is on?")]),
            json!({"part_keys": ["0"]}),
        )?,
        // Before a call, with its result, and before the rest of the reply.
        rows.calling(
            41,
            answer(vec![
                thought("I can look."),
                text("Let me look."),
                call("look", "look"),
                result("look", json!({"kind": "text", "text": "the left one"})),
                thought("So it is the left one."),
                text("The left one."),
            ]),
            vec![made("look", "look/1", None)],
            json!({"left_out": [0, 4], "part_keys": ["0", "1", "2", "3", "4", "5"]}),
        )?,
        // Beside thinking that is in the message, though no later request was sent it, and at the end.
        rows.shown(
            44,
            answer(vec![
                thought("This is in the message."),
                text("Anything else?"),
                thought("And this isn't."),
            ]),
            json!({"omitted": [0], "left_out": [2], "part_numbers": [null, 47, null]}),
        )?,
    ];
    Ok(vec![Import {
        name: "left-out",
        rows,
    }])
}

/// Messages into which a host wrote several sends that had waited: beside each other in one text, and
/// in texts of their own, one of them framed, after the result of an earlier call. The reply between
/// them was streamed under another id.
fn joined_sends() -> Outcome<Vec<Import>> {
    let mut rows = Rows { ordinal: FIRST };
    let mut first = rows.shown(
        TAG_BEFORE,
        question(vec![text("Größer, bitte.\n\nAnd the lamp?\n\nIt's late.")]),
        json!({"joined_sends": [
            {"part": 0, "start": 0, "end": 16, "sender": "sample-sender",
                "send_id": "send-1", "client_message_id": "client-901"},
            {"part": 0, "start": 18, "end": 31, "sender": "sample-sender",
                "send_id": "send-2", "client_message_id": "client-901b"},
            {"part": 0, "start": 33, "end": 43, "sender": "another-sender", "notice": true,
                "speaks_for": {"agent_id": "sample-agent", "name": "Clock"}},
        ]}),
    )?;
    first.facts.send_id = Some("send-1".into());
    let rows = vec![
        first,
        rows.calling(
            41,
            answer(vec![call("look", "look")]),
            vec![made("look", "look/1", None)],
            json!({"live_id": "live-902"}),
        )?,
        rows.shown(
            42,
            question(vec![
                result("look", json!({"kind": "text", "text": "a lamp"})),
                text("<w>Is it on?</w>"),
                text("Never mind."),
            ]),
            json!({
                "host_frames": [
                    {"part": 1, "code": "mid_turn", "head_bytes": 3, "tail_bytes": 4},
                ],
                "joined_sends": [
                    {"part": 1, "start": 3, "end": 12, "sender": "sample-sender",
                        "client_message_id": "client-903"},
                    {"part": 2, "start": 0, "end": 11, "sender": "sample-sender"},
                ],
            }),
        )?,
    ];
    Ok(vec![Import {
        name: "joined-sends",
        rows,
    }])
}

/// Not real pictures and files: only their bytes count here.
const LAMP: &[u8] = b"sample picture of a lamp";
const DRAWING: &[u8] = b"sample drawing of a kitchen";
const PLAN: &[u8] = b"<svg xmlns='http://www.w3.org/2000/svg'/>";
const LIST: &[u8] = b"sample list of lamps";

/// Gives each row the next message number.
struct Rows {
    ordinal: u64,
}

impl Rows {
    /// The facts of the next message, whose parts are numbered from after `tag_base`.
    fn facts(&mut self, tag_base: u64) -> EntryFacts {
        let ordinal = self.ordinal;
        self.ordinal += 1;
        let written = WRITTEN_AT_MS + (ordinal - FIRST) * 1_000;
        // The record only says that the message isn't the store's own.
        let imported = input("", &question(Vec::new()));
        let mid = format!("sample/{ordinal}");
        EntryFacts {
            created_at_ms: Some(written + 1),
            client_message_id: Some(format!("client-{ordinal}")),
            sender: Some("sample-sender".into()),
            ..entry_facts(&imported, ordinal, mid, Some(written), tag_base, false)
        }
    }

    fn shown(&mut self, tag_base: u64, message: Message, display: Value) -> Outcome<Row> {
        self.row(tag_base, message, None, Vec::new(), display)
    }

    fn calling(
        &mut self,
        tag_base: u64,
        message: Message,
        calls: Vec<CallFacts>,
        display: Value,
    ) -> Outcome<Row> {
        self.row(tag_base, message, Some(calls), Vec::new(), display)
    }

    fn noticed(
        &mut self,
        tag_base: u64,
        message: Message,
        notices: Vec<RideNotice>,
        display: Value,
    ) -> Outcome<Row> {
        self.row(tag_base, message, None, notices, display)
    }

    fn row(
        &mut self,
        tag_base: u64,
        message: Message,
        calls: Option<Vec<CallFacts>>,
        notices: Vec<RideNotice>,
        display: Value,
    ) -> Outcome<Row> {
        let mut facts = self.facts(tag_base);
        let ordinal = facts.ordinal;
        let turn = calls.map(|calls| TurnFacts { ordinal, calls });
        let display =
            imported_display::check(&display.to_string(), &message, turn.as_ref(), &notices)
                .map_err(|error| format!("message {ordinal}: {error}"))?;
        facts.imported_display = Some(Box::new(display));
        facts.notices = notices;
        Ok(Row {
            message,
            media: Vec::new(),
            facts,
            turn,
        })
    }
}

impl Row {
    fn with_medium(mut self, block: u32, part: Option<u32>, bytes: &[u8]) -> Self {
        self.media.push(Medium {
            block,
            part,
            bytes: bytes.to_vec(),
        });
        self
    }
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn thought(text: &str) -> ContentBlock {
    ContentBlock::Reasoning {
        text: text.into(),
        signature: None,
    }
}

fn question(content: Vec<ContentBlock>) -> Message {
    Message::new(Role::User, content)
}

fn answer(content: Vec<ContentBlock>) -> Message {
    Message::assistant_from(content, ModelHandle::new("sample-provider", "sample-model"))
}

fn block(value: Value) -> ContentBlock {
    serde_json::from_value(value).expect("the sample's blocks are content blocks")
}

fn call(id: &str, tool: &str) -> ContentBlock {
    block(json!({
        "type": "tool_call", "tool_call_id": id, "tool_name": tool, "input": {"of": id},
    }))
}

fn result(id: &str, output: Value) -> ContentBlock {
    let is_error = output["kind"] == "denied";
    block(json!({
        "type": "tool_result", "tool_call_id": id, "output": output, "is_error": is_error,
    }))
}

/// How a message names a medium. A picture needs a size, whatever it says.
fn reference(kind: &str, mime: &str, bytes: &[u8]) -> Value {
    let mut reference = json!({
        "kind": kind, "mime": mime, "byte_size": bytes.len(),
        "sha256": to_hex(&Sha256::digest(bytes)),
    });
    if kind == "image" {
        reference["width"] = 64.into();
        reference["height"] = 48.into();
    }
    reference
}

fn medium(kind: &str, mime: &str, bytes: &[u8]) -> ContentBlock {
    let reference = serde_json::from_value(reference(kind, mime, bytes));
    ContentBlock::Media(reference.expect("the sample's references are media references"))
}

fn made(id: &str, key: &str, unanswered: Option<Unanswered>) -> CallFacts {
    CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: key.into(),
        schema_pin: None,
        carrier: Some(CARRIER.into()),
        dispatched_to: None,
        dispatched_at_ms: None,
        finished_at_ms: None,
        unanswered,
        tool_route: None,
        display_fact: None,
    }
}

fn notice(call_key: &str, text: &str) -> RideNotice {
    RideNotice {
        part: 0,
        send_id: format!("send for {call_key}"),
        sender: "sample-sender".into(),
        call_key: call_key.into(),
        text: text.into(),
        speaks_for: None,
        named_speaker: None,
    }
}

fn input(run: &str, message: &Message) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement: Placement::Imported,
        message: Arc::new(message.clone()),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

impl Import {
    fn run(&self) -> String {
        format!("sample-import-{}", self.name)
    }

    /// The import as the session takes it: a start, each row followed by its facts, and an end;
    /// and the bytes its rows name.
    pub fn records(&self) -> (Vec<Record>, Vec<NewInputMedia>) {
        let run = self.run();
        let mut records = vec![start(&run)];
        let mut media = Vec::new();
        for row in &self.rows {
            media.extend(row.media.iter().map(|medium| NewInputMedia {
                record: records.len(),
                message: 0,
                block: medium.block,
                part: medium.part,
                bytes: medium.bytes.clone(),
            }));
            records.push(input(&run, &row.message));
            records.push(Record::EntryFacts(Arc::new(row.facts.clone())));
            if let Some(turn) = &row.turn {
                records.push(Record::TurnFacts(Arc::new(turn.clone())));
            }
        }
        records.push(Record::RunEnd(RunEnd {
            run_id: run,
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }));
        (records, media)
    }

    /// What the import answers a caller that asks for it again.
    pub fn receipt(&self) -> ImportReceipt {
        ImportReceipt {
            import_id: self.run(),
            digest: "sample".into(),
            shape: "sample".into(),
            moves: Vec::new(),
            imported_messages: self.rows.len() as u64,
            dropped_system_messages: 0,
            sealed_move: None,
            move_id: None,
        }
    }
}

fn start(run: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: run.into(),
        seeded: Some(true),
        compaction_plan_version: Some(5),
        model: ModelHandle::new("import", "import"),
        setup: Vec::new(),
        renderer_version: 0,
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
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    }))
}
