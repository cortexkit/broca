use super::tag_map_tests::{closed, later_run, revert_third_run, seal_before, writer};
use super::*;
use crate::chat_parts::formats::KEEPS_REPLY_TEXT;
use crate::serve::{ServeHandler, SessionReadRequest, SubscribeFrom};
use crate::Delivery;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_protocol::tags::ReplyCleaning;
use broca_records::floor::{
    covers_on_disk, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME,
    REPLY_CLEANING_FEATURE,
};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{EntryFacts, Record};

const RAW: &str = "§12§ § 433 BGB; see §5 of that act and §12§ there";
const LEGACY: &str = "433 BGB; see  of that act and  there";
const NEW: &str = "§ 433 BGB; see §5 of that act and there";
const LEGACY_DIR: &str = "BROCA_REPLY_CLEANING_LEGACY_DIR";

#[tokio::test]
async fn reply_cleaning_readers_keep_mixed_rules_through_seal_and_undo() {
    if let Some(dir) = std::env::var_os(LEGACY_DIR) {
        assert!(!broca_session_loop::compaction::writes_reply_cleaning_6());
        let dir = std::path::PathBuf::from(dir);
        let cipher = if dir.ends_with("encrypted") {
            Cipher::XChaCha20Poly1305
        } else {
            Cipher::None
        };
        let mut store = side_at(dir, cipher, vec![text_step("a1", RAW)]).await;
        first_run(&store).await;
        closed(&store).await;
        store.keep_storage = true;
        return;
    }
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        Box::pin(mixed_chat(cipher)).await;
    }
}

/// Whether the chat's head asks its next runner to keep the text of an imported reply.
async fn asks_to_keep_text(store: &Side) -> bool {
    let head = store.registry.head(&store.key).await.unwrap();
    let formats = head.sealed_formats.unwrap();
    formats["broca"].iter().any(|name| name == KEEPS_REPLY_TEXT)
}

async fn first_run(store: &Side) {
    assert!(matches!(
        store
            .send_request(
                "r1",
                untooled("first"),
                Some(planned("plan-1", Some(compacting_manifest(true))))
            )
            .await,
        SendOutcome::Active { .. }
    ));
    store.settled("r1").await;
    store.assert_completed("r1").await;
}

fn streamed(id: &str, text: &str) -> Vec<NormalizedEvent> {
    let mut step = text_step(id, text);
    step.insert(
        0,
        NormalizedEvent::Display(broca_protocol::DisplayEvent::TextDelta {
            mid: None,
            part: Some(0),
            message_id: MessageId(id.into()),
            tool_call_id: None,
            delta: text.into(),
        }),
    );
    step
}

async fn side_at(
    dir: std::path::PathBuf,
    cipher: Cipher,
    steps: Vec<Vec<NormalizedEvent>>,
) -> Side {
    side_with_events_at(
        dir,
        Build {
            gated: false,
            compaction: true,
            hooks: false,
            idle: IDLE,
        },
        steps,
        DeploymentKey::new(1, &[7; 32]).creating(cipher),
        None,
    )
    .await
}

async fn mixed_chat(cipher: Cipher) {
    let enabled = broca_session_loop::compaction::writes_reply_cleaning_6();
    let mut steps = vec![
        streamed("a2", RAW),
        text_step("a3", "third answer"),
        text_step("a4", "fourth answer"),
    ];
    let store = if enabled {
        let name = if cipher == Cipher::None {
            "plain"
        } else {
            "encrypted"
        };
        let root = broca_test_support::scratch_root()
            .join(format!("mixed-cleaning-{}", std::process::id()));
        let dir = root.join(name);
        let _ = std::fs::remove_dir_all(&dir);
        let name = module_path!().split_once("::").unwrap().1;
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{name}::reply_cleaning_readers_keep_mixed_rules_through_seal_and_undo"),
            ])
            .env(LEGACY_DIR, &dir)
            .env("BROCA_TEST_HOOKS_REPLY_CLEANING_V1", "0")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let store = side_at(dir, cipher, steps).await;
        store.caller.joins_existing();
        store
    } else {
        steps.insert(0, text_step("a1", RAW));
        let store = side_in(
            steps,
            false,
            true,
            IDLE,
            DeploymentKey::new(1, &[7; 32]).creating(cipher),
        )
        .await;
        first_run(&store).await;
        store
    };
    let history_version = read(&store).await["history_version"].clone();
    assert_eq!(
        assistant_texts(read(&store).await["messages"].as_array().unwrap()),
        [[LEGACY]]
    );

    assert!(!read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(REPLY_CLEANING_FEATURE));
    assert!(!asks_to_keep_text(&store).await);
    let (out, mut delivered) = mpsc::channel(64);
    store
        .registry
        .subscribe_ordered(&store.key, SubscribeFrom::Live, false, out)
        .await
        .unwrap();
    // Live words aren't kept for a subscriber whose display starts after their step has ended.
    // Its first display event says that it has started.
    loop {
        let event = broca_test_support::wait_for("the display's start", delivered.recv(), || {
            "nothing came".into()
        });
        if matches!(event.await.unwrap(), Delivery::Display(_)) {
            break;
        }
    }
    let second = later_run(&store, "r2", "second").await;
    let mut live = String::new();
    let mut seen = Vec::new();
    while !live.ends_with("there") {
        let event = broca_test_support::wait_for("live reply", delivered.recv(), || {
            format!("{live:?} out of {seen:#?}")
        })
        .await
        .unwrap();
        seen.push(format!("{event:?}"));
        if let Delivery::Display(event) = event {
            if let broca_protocol::DisplayEvent::TextDelta {
                delta,
                tool_call_id: None,
                ..
            } = &*event
            {
                live.push_str(delta);
            }
        }
    }
    assert_eq!(live, if enabled { NEW } else { LEGACY });
    let before = assistant_prompt(&store, second);
    assert_eq!(before, [format!("§2§ {LEGACY}")]);
    drop(delivered);
    closed(&store).await;
    let mut session = writer(&store).await;
    for (run, version) in [("r1", 5), ("r2", if enabled { 6 } else { 5 })] {
        assert_eq!(
            session
                .find_run_start(run)
                .await
                .unwrap()
                .unwrap()
                .compaction_plan_version,
            Some(version)
        );
    }
    let entries = session.entries(1, 10).await.unwrap();
    let mut facts = EntryFacts::clone(entries[3].state.facts.as_deref().unwrap());
    assert_eq!(facts.run_id.as_deref(), Some("r2"));
    assert_eq!(
        facts.reply_cleaning,
        enabled.then_some(ReplyCleaning::SECTION_SIGNS)
    );
    if !enabled {
        // Even a build with the writer off must honor facts recorded by an enabled writer.
        facts.reply_cleaning = Some(ReplyCleaning::SECTION_SIGNS);
        session
            .append(&[Record::EntryFacts(Arc::new(facts))], true)
            .await
            .unwrap();
    }
    assert!(read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(REPLY_CLEANING_FEATURE));
    assert!(covers_on_disk(
        &store.dir.join(FEATURE_FLOOR_FILENAME),
        &[REPLY_CLEANING_FEATURE],
    )
    .unwrap());
    let media: broca_neutral::Fetch = Arc::new(|_| panic!("a text reply has no media"));
    let messages = crate::store_export::neutral_messages(
        &session,
        &broca_session_loop::parts::MemoryParts::default(),
        0,
        4,
        &media,
    )
    .await
    .unwrap();
    let messages: Vec<_> = messages
        .iter()
        .map(|message| json!(message.entry))
        .collect();
    assert_eq!(assistant_texts(&messages), [[LEGACY], [NEW]]);
    // The next runner is asked for it. It isn't a format of the files, so the chat doesn't store it.
    assert!(!session.head().names(KEEPS_REPLY_TEXT));
    session.close().await.unwrap();
    assert!(asks_to_keep_text(&store).await);

    check_replies(&store, &[LEGACY, NEW]).await;
    assert_eq!(read(&store).await["history_version"], history_version);
    let third = later_run(&store, "r3", "third").await;
    assert_eq!(
        assistant_prompt(&store, third),
        [before[0].clone(), format!("§4§ {NEW}")]
    );
    assert_eq!(seal_before(&store, "r3", "third").await, 5);
    check_replies(&store, &[LEGACY, NEW, "third answer"]).await;

    let page = store
        .compaction(
            Some("ck-mc"),
            "session.entries",
            json!({"select":{"by":"after"},"detail":"full"}),
        )
        .await
        .unwrap();
    let first = &page["entries"][0];
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: first["mid"].as_str().unwrap().into(),
                part: "0".into(),
                field: "text".into(),
                value: json!("a shorter question"),
                expect: first["parts"][0]["digest"].as_str().unwrap().into(),
            },
        )],
    );
    let accepted = store
        .compaction(Some("ck-mc"), "session.apply_view", json!({"view":view}))
        .await;
    assert_eq!(accepted, Ok(json!({"answer":"accepted"})));
    let fourth = later_run(&store, "r4", "fourth").await;
    let viewed = assistant_prompt(&store, fourth);
    assert_eq!(&viewed[..2], &[before[0].clone(), format!("§4§ {NEW}")]);
    check_replies(&store, &[LEGACY, NEW, "third answer", "fourth answer"]).await;

    revert_third_run(&store).await;
    check_replies(&store, &[LEGACY, NEW]).await;
}

async fn read(store: &Side) -> Value {
    let page = store
        .registry
        .read(SessionReadRequest::new(store.key.clone(), Some(1), None))
        .await
        .unwrap();
    serde_json::to_value(page).unwrap()
}

async fn check_replies(store: &Side, expected: &[&str]) {
    let expected: Vec<_> = expected.iter().map(|text| vec![text.to_string()]).collect();
    assert_eq!(
        assistant_texts(read(store).await["messages"].as_array().unwrap()),
        expected,
        "session.read"
    );
    for form in ["raw", "display"] {
        let history = store
            .history(json!({"form":form,"from_ordinal":1}))
            .await
            .unwrap();
        assert_eq!(
            assistant_texts(history["messages"].as_array().unwrap()),
            expected,
            "session.history {form}"
        );
    }
    for (run, text) in ["r1", "r2"].into_iter().zip(&expected) {
        let result = store
            .registry
            .run_result(&store.key, RunId(run.into()))
            .await
            .unwrap();
        assert_eq!(
            result.final_message.unwrap().text,
            text[0],
            "run.result {run}"
        );
    }
}

fn assistant_prompt(store: &Side, call: usize) -> Vec<String> {
    store.sent()[call]
        .prompt
        .iter()
        .filter(|message| message.role == broca_protocol::Role::Assistant)
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.to_string()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn replies_without_section_signs_keep_their_text_and_do_not_raise_the_floor() {
    let store = side_in(
        vec![
            text_step("a1", "ordinary answer"),
            text_step("a2", "another answer"),
        ],
        false,
        true,
        IDLE,
        DeploymentKey::new(1, &[7; 32]),
    )
    .await;
    first_run(&store).await;
    let floor = read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME)).unwrap();
    let format_file = store.dir.join(FORMAT_FLOOR_FILENAME);
    let format = std::fs::read(&format_file).unwrap();
    let second = later_run(&store, "r2", "second").await;
    assert_eq!(assistant_prompt(&store, second), ["§2§ ordinary answer"]);
    check_replies(&store, &["ordinary answer", "another answer"]).await;
    closed(&store).await;
    let session = writer(&store).await;
    assert_eq!(
        read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME)).unwrap(),
        floor
    );
    assert_eq!(std::fs::read(&format_file).unwrap(), format);
    assert!(!session.head().names(REPLY_CLEANING_FEATURE));
    let entries = session.entries(1, 10).await.unwrap();
    for (entry, expected) in [&entries[1], &entries[3]]
        .into_iter()
        .zip(["ordinary answer", "another answer"])
    {
        assert_eq!(entry.state.facts.as_ref().unwrap().reply_cleaning, None);
        assert_eq!(
            entry.message.content,
            [ContentBlock::Text {
                text: expected.into()
            }]
        );
    }
    session.close().await.unwrap();
}

#[tokio::test]
#[ignore = "writes a neutral package; set BROCA_SECTION_SIGN_OUT and enable reply cleaning 6"]
async fn write_section_sign_package() {
    use std::io::Write;

    use crate::move_package::{build, Order, PAGE_MAX};

    assert!(broca_session_loop::compaction::writes_reply_cleaning_6());
    let out = std::path::PathBuf::from(std::env::var_os("BROCA_SECTION_SIGN_OUT").unwrap());
    std::fs::create_dir_all(&out).unwrap();
    let source = [
        "§ 433 BGB applies.",
        "See § 433 BGB here.",
        "§12§ § 433 BGB applies too.",
    ];
    let store = side_in(
        ["a1", "a2", "a3"]
            .into_iter()
            .zip(source)
            .map(|(id, text)| text_step(id, text))
            .collect(),
        false,
        true,
        IDLE,
        DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
    )
    .await;
    first_run(&store).await;
    later_run(&store, "r2", "second").await;
    later_run(&store, "r3", "third").await;
    closed(&store).await;
    let session = writer(&store).await;
    let rows = session.entries(1, 10).await.unwrap();
    for row in [&rows[1], &rows[3], &rows[5]] {
        assert_eq!(
            row.state.facts.as_ref().unwrap().reply_cleaning,
            Some(ReplyCleaning::SECTION_SIGNS)
        );
    }
    let runtime = store.registry.store_runtime().unwrap();
    let class = runtime.class_of(&store.key).unwrap().unwrap();
    let order = Order {
        package_id: "section-signs".into(),
        runner_module: "broca".into(),
        sealed: None,
        created_at_ms: 1,
    };
    let package = build(
        &session,
        runtime.parts_for(class, session.head().cipher()),
        &order,
        &|_| {},
    )
    .await
    .unwrap();
    package.check().unwrap();
    assert_eq!(package.count, 6);
    let (bytes, next) = package.page(0, PAGE_MAX).unwrap();
    assert_eq!(next, None);
    let entries: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        assistant_texts(&entries),
        [[source[0]], [source[1]], ["§ 433 BGB applies too."]]
    );
    let mut output = std::fs::File::create_new(out.join("section-signs.ndjson")).unwrap();
    output.write_all(&bytes).unwrap();
    output.sync_all().unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
#[ignore = "writes a persistent chat; set BROCA_ROLLBACK_OUT and enable reply cleaning 6"]
async fn write_reply_cleaning_rollback_chat() {
    assert!(broca_session_loop::compaction::writes_reply_cleaning_6());
    let root = std::path::PathBuf::from(std::env::var_os("BROCA_ROLLBACK_OUT").unwrap());
    std::fs::create_dir_all(&root).unwrap();
    let dir = root.join("reply-cleaning-6");
    std::fs::create_dir(&dir).unwrap();
    let mut store = side_at(dir, Cipher::None, vec![text_step("a1", RAW)]).await;
    first_run(&store).await;
    check_replies(&store, &[NEW]).await;
    closed(&store).await;
    let session = writer(&store).await;
    assert!(session.head().names(REPLY_CLEANING_FEATURE));
    session.close().await.unwrap();
    store.keep_storage = true;
}
