use super::tag_map_tests::{closed, later_run, revert_third_run, seal_before, writer};
use super::*;
use crate::serve::{ServeHandler, SessionReadRequest};
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_protocol::tags::ReplyCleaning;
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, REPLY_CLEANING_FEATURE};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{EntryFacts, Record};

const RAW: &str = "§12§ §5 of that act; see § 433 BGB and §12§ there";
const LEGACY: &str = "of that act; see  433 BGB and  there";
const NEW: &str = "§5 of that act; see § 433 BGB and there";

#[tokio::test]
async fn reply_cleaning_readers_keep_mixed_rules_through_seal_and_undo() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        Box::pin(mixed_chat(cipher)).await;
    }
}

async fn mixed_chat(cipher: Cipher) {
    let store = side_in(
        vec![
            text_step("a1", RAW),
            text_step("a2", RAW),
            text_step("a3", "third answer"),
            text_step("a4", "fourth answer"),
        ],
        false,
        true,
        IDLE,
        DeploymentKey::new(1, &[7; 32]).creating(cipher),
    )
    .await;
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
    let history_version = read(&store).await["history_version"].clone();
    assert_eq!(
        assistant_texts(read(&store).await["messages"].as_array().unwrap()),
        [[LEGACY]]
    );

    let second = later_run(&store, "r2", "second").await;
    let before = assistant_prompt(&store, second);
    assert_eq!(before, [format!("§2§ {LEGACY}")]);
    assert!(!read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(REPLY_CLEANING_FEATURE));
    closed(&store).await;
    let mut session = writer(&store).await;
    let entries = session.entries(1, 10).await.unwrap();
    let mut facts = EntryFacts::clone(entries[3].state.facts.as_deref().unwrap());
    assert_eq!(facts.run_id.as_deref(), Some("r2"));
    assert_eq!(facts.reply_cleaning, None);
    // Install the exact stored fact a run at plan 6 would leave. A reader must follow the
    // reply's fact even when the stored run and the reader's current run use a different plan.
    facts.reply_cleaning = Some(ReplyCleaning::SECTION_SIGNS);
    session
        .append(&[Record::EntryFacts(Arc::new(facts))], true)
        .await
        .unwrap();
    assert!(read_floor(&store.dir.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(REPLY_CLEANING_FEATURE));
    let media: broca_neutral::Fetch = Arc::new(|_| panic!("a text reply has no media"));
    let refused = crate::store_export::neutral_messages(
        &session,
        &broca_session_loop::parts::MemoryParts::default(),
        0,
        4,
        &media,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, crate::store_export::ExportError::Project { ordinal: 4, reason } if reason.contains("reply_cleaning 6"))
    );
    session.close().await.unwrap();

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
