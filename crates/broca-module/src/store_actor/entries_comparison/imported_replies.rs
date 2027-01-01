use super::*;
use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
use crate::store_actor::import_tests::{core, install_view, scope, Source};
use crate::store_import::{seed_run_id, StoreOutcome};

const IMPORT_ID: &str = "imp-tagged";
const RAW: [&str; 2] = ["§42§ Kept.", "§999§ § 433 BGB, renumbered."];
const CLEAN: [&str; 2] = ["Kept.", "433 BGB, renumbered."];

async fn import(store: &Side) -> Source {
    let export = json!({
        "info": {"id": "ses_head"},
        "messages": [
            {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "Question"},
            {"id": "msg_a1", "type": "assistant", "time": {"created": 2000},
             "content": [{"type": "text", "text": RAW[0]}, {"type": "text", "text": RAW[1]}]}
        ]
    });
    let source = Source::of("tagged-reply", serde_json::to_vec(&export).unwrap(), None);
    assert!(matches!(
        store
            .registry
            .route_store_command(&store.key, source.import(source.params(IMPORT_ID)))
            .await
            .unwrap(),
        StoreOutcome::Imported(_)
    ));
    store.caller.joins_existing();
    source
}

async fn assert_display(store: &Side, expected: &[&str]) -> u64 {
    super::super::differential::exported(&store.registry, &store.key).await;
    let read = store
        .registry
        .read(SessionReadRequest::new(store.key.clone(), Some(2), Some(1)))
        .await
        .unwrap();
    assert_eq!(
        assistant_texts(
            serde_json::to_value(&read.messages)
                .unwrap()
                .as_array()
                .unwrap()
        ),
        vec![expected.to_vec()],
        "session.read"
    );
    let version = read.history_version;
    assert_eq!(
        store
            .registry
            .head(&store.key)
            .await
            .unwrap()
            .history_version,
        version
    );
    for form in ["raw", "display"] {
        let history = store
            .history(json!({"form": form, "from_ordinal": 2, "limit": 1}))
            .await
            .unwrap();
        assert_eq!(
            assistant_texts(history["messages"].as_array().unwrap()),
            vec![expected.to_vec()],
            "session.history {form}"
        );
        assert_eq!(history["history_version"], version);
    }
    let result = store
        .registry
        .run_result(&store.key, RunId(seed_run_id(IMPORT_ID)))
        .await
        .unwrap();
    assert_eq!(
        result.final_message.unwrap().text,
        expected.concat(),
        "run.result"
    );
    version
}

/// Capture the original message and its stored-content digest, plus the compaction entries
/// that a provider names in its edits.
async fn stored_reply(store: &Side) -> (Vec<u8>, String, Value, u64) {
    let session = store
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&store.key)
        .await
        .unwrap()
        .unwrap();
    let entries = session.entries(2, 1).await.unwrap();
    let reply = &entries[0];
    let facts = reply.state.facts.as_ref().unwrap();
    assert!(!facts.clean_reply && !facts.native && facts.run_id.is_none());
    assert_eq!(
        facts.reply_cleaning, None,
        "a file import keeps the legacy rule"
    );
    let bytes = serde_json::to_vec(&reply.message).unwrap();
    let identity = broca_protocol::caller_message::message_content_identity(&reply.message);
    let request = ReadRequest::new(
        Select::After {
            after_ordinal: None,
            limit: None,
        },
        Detail::Full,
    );
    let page = crate::store_entries::entries_page(&session, &request)
        .await
        .unwrap();
    let entries = serde_json::to_value(page).unwrap()["entries"].clone();
    assert_eq!(
        assistant_texts(entries.as_array().unwrap()),
        vec![CLEAN.to_vec()]
    );
    (
        bytes,
        identity.digest,
        entries,
        session.head().history_version,
    )
}

#[tokio::test]
async fn imported_replies_stay_clean_when_a_view_is_installed_without_rewriting_history() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

    let store = side(Vec::new(), false, true).await;
    let _source = import(&store).await;
    let clean_version = assert_display(&store, &CLEAN).await;
    let original = stored_reply(&store).await;
    let raw_version = crate::store_exposure::served_history_version(original.3);
    assert_eq!(clean_version, raw_version + (1 << 52));

    // A client may still hold a page or cursor from when the same history was served raw.
    let page = store.history(json!({"limit": 1})).await.unwrap();
    let older = page["older"].as_str().expect("there is an older message");
    let mut raw_cursor: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(older).unwrap()).unwrap();
    raw_cursor["history_version"] = json!(raw_version);
    let raw_cursor = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&raw_cursor).unwrap());

    let view = broca_core::compaction_v2::protocol::view::View::seal(1, Vec::new());
    assert!(matches!(
        store
            .registry
            .route_store_command(&store.key, install_view(&view))
            .await
            .unwrap(),
        StoreOutcome::ViewInstalled(_)
    ));

    assert_eq!(assert_display(&store, &CLEAN).await, clean_version);
    assert_eq!(stored_reply(&store).await, original);
    assert_eq!(
        crate::store_exposure::stored_history_version(raw_version),
        Some(original.3)
    );
    assert_eq!(
        crate::store_exposure::stored_history_version(clean_version),
        Some(original.3)
    );

    let mut request = SessionReadRequest::new(store.key.clone(), Some(2), Some(1));
    request.history_version = Some(raw_version);
    assert!(matches!(
        store.registry.read(request).await,
        Err(ServeError::HistoryChanged)
    ));
    assert!(matches!(
        store.history(json!({"cursor": raw_cursor})).await,
        Err(crate::history::HistoryError::Refused {
            code: "cursor_expired",
            ..
        })
    ));
}

#[tokio::test]
async fn a_numbered_run_reprefixes_imported_replies_only_in_the_request() {
    use broca_provider::wire::WireFamily;

    let store = side(
        vec![text_step("m-native", "§888§ Native reply.")],
        false,
        true,
    )
    .await;
    let _source = import(&store).await;
    let clean_version = assert_display(&store, &CLEAN).await;
    let mut submission = untooled("Continue.");
    submission.principal = Some(core());
    submission.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope: scope(),
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    assert!(matches!(
        store
            .send_request(
                "r-native",
                submission,
                Some(planned("plan-1", Some(compacting_manifest(true))))
            )
            .await,
        SendOutcome::Active { .. } | SendOutcome::Pending { .. }
    ));
    store.settled("r-native").await;
    store.assert_completed("r-native").await;

    let calls = store.provider.calls();
    assert_eq!(calls.len(), 1);
    let request = broca_provider::families::AnthropicMessages.render(
        &broca_provider::families::anthropic_frozen_config("claude-sonnet-4-5"),
        &calls[0],
    );
    let request: Value = serde_json::from_slice(&request).unwrap();
    let reply: Vec<_> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant")
        .flat_map(|message| message["content"].as_array().unwrap())
        .filter_map(|block| block["text"].as_str())
        .collect();
    assert_eq!(
        reply,
        ["§42§ Kept.", "§43§ 433 BGB, renumbered."],
        "{request}"
    );

    assert_eq!(assert_display(&store, &CLEAN).await, clean_version);
    let result = store
        .registry
        .run_result(&store.key, RunId("r-native".into()))
        .await
        .unwrap();
    assert_eq!(result.final_message.unwrap().text, "Native reply.");
}
