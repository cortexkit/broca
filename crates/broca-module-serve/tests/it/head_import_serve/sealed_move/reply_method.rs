use super::*;

const EXPORT: &str = include_str!("reply_method/native-export.json");
const LEGACY_EXPORT: &str = include_str!("reply_method/native-export-legacy.json");
const SOURCE_MAP: &str = include_str!("reply_method/source-map.json");
const LEGACY_MAP: &str = include_str!("reply_method/source-map-legacy.json");

#[tokio::test]
async fn translated_opencode_copy_survives_reopen() {
    let bytes = include_bytes!("reply_method/source.json").to_vec();
    let map = include_bytes!("reply_method/source_map.json").to_vec();
    let export: Value = serde_json::from_slice(&bytes).unwrap();
    let mapping: Value = serde_json::from_slice(&map).unwrap();
    assert_eq!(mapping["source"]["harness"], "opencode2");
    assert_eq!(mapping["rows"].as_array().unwrap().len(), 2);
    assert_eq!(export["messages"].as_array().unwrap().len(), 2);
    assert_eq!(mapping["rows"][1]["reply_method"], "text");
    assert_eq!(mapping["rows"][1]["turn_end_word"], "sent");
    for i in 0..2 {
        assert_eq!(mapping["rows"][i]["source_entry"], i + 1);
        assert_eq!(mapping["rows"][i]["id"], export["messages"][i]["id"]);
        assert_eq!(
            mapping["rows"][i]["source_mid"],
            export["messages"][i]["id"]
        );
    }
    let mut rig = Rig::start("ordinary-oc2-copy").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let mut params = rig.import_params("oc2-recorded");
    let native = PathBuf::from(params["source"]["path"].as_str().unwrap());
    std::fs::write(&native, &bytes).unwrap();
    params["source"]["session"] = export["info"]["id"].clone();
    params["source"]["sha256"] = json!(format!("{:x}", sha2::Sha256::digest(&bytes)));
    let side = rig.import_folder().join("recorded-source-map.json");
    std::fs::write(&side, &map).unwrap();
    let model = json!({"provider":"stub", "model":"m","variant":"synthetic"});
    params["move_list"] = json!({
        "reader":"synthetic-compactor", "preset":"head", "model":model,
        "source_map":{"path":side,"sha256":format!("{:x}",sha2::Sha256::digest(&map))}
    });
    let call = json!({"method":"session.import","params":params});
    let first = rig.request(1, call.clone()).await;
    let answer = body(first.clone(), FrameType::Response);
    let count = answer["result"]["list"]["messages"].as_u64().unwrap();
    assert_eq!(count, 2);
    assert!(!native.exists() && !side.exists());
    assert!(rig.runner.calls.lock().unwrap().is_empty());
    let rows = rig
        .result(1, "session.history", json!({"form":"display"}))
        .await;
    let old_messages = rows["messages"].as_array().unwrap();
    let expected = [
        "First turn for Model Runner",
        "PROBE_DONE",
        "Continue after the move.",
        "COPY_OK",
    ];
    assert_eq!(old_messages.len(), 2);
    for i in 0..2 {
        assert_eq!(old_messages[i]["row"]["text"], expected[i]);
    }
    assert_eq!(old_messages[1]["row"]["reply_method"], "text");
    assert!(old_messages[0]["row"].get("turn_end_word").is_none());
    assert_eq!(old_messages[1]["row"]["turn_end_word"], "sent");
    let dir = rig.dir.clone();
    rig.remove_on_drop = false;
    rig.writer.shutdown().await.unwrap();
    (&mut rig._serve).await.unwrap().unwrap();
    assert!(rig.registry.stop_and_seal().await);
    drop(rig);
    let mut rig = Rig::open(dir).await;
    // Verify the stored stamp separately. A display page may omit a field it
    // hasn't negotiated, and equal pages alone wouldn't prove the word survived.
    let key = rig
        .registry
        .resolve_session_address(
            &broca_protocol::BindIdentity::new("", "runner", "head"),
            None,
            None,
        )
        .await
        .unwrap();
    let runtime = rig.registry.store_runtime().unwrap();
    let class = runtime.class_of(&key).unwrap().unwrap();
    let session = broca_session_store::session::Session::load(
        broca_session_store::backend::LocalBackend::for_state_root(
            class.store_root(&rig.dir),
            &rig.dir,
        ),
        broca_session_store::backend::SessionAddr(broca_core::session_addr(&key)),
        &broca_session_store::head::SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness,
            session: key.session,
        },
        runtime.deployment(),
    )
    .await
    .unwrap();
    let stored = session.entries(0, 100).await.unwrap();
    assert_eq!(stored.len(), 2);
    for (index, word) in [(0, None), (1, Some("sent"))] {
        let facts = stored[index].state.facts.as_ref().unwrap();
        assert_eq!(mapping["rows"][index]["id"], facts.mid.as_str());
        assert_eq!(facts.turn_end_word.as_deref(), word);
    }
    type MediaReader = dyn Fn(&str) -> std::io::Result<Vec<u8>> + Send + Sync;
    let media: Arc<MediaReader> = Arc::new(|_| panic!("a text-only export should read no media"));
    let exported = broca_module::store_export::neutral_messages(
        &session,
        &broca_session_loop::parts::MemoryParts::default(),
        0,
        2,
        &media,
    )
    .await
    .unwrap();
    assert_eq!(exported.len(), 2);
    assert!(!exported[0].facts.contains_key("turn_end_word"));
    assert_eq!(exported[1].facts["turn_end_word"], "sent");
    session.close().await.unwrap();
    rig.bind(1, core(), Some(stamp(core()))).await;
    let repeated = rig.request(1, call).await;
    assert_eq!(repeated.header.ty, FrameType::Response);
    assert_eq!(repeated.body, first.body);
    let after = rig
        .result(1, "session.history", json!({"form":"display"}))
        .await;
    assert_eq!(rows["messages"], after["messages"]);
    assert!(rig.runner.calls.lock().unwrap().is_empty());
    *rig.runner.reply_text.lock().unwrap() = Some("COPY_OK");
    let send = first_send(model, "head");
    let sent = rig.result(1, "session.send", send.clone()).await;
    assert_eq!(sent["state"], "active");
    broca_test_support::event_timeout(
        "the continued turn to finish",
        async {
            while rig.result(1, "run.status", json!({})).await["state"] != "idle" {
                tokio::task::yield_now().await;
            }
        },
        || sent.to_string(),
    )
    .await
    .unwrap();
    let terminal = rig
        .result(1, "run.status", json!({"run_id":sent["run_id"]}))
        .await;
    assert_eq!(terminal["state"], "completed", "{terminal}");
    let again = rig.result(1, "session.send", send).await;
    assert_eq!(again["state"], "finished");
    assert_eq!(again["run_id"], sent["run_id"]);
    let final_page = rig
        .result(1, "session.history", json!({"form":"display"}))
        .await;
    let messages = final_page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 4, "{messages:?}");
    for (row, want) in messages.iter().zip(expected) {
        assert_eq!(row["row"]["text"], want);
    }
    let calls = rig.runner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    use broca_provider::families::{
        anthropic_frozen_config, gemini_frozen_config, openai_responses_frozen_config,
        AnthropicMessages, Gemini, OpenAiResponses,
    };
    use broca_provider::wire::WireFamily;
    let families: [(&dyn WireFamily, _); 3] = [
        (
            &AnthropicMessages,
            anthropic_frozen_config("claude-sonnet-4-5"),
        ),
        (&OpenAiResponses, openai_responses_frozen_config("gpt-5")),
        (&Gemini, gemini_frozen_config("gemini-2.5-pro")),
    ];
    for (family, frozen) in families {
        let body = String::from_utf8(family.render(&frozen, &calls[0])).unwrap();
        for label in &expected[..3] {
            assert_eq!(body.matches(label).count(), 1, "{label}: {body}");
        }
        assert!(!body.contains(expected[3]));
    }
    println!("copy: imported={count} displayed=4 identical_receipt=true identical_rows=true formats=3 repeated_send=finished provider_calls=1");
}

async fn setup(case: &str, native: &str, map: &Value) -> (Rig, Value) {
    let mut rig = Rig::start(case).await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let export: Value = serde_json::from_str(native).unwrap();
    let mut params = rig.import_params("reply-method-move");
    let source = PathBuf::from(params["source"]["path"].as_str().unwrap());
    params["source"]["session"] = export["info"]["id"].clone();
    params["source"]["sha256"] = json!(write_json(&source, &export));
    let path = rig.import_folder().join("source-map.json");
    params["move_list"] = json!({
        "reader":"synthetic-compactor", "preset":"head", "model":{"provider":"stub","model":"m","variant":"synthetic"},
        "source_map":{"path":path,"sha256":write_json(&path, map)}
    });
    (rig, params)
}

async fn import(case: &str, native: &str, map: &Value) -> Rig {
    let (mut rig, params) = setup(case, native, map).await;
    let imported = rig.result(1, "session.import", params).await;
    assert!(imported["list"].is_object(), "{imported}");
    rig
}

#[tokio::test]
async fn moved_reply_method_comes_only_from_the_assistants_own_source_row() {
    let mut map: Value = serde_json::from_str(SOURCE_MAP).unwrap();
    let mut rig = import("reply-method-recorded-move", EXPORT, &map).await;
    assert_display(&mut rig).await;
    // Neither a user stamp nor the stamp of the folded tool result belongs on the answer.
    map["rows"][0]["reply_method"] = json!("text");
    map["rows"][2]["reply_method"] = json!("text");
    map["rows"][3]["reply_method"] = json!("future-method");
    let mut rig = import("reply-method-move", EXPORT, &map).await;
    assert_display(&mut rig).await;
}

/// The word that a reply's plan ended turns with comes from the reply's own row, too: a word, or
/// `null` for a plan that had none. A row without the member stays without a stamp.
#[tokio::test]
async fn moved_end_of_turn_word_comes_only_from_the_assistants_own_source_row() {
    let mut map: Value = serde_json::from_str(SOURCE_MAP).unwrap();
    for (word, case) in [
        (Some(json!("sent")), "turn-end-word-move"),
        (Some(Value::Null), "turn-end-no-word-move"),
        (None, "turn-end-unknown-move"),
    ] {
        let rows = map["rows"].as_array_mut().unwrap();
        for row in rows.iter_mut() {
            // Neither the person's message nor the folded tool result was written under a plan.
            row["turn_end_word"] = json!("done");
        }
        let reply = rows[1].as_object_mut().unwrap();
        match &word {
            Some(word) => reply.insert("turn_end_word".into(), word.clone()),
            None => reply.remove("turn_end_word"),
        };
        let mut rig = import(case, EXPORT, &map).await;
        let page = rig
            .result(1, "session.history", json!({"form":"display"}))
            .await;
        let rows = page["messages"].as_array().unwrap();
        for (index, row) in rows.iter().map(|entry| &entry["row"]).enumerate() {
            let expected = match (row["role"].as_str().unwrap(), index) {
                ("assistant", 1) => word.clone(),
                ("assistant", _) => Some(json!("done")),
                _ => None,
            };
            let expected = expected.filter(|_| broca_protocol::TURN_END_STAMP_SERVED);
            assert_eq!(row.get("turn_end_word"), expected.as_ref(), "{row}");
        }
    }
}

async fn assert_display(rig: &mut Rig) {
    let page = rig
        .result(1, "session.history", json!({"form":"display"}))
        .await;
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 4, "{page}");
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(
            row["row"].get("reply_method"),
            (index == 1).then_some(&json!("say")),
            "{row}"
        );
    }
}

#[tokio::test]
async fn moved_reply_method_legacy_export_has_no_stamps() {
    let map = serde_json::from_str(LEGACY_MAP).unwrap();
    let mut rig = import("reply-method-legacy-move", LEGACY_EXPORT, &map).await;
    for (method, params, before) in [
        (
            "session.read",
            json!({}),
            include_str!("reply_method/legacy-read.reply.json"),
        ),
        (
            "session.history",
            json!({"form":"display"}),
            include_str!("reply_method/legacy-display.reply.json"),
        ),
    ] {
        let frame = rig
            .request(1, json!({"method":method,"params":params}))
            .await;
        assert_eq!(frame.header.ty, FrameType::Response);
        let bytes = std::str::from_utf8(&frame.body).unwrap();
        let page: Value = serde_json::from_str(bytes).unwrap();
        let page = &page["result"];
        // A new destination mints its own incarnation, tool-result mid and cursor digest.
        // Replace only those random values in the captured bytes; don't reserialize the JSON.
        let mut normalized = bytes.to_owned();
        for (value, placeholder) in [
            (&page["incarnation"], "<incarnation>"),
            (&page["messages"][2]["mid"], "<tool-result-mid>"),
            (&page["head"]["digest"], "<digest>"),
        ] {
            if let Some(value) = value.as_str() {
                normalized = normalized.replace(value, placeholder);
            }
        }
        assert_eq!(normalized, before.trim_end(), "{method}");
    }
}

#[tokio::test]
async fn moved_reply_method_refuses_non_string_source_members() {
    let mut map: Value = serde_json::from_str(SOURCE_MAP).unwrap();
    map["rows"][2]["reply_method"] = json!({"say":null});
    let (mut rig, params) = setup("reply-method-invalid-move", EXPORT, &map).await;
    assert_eq!(
        rig.refused(1, "session.import", params).await,
        "import_source_map_invalid"
    );
}
