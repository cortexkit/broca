use super::*;

const SOURCE: &str = "claude-opus-5";
const START: u64 = 1_800_000_000_000;

#[derive(Default)]
pub(super) struct ProviderFixture {
    pub(super) refuse_next: bool,
}

impl ProviderFixture {
    pub(super) fn answer(&mut self, request: &Value) -> Vec<u8> {
        let model = request["model"].as_str().expect("model sent to stand-in");
        let mut events = vec![json!({"type":"message_start", "message": {
            "id":"msg_synthetic", "type":"message", "role":"assistant", "content":[],
            "model":model, "usage":{"input_tokens":5,"output_tokens":0}
        }})];
        if std::mem::take(&mut self.refuse_next) {
            assert_eq!(model, SOURCE);
            events.push(json!({"type":"message_delta", "delta": {
                "stop_reason":"refusal", "stop_details":{"type":"refusal", "category":"cyber"}
            }, "usage":{"output_tokens":1}}));
        } else {
            events.extend([
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"Synthetic answer."}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
            ]);
        }
        events.push(json!({"type":"message_stop"}));
        events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes()
    }
}

async fn reply(rig: &Rig, session: &str, method: &str, params: Value) -> (Value, Vec<u8>) {
    let bytes = rig
        .request_bytes(session, method, params)
        .await
        .unwrap_or_else(|refused| panic!("{method}: {}", String::from_utf8_lossy(&refused)));
    let wire: Value = serde_json::from_slice(&bytes).unwrap();
    (wire["result"].clone(), bytes)
}

async fn send_and_settle(rig: &Rig, session: &str, step: u32) {
    let sent = rig
        .raw_send(
            session,
            &format!("synthetic-{session}-{step}"),
            json!({
                "model": {"provider": "anthropic", "model": SOURCE}, "context_limit": 200000,
            }),
        )
        .await
        .unwrap();
    let id = sent["run_id"].as_str().expect("run started");
    let records = rig.finished_run(session, id).await;
    assert!(
        records
            .iter()
            .any(|frame| matches!(&frame.record, Record::RunEnd(end)
        if end.run_id == id && end.reason == broca_protocol::RunFinishReason::Completed)),
        "{records:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_daemon_head_fallback_and_read_samples() {
    let Some(rig) = Rig::start_configured(
        json!({"anthropic_fallbacks":{"mode":"client"}}),
        ROUTING,
        Some(START),
        |routing, vault, upstream| {
            *routing.mode.lock().unwrap() = RoutingMode::Choose {
                account_id: "acct1",
                credential_id: "oauth:anthropic:acct1",
            };
            vault.continuation_accounts = true;
            vault
                .account_ids
                .lock()
                .unwrap()
                .insert("oauth:anthropic:acct1".into(), "acct1".into());
            *upstream.head_fallback.lock().unwrap() = Some(ProviderFixture::default());
        },
    )
    .await
    else {
        return;
    };
    let (describe, _) = reply(&rig, "round-replies", "role.describe", json!({})).await;
    assert!(
        cortexkit_role_llm_runner::describe::check_describe(&describe)
            .unwrap()
            .declares(cortexkit_role_llm_runner::capabilities::HEAD_FALLBACK)
    );
    let refuse_next = || {
        rig.upstream
            .head_fallback
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .refuse_next = true
    };
    refuse_next();
    send_and_settle(&rig, "round-replies", 1).await;
    let (active, active_bytes) = reply(&rig, "round-replies", "session.head", json!({})).await;
    let round = &active["fallback"];
    let deadline = round["until_ms"].as_u64().expect("idle deadline");
    assert_eq!(
        round,
        &json!({
            "requested": format!("anthropic/{SOURCE}"), "answered": format!("anthropic/{MODEL}"),
            "since_ms": START, "until": "idle", "until_ms": deadline,
            "category": "cyber", "remaining_replies": 9,
        })
    );
    assert!(deadline > START);

    send_and_settle(&rig, "round-replies", 2).await;
    let (read, read_bytes) = reply(
        &rig,
        "round-replies",
        "session.read",
        json!({"include_display_facts":true}),
    )
    .await;
    let reasons: Vec<_> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry.get("model_fallback"))
        .cloned()
        .collect();
    let expected = |cause| {
        json!({
            "requested": format!("anthropic/{SOURCE}"), "answered": format!("anthropic/{MODEL}"),
            "by": "client", "cause": cause, "category": "cyber",
        })
    };
    assert_eq!(reasons, [expected("refused_here"), expected("round")]);

    for step in 3..=10 {
        send_and_settle(&rig, "round-replies", step).await;
    }
    let (used_up, used_up_bytes) = reply(&rig, "round-replies", "session.head", json!({})).await;
    assert!(used_up.get("fallback").is_none());

    refuse_next();
    send_and_settle(&rig, "round-idle", 1).await;
    let (before, _) = reply(&rig, "round-idle", "session.head", json!({})).await;
    let idle = before["fallback"]["until_ms"]
        .as_u64()
        .expect("idle deadline for second session");
    std::fs::write(
        rig.state_root.join("test-clock"),
        json!({"now_ms": idle + 1}).to_string(),
    )
    .unwrap();
    let idle_bytes =
        broca_test_support::wait_until("idle refusal round disappears from head", || async {
            let (head, bytes) = reply(&rig, "round-idle", "session.head", json!({})).await;
            if head.get("fallback").is_none() {
                Ok(bytes)
            } else {
                Err(head.to_string())
            }
        })
        .await;

    if let Some(directory) = std::env::var_os("BROCA_HEAD_FALLBACK_SAMPLES") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        for (name, bytes) in [
            ("session-head-idle.json", active_bytes),
            ("session-head-used-up.json", used_up_bytes),
            ("session-head-idle-passed.json", idle_bytes),
            ("session-read-display-facts.json", read_bytes),
        ] {
            std::fs::write(directory.join(name), bytes).unwrap();
        }
    }
}
