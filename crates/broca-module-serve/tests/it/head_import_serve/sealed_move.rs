use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_wire::head_import::{MoveListPageReply, OP_HARNESS_MOVE_LIST_PAGE};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt as _;

const PAGE: &str = OP_HARNESS_MOVE_LIST_PAGE;

mod adopt_import;
mod imported_display;
mod reply_method;

fn write_json(path: &Path, value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap();
    std::fs::write(path, &bytes).unwrap();
    format!("{:x}", sha2::Sha256::digest(&bytes))
}

fn move_params(rig: &Rig, extra: usize) -> Value {
    move_params_with_export(rig, extra, serde_json::from_slice(&export()).unwrap())
}

fn move_params_with_export(rig: &Rig, extra: usize, mut export: Value) -> Value {
    let mut params = rig.import_params("move-1");
    let messages = export["messages"].as_array_mut().unwrap();
    messages.insert(2, json!({"id":"msg_idle","type":"idle"}));
    for i in 0..extra {
        messages.push(json!({"id":format!("msg_synthetic_{i}"),"type":"user","text":"More."}));
    }
    let mut rows: Vec<_> = messages
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let id = row["id"].as_str().unwrap();
            let old_mid = if i < 4 {
                format!("old_{id}")
            } else {
                format!("old_{id}_{}", "x".repeat(450))
            };
            json!({"id":id,"source_mid":old_mid,"source_entry":i + 1 + usize::from(i > 1)})
        })
        .collect();
    rows.insert(
        2,
        json!({"id":null,"source_mid":"old_folded","source_entry":3,"merged_into":"msg_a1"}),
    );
    let map =
        json!({"source":{"harness":"claude-code","session":"synthetic-old-session"},"rows":rows});
    let path = rig.import_folder().join("source-map.json");
    params["move_list"] = json!({
        "reader":"synthetic-compactor", "preset":"head", "model":{"provider":"stub","model":"m","variant":"synthetic"},
        "source_map":{"path":path,"sha256":write_json(&path, &map)}
    });
    let source = PathBuf::from(params["source"]["path"].as_str().unwrap());
    params["source"]["sha256"] = json!(write_json(&source, &export));
    params
}

fn body(frame: Frame, kind: FrameType) -> Value {
    assert_eq!(
        frame.header.ty,
        kind,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    serde_json::from_slice(&frame.body).unwrap()
}

fn recording() -> Option<PathBuf> {
    std::env::var_os("BROCA_MOVE_SAMPLES_DIR").map(PathBuf::from)
}

async fn request(rig: &mut Rig, channel: u16, method: &str, sample: &str, params: Value) -> Frame {
    if let Some(dir) = recording() {
        rig.sample(&dir, channel, method, sample, params).await
    } else {
        rig.request(channel, json!({"method":method,"params":params}))
            .await
    }
}

async fn page(
    rig: &mut Rig,
    id: &str,
    offset: u64,
    limit: u64,
    sample: Option<&str>,
) -> MoveListPageReply {
    let args = json!({"list_id":id,"offset":offset,"limit":limit});
    let frame = if let Some(sample) = sample {
        request(rig, 3, PAGE, sample, args).await
    } else {
        rig.request(3, json!({"method":PAGE,"params":args})).await
    };
    let page: MoveListPageReply = serde_json::from_value(body(frame, FrameType::Response)).unwrap();
    assert_eq!(page.list_id, id);
    assert_eq!(page.offset, offset);
    page
}

async fn missing_list(rig: &mut Rig, id: &str, sample: &str) {
    let frame = request(
        rig,
        3,
        PAGE,
        sample,
        json!({"list_id":id,"offset":0,"limit":10}),
    )
    .await;
    assert_eq!(
        body(frame, FrameType::Error)["code"],
        "harness_move_list_gone"
    );
}

#[tokio::test]
async fn sealed_move_pages_survive_store_reopen() {
    let mut rig = Rig::start("sealed-move-large").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 2300);
    let call = json!({"method":"session.import","params":params});
    let first = rig.request(1, call.clone()).await;
    let imported = body(first.clone(), FrameType::Response);
    let list = &imported["result"]["list"];
    let id = list["id"].as_str().unwrap();
    let size = list["bytes"].as_u64().unwrap();
    assert!(size > 1_048_576, "{list}");
    assert_eq!(list["messages"], 2306);
    for path in [
        &params["source"]["path"],
        &params["move_list"]["source_map"]["path"],
    ] {
        assert!(!Path::new(path.as_str().unwrap()).exists(), "{path}");
    }
    assert_eq!(rig.request(1, call.clone()).await.body, first.body);
    let dir = rig.dir.clone();
    rig.remove_on_drop = false;
    rig.writer.shutdown().await.unwrap();
    (&mut rig._serve).await.unwrap().unwrap();
    assert!(
        rig.registry.stop_and_seal().await,
        "the first writer must release its lease before store reopen"
    );
    drop(rig);

    let mut rig = Rig::open(dir).await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let replay = rig.request(1, call).await;
    assert_eq!(
        replay.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&replay.body)
    );
    assert_eq!(replay.body, first.body);
    rig.bind_compactor(3).await;
    let mut bytes = Vec::new();
    // The second read crosses an object boundary at an unaligned range.
    let mut offset = 0;
    for limit in [1_000_000, 10_000_000, 10_000_000] {
        let reply = page(&mut rig, id, offset, limit, None).await;
        let decoded = STANDARD.decode(reply.data_base64).unwrap();
        assert_eq!(
            decoded.len() as u64,
            (size - offset).min(limit.min(1_048_576))
        );
        bytes.extend(decoded);
        offset = bytes.len() as u64;
        assert_eq!(reply.next_offset, (offset < size).then_some(offset));
        if offset == size {
            break;
        }
    }
    assert_eq!(bytes.len() as u64, size);
    assert_eq!(
        format!("{:x}", sha2::Sha256::digest(&bytes)),
        list["sha256"].as_str().unwrap()
    );
    let capped = page(&mut rig, id, 0, u64::MAX, None).await;
    assert_eq!(
        STANDARD.decode(capped.data_base64).unwrap().len(),
        1_048_576
    );
    assert_eq!(capped.next_offset, Some(1_048_576));
}

#[tokio::test]
async fn sealed_move_pages_require_reader_and_end_on_release() {
    let mut rig = Rig::start("sealed-move-release").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 0);
    if let Some(dir) = recording() {
        std::fs::copy(
            params["move_list"]["source_map"]["path"].as_str().unwrap(),
            dir.join("source-map.json"),
        )
        .unwrap();
        std::fs::copy(
            params["source"]["path"].as_str().unwrap(),
            dir.join("opencode2-export.json"),
        )
        .unwrap();
    }
    let imported = request(&mut rig, 1, "session.import", "sealed", params.clone()).await;
    let imported = body(imported, FrameType::Response);
    let list = &imported["result"]["list"];
    let id = list["id"].as_str().unwrap();
    let size = list["bytes"].as_u64().unwrap();
    let stranger = rig
        .bind_reply(
            2,
            stranger(),
            Some(stamp(core())),
            Some([("compaction-runner".into(), "v1".into())].into()),
        )
        .await;
    if let Some(dir) = recording() {
        std::fs::write(
            dir.join("compaction-runner.wrong_reader.error.json"),
            &stranger.body,
        )
        .unwrap();
    }
    let refused = body(stranger, FrameType::Error);
    assert_eq!(refused["code"], "compaction_not_permitted", "{refused}");
    rig.bind_compactor(3).await;
    missing_list(&mut rig, "unknown-list-id", "unknown").await;
    let budget = size.div_ceil(3);
    let mut bytes = Vec::new();
    for (index, label) in ["first", "middle", "last"].into_iter().enumerate() {
        let reply = page(&mut rig, id, index as u64 * budget, budget, Some(label)).await;
        assert_eq!(
            reply.next_offset,
            (index != 2).then_some((index as u64 + 1) * budget)
        );
        bytes.extend(STANDARD.decode(reply.data_base64).unwrap());
    }
    assert_eq!(
        format!("{:x}", sha2::Sha256::digest(&bytes)),
        list["sha256"].as_str().unwrap()
    );
    if let Some(dir) = recording() {
        std::fs::write(dir.join("sealed-list.json"), &bytes).unwrap();
    }
    let mut sealed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        sealed["session"],
        json!({"runner":"broca","harness":"runner","session":"head"})
    );
    assert_eq!(sealed["model"], json!({"provider":"stub","model":"m"}));
    assert_eq!(sealed["source_harness"], "claude-code");
    assert_eq!(sealed["source_session"], "synthetic-old-session");
    assert_eq!(sealed["source_runner_entries"], true);
    assert_eq!(sealed["tag_floor"], 40);
    assert!(sealed.get("project").is_none());
    assert_eq!(sealed["newest"], imported["result"]["newest"]);
    for part in sealed["messages"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .filter_map(|row| row.get_mut("parts").and_then(Value::as_array_mut))
        .flatten()
    {
        if part["kind"] == "tool_result" {
            assert!(
                part.get("edit_id").is_none() && part.get("digest").is_none(),
                "{part}"
            );
        } else {
            assert_eq!(part["edit_id"], part["part"], "{part}");
            assert!(part["digest"].is_string(), "{part}");
            let members = part.as_object_mut().unwrap();
            members.remove("edit_id");
            members.remove("digest");
        }
    }
    let added = &imported["result"]["moves"]["rows"][2]["mid"];
    let text = json!([{"part":"0","kind":"text"}]);
    assert_eq!(
        sealed["messages"],
        json!([
            {"mid":"msg_u1","entry":1,"source_mid":"old_msg_u1","source_entry":1,
             "numbers":[{"part":0,"number":41}],"parts":text},
            {"mid":"msg_a1","entry":2,"source_mid":"old_msg_a1","source_entry":2,
             "numbers":[{"part":0,"number":42},{"part":1,"number":43}],
             "parts":[{"part":"0","kind":"text"},{"part":"1","kind":"tool_call","call_id":"call_1"}]},
            {"mid":added,"entry":3,"source_entry":null,"added":true,
             "parts":[{"part":"0","kind":"tool_result"}]},
            {"mid":"old_folded","entry":null,"source_mid":"old_folded","source_entry":3,"merged_into":2},
            {"mid":"old_msg_idle","entry":null,"source_mid":"old_msg_idle","source_entry":4},
            {"mid":"msg_a2","entry":4,"source_mid":"old_msg_a2","source_entry":5,
             "numbers":[{"part":0,"number":44}],"parts":text}
        ])
    );
    // The receipt grants the new reader just list access, not general transcript access.
    assert_eq!(
        rig.refused(3, "session.entries", json!({"select":{"by":"after"}}))
            .await,
        "compaction_not_permitted"
    );
    let released = rig.result(1, "session.release", json!({})).await;
    // Paging must stop on release, even if retention has not deleted the session yet.
    assert!(
        matches!(released["state"].as_str(), Some("pending" | "deleted")),
        "{released}"
    );
    missing_list(&mut rig, id, "released").await;
}

#[tokio::test]
async fn sealed_move_refuses_unmatched_source_map_and_changed_payload() {
    let mut rig = Rig::start("sealed-move-map").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 0);
    let path = PathBuf::from(params["move_list"]["source_map"]["path"].as_str().unwrap());
    let map: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for (case, field, value) in [
        (
            "missing_export_in_source_map",
            "id",
            json!("unknown_export_id"),
        ),
        ("merge_target_is_dropped", "merged_into", json!("msg_u1")),
    ] {
        let mut bad = map.clone();
        if case == "merge_target_is_dropped" {
            // The source map claims a row was folded into a row the importer skips.
            bad["rows"].as_array_mut().unwrap().swap(2, 3);
            bad["rows"][2]["source_entry"] = json!(3);
            bad["rows"][3]["source_entry"] = json!(4);
            bad["rows"][3][field] = json!("msg_idle");
        } else {
            bad["rows"][0][field] = value;
        }
        let mut invalid = params.clone();
        invalid["move_list"]["source_map"]["sha256"] = json!(write_json(&path, &bad));
        let frame = request(&mut rig, 1, "session.import", case, invalid).await;
        assert_eq!(
            body(frame, FrameType::Error)["code"],
            "import_source_map_invalid"
        );
        assert!(path.exists());
    }
    write_json(&path, &map);
    assert!(rig.result(1, "session.import", params.clone()).await["list"].is_object());
    for field in ["preset", "source_map"] {
        let mut changed = params.clone();
        if field == "preset" {
            changed["move_list"]["preset"] = json!("other");
        } else {
            changed["move_list"]["source_map"]["sha256"] = json!("0".repeat(64));
        }
        let refusal = request(
            &mut rig,
            1,
            "session.import",
            &format!("changed_{field}"),
            changed,
        )
        .await;
        assert_eq!(body(refusal, FrameType::Error)["code"], "send_id_reuse");
    }
}

#[tokio::test]
async fn sealed_move_tag_checkpoint_is_checked_without_changing_install_replays() {
    let mut rig = Rig::start("sealed-move-checkpoint").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = rig.import_params("install-checkpoint");
    rig.result(1, "session.import", params).await;
    // Three text parts and one call take the numbers above 40. The tool result takes none.
    let good = json!({"view":view(1), "tag_checkpoint":44});
    let bad = json!({"view":view(1), "tag_checkpoint":43});
    let frame = request(
        &mut rig,
        1,
        "session.install_view",
        "wrong_checkpoint",
        bad.clone(),
    )
    .await;
    let error = body(frame, FrameType::Error);
    assert_eq!(error["code"], "tag_checkpoint_mismatch");
    assert_eq!(error["detail"], json!({"expected":44,"sent":43}));
    let frame = request(&mut rig, 1, "session.install_view", "checked", good.clone()).await;
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    assert_eq!(
        rig.request(1, json!({"method":"session.install_view","params":good}))
            .await
            .body,
        frame.body
    );
    assert_eq!(
        rig.refused(1, "session.install_view", bad).await,
        "tag_checkpoint_mismatch"
    );
}

fn first_send(model: Value, preset: &str) -> Value {
    let mut plan = head_plan();
    plan.as_object_mut().unwrap().remove("model");
    plan["compaction_item"]["preset"] = json!(preset);
    json!({"prompt":"Continue after the move.","send_id":"first-owner","model":model,"plan":plan})
}

#[tokio::test]
async fn sealed_move_first_send_requires_model_variant_and_preset_and_ends_paging() {
    let mut rig = Rig::start("sealed-move-start").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 0);
    let imported = rig.result(1, "session.import", params).await;
    rig.bind_compactor(3).await;
    let head = rig.result(1, "session.head", json!({})).await;
    let model = json!({"provider":"stub","model":"m","variant":"synthetic"});
    for (name, sent, preset) in [
        (
            "other_model",
            json!({"provider":"stub","model":"other","variant":"synthetic"}),
            "head",
        ),
        (
            "other_variant",
            json!({"provider":"stub","model":"m","variant":"other"}),
            "head",
        ),
        ("other_preset", model.clone(), "other"),
    ] {
        let frame = request(
            &mut rig,
            1,
            "session.send",
            name,
            first_send(sent.clone(), preset),
        )
        .await;
        let mismatch = body(frame, FrameType::Error);
        assert_eq!(mismatch["code"], "move_model_mismatch", "{mismatch}");
        assert_eq!(
            mismatch["detail"]["sealed"],
            json!({"model":model,"preset":"head"})
        );
        assert_eq!(
            mismatch["detail"]["sent"],
            json!({"model":sent,"preset":preset})
        );
        assert_eq!(rig.result(1, "session.head", json!({})).await, head);
    }
    assert!(rig.runner.calls.lock().unwrap().is_empty());
    let id = imported["list"]["id"].as_str().unwrap();
    let page = page(&mut rig, id, 0, 1_048_576, None).await;
    let list: Value = serde_json::from_slice(&STANDARD.decode(page.data_base64).unwrap()).unwrap();
    let sent = request(
        &mut rig,
        1,
        "session.send",
        "matching_move",
        first_send(model, "head"),
    )
    .await;
    assert_eq!(
        sent.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&sent.body)
    );
    missing_list(&mut rig, id, "started").await;
    broca_test_support::wait_until("Setup for the first owner run", || async {
        let setups = rig.runner.setups.lock().unwrap();
        let setup = setups
            .first()
            .ok_or_else(|| "waiting for Setup".to_owned())?;
        for field in ["context_window", "output_reserve", "rules"] {
            assert_eq!(setup[field], list[field], "{field}");
        }
        Ok(())
    })
    .await;
}

/// A move that this runner can't take leaves a session behind that its coordinator gives back.
/// The name is free again, and the same chat moves there once its model can be found.
#[tokio::test]
async fn a_refused_moves_session_is_released_and_its_name_used_again() {
    // Keep the empty destination open longer than the two request deadlines.
    let rig = Rig::start_with_idle("sealed-move-refused", Duration::from_secs(60)).await;
    refused_move_and_reuse(rig, false).await;
}

#[tokio::test]
async fn a_refused_move_released_after_idle_cleanup_is_already_absent() {
    let rig = Rig::start("sealed-move-idle").await;
    refused_move_and_reuse(rig, true).await;
}

async fn refused_move_and_reuse(mut rig: Rig, after_idle: bool) {
    rig.registry.set_retention_service(Arc::new(
        broca_module::retention::RetentionService::new(
            &rig.dir,
            Arc::new(FileLeaseStore::new(rig.dir.join("leases"))),
        )
        .unwrap(),
    ));
    rig.bind(1, core(), Some(stamp(core()))).await;
    let params = move_params(&rig, 0);
    let onto = |model: &str| {
        let mut params = params.clone();
        params["move_list"]["model"] = json!({"provider":"stub","model":model});
        json!({"method":"session.import","params":params})
    };

    let refused = body(rig.request(1, onto("unlisted")).await, FrameType::Error);
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(refused["message"], "no such model", "{refused}");
    assert_eq!(refused["detail"], json!({"field":"move_list.model"}));
    // Closing an untouched destination discards it. Only a release that wins
    // that race can report that it deleted the session itself.
    let first = if after_idle {
        broca_test_support::wait_until("empty import destination closed", || async {
            let slots = rig.registry.slot_counts();
            if slots.open + slots.opening + slots.closing == 0 {
                Ok(())
            } else {
                Err(format!("waiting for idle close: {slots:?}"))
            }
        })
        .await;
        "absent"
    } else {
        assert_eq!(rig.registry.slot_counts().open, 1);
        "deleted"
    };
    for state in [first, "absent"] {
        let released = rig.result(1, "session.release", json!({})).await;
        assert_eq!(released, json!({"state":state}));
    }

    let later = body(rig.request(1, onto("not-yet")).await, FrameType::Error);
    assert_eq!(later["code"], "transient", "{later}");
    let imported = body(rig.request(1, onto("m")).await, FrameType::Response);
    assert!(imported["result"]["list"].is_object(), "{imported}");
    // It is the caller's now, and holds the chat.
    let page = rig.result(1, "session.read", json!({})).await;
    assert!(!page["messages"].as_array().unwrap().is_empty(), "{page}");
}

#[tokio::test]
async fn legacy_file_import_reply_keeps_its_bytes_without_move_list() {
    let mut rig = Rig::start("sealed-move-legacy-pin").await;
    rig.bind(1, core(), Some(stamp(core()))).await;
    let mut params = rig.import_params("legacy-pin");
    let source = PathBuf::from(params["source"]["path"].as_str().unwrap());
    let hash = write_json(
        &source,
        &json!({"info":{},"messages":[{"id":"msg_legacy","type":"user","text":"Hello."}]}),
    );
    params["source"]["sha256"] = json!(hash);
    let frame = rig
        .request(1, json!({"method":"session.import","params":params}))
        .await;
    let current = body(frame.clone(), FrameType::Response);
    let incarnation = current["result"]["incarnation"].as_str().unwrap();
    assert_eq!(incarnation.len(), 32);
    let expected = include_str!("../../golden/file_import.legacy_reply.json")
        .trim_end()
        .replace("INCARNATION", incarnation);
    assert_eq!(std::str::from_utf8(&frame.body).unwrap(), expected);
}
