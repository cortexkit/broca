use super::*;

const EXPORT: &str = include_str!("reply_method/native-export.json");
const LEGACY_EXPORT: &str = include_str!("reply_method/native-export-legacy.json");
const SOURCE_MAP: &str = include_str!("reply_method/source-map.json");
const LEGACY_MAP: &str = include_str!("reply_method/source-map-legacy.json");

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
