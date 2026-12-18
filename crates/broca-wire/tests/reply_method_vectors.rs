use cortexkit_role_llm_runner::{
    capabilities,
    describe::check_describe,
    display::DisplayRow,
    live::LiveEvent,
    plan_view::PlanView,
    read::{HeadMeta, ReadMessage},
    send::SendRequest,
    vectors,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

fn vectors() -> Value {
    serde_json::from_str(vectors::file("reply-method.json").unwrap()).unwrap()
}

#[test]
fn reply_method_discovery_and_plan_members_follow_the_published_vectors() {
    let vectors = vectors();
    let describe = &vectors["describe"];
    assert!(check_describe(&describe["accept"])
        .unwrap()
        .declares(capabilities::REPLY_METHOD));
    assert!(!check_describe(&describe["without_group"])
        .unwrap()
        .declares(capabilities::REPLY_METHOD));
    for key in ["without_plans", "without_plan_view"] {
        assert!(check_describe(&describe[key]["answer"]).is_err(), "{key}");
    }
    for writer in [false, true] {
        let actual =
            broca_wire::role::broca_role_describe_with_writers("test", writer, writer, writer);
        let actual = check_describe(&serde_json::to_value(actual).unwrap()).unwrap();
        assert_eq!(
            actual.declares(capabilities::REPLY_METHOD),
            broca_protocol::REPLY_METHOD_SERVED
        );
    }
    for case in vectors["plans"].as_array().unwrap() {
        let request = SendRequest::new("Forecast?", "send-7")
            .with_plan(case["plan"].as_object().unwrap().clone());
        let declared: Vec<String> = serde_json::from_value(case["declared"].clone()).unwrap();
        match request.check_plan(&declared) {
            Ok(()) => {
                assert_eq!(case["accepted"], true);
                assert_eq!(serde_json::to_value(request).unwrap()["plan"], case["plan"]);
            }
            Err(field) => assert_eq!(
                case["refusal"],
                json!({"code":"invalid_params","detail":{"field":field}})
            ),
        }
    }
}

fn round_trip<T: DeserializeOwned + Serialize>(vectors: &Value, group: &str, member: &str) {
    for case in vectors[group].as_array().unwrap() {
        let item: T = serde_json::from_value(case[member].clone()).unwrap();
        assert_eq!(
            serde_json::to_value(item).unwrap(),
            *case.get("encoded").unwrap_or(&case[member]),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn reply_method_wire_values_follow_the_published_vectors() {
    let vectors = vectors();
    round_trip::<DisplayRow>(&vectors, "display_rows", "row");
    round_trip::<LiveEvent>(&vectors, "run_started", "event");
    round_trip::<LiveEvent>(&vectors, "reply_method_changed", "event");
    round_trip::<HeadMeta>(&vectors, "heads", "answer");
    round_trip::<broca_wire::ReadParams>(&vectors, "read_requests", "request");
    round_trip::<ReadMessage>(&vectors, "read_entries", "entry");
    round_trip::<PlanView>(&vectors, "plan_view", "reply");
    for case in vectors["inconsistent_heads"].as_array().unwrap() {
        let head: HeadMeta = serde_json::from_value(case["answer"].clone()).unwrap();
        assert!(!head.snapshot_consistent());
    }
}
