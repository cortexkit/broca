use super::with_account_service_tiers;
use broca_module::chat_parts::PartFolder;
use broca_module::sealed_history::offer::HistoryStores;
use cortexkit_role_llm_runner::capabilities::{
    BILLING_OWNER, CARD_WITHDRAWAL, DECISION_ACCOUNTS_ONLY, FOLLOWS_FOLDER, LIVE_EVENTS,
    ON_SPEND_LIMIT, SELECTED_TURN,
};

fn stores() -> HistoryStores {
    HistoryStores::reading(&[PartFolder {
        store: "thalamus-harness",
        root: "/data".into(),
    }])
}

#[test]
fn served_role_description_pins_the_complete_writer_reply() {
    let mut reply = with_account_service_tiers(broca_wire::broca_role_describe_with_writers(
        "0.0.0-writer-golden",
        true,
        true,
        true,
    ));
    reply.role = stores().declare(reply.role);
    // The service adds these capabilities in this order.
    reply.role.capabilities.extend(
        [
            DECISION_ACCOUNTS_ONLY,
            CARD_WITHDRAWAL,
            BILLING_OWNER,
            ON_SPEND_LIMIT,
            SELECTED_TURN,
            FOLLOWS_FOLDER,
        ]
        .map(Into::into),
    );
    assert!(reply
        .role
        .capabilities
        .windows(2)
        .any(|groups| { groups == [LIVE_EVENTS, broca_wire::SUBSCRIBE_LANES_GROUP] }));
    let bytes = serde_json::to_string(&reply).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/served_role_describe.json");
    if std::env::var_os("BROCA_REGENERATE_ROLE_DESCRIBE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden = std::fs::read_to_string(path).unwrap();
    assert_eq!(bytes, golden);
}

/// Offering `harness_move` and `sealed_history` leaves the other declarations unchanged.
#[test]
fn the_offer_to_move_chats_adds_only_its_two_groups() {
    use cortexkit_role_llm_runner::capabilities::{group_ops, HARNESS_MOVE, SEALED_HISTORY};
    use cortexkit_role_llm_runner::describe::check_describe;
    use serde_json::{json, Value};

    let base = with_account_service_tiers(broca_wire::broca_role_describe_with_writers(
        "0.0.0-writer-golden",
        true,
        true,
        true,
    ));
    let today = serde_json::to_value(base).unwrap();
    let mut offered: Value =
        serde_json::from_str(include_str!("../../tests/golden/served_role_describe.json")).unwrap();
    check_describe(&offered).unwrap_or_else(|problems| panic!("{problems:?}"));
    let groups = offered["capabilities"].as_array().unwrap();
    for group in [LIVE_EVENTS, broca_wire::SUBSCRIBE_LANES_GROUP] {
        assert!(groups.contains(&json!(group)));
    }

    let members = offered.as_object_mut().unwrap();
    assert_eq!(
        members.remove("harness_move"),
        Some(json!({"format": "harness-move/v1", "exports": ["broca"], "imports": ["broca"]}))
    );
    // The names that the reader of parts takes, which reads every store alike, and that of an
    // import that keeps a reply's text.
    let mut readable = broca_session_store::session::readable_features().to_vec();
    if broca_session_loop::compaction::writes_reply_cleaning_6() {
        readable.push("reply-section-signs/v1");
    }
    // Readers refuse the whole answer when a list has more than 64 names, and then no chat can
    // change its runner any more. The contract has to allow more, in the programs that people have
    // installed, before this build may name them.
    assert!(readable.len() <= 60, "{} names", readable.len());
    assert_eq!(
        members.remove("sealed_history"),
        Some(json!({
            "store": "broca",
            "reads": ["broca", "thalamus-harness"],
            "formats": {"broca": readable, "thalamus-harness": readable},
        }))
    );
    let mut take = |list: &str, added: &[&str]| {
        let list = offered.pointer_mut(list).unwrap().as_array_mut().unwrap();
        let from = list.len() - added.len();
        assert_eq!(list.split_off(from), added);
    };
    take(
        "/capabilities",
        &[
            DECISION_ACCOUNTS_ONLY,
            CARD_WITHDRAWAL,
            BILLING_OWNER,
            ON_SPEND_LIMIT,
            SELECTED_TURN,
            FOLLOWS_FOLDER,
        ],
    );
    take("/capabilities", &[HARNESS_MOVE, SEALED_HISTORY]);
    let methods = [HARNESS_MOVE, SEALED_HISTORY].map(|group| group_ops(group).unwrap());
    take("/majors/0/ops", &methods.concat());
    assert_eq!(offered, today);
}

/// With the per-provider map declared, only its own rows offer a level; an empty map offers none.
/// Without the map, a caller falls back to the older per-wire speeds, never to another level.
#[test]
fn only_a_missing_provider_map_falls_back_to_the_older_speeds() {
    use cortexkit_role_llm_runner::service_tier::{check_send_for_provider, ServiceTier};
    use ServiceTier::{Fast, Flex, Priority, Spot, Standard, Ultrafast};

    let wire = "openai.chat_completions";
    let offered = |describe: &broca_wire::RoleDescribeResponse, provider: &str| {
        [Standard, Fast, Ultrafast, Priority, Flex, Spot]
            .into_iter()
            .filter(|level| {
                check_send_for_provider(Some(*level), None, provider, wire, &describe.role).is_ok()
            })
            .collect::<Vec<_>>()
    };
    let legacy = broca_wire::broca_role_describe("test");
    let declared = with_account_service_tiers(legacy.clone());
    assert_eq!(
        offered(&declared, "openai-platform"),
        [Standard, Fast, Ultrafast, Flex]
    );
    assert_eq!(offered(&declared, "example-gateway"), [Standard]);

    let mut empty = declared;
    empty.role.service_tiers_by_provider = Some(Default::default());
    let speeds = offered(&legacy, "openai-platform");
    assert!(
        speeds.contains(&Fast),
        "the older map offers this wire Fast"
    );
    assert!(speeds
        .iter()
        .all(|level| [Standard, Fast, Ultrafast].contains(level)));
    assert_eq!(offered(&empty, "openai-platform"), [Standard]);
}

/// Declaring service tiers adds only the provider map.
#[test]
fn the_provider_map_is_all_the_tier_declaration_adds() {
    let served = serde_json::to_string(&with_account_service_tiers(
        broca_wire::broca_role_describe_with_writers("0.0.0-writer-golden", true, true, true),
    ))
    .unwrap();
    let older = include_str!("../../../broca-wire/tests/golden/role_describe.json");
    let map = served.find(r#""service_tiers_by_provider":"#).unwrap();
    let after = map + served[map..].find(r#""session_class":"#).unwrap();
    assert_eq!(format!("{}{}", &served[..map], &served[after..]), older);
}
