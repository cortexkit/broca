use super::with_account_service_tiers;

#[test]
fn served_role_description_pins_the_complete_writer_reply() {
    let reply = with_account_service_tiers(broca_wire::broca_role_describe_with_writers(
        "0.0.0-writer-golden",
        true,
        crate::RETENTION_WRITER_ENABLED,
        true,
    ));
    let bytes = serde_json::to_string(&reply).unwrap();
    let golden = include_str!("../../tests/golden/served_role_describe.json");
    assert_eq!(bytes, golden);
}
