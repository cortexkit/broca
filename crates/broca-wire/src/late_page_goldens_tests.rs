use super::*;
fn page(key: &str, id: &str, text: &str, next: Option<&str>) -> SessionReadResponse {
    let mut page: SessionReadResponse = serde_json::from_str(
        r#"{"history_version":1,"incarnation":"00112233445566778899aabbccddeeff","messages":[],"lineage_state":{"last_run_id":"r","state":"interrupted"}}"#,
    )
    .unwrap();
    page.late_approvals = Some(vec![LateApprovalView {
        call_key: key.into(),
        elicitation_id: id.into(),
        decision: "approved".into(),
        outcome: Some("completed".into()),
        result: Some(broca_protocol::ToolResult {
            tool_call_id: broca_protocol::ToolCallId("c".into()),
            output: broca_protocol::content::ToolOutput::Text { text: text.into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        }),
    }]);
    page.next_late_after = next.map(String::from);
    page
}
fn pin<T: Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
    value: T,
    golden: &str,
    digest: &str,
) {
    use sha2::{Digest, Sha256};
    let golden = golden.trim();
    assert_eq!(format!("{:x}", Sha256::digest(golden)), digest);
    assert_eq!(serde_json::to_string(&value).unwrap(), golden);
    assert_eq!(serde_json::from_str::<T>(golden).unwrap(), value);
}
#[test]
fn late_default_page_golden() {
    pin(
        page("l:4", "el-1", "late-one", Some("l:4")),
        include_str!("../tests/golden/session_read.late_default.json"),
        "4419a30b34e92accd3376e81e7a4bd876f51ff3ce9b24fb36a51e873ac4b16f8",
    );
}
#[test]
fn late_continuation_page_golden() {
    pin(
        page("l:5", "el-2", "late-two", Some("l:5")),
        include_str!("../tests/golden/session_read.late_continuation.json"),
        "e621d4b3643b9d4648a8f83698cb168f8b409bd61da1c6df9e64e7058b8626e6",
    );
}
#[test]
fn late_final_page_golden() {
    pin(
        page("l:6", "el-3", "late-three", None),
        include_str!("../tests/golden/session_read.late_final.json"),
        "ce62fb255d06daa2747bec0b9491b2af8c962f48f1c9dfcdfd7200a2c465095c",
    );
}
#[test]
fn late_bad_cursor_golden() {
    pin(
        InvalidLateCursor::new("gone:1"),
        include_str!("../tests/golden/session_read.late_bad_cursor.json"),
        "b9fbfb59a40ebcaa79108eef3a67ce9966deac61d1a1d3cb48e925ea6ed360b6",
    );
}
#[test]
fn late_after_is_optional_and_stable() {
    let params: ReadParams = serde_json::from_str(r#"{"late_after":"l:4"}"#).unwrap();
    assert_eq!(params.late_after.as_deref(), Some("l:4"));
    assert_eq!(
        serde_json::to_string(&params).unwrap(),
        r#"{"late_after":"l:4"}"#
    );
}
