use crate::codec::{DecodeErrorKind, Message as _};
use crate::record::{Record, Redo, Resumed};
use broca_protocol::ids::ToolCallId;

crate::message! {
    @fixture
    #[derive(Debug, serde::Serialize)]
    struct PreviousResumed {
        1 req run_id: String,
        2 req resumed_from_seq: u64,
        3 req messages: u64,
        4 req model_steps: u64,
        5 req tool_results: u64,
        6 rep redone: Redo,
        7 rep indeterminate: ToolCallId,
    }
}

const LEGACY: &[u8] = b"\x12\x0esynthetic-turn\x20\x39\x30\x0c\x40\x05\x50\x02";
// Field 8, varint with the must-understand bit: key 0x88 encoded as 0x88 0x01.
const FALSE: &[u8] = b"\x88\x01\x00";
const TRUE: &[u8] = b"\x88\x01\x01";

#[test]
fn spending_resume_bytes_preserve_three_distinct_values_without_changing_json() {
    let previous = PreviousResumed {
        run_id: "synthetic-turn".into(),
        resumed_from_seq: 57,
        messages: 12,
        model_steps: 5,
        tool_results: 2,
        redone: vec![],
        indeterminate: vec![],
    };
    assert_eq!(previous.encode(), LEGACY);
    assert_eq!(PreviousResumed::decode(LEGACY).unwrap().encode(), LEGACY);
    let legacy_json = serde_json::to_value(previous).unwrap();
    let mut legacy_record_json = legacy_json.clone();
    legacy_record_json["kind"] = serde_json::json!("Resumed");
    for (terminal_batch, suffix) in [(None, &[][..]), (Some(false), FALSE), (Some(true), TRUE)] {
        let resume = Resumed {
            run_id: "synthetic-turn".into(),
            resumed_from_seq: 57,
            messages: 12,
            model_steps: 5,
            tool_results: 2,
            redone: vec![],
            indeterminate: vec![],
            terminal_batch,
        };
        assert_eq!(serde_json::to_value(&resume).unwrap(), legacy_json);
        let record = Record::Resumed(resume);
        assert_eq!(serde_json::to_value(&record).unwrap(), legacy_record_json);
        let body = [LEGACY, suffix].concat();
        assert_eq!(record.kind(), 93);
        assert_eq!(record.encode_body(), body);
        let decoded = Record::decode(93, &body).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.encode_body(), body);
        if terminal_batch.is_some() {
            assert_eq!(
                PreviousResumed::decode(&body).unwrap_err().kind,
                DecodeErrorKind::MustUnderstand { field: 8 }
            );
        }
    }
}

#[test]
fn spending_resume_codec_refuses_malformed_marks() {
    for (suffix, kind) in [
        (
            &b"\x88\x01\x02"[..],
            DecodeErrorKind::BadValue("bool other than 0 or 1"),
        ),
        (&b"\x88\x01\x00\x88\x01\x01"[..], DecodeErrorKind::Duplicate),
        (
            &b"\x80\x01\x00"[..],
            DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration"),
        ),
    ] {
        assert_eq!(
            Record::decode(93, &[LEGACY, suffix].concat())
                .unwrap_err()
                .kind,
            kind
        );
    }
}
