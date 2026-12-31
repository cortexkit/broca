use serde_json::json;

use super::ModelMoment::{NextRun, NextStep};
use super::{ModelMoment, ModelTiming, SessionRefresh};
use crate::codec::{put_varint, DecodeError, DecodeErrorKind, Message, Wire};
use crate::held::HeldBytes;
use crate::record::Record;

const LEGACY_REFRESH: &[u8] =
    b"\x10\x02\x22\x0bimmediately\x30\x01\x40\x01\x82\x01\x01p\x9a\x01\x04note";
const PRIVATE_BASIS: &str = "synthetic-choice-basis-unique-to-this-record";

fn untimed_refresh() -> SessionRefresh {
    SessionRefresh {
        generation: 2,
        policy: "immediately".into(),
        run_in_progress: true,
        applies_from_next_run: true,
        setup: vec![],
        manifest: None,
        selection: None,
        refetch: vec!["p".into()],
        system_note: Some("note".into()),
        accepted_at_ms: None,
        model_timing: None,
    }
}

fn accepted_refresh() -> SessionRefresh {
    SessionRefresh {
        // Only provider and model are checked, not the catalog or other members.
        selection: Some(json!({"provider": "synthetic", "model": "model", "extra": [false]})),
        accepted_at_ms: Some(0),
        ..untimed_refresh()
    }
}

fn timing(requested: ModelMoment, basis: Option<String>, effective: ModelMoment) -> ModelTiming {
    ModelTiming {
        requested,
        basis,
        effective,
    }
}

fn decode_error(refresh: SessionRefresh) -> DecodeError {
    Record::decode(74, &Record::SessionRefresh(refresh).encode_body()).unwrap_err()
}

#[test]
fn untimed_refresh_keeps_its_original_bytes_and_json() {
    let refresh = untimed_refresh();
    let json = json!({
        "generation": 2,
        "policy": "immediately",
        "run_in_progress": true,
        "applies_from_next_run": true,
        "setup": [],
        "manifest": null,
        "selection": null,
        "refetch": ["p"],
        "system_note": "note",
        "accepted_at_ms": null
    });
    assert_eq!(serde_json::to_value(&refresh).unwrap(), json);
    let record = Record::SessionRefresh(refresh);
    assert_eq!(record.encode_body(), LEGACY_REFRESH);
    assert_eq!(Record::decode(74, LEGACY_REFRESH).unwrap(), record);
}

#[test]
fn model_timing_pins_the_numbered_field_and_moment_values() {
    let mut refresh = accepted_refresh();
    let mut bytes = refresh.encode();
    // Field 11 is length-delimited. Only the outer field carries the must-understand bit.
    bytes.extend_from_slice(b"\xba\x01\x07\x10\x01\x22\x01x\x30\x02");
    refresh.model_timing = Some(timing(NextStep, Some("x".into()), NextRun));
    let record = Record::SessionRefresh(refresh);
    assert_eq!(Record::decode(74, &bytes).unwrap(), record);
    assert_eq!(record.encode_body(), bytes);
}

#[test]
fn model_timing_round_trips_valid_choices_and_unicode_boundaries() {
    for (model_timing, run_in_progress, applies_from_next_run) in [
        (timing(NextRun, None, NextRun), false, false),
        (timing(NextStep, None, NextRun), true, false),
        (timing(NextStep, Some("é".into()), NextStep), true, true),
        (
            timing(NextStep, Some("𐐷".repeat(200)), NextStep),
            true,
            false,
        ),
        (
            timing(NextStep, Some("stale basis".into()), NextRun),
            false,
            false,
        ),
    ] {
        let record = Record::SessionRefresh(SessionRefresh {
            model_timing: Some(model_timing),
            run_in_progress,
            applies_from_next_run,
            ..accepted_refresh()
        });
        assert_eq!(Record::decode(74, &record.encode_body()).unwrap(), record);
    }
}

#[test]
fn model_timing_refuses_invalid_basis_and_moment_combinations() {
    for (label, model_timing, run_in_progress, at) in [
        (
            "empty basis",
            timing(NextStep, Some(String::new()), NextRun),
            true,
            "ModelTiming.basis",
        ),
        (
            "201 Unicode scalars",
            timing(NextStep, Some("𐐷".repeat(201)), NextRun),
            true,
            "ModelTiming.basis",
        ),
        (
            "basis with next-run request",
            timing(NextRun, Some(PRIVATE_BASIS.into()), NextRun),
            true,
            "ModelTiming.basis",
        ),
        (
            "effective next step without a next-step request",
            timing(NextRun, None, NextStep),
            true,
            "ModelTiming.effective",
        ),
        (
            "effective next step without basis",
            timing(NextStep, None, NextStep),
            true,
            "ModelTiming.effective",
        ),
        (
            "effective next step without a run in progress",
            timing(NextStep, Some(PRIVATE_BASIS.into()), NextStep),
            false,
            "ModelTiming.effective",
        ),
    ] {
        let error = decode_error(SessionRefresh {
            model_timing: Some(model_timing),
            run_in_progress,
            ..accepted_refresh()
        });
        assert_eq!(error.at, at, "{label}");
        assert!(
            matches!(error.kind, DecodeErrorKind::BadValue(_)),
            "{label}"
        );
    }
}

#[test]
fn model_timing_requires_an_acceptance_time_and_named_selection() {
    let timed = SessionRefresh {
        model_timing: Some(timing(NextRun, None, NextRun)),
        ..accepted_refresh()
    };
    let error = decode_error(SessionRefresh {
        accepted_at_ms: None,
        ..timed.clone()
    });
    assert_eq!(error.at, "SessionRefresh.accepted_at_ms");
    for selection in [
        None,
        Some(json!(null)),
        Some(json!(["p", "m"])),
        Some(json!({"model": "m"})),
        Some(json!({"provider": "p"})),
        Some(json!({"provider": "", "model": "m"})),
        Some(json!({"provider": "p", "model": ""})),
        Some(json!({"provider": false, "model": "m"})),
        Some(json!({"provider": "p", "model": 7})),
    ] {
        let error = decode_error(SessionRefresh {
            selection,
            ..timed.clone()
        });
        assert_eq!(error.at, "SessionRefresh.selection");
        assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));
    }
}

#[test]
fn malformed_numbered_model_timing_does_not_decode_as_absent() {
    let bytes = accepted_refresh().encode();
    for (field, expected) in [
        (
            &b"\xb8\x01\x00"[..],
            DecodeErrorKind::WrongWire {
                expected: Wire::Len,
                found: Wire::Varint,
            },
        ),
        (
            &b"\xb2\x01\x04\x10\x02\x30\x02"[..],
            DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration"),
        ),
    ] {
        let error = Record::decode(74, &[bytes.as_slice(), field].concat()).unwrap_err();
        assert_eq!(
            error,
            DecodeError::new("SessionRefresh.model_timing", expected)
        );
    }

    for (nested, at, expected) in [
        (
            &b"\x30\x02"[..],
            "ModelTiming.requested",
            DecodeErrorKind::Missing,
        ),
        (
            &b"\x10\x02"[..],
            "ModelTiming.effective",
            DecodeErrorKind::Missing,
        ),
        (
            &b"\x10\x00\x30\x02"[..],
            "ModelMoment",
            DecodeErrorKind::UnknownVariant(0),
        ),
        (
            &b"\x10\x02\x30\x03"[..],
            "ModelMoment",
            DecodeErrorKind::UnknownVariant(3),
        ),
        (
            &b"\x18\x02\x30\x02"[..],
            "ModelTiming.requested",
            DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration"),
        ),
        (
            &b"\x10\x01\x22\x01\xff\x30\x02"[..],
            "string",
            DecodeErrorKind::BadUtf8,
        ),
    ] {
        let mut body = bytes.clone();
        body.extend_from_slice(b"\xba\x01");
        put_varint(&mut body, nested.len() as u64);
        body.extend_from_slice(nested);
        assert_eq!(
            Record::decode(74, &body).unwrap_err(),
            DecodeError::new(at, expected)
        );
    }
}

#[test]
fn model_timing_keeps_basis_in_storage_and_out_of_diagnostics() {
    let mut refresh = accepted_refresh();
    let untimed_heap = refresh.heap_bytes();
    let basis = PRIVATE_BASIS.to_owned();
    let basis_heap = basis.capacity();
    refresh.model_timing = Some(timing(NextStep, Some(basis), NextRun));
    assert_eq!(refresh.heap_bytes(), untimed_heap + basis_heap);
    let record = Record::SessionRefresh(refresh.clone());
    assert_eq!(Record::decode(74, &record.encode_body()).unwrap(), record);
    let debug = format!("{record:?}");
    assert!(debug.contains("requested: NextStep"));
    assert!(debug.contains("effective: NextRun"));
    assert!(!debug.contains("basis"));
    assert!(!debug.contains(PRIVATE_BASIS));
    let json = serde_json::to_value(&refresh).unwrap();
    assert_eq!(
        json["model_timing"],
        json!({"requested": "next_step", "effective": "next_run"})
    );
    assert!(!serde_json::to_string(&record)
        .unwrap()
        .contains(PRIVATE_BASIS));

    refresh.model_timing.as_mut().unwrap().requested = NextRun;
    let error = decode_error(refresh);
    assert_eq!(error.at, "ModelTiming.basis");
    assert!(!error.to_string().contains(PRIVATE_BASIS));
    assert!(!format!("{error:?}").contains(PRIVATE_BASIS));
}

#[test]
fn malformed_model_timing_is_refused_in_an_open_log_and_sealed_ledger() {
    use crate::codec::Id128;
    use crate::frame::FrameKey;
    use crate::log::{self, ChainBase, LogError, LogWriter};
    use crate::segment::{self, Segment, SegmentError, SegmentMeta};

    for (refresh, at) in [
        (
            SessionRefresh {
                model_timing: Some(timing(NextRun, Some(PRIVATE_BASIS.into()), NextRun)),
                ..accepted_refresh()
            },
            "ModelTiming.basis",
        ),
        (
            SessionRefresh {
                model_timing: Some(timing(NextStep, Some(PRIVATE_BASIS.into()), NextRun)),
                selection: None,
                ..accepted_refresh()
            },
            "SessionRefresh.selection",
        ),
    ] {
        // Encode below the session writer to exercise the readers on malformed stored records.
        let record = Record::SessionRefresh(refresh);
        let key = FrameKey::plain();
        let bind = b"synthetic-model-choice-log";
        let mut writer = LogWriter::create(
            Vec::new(),
            key.clone(),
            bind.to_vec(),
            b"",
            1,
            ChainBase::default(),
        )
        .unwrap();
        let checkpoint_len = writer.offset();
        let seq = writer.append(std::slice::from_ref(&record)).unwrap();
        let bytes = writer.into_file();
        let error = log::read(&bytes, &key, bind, checkpoint_len, |_| {
            Ok(ChainBase::default())
        })
        .unwrap_err();
        let LogError::Undecodable { offset, error } = error else {
            panic!("expected a record decode error, got {error:?}");
        };
        assert_eq!(offset, checkpoint_len);
        assert_eq!(error.at, at);
        assert!(!error.to_string().contains(PRIVATE_BASIS));

        let name = b"synthetic-model-choice-ledger";
        let bytes = segment::build(
            &key,
            name,
            &[(seq, record)],
            SegmentMeta {
                session_id: Id128([7; 16]),
                created_at_ms: 0,
                prefixes: vec![],
                leading: None,
                trailer: None,
                log_start: None,
                placed_before: vec![],
            },
        )
        .unwrap();
        let segment = Segment::open(&bytes, &key, name).unwrap();
        let error = segment.find(seq).unwrap_err();
        let SegmentError::Decode(error) = error else {
            panic!("expected a record decode error, got {error:?}");
        };
        assert_eq!(error.at, at);
        assert!(!error.to_string().contains(PRIVATE_BASIS));
    }
}
