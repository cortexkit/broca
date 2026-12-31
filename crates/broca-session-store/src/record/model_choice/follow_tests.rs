use broca_protocol::request::ModelHandle;
use serde_json::json;

use super::{ModelFollow, RunStart};
use crate::codec::{DecodeError, DecodeErrorKind, Message, Wire};
use crate::held::HeldBytes;
use crate::record::Record;

const RUN_START_KIND: u32 = 64;
const PINNED_BODY: &[u8] = b"\x12\x03run\x22\x06\x12\x01p\x22\x01m\x40\x01";

fn pinned_start() -> RunStart {
    RunStart {
        run_id: "run".into(),
        model: ModelHandle::new("p", "m"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    }
}

fn following(tier: Option<&str>) -> RunStart {
    RunStart {
        model_follow: Some(Box::new(ModelFollow {
            tier: tier.map(str::to_owned),
        })),
        ..pinned_start()
    }
}

#[test]
fn following_run_validates_spend_mode_and_placement_independently() {
    let mut start = following(None);
    start.refuse_spend_limit = Some(true);
    assert_eq!(RunStart::decode(&start.encode()).unwrap(), start);

    start.refuse_spend_limit = Some(false);
    assert_eq!(
        RunStart::decode(&start.encode()).unwrap_err().at,
        "RunStart.refuse_spend_limit"
    );

    start.refuse_spend_limit = Some(true);
    start.run_choices = Some(json!({"record": {"queued_placement_id": "invalid"}}));
    assert_eq!(
        RunStart::decode(&start.encode()).unwrap_err().at,
        "RunStart.run_choices.record.queued_placement_id"
    );
}

#[test]
fn pinned_start_keeps_its_original_bytes_and_json() {
    let start = pinned_start();
    assert_eq!(
        serde_json::to_value(&start).unwrap(),
        json!({
            "run_id": "run",
            "model": {"provider_module_id": "p", "model_id": "m"},
            "setup": [],
            "renderer_version": 1,
            "submission_id": null,
            "send_id": null,
            "request_identity_digest": null,
            "ts_ms": null,
            "written_at_ms": null,
            "session_class": null,
            "retention_secs": null,
            "title": null,
            "context_limit": null,
            "service_tier": null,
            "route_decision_id": null,
            "compaction_plan_version": null,
            "auth_selection": null,
            "run_choices": null,
            "origin": null,
            "principal": null,
            "scope": null,
            "hooks": null,
            "keep_warm": null,
            "on_restart": null,
            "seeded": null,
            "refusal_schedule": null,
            "imported_ids": null,
            "message_marks": null,
            "named_speaker": null,
            "kept_notice": null,
            "render_identity": null
        })
    );
    let record = Record::RunStart(Box::new(start));
    assert_eq!(record.encode_body(), PINNED_BODY);
    assert_eq!(Record::decode(RUN_START_KIND, PINNED_BODY).unwrap(), record);
}

#[test]
fn model_follow_pins_the_numbered_fields_and_distinguishes_explicit_standard() {
    // Field 33 is length-delimited. Only the outer field carries the must-understand bit.
    for (field, tier) in [
        (&b"\x9a\x04\x00"[..], None),
        (&b"\x9a\x04\x0a\x12\x08standard"[..], Some("standard")),
    ] {
        let body = [PINNED_BODY, field].concat();
        let record = Record::RunStart(Box::new(following(tier)));
        assert_eq!(Record::decode(RUN_START_KIND, &body).unwrap(), record);
        assert_eq!(record.encode_body(), body);
    }
}

#[test]
fn model_follow_accepts_all_caller_tiers_independently_of_the_resolved_tier() {
    for tier in ["standard", "fast", "ultrafast", "priority", "flex", "spot"] {
        for resolved in [None, Some("standard")] {
            let start = RunStart {
                service_tier: resolved.map(str::to_owned),
                seeded: Some(false),
                auth_selection: Some(json!({"account": "synthetic-account"})),
                ..following(Some(tier))
            };
            let record = Record::RunStart(Box::new(start));
            assert_eq!(
                Record::decode(RUN_START_KIND, &record.encode_body()).unwrap(),
                record
            );
        }
    }
}

#[test]
fn model_follow_counts_the_tier_allocation_and_shows_it_in_diagnostics() {
    let mut start = following(None);
    let inherited_heap = start.heap_bytes();
    let mut tier = String::with_capacity(64);
    tier.push_str("standard");
    let tier_heap = tier.capacity();
    start.model_follow.as_mut().unwrap().tier = Some(tier);
    assert_eq!(start.heap_bytes(), inherited_heap + tier_heap);
    assert!(format!("{start:?}").contains("ModelFollow { tier: Some(\"standard\") }"));
    assert_eq!(
        serde_json::to_value(&start).unwrap()["model_follow"],
        json!({"tier": "standard"})
    );
}

#[test]
fn model_follow_refuses_invalid_tiers_seeded_runs_and_caller_routes() {
    let assert_refused = |start: RunStart, at, reason| {
        let body = Record::RunStart(Box::new(start)).encode_body();
        assert_eq!(
            Record::decode(RUN_START_KIND, &body).unwrap_err(),
            DecodeError::new(at, DecodeErrorKind::BadValue(reason))
        );
    };
    for tier in ["", "FAST", " fast", "fast ", "unknown"] {
        assert_refused(
            following(Some(tier)),
            "ModelFollow.tier",
            "invalid caller service tier",
        );
    }
    assert_refused(
        RunStart {
            seeded: Some(true),
            ..following(None)
        },
        "RunStart.model_follow",
        "not valid on a seeded run",
    );
    assert_refused(
        RunStart {
            route_decision_id: Some("caller-route".into()),
            ..following(None)
        },
        "RunStart.model_follow",
        "not valid with a caller route decision",
    );
    // Both fields are still valid on starts that do not claim to follow the session.
    let pinned = Record::RunStart(Box::new(RunStart {
        seeded: Some(true),
        route_decision_id: Some("caller-route".into()),
        ..pinned_start()
    }));
    assert_eq!(
        Record::decode(RUN_START_KIND, &pinned.encode_body()).unwrap(),
        pinned
    );
}

#[test]
fn malformed_numbered_model_follow_does_not_decode_as_absent() {
    let wrong_wire = DecodeErrorKind::WrongWire {
        expected: Wire::Len,
        found: Wire::Varint,
    };
    let wrong_bit =
        DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration");
    for (field, at, expected) in [
        (
            &b"\x98\x04\x00"[..],
            "RunStart.model_follow",
            wrong_wire.clone(),
        ),
        (
            &b"\x92\x04\x00"[..],
            "RunStart.model_follow",
            wrong_bit.clone(),
        ),
        (&b"\x9a\x04\x02\x10\x00"[..], "ModelFollow.tier", wrong_wire),
        (&b"\x9a\x04\x03\x1a\x01x"[..], "ModelFollow.tier", wrong_bit),
        (
            &b"\x9a\x04\x03\x12\x01\xff"[..],
            "string",
            DecodeErrorKind::BadUtf8,
        ),
        (
            &b"\x9a\x04\x02\x28\x00"[..],
            "ModelFollow",
            DecodeErrorKind::MustUnderstand { field: 2 },
        ),
    ] {
        let body = [PINNED_BODY, field].concat();
        assert_eq!(
            Record::decode(RUN_START_KIND, &body).unwrap_err(),
            DecodeError::new(at, expected)
        );
    }
}

#[test]
fn malformed_model_follow_is_refused_in_an_open_log() {
    use crate::frame::FrameKey;
    use crate::log::{self, ChainBase, LogError, LogWriter};

    // Write directly to the log so the reader sees the malformed record.
    let key = FrameKey::plain();
    let bind = b"synthetic-model-follow-log";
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
    writer
        .append(&[Record::RunStart(Box::new(following(Some("FAST"))))])
        .unwrap();
    let error = log::read(&writer.into_file(), &key, bind, checkpoint_len, |_| {
        Ok(ChainBase::default())
    })
    .unwrap_err();
    let LogError::Undecodable { offset, error } = error else {
        panic!("expected a record decode error, got {error:?}");
    };
    assert_eq!(offset, checkpoint_len);
    assert_eq!(error.at, "ModelFollow.tier");
}

#[test]
fn checkpoint_validates_model_follow_on_first_and_latest_starts() {
    use crate::checkpoint::Checkpoint;
    use crate::fold::conversation::Conversation;
    use crate::fold::operations::Operations;

    let mut operational = Operations::default();
    for (seq, run_id, tier) in [(1, "first", Some("standard")), (2, "latest", None)] {
        let start = RunStart {
            run_id: run_id.into(),
            ..following(tier)
        };
        operational
            .apply_at(Some(seq), &Record::RunStart(Box::new(start)))
            .unwrap();
    }
    let checkpoint = Checkpoint {
        covers_through: 2,
        next_seq: 3,
        conversation: Conversation::new(false),
        operational,
        transcript_base: None,
        ledger_base: Some(2),
        activity_ms: None,
        media: None,
    };
    let read = Checkpoint::decode(&checkpoint.encode()).unwrap();
    assert_eq!(
        read.operational
            .owner
            .first_start
            .unwrap()
            .model_follow
            .unwrap()
            .tier
            .as_deref(),
        Some("standard")
    );
    assert_eq!(
        read.operational
            .run
            .unwrap()
            .start
            .unwrap()
            .model_follow
            .unwrap()
            .tier,
        None
    );

    let mut bad_first = checkpoint.clone();
    bad_first
        .operational
        .owner
        .first_start
        .as_mut()
        .unwrap()
        .model_follow
        .as_mut()
        .unwrap()
        .tier = Some("FAST".into());
    assert_eq!(
        Checkpoint::decode(&bad_first.encode()).unwrap_err().at,
        "ModelFollow.tier"
    );

    let mut bad_latest = checkpoint;
    bad_latest
        .operational
        .run
        .as_mut()
        .unwrap()
        .start
        .as_mut()
        .unwrap()
        .seeded = Some(true);
    assert_eq!(
        Checkpoint::decode(&bad_latest.encode()).unwrap_err().at,
        "RunStart.model_follow"
    );
}
