use super::{record, Pending, Record};
use crate::codec::{DecodeError, DecodeErrorKind, Message, Raw, Value, Wire};
use crate::fold::operations::AccountWaitState;
use crate::record::{AccountQuestion, AccountWaitReason, QueuedSend, QueuedSpendRetry};
use broca_protocol::json::Json;
use serde_json::json;

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousQueuedSend {
        1 req submission_id: String,
        2 opt send_id: String,
        3 rep input: broca_protocol::content::Message,
        4 rep setup: record::PartRef,
        5 opt written_at_ms: u64,
        6 opt ts_ms: u64,
        7 opt request: Json,
        8 opt receipt: Json,
        9 opt delivery: String,
        10 rep [must] media: record::SendMedia,
        11 opt [must] message_marks: serde_json::Value,
        12 opt [must] named_speaker: bool,
        13 opt [must] kept_notice: bool,
        14 opt [must] wait_for_account: bool,
    }
}

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousPending {
        1 req submission_id: String,
        2 req interrupt: bool,
        3 req ordered: bool,
        4 opt sender: String,
        5 opt request_identity_digest: String,
        6 opt [must] message_marks: serde_json::Value,
        7 opt [must] named_speaker: bool,
        8 opt send_id: String,
        9 opt waits_for_run: bool,
        10 opt expires_at_ms: u64,
        11 opt [must] kept_notice: bool,
        12 opt [must] promoted_into: String,
        13 opt [must] first_refused_ms: u64,
        14 opt [must] waits_for_vault: bool,
        15 opt changed_by: serde_json::Value,
        16 opt [must] wait_for_account: bool,
        17 opt [must] account_wait: Box<AccountWaitState>,
        18 opt [must] account_question: Box<AccountQuestion>,
        19 opt [must] first_spend_check_ms: u64,
        20 opt [must] waits_for_spend_check: bool,
        21 opt [must] spend_retry: Box<QueuedSpendRetry>,
    }
}

const LEGACY_SEND: &[u8] = b"\x12\x03sub\x22\x04send";
const SELECTED_SEND: &[u8] = b"\x12\x03sub\x22\x04send\x72\x4d\
    {\"model\":{\"model_id\":\"m\",\"provider_module_id\":\"p\"},\"service_tier_level\":null}\
    \x92\x01\x0dselected_turn\xfa\x01\x03old";
const LEGACY_PENDING: &[u8] = b"\x12\x03sub\x82\x01\x04send";
const SELECTED_PENDING: &[u8] = b"\x12\x03sub\x82\x01\x04send\xe8\x02\x01";

#[test]
fn selected_turn_queued_send_pins_legacy_and_guarded_bytes_and_refuses_an_old_decoder() {
    let legacy = PreviousQueuedSend::decode(LEGACY_SEND).unwrap();
    let mut send = QueuedSend::decode(LEGACY_SEND).unwrap();
    assert_eq!(send.replaces_send_id, None);
    assert_eq!(send.encode(), legacy.encode());
    assert_eq!(send.encode(), LEGACY_SEND);
    assert!(serde_json::to_value(&send)
        .unwrap()
        .get("replaces_send_id")
        .is_none());

    send.delivery = Some("selected_turn".into());
    send.replaces_send_id = Some("old".into());
    send.request = Some(
        json!({
            "model": {"provider_module_id": "p", "model_id": "m"},
            "service_tier_level": null,
        })
        .into(),
    );
    assert!(serde_json::to_value(&send)
        .unwrap()
        .get("replaces_send_id")
        .is_none());
    let record = Record::QueuedSend(send);
    assert_eq!(record.kind(), 73);
    assert_eq!(record.encode_body(), SELECTED_SEND);
    assert_eq!(Record::decode(73, SELECTED_SEND).unwrap(), record);
    assert_eq!(
        PreviousQueuedSend::decode(SELECTED_SEND).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 15 }
    );
}

#[test]
fn selected_turn_pending_pins_legacy_and_guarded_bytes_and_refuses_an_old_decoder() {
    let legacy = PreviousPending::decode(LEGACY_PENDING).unwrap();
    let mut pending = Pending::decode(LEGACY_PENDING).unwrap();
    assert_eq!(pending.selected_turn, None);
    assert_eq!(pending.encode(), legacy.encode());
    assert_eq!(pending.encode(), LEGACY_PENDING);
    assert!(!format!("{pending:?}").contains("selected_turn"));

    pending.selected_turn = Some(true);
    assert_eq!(pending.encode(), SELECTED_PENDING);
    assert_eq!(Pending::decode(SELECTED_PENDING).unwrap(), pending);
    assert!(format!("{pending:?}").contains("selected_turn: Some(true)"));
    assert_eq!(
        PreviousPending::decode(SELECTED_PENDING).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 22 }
    );
}

fn bad_selected_send(send: QueuedSend, at: &'static str, why: &'static str) {
    let expected = DecodeError::new(at, DecodeErrorKind::BadValue(why));
    assert_eq!(send.validate().unwrap_err(), expected);
    let record = Record::QueuedSend(send);
    assert_eq!(
        Record::decode(73, &record.encode_body()).unwrap_err(),
        expected
    );
}

#[test]
fn selected_turn_queued_send_validates_delivery_and_distinct_ids() {
    let good = QueuedSend::decode(SELECTED_SEND).unwrap();
    for delivery in [None, Some("interrupt"), Some("Selected_turn")] {
        bad_selected_send(
            QueuedSend {
                delivery: delivery.map(str::to_owned),
                ..good.clone()
            },
            "QueuedSend.delivery",
            "replaces_send_id requires selected_turn",
        );
    }
    for predecessor in [None, Some("")] {
        bad_selected_send(
            QueuedSend {
                replaces_send_id: predecessor.map(str::to_owned),
                refuse_spend_limit: None,
                ..good.clone()
            },
            "QueuedSend.replaces_send_id",
            "selected_turn requires a nonempty predecessor",
        );
    }
    bad_selected_send(
        QueuedSend {
            submission_id: String::new(),
            ..good.clone()
        },
        "QueuedSend.submission_id",
        "required for selected_turn",
    );
    for send_id in [None, Some("")] {
        bad_selected_send(
            QueuedSend {
                send_id: send_id.map(str::to_owned),
                ..good.clone()
            },
            "QueuedSend.send_id",
            "required for selected_turn",
        );
    }
    bad_selected_send(
        QueuedSend {
            send_id: good.replaces_send_id.clone(),
            ..good.clone()
        },
        "QueuedSend.replaces_send_id",
        "must differ from send_id",
    );
    bad_selected_send(
        QueuedSend {
            wait_for_account: Some(false),
            ..good
        },
        "QueuedSend.wait_for_account",
        "must be true or absent",
    );
}

#[test]
fn selected_turn_queued_send_checks_the_stored_request_shape() {
    let good = QueuedSend::decode(SELECTED_SEND).unwrap();
    let request = good.request.as_ref().unwrap().parse();
    let check = |request, at, why| {
        bad_selected_send(
            QueuedSend {
                request,
                ..good.clone()
            },
            at,
            why,
        )
    };
    for bad in [None, Some(json!("opaque-synthetic-request").into())] {
        check(
            bad,
            "QueuedSend.request",
            "selected_turn requires a request object",
        );
    }

    for model in [
        None,
        Some(json!("m")),
        Some(json!({"provider_module_id": "p"})),
        Some(json!({"model_id": "m"})),
        Some(json!({"model_id": "", "provider_module_id": "p"})),
        Some(json!({"model_id": "m", "provider_module_id": ""})),
        Some(json!({"model_id": 1, "provider_module_id": "p"})),
        Some(json!({"model_id": "m", "provider_module_id": "p", "variant": "opaque-synthetic"})),
        Some(json!({"model_id": "m", "provider_module_id": "p", "service_tier": "fast"})),
    ] {
        let mut bad = request.clone();
        if let Some(model) = model {
            bad["model"] = model;
        } else {
            bad.as_object_mut().unwrap().remove("model");
        }
        check(
            Some(bad.into()),
            "QueuedSend.request.model",
            "expected exactly nonempty provider_module_id and model_id",
        );
    }
    for variant in [json!(""), json!(false), json!(null)] {
        let mut bad = request.clone();
        bad["variant"] = variant;
        check(
            Some(bad.into()),
            "QueuedSend.request.variant",
            "expected a nonempty string",
        );
    }
    for tier in [None, Some(json!("opaque-synthetic-tier")), Some(json!(3))] {
        let mut bad = request.clone();
        if let Some(tier) = tier {
            bad["service_tier_level"] = tier;
        } else {
            bad.as_object_mut().unwrap().remove("service_tier_level");
        }
        check(
            Some(bad.into()),
            "QueuedSend.request.service_tier_level",
            "expected a frozen service tier or null",
        );
    }
    let mut bad = request.clone();
    bad["idle_service_tier_level"] = json!(null);
    check(
        Some(bad.into()),
        "QueuedSend.request.idle_service_tier_level",
        "must be absent for selected_turn",
    );

    let mut request = request;
    request["variant"] = json!("high");
    request["service_tier_level"] = json!("fast");
    let good = QueuedSend {
        request: Some(request.into()),
        wait_for_account: Some(true),
        ..good
    };
    assert_eq!(QueuedSend::decode(&good.encode()).unwrap(), good);
    let ordinary = QueuedSend {
        request: Some(json!(["not a request object"]).into()),
        ..QueuedSend::decode(LEGACY_SEND).unwrap()
    };
    assert_eq!(QueuedSend::decode(&ordinary.encode()).unwrap(), ordinary);
}

#[test]
fn selected_turn_pending_validates_marker_ids_and_plain_position() {
    let good = Pending::decode(SELECTED_PENDING).unwrap();
    let check = |pending: Pending, at, why| {
        let expected = DecodeError::new(at, DecodeErrorKind::BadValue(why));
        assert_eq!(pending.validate().unwrap_err(), expected);
        assert_eq!(Pending::decode(&pending.encode()).unwrap_err(), expected);
    };
    check(
        Pending {
            selected_turn: Some(false),
            refuse_spend_limit: None,
            ..good.clone()
        },
        "Pending.selected_turn",
        "must be true or absent",
    );
    check(
        Pending {
            submission_id: String::new(),
            ..good.clone()
        },
        "Pending.submission_id",
        "required for selected_turn",
    );
    for send_id in [None, Some("")] {
        check(
            Pending {
                send_id: send_id.map(str::to_owned),
                ..good.clone()
            },
            "Pending.send_id",
            "required for selected_turn",
        );
    }
    for bad in [
        Pending {
            interrupt: true,
            ..good.clone()
        },
        Pending {
            ordered: true,
            ..good.clone()
        },
        Pending {
            expires_at_ms: Some(5),
            ..good.clone()
        },
        Pending {
            waits_for_run: Some(false),
            ..good.clone()
        },
        Pending {
            promoted_into: Some("run".into()),
            ..good
        },
    ] {
        check(
            bad,
            "Pending.selected_turn",
            "requires a plain queue position",
        );
    }
}

#[test]
fn selected_turn_pending_preserves_existing_wait_evidence() {
    let mut pending = Pending::decode(SELECTED_PENDING).unwrap();
    let question = AccountQuestion::read(Raw::Len(
        include_str!("../../record/account_question/account_question.golden.json")
            .trim_end()
            .as_bytes(),
    ))
    .unwrap();
    pending.submission_id = "sub-fixture-run".into();
    pending.wait_for_account = Some(true);
    pending.account_question = Some(Box::new(question.clone()));
    pending.account_wait = Some(Box::new(AccountWaitState {
        pool_reset: None,
        since_ms: 10,
        cause_since_ms: 10,
        reason: AccountWaitReason::AuthRequired,
        next_ms: None,
    }));
    pending.waits_for_vault = Some(true);
    pending.first_refused_ms = Some(20);
    assert_eq!(Pending::decode(&pending.encode()).unwrap(), pending);

    pending.waits_for_vault = None;
    pending.waits_for_spend_check = Some(true);
    pending.first_spend_check_ms = Some(40_000);
    assert_eq!(Pending::decode(&pending.encode()).unwrap(), pending);

    pending.waits_for_spend_check = None;
    pending.account_wait = None;
    pending.spend_retry = Some(Box::new(
        QueuedSpendRetry::new(
            pending.submission_id.clone(),
            question,
            "synthetic-choice".into(),
            40_000,
            70_000,
            41_000,
        )
        .unwrap(),
    ));
    assert_eq!(Pending::decode(&pending.encode()).unwrap(), pending);
}

#[test]
fn selected_turn_new_fields_refuse_wrong_wire_duplicate_and_cleared_must_bit() {
    let check = |base: &[u8], at, invalid, expected, decode: fn(&[u8]) -> DecodeError| {
        let bytes = [base, invalid].concat();
        assert_eq!(decode(&bytes), DecodeError::new(at, expected));
    };
    let bad_must =
        DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration");
    let send_base = &SELECTED_SEND[..SELECTED_SEND.len() - b"\xfa\x01\x03old".len()];
    let decode_send = |bytes: &[u8]| Record::decode(73, bytes).unwrap_err();
    let decode_pending = |bytes: &[u8]| Pending::decode(bytes).unwrap_err();
    check(
        send_base,
        "QueuedSend.replaces_send_id",
        b"\xf8\x01\x01".as_slice(),
        DecodeErrorKind::WrongWire {
            expected: Wire::Len,
            found: Wire::Varint,
        },
        decode_send,
    );
    check(
        SELECTED_SEND,
        "QueuedSend.replaces_send_id",
        b"\xfa\x01\x03old",
        DecodeErrorKind::Duplicate,
        decode_send,
    );
    check(
        send_base,
        "QueuedSend.replaces_send_id",
        b"\xf2\x01\x03old",
        bad_must.clone(),
        decode_send,
    );
    check(
        LEGACY_PENDING,
        "Pending.selected_turn",
        b"\xea\x02\x01x",
        DecodeErrorKind::WrongWire {
            expected: Wire::Varint,
            found: Wire::Len,
        },
        decode_pending,
    );
    check(
        SELECTED_PENDING,
        "Pending.selected_turn",
        b"\xe8\x02\x01",
        DecodeErrorKind::Duplicate,
        decode_pending,
    );
    check(
        LEGACY_PENDING,
        "Pending.selected_turn",
        b"\xe0\x02\x01",
        bad_must,
        decode_pending,
    );
}
