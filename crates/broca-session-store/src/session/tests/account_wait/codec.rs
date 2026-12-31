use super::{fold_entry, opted_in, send, timed_wait, wait};
use crate::codec::{put_nested, put_one, DecodeError, DecodeErrorKind, Message as _};
use crate::fold::operations::{AccountWaitState, Pending};
use crate::idindex::{record_ids, IdKind};
use crate::record::{AccountWaitReason, PartRef, QueuedSend, Record, SendMedia, Stream};

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousQueuedSend {
        1 req submission_id: String,
        2 opt send_id: String,
        3 rep input: broca_protocol::content::Message,
        4 rep setup: PartRef,
        5 opt written_at_ms: u64,
        6 opt ts_ms: u64,
        7 opt request: broca_protocol::json::Json,
        8 opt receipt: broca_protocol::json::Json,
        9 opt delivery: String,
        10 rep [must] media: SendMedia,
        11 opt [must] message_marks: serde_json::Value,
        12 opt [must] named_speaker: bool,
        13 opt [must] kept_notice: bool,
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
    }
}

fn previous_record(kind: u32, body: &[u8]) -> Result<Record, DecodeError> {
    match kind {
        73 => {
            PreviousQueuedSend::decode(body)?;
            Record::decode(kind, body)
        }
        1..=10 | 64..=118 => Record::decode(kind, body),
        _ => Err(DecodeError::new(
            "Record",
            DecodeErrorKind::UnknownVariant(kind.into()),
        )),
    }
}

fn wait_body(out: &mut Vec<u8>, reason: u64, next_ms: Option<u64>) {
    put_one(out, 1, false, &1000_u64);
    put_one(out, 2, false, &900_u64);
    put_one(out, 3, false, &reason);
    if let Some(next_ms) = next_ms {
        put_one(out, 4, false, &next_ms);
    }
}

#[test]
fn account_wait_has_exact_field_kind_and_reason_numbers() {
    use AccountWaitReason::*;

    for (number, reason, name) in [
        (1, AccountLimit, "account_limit"),
        (2, AccountFree, "account_free"),
        (3, ConcurrencyFull, "concurrency_full"),
        (4, RoutingHold, "routing_hold"),
        (5, AuthRequired, "auth_required"),
    ] {
        let next_ms = (number != 5).then_some(800);
        let record = wait("queued", 1000, 900, reason, next_ms);
        assert_eq!(record.kind(), 119);
        assert_eq!(record.stream(), Stream::Ledger);
        assert_eq!(crate::record::kind_stream(119), Some(Stream::Ledger));
        assert_eq!(serde_json::to_value(reason).unwrap(), name);
        let mut body = Vec::new();
        put_one(&mut body, 1, false, &"queued".to_owned());
        put_one(&mut body, 2, false, &1000_u64);
        put_one(&mut body, 3, false, &900_u64);
        put_one(&mut body, 4, false, &number);
        if let Some(next_ms) = next_ms {
            put_one(&mut body, 5, false, &next_ms);
        }
        assert_eq!(record.encode_body(), body);
        assert_eq!(Record::decode(119, &body).unwrap(), record);

        let mut state = Vec::new();
        wait_body(&mut state, number, next_ms);
        let decoded = AccountWaitState::decode(&state).unwrap();
        assert_eq!(
            (
                decoded.since_ms,
                decoded.cause_since_ms,
                decoded.reason,
                decoded.next_ms
            ),
            (1000, 900, reason, next_ms)
        );
        assert_eq!(decoded.encode(), state);
    }
    assert_eq!(
        record_ids(&timed_wait("queued")),
        [(IdKind::SubmissionId, "queued".to_owned())]
    );
}

#[test]
fn pool_reset_uses_optional_slots_in_the_record_and_checkpoint() {
    let display = serde_json::json!({"accounts":3,"resets_at_ms":1200,"limit_window":"future"});
    let original = timed_wait("queued");
    let mut body = original.encode_body();
    put_one(&mut body, 6, false, &display);
    let decoded = Record::decode(119, &body).unwrap();
    assert_eq!(decoded.encode_body(), body);
    let Record::AccountWait(wait) = decoded else {
        unreachable!()
    };
    assert_eq!(wait.pool_reset.unwrap().parse(), display);
    assert_eq!(wait.next_ms, Some(800));

    let mut state = Vec::new();
    wait_body(&mut state, 1, Some(800));
    put_one(&mut state, 5, false, &display);
    let decoded = AccountWaitState::decode(&state).unwrap();
    assert_eq!(decoded.encode(), state);
    assert_eq!(decoded.pool_reset.unwrap().parse(), display);
    assert_eq!(decoded.next_ms, Some(800));
}

#[test]
fn account_wait_previous_reader_refuses_each_independent_shape() {
    let legacy_send = send("queued", None);
    let legacy_body = legacy_send.encode();
    assert_eq!(
        PreviousQueuedSend::decode(&legacy_body).unwrap().encode(),
        legacy_body
    );
    assert_eq!(
        previous_record(73, &legacy_body).unwrap().encode_body(),
        legacy_body
    );
    let mut opted_in_body = legacy_body;
    put_one(&mut opted_in_body, 14, true, &true);
    assert_eq!(opted_in("queued").encode_body(), opted_in_body);
    assert_eq!(
        previous_record(73, &opted_in_body).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 14 }
    );
    assert_eq!(
        previous_record(119, &timed_wait("queued").encode_body())
            .unwrap_err()
            .kind,
        DecodeErrorKind::UnknownVariant(119)
    );

    let hold = super::hold(true, 1, Some("owner"), 23);
    assert_eq!(previous_record(118, &hold.encode_body()).unwrap(), hold);
    let legacy = fold_entry(Record::QueuedSend(legacy_send));
    let legacy_body = legacy.encode();
    assert_eq!(
        PreviousPending::decode(&legacy_body).unwrap().encode(),
        legacy_body
    );
    assert_eq!(Pending::decode(&legacy_body).unwrap(), legacy);
    let mut opt_in = legacy_body.clone();
    put_one(&mut opt_in, 16, true, &true);
    assert_eq!(
        PreviousPending::decode(&opt_in).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 16 }
    );
    let opted_in_entry = Pending::decode(&opt_in).unwrap();
    assert_eq!(opted_in_entry, fold_entry(opted_in("queued")));
    assert_eq!(opted_in_entry.encode(), opt_in);

    let mut wait_only = legacy_body;
    put_nested(&mut wait_only, 17, true, |out| wait_body(out, 1, Some(800)));
    assert_eq!(
        PreviousPending::decode(&wait_only).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 17 }
    );
    assert_eq!(
        Pending::decode(&wait_only).unwrap_err().at,
        "Pending.account_wait"
    );
    put_nested(&mut opt_in, 17, true, |out| wait_body(out, 1, Some(800)));
    let paired = Pending::decode(&opt_in).unwrap();
    assert_eq!(paired.wait_for_account, Some(true));
    assert_eq!(paired.account_wait.as_ref().unwrap().next_ms, Some(800));
    assert_eq!(paired.encode(), opt_in);
}

#[test]
fn account_wait_decoders_reject_bad_shapes_without_checking_pending_send_id() {
    let mut send = send("queued", Some(false));
    let bad_value_at = |error: DecodeError, field| {
        assert_eq!(error.at, field);
        assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));
    };
    bad_value_at(
        QueuedSend::decode(&send.encode()).unwrap_err(),
        "QueuedSend.wait_for_account",
    );
    send.wait_for_account = Some(true);
    for send_id in [None, Some(String::new())] {
        send.send_id = send_id;
        bad_value_at(
            QueuedSend::decode(&send.encode()).unwrap_err(),
            "QueuedSend.send_id",
        );
    }

    let mut pending = fold_entry(opted_in("queued"));
    pending.wait_for_account = Some(false);
    bad_value_at(
        Pending::decode(&pending.encode()).unwrap_err(),
        "Pending.wait_for_account",
    );
    pending.wait_for_account = Some(true);
    pending.send_id = None;
    let opt_in_only = pending.encode();
    assert_eq!(Pending::decode(&opt_in_only).unwrap(), pending);
    let account_body = |reason, next_ms| {
        let mut bytes = vec![];
        put_one(&mut bytes, 1, false, &"queued".to_owned());
        put_one(&mut bytes, 2, false, &1000_u64);
        put_one(&mut bytes, 3, false, &900_u64);
        put_one(&mut bytes, 4, false, &reason);
        if let Some(next_ms) = next_ms {
            put_one(&mut bytes, 5, false, &next_ms);
        }
        bytes
    };
    for reason in [0_u64, 6, 50] {
        assert_eq!(
            Record::decode(119, &account_body(reason, None))
                .unwrap_err()
                .kind,
            DecodeErrorKind::UnknownVariant(reason)
        );
        let mut bytes = opt_in_only.clone();
        put_nested(&mut bytes, 17, true, |out| wait_body(out, reason, None));
        assert_eq!(
            Pending::decode(&bytes).unwrap_err().kind,
            DecodeErrorKind::UnknownVariant(reason)
        );
    }
    bad_value_at(
        Record::decode(119, &account_body(5, Some(800_u64))).unwrap_err(),
        "AccountWait.next_ms",
    );
    let mut bytes = opt_in_only;
    put_nested(&mut bytes, 17, true, |out| wait_body(out, 5, Some(800)));
    bad_value_at(
        Pending::decode(&bytes).unwrap_err(),
        "AccountWaitState.next_ms",
    );
}
