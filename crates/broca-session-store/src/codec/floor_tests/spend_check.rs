use super::{check_floor, record, Pending, Record, V27};
use crate::codec::{put_one, DecodeErrorKind, Message as _};
use crate::fold::operations::AccountWaitState;
use crate::record::{AccountQuestion, AccountWaitReason, SendWaitReason, SendWaiting, Stream};
use broca_records::floor::{
    newest_record_fields_feature, session_formats_read, FORMAT_FEATURES, KNOWN_FEATURES,
    WRITTEN_RECORD_FIELDS_FEATURES,
};

crate::values! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum PreviousSendWaitReason { 1 CredentialVaultUnavailable }
}

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousSendWaiting {
        1 req submission_id: String,
        2 req reason: PreviousSendWaitReason,
        3 req first_refused_ms: u64,
        4 req waiting: bool,
        5 req at_ms: u64,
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
    }
}

const VAULT_WAIT: &[u8] = b"\x12\x03sub\x20\x01\x30\xac\x02\x40\x01\x50\x09";
const SPEND_WAIT: &[u8] = b"\x12\x03sub\x20\x02\x30\xac\x02\x40\x01\x50\x09";
const VAULT_PENDING: &[u8] = b"\x12\x03sub\x82\x01\x04send\xd8\x01\xac\x02\xe8\x01\x01";

#[test]
fn spend_check_wait_is_a_reader_format_not_a_default_write_floor() {
    assert_eq!(V27, "record-fields/v27");
    check_floor(V27);
    for features in [KNOWN_FEATURES, FORMAT_FEATURES] {
        assert!(features
            .windows(2)
            .any(|pair| pair == ["record-fields/v26", V27]));
    }
    assert!(session_formats_read().contains(&V27));
    assert!(!WRITTEN_RECORD_FIELDS_FEATURES.contains(&V27));
    assert_eq!(newest_record_fields_feature(), "record-fields/v8");
}

#[test]
fn spend_check_wait_reason_adds_one_value_without_changing_the_vault_record() {
    let old = PreviousSendWaiting {
        submission_id: "sub".into(),
        reason: PreviousSendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 300,
        waiting: true,
        at_ms: 9,
    };
    assert_eq!(old.encode(), VAULT_WAIT);
    let mut wait = SendWaiting {
        submission_id: "sub".into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 300,
        waiting: true,
        at_ms: 9,
    };
    let vault = Record::SendWaiting(wait.clone());
    assert_eq!(vault.kind(), 116);
    assert_eq!(record::kind_stream(116), Some(Stream::Ledger));
    assert_eq!(vault.encode_body(), VAULT_WAIT);
    assert_eq!(Record::decode(116, &old.encode()).unwrap(), vault);
    let previous = PreviousSendWaiting::decode(&vault.encode_body()).unwrap();
    assert_eq!(previous.reason, old.reason);
    assert_eq!(previous.encode(), VAULT_WAIT);

    wait.reason = SendWaitReason::SpendCheck;
    assert_eq!(serde_json::to_value(wait.reason).unwrap(), "spend_check");
    let spend = Record::SendWaiting(wait);
    assert_eq!(spend.encode_body(), SPEND_WAIT);
    assert_eq!(Record::decode(116, SPEND_WAIT).unwrap(), spend);
    assert_eq!(
        PreviousSendWaiting::decode(&spend.encode_body())
            .unwrap_err()
            .kind,
        DecodeErrorKind::UnknownVariant(2)
    );
    let mut future = SPEND_WAIT.to_vec();
    future[6] = 3;
    assert_eq!(
        Record::decode(116, &future).unwrap_err().kind,
        DecodeErrorKind::UnknownVariant(3)
    );
}

#[test]
fn spend_check_pending_fields_are_independently_must_understand() {
    let old = PreviousPending::decode(VAULT_PENDING).unwrap();
    assert_eq!(old.encode(), VAULT_PENDING);
    let mut pending = Pending::decode(&old.encode()).unwrap();
    assert_eq!(pending.vault_wait(), Some(300));
    assert_eq!(pending.spend_check_wait(), None);
    assert_eq!(pending.encode(), VAULT_PENDING);
    assert_eq!(
        PreviousPending::decode(&pending.encode()).unwrap().encode(),
        VAULT_PENDING
    );
    assert_eq!(
        format!("{pending:?}"),
        concat!(
            "Pending { submission_id: \"sub\", interrupt: false, ordered: false, sender: None, ",
            "request_identity_digest: None, message_marks: None, named_speaker: None, ",
            "send_id: Some(\"send\"), waits_for_run: None, expires_at_ms: None, kept_notice: None, ",
            "promoted_into: None, first_refused_ms: Some(300), waits_for_vault: Some(true), ",
            "changed_by: None, wait_for_account: None, account_wait: None }",
        ),
    );

    let mut with_origin = VAULT_PENDING.to_vec();
    put_one(&mut with_origin, 19, true, &700_u64);
    pending.first_spend_check_ms = Some(700);
    assert_eq!(pending.encode(), with_origin);
    assert_eq!(Pending::decode(&with_origin).unwrap(), pending);
    assert_eq!(pending.spend_check_wait(), None);
    assert!(format!("{pending:?}").contains("first_spend_check_ms: Some(700)"));
    assert_eq!(
        PreviousPending::decode(&with_origin).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 19 }
    );

    let mut with_flag = VAULT_PENDING.to_vec();
    put_one(&mut with_flag, 20, true, &true);
    pending.first_spend_check_ms = None;
    pending.waits_for_spend_check = Some(true);
    assert_eq!(pending.encode(), with_flag);
    assert_eq!(
        PreviousPending::decode(&with_flag).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 20 }
    );
}

#[test]
fn spend_check_pending_validates_the_new_flag_without_excluding_an_account_wait() {
    let mut pending = Pending::decode(VAULT_PENDING).unwrap();
    let invalid = |pending: &Pending, why| {
        let error = Pending::decode(&pending.encode()).unwrap_err();
        assert_eq!(error.at, "Pending.waits_for_spend_check");
        assert_eq!(error.kind, DecodeErrorKind::BadValue(why));
    };
    pending.waits_for_vault = None;
    pending.waits_for_spend_check = Some(true);
    invalid(&pending, "requires first_spend_check_ms");
    pending.first_spend_check_ms = Some(7);
    pending.waits_for_spend_check = Some(false);
    invalid(&pending, "must be absent when inactive");
    pending.waits_for_vault = Some(true);
    pending.waits_for_spend_check = Some(true);
    invalid(&pending, "cannot wait for both spending and the vault");

    pending.waits_for_vault = None;
    pending.send_id = None;
    assert_eq!(
        Pending::decode(&pending.encode())
            .unwrap()
            .spend_check_wait(),
        Some(7)
    );
    pending.wait_for_account = Some(true);
    pending.account_wait = Some(Box::new(AccountWaitState {
        since_ms: 10,
        cause_since_ms: 10,
        reason: AccountWaitReason::AccountLimit,
        next_ms: Some(20),
        pool_reset: None,
    }));
    assert_eq!(Pending::decode(&pending.encode()).unwrap(), pending);
    assert!(format!("{pending:?}").contains("waits_for_spend_check: Some(true)"));
}
