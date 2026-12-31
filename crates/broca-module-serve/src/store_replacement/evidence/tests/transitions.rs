use super::*;

fn assert_receipt_refused(undo: &UndoEvidence<'_, '_>, next: &Receipt) {
    let path = undo.path().join(RECEIPT_NAME);
    let committed = fs::read(&path).unwrap();
    assert_eq!(undo.write_receipt(next), Err(DAMAGED));
    assert_eq!(fs::read(path).unwrap(), committed);
    assert!(!undo.path().join(RECEIPT_TEMP).exists());
}

#[test]
fn journal_refuses_each_placement_identity_mismatch() {
    let rig = Rig::new();
    let (mut journal, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    undo.write_journal(&journal).unwrap();
    let private = state.private_dir();
    let path = private.join(JOURNAL_NAME);
    let committed = fs::read(&path).unwrap();
    let placement = serde_json::to_value(&journal.placement).unwrap();
    for (field, different) in [
        ("run", json!("different-run")),
        ("plan_sha256", json!("a".repeat(64))),
        ("document_sha256", json!("a".repeat(64))),
        ("destination", json!(rig.base.join("another-state"))),
    ] {
        let mut modified = placement.clone();
        modified[field] = different;
        journal.placement = serde_json::from_value(modified).unwrap();
        assert_eq!(undo.write_journal(&journal), Err(DAMAGED), "{field}");
        assert_eq!(fs::read(&path).unwrap(), committed, "{field}");
        assert!(!private.join(JOURNAL_TEMP).exists());
        assert_eq!(
            validate_pair(&receipt, Some(&journal)),
            Err(DAMAGED),
            "{field}"
        );

        files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
        assert!(
            matches!(state.inspect_journal(), Ok(JournalRead::Damaged)),
            "{field}"
        );
        fs::write(&path, &committed).unwrap();
    }
}

#[test]
fn complete_receipt_cannot_rewind_or_change_intent_after_cleanup() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    let intent = intent(false);
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Exchanging(intent.clone());
    undo.write_journal(&journal).unwrap();
    receipt.exchange = ExchangeState::Complete(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Complete(intent.clone());
    undo.write_journal(&journal).unwrap();
    fs::remove_file(state.private_dir().join(JOURNAL_NAME)).unwrap();
    undo.write_receipt(&receipt).unwrap();

    receipt.exchange = ExchangeState::NotStarted {
        floors: Some(intent.floors.clone()),
    };
    assert_receipt_refused(&undo, &receipt);
    let mut different = intent;
    different.candidate_digest = "f".repeat(64);
    receipt.exchange = ExchangeState::Complete(different);
    assert_receipt_refused(&undo, &receipt);
}

#[test]
fn not_started_receipt_cannot_skip_exchange_or_invent_floors() {
    let rig = Rig::new();
    let (_, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    undo.write_receipt(&receipt).unwrap();

    receipt.exchange = ExchangeState::Complete(intent(false));
    assert_receipt_refused(&undo, &receipt);
    receipt.exchange = ExchangeState::NotStarted {
        floors: Some(intent(false).floors),
    };
    assert_receipt_refused(&undo, &receipt);
}

#[test]
fn committed_exchange_cannot_be_replaced_or_completed_with_a_different_intent() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();
    let intent = intent(false);
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    undo.write_receipt(&receipt).unwrap();

    let mut changed = intent.clone();
    changed.candidate = "another-candidate".into();
    receipt.exchange = ExchangeState::Exchanging(changed.clone());
    assert_receipt_refused(&undo, &receipt);

    // A changed but decodable journal must not replace the receipt's committed intent.
    let private = state.private_dir();
    journal.phase = JournalPhase::Exchanging(changed.clone());
    files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
    receipt.exchange = ExchangeState::Complete(changed);
    assert_receipt_refused(&undo, &receipt);

    journal.phase = JournalPhase::Exchanging(intent.clone());
    files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
    receipt.exchange = ExchangeState::Complete(intent);
    undo.write_receipt(&receipt).unwrap();
}

#[test]
fn intent_reset_requires_the_placed_journal_and_exact_floors() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();
    let intent = intent(false);
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();

    receipt.exchange = ExchangeState::NotStarted { floors: None };
    assert_receipt_refused(&undo, &receipt);
    let mut different = intent.floors.clone();
    different.features.insert("unrecorded".into());
    receipt.exchange = ExchangeState::NotStarted {
        floors: Some(different),
    };
    assert_receipt_refused(&undo, &receipt);

    let reset = ExchangeState::NotStarted {
        floors: Some(intent.floors.clone()),
    };
    receipt.exchange = reset.clone();
    undo.write_receipt(&receipt).unwrap();
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Exchanging(intent);
    undo.write_journal(&journal).unwrap();
    receipt.exchange = reset;
    assert_receipt_refused(&undo, &receipt);
}

#[test]
fn recommitting_intent_can_raise_but_not_lower_recorded_floors() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();
    let intent = intent(false);
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    receipt.exchange = ExchangeState::NotStarted {
        floors: Some(intent.floors.clone()),
    };
    undo.write_receipt(&receipt).unwrap();

    let mut no_features = intent.clone();
    no_features.floors.features.clear();
    let mut missing_format = intent.clone();
    missing_format.floors.formats.remove("other");
    let mut low_format = intent.clone();
    low_format
        .floors
        .formats
        .insert("sessions".into(), NonZeroU64::MIN);
    for lowered in [no_features, missing_format, low_format] {
        receipt.exchange = ExchangeState::Exchanging(lowered);
        assert_receipt_refused(&undo, &receipt);
    }

    let mut raised = intent;
    raised.floors.features.insert("new-feature".into());
    raised
        .floors
        .formats
        .insert("sessions".into(), NonZeroU64::new(8).unwrap());
    receipt.exchange = ExchangeState::Exchanging(raised);
    undo.write_receipt(&receipt).unwrap();
}

#[test]
fn undo_can_keep_a_committed_intent_when_the_journal_is_damaged() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();
    receipt.exchange = ExchangeState::Exchanging(intent(false));
    undo.write_receipt(&receipt).unwrap();
    fs::write(state.private_dir().join(JOURNAL_NAME), b"corrupt").unwrap();

    receipt.undo_state = UndoState::Undoing(UndoDisposition::Leave);
    undo.write_receipt(&receipt).unwrap();
    receipt.undo_state = UndoState::Undone(UndoDisposition::Leave);
    undo.write_receipt(&receipt).unwrap();
    assert!(undo.read_receipt().unwrap().unwrap().exchange == receipt.exchange);
}
