use crate::store_replacement::evidence::RECEIPT_NAME;
use crate::store_replacement::transaction_tests::rig::plan_digest;

use super::*;

async fn pause_start(store: &EditedStore, _cut: ScopedObserver) {
    let run = Attempt {
        keys: Some(&|| Ok(keys(&store.key))),
        ..Attempt::default()
    };
    assert_eq!(store.rig.start_return(&run, AT + 1).await, Err(STOP));
}

async fn pause_at_completion(store: &EditedStore) {
    let cut = observe(|at, path| {
        if at == Boundary::Record("record synced", RETURN_NAME)
            && read_json(path.unwrap())["data"]["phase"]["complete"].is_object()
        {
            return Err(STOP);
        }
        Ok(())
    });
    pause_start(store, cut).await;
    assert!(matches!(
        record(&store.rig).unwrap().phase,
        ReturnPhase::Complete { .. }
    ));
}

async fn answer_undo(rig: &Rig, undo: &Path, reply: Value) -> Result<UndoOutcome, CheckError> {
    let call = Call::parse(["--undo", undo.to_str().unwrap(), "--run", rig.run, "--json"]).unwrap();
    stage_undo_from_service(
        &call,
        &mut |_| panic!("a completion check must not report progress"),
        async move || Ok(decode(reply)),
    )
    .await
}

#[tokio::test]
async fn completed_return_answers_only_for_the_same_plan_and_receipt() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        pause_at_completion(&store).await;

        let matching = rig.reply(Phase::Undo);
        let mut other_plan = matching.clone();
        other_plan["plan"]["backup"]["manifest_id"] = json!("another-backup");
        other_plan["plan_sha256"] = json!(plan_digest(&other_plan["plan"]));

        // The service can name a different undo folder. A receipt bound to that
        // folder cannot use completion of the return bound to the first folder.
        let other_undo = rig.base.join("other-undo");
        fs::create_dir(&other_undo).unwrap();
        let mut receipt = read_json(&rig.undo.join(RECEIPT_NAME));
        receipt["data"]["binding"]["undo"] = json!(&other_undo);
        receipt["data"]["binding"]["resolved_undo"] = json!(&other_undo);
        fs::write(
            other_undo.join(RECEIPT_NAME),
            serde_json::to_vec(&receipt).unwrap(),
        )
        .unwrap();
        {
            let lock = acquire(&rig.state).unwrap();
            let evidence = Evidence::new(&lock, rig.run).unwrap();
            let undo = evidence.undo(&other_undo).unwrap();
            assert!(undo.read_receipt().unwrap().is_some());
        }
        let mut other_receipt = matching.clone();
        other_receipt["step"]["undo"] = json!(&other_undo);
        let before = snapshot(&rig.base);

        let wrong_plan = answer_undo(rig, &rig.undo, other_plan).await;
        let wrong_receipt = answer_undo(rig, &other_undo, other_receipt).await;
        let same = answer_undo(rig, &rig.undo, matching.clone()).await;
        let same_again = answer_undo(rig, &rig.undo, matching).await;
        assert_eq!(
            wrong_plan,
            Err(CheckError::Refused(codes::PLAN_CHANGED)),
            "different plan"
        );
        assert_eq!(wrong_receipt, Err(DAMAGED), "different receipt");
        assert_eq!(same, Ok(UndoOutcome::Completed));
        assert_eq!(same_again, same);
        assert_eq!(snapshot(&rig.base), before);
    }
}

#[tokio::test]
async fn complete_must_preserve_the_exchanging_seal_settled_copy_and_floors() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        pause_start(&store, cut_at("return kept folder synced")).await;
        let exchanging = record(rig).unwrap();
        let ReturnPhase::Exchanging(exchange) = &exchanging.phase else {
            panic!("expected a committed exchange");
        };
        let mut complete = exchanging.clone();
        complete.phase = ReturnPhase::Complete {
            seal: exchange.seal.clone(),
            settled: exchange.settled.clone(),
            floors: exchange.floors.clone(),
            exchanged_at_ms: AT + 2,
        };
        let complete_value = serde_json::to_value(&complete).unwrap();
        let before = snapshot(&rig.state);
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, rig.run).unwrap();
        for field in ["seal", "settled", "floors"] {
            let mut changed = complete_value.clone();
            let committed = &mut changed["phase"]["complete"];
            match field {
                "seal" => change_digest(&mut committed["seal"]["sha256"]),
                "settled" => change_digest(&mut committed["settled"]["digest"]),
                "floors" => committed["floors"]["features"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("extra-fixture-floor")),
                _ => unreachable!(),
            }
            let changed: ReturnRecord = serde_json::from_value(changed).unwrap();
            assert!(changed.intent().is_ok(), "valid record for {field}");
            assert_eq!(
                evidence.publish_return(Some(&exchanging), &changed),
                Err(DAMAGED),
                "completion changed {field}"
            );
            assert_eq!(snapshot(&rig.state), before);
        }
        drop(lock);
        rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
    }
}

fn change_digest(value: &mut Value) {
    *value = if *value == json!("0".repeat(64)) {
        json!("1".repeat(64))
    } else {
        json!("0".repeat(64))
    };
}

#[tokio::test]
async fn completed_return_keeps_the_staged_original_in_place_without_the_sentinel() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        pause_at_completion(&store).await;
        let kept = folder(rig, &pointer(rig));
        let original = rig.private().join(RETURN_PREVIOUS);
        assert!(original.is_dir());
        let sentinel = fs::read(rig.sentinel()).unwrap();
        fs::remove_file(rig.sentinel()).unwrap();
        let before = snapshot(&rig.state);

        let run = Attempt::default();
        assert_eq!(rig.start_return(&run, AT + 2).await, Err(DAMAGED));
        assert!(
            original.is_dir(),
            "the staged original moved without the sentinel"
        );
        assert!(!kept.join(ORIGINAL).exists());
        assert_eq!(snapshot(&rig.state), before);
        assert_eq!(run.counts(), (0, 0, 0));
        fs::write(rig.sentinel(), sentinel).unwrap();
        rig.start_return(&Attempt::default(), AT + 3).await.unwrap();
        assert_completed(rig, &staged, AT + 1);
    }
}

#[tokio::test]
async fn failed_return_projection_still_checks_the_record_and_sentinel() {
    for cipher in CIPHERS {
        for remove_record in [false, true] {
            let store = EditedStore::new(cipher, true).await;
            let rig = &store.rig;
            assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
            let staged = record(rig).unwrap();
            let forward = pointer(rig);
            let path = if remove_record {
                rig.private().join(RETURN_NAME)
            } else {
                rig.sentinel()
            };
            let held = rig.base.join("projection-evidence");
            let project = |_| {
                assert!(rig.sentinel().is_file());
                assert!(rig.private().join(RETURN_NAME).is_file());
                fs::rename(&path, &held).unwrap();
                Err(STOP)
            };
            let run = Attempt {
                keys: Some(&|| Ok(keys(&store.key))),
                project: Some(&project),
                ..Attempt::default()
            };
            assert_eq!(
                rig.start_return(&run, AT + 1).await,
                Err(DAMAGED),
                "missing {} after failed projection",
                if remove_record { "record" } else { "sentinel" }
            );
            assert_eq!(run.counts(), (0, 1, 1));
            assert_eq!(pointer(rig), forward);
            fs::rename(held, path).unwrap();
            rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
            assert_completed(rig, &staged, AT + 2);
        }
    }
}

#[tokio::test]
async fn return_refuses_unknown_kept_entries_before_moving_a_class() {
    for cipher in CIPHERS {
        for completing in [false, true] {
            let store = EditedStore::new(cipher, true).await;
            let rig = &store.rig;
            assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
            let staged = record(rig).unwrap();
            if completing {
                pause_at_completion(&store).await;
            } else {
                pause_start(&store, cut_at("return kept folder synced")).await;
            }
            let pending = record(rig).unwrap();
            let seal = match &pending.phase {
                ReturnPhase::Exchanging(exchange) => &exchange.seal,
                ReturnPhase::Complete { seal, .. } => seal,
                _ => panic!("expected a committed exchange"),
            };
            let unknown = folder(rig, seal).join("unknown-kept-file");
            fs::write(&unknown, b"unowned bytes").unwrap();
            let before = snapshot(&rig.state);
            let run = Attempt::default();
            assert_eq!(
                rig.start_return(&run, AT + 2).await,
                Err(DAMAGED),
                "completing={completing}"
            );
            assert_eq!(run.counts(), (0, 0, 0));
            assert_eq!(snapshot(&rig.state), before);

            fs::remove_file(unknown).unwrap();
            rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
            assert_completed(rig, &staged, if completing { AT + 1 } else { AT + 2 });
        }
    }
}

#[tokio::test]
async fn return_cleans_private_files_before_releasing_the_sentinel() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        pause_start(&store, cut_at("after sentinel unlink")).await;
        assert!(!rig.sentinel().exists());
        assert!(matches!(
            record(rig).unwrap().phase,
            ReturnPhase::Complete { .. }
        ));
        let private_at_unlink: Vec<_> = fs::read_dir(rig.private())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();

        let retry = Attempt::default();
        rig.start_return(&retry, AT + 2).await.unwrap();
        assert_eq!(retry.counts(), (0, 0, 0));
        assert_completed(rig, &staged, AT + 1);
        rig.acknowledged();
        let state = snapshot(&rig.state);
        let ordinary = Attempt::default();
        rig.start(&ordinary).await.unwrap();
        assert_eq!(ordinary.counts(), (0, 0, 0));
        assert_eq!(snapshot(&rig.state), state);
        assert_eq!(
            private_at_unlink,
            [RETURN_NAME],
            "private leftovers when the sentinel was released"
        );
    }
}
