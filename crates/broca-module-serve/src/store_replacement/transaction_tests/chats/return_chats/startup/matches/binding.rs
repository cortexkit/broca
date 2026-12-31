use super::*;
use crate::store_replacement::evidence::{JOURNAL_NAME, RECEIPT_NAME};

#[tokio::test]
async fn startup_rechecks_paired_lists_and_undo_does_not_trust_invalid_evidence() {
    for cipher in CIPHERS {
        for fault in ["different classification", "missing", "overlap", "outside"] {
            let mut rig = Rig::new(false);
            rig.this_computer = true;
            let key = deployment(cipher);
            let chat = Chat::create(&rig.entry(), "bound", &key, &delivered("saved")).await;
            fs::create_dir_all(&rig.state).unwrap();
            copy(&rig.entry(), &rig.live());
            let original = snapshot(&rig.live());
            rig.seal();
            rig.place().await.unwrap();
            let paths = [
                rig.private().join(JOURNAL_NAME),
                rig.undo.join(RECEIPT_NAME),
            ];
            let originals = paths.each_ref().map(|path| fs::read(path).unwrap());
            for (path, bytes) in paths.iter().zip(&originals) {
                let mut value: Value = serde_json::from_slice(bytes).unwrap();
                let binding = &mut value["data"]["binding"];
                match fault {
                    "different classification" => {
                        binding["kept"] = json!([chat.addr.0]);
                        binding["replaced"] = json!([]);
                    }
                    "missing" => {
                        binding.as_object_mut().unwrap().remove("kept");
                    }
                    "overlap" => binding["kept"] = json!([chat.addr.0]),
                    "outside" => binding["kept"] = json!(["abcdefabcdefabcd"]),
                    _ => unreachable!(),
                }
                fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
            }
            assert_eq!(
                rig.start(&Attempt::default()).await,
                Err(DAMAGED),
                "{fault}"
            );
            assert_eq!(snapshot(&rig.live()), original);
            assert!(!rig.previous().exists());
            if fault != "different classification" {
                let before = snapshot(&rig.base);
                assert_eq!(rig.undo(&Attempt::default()).await, Err(DAMAGED), "{fault}");
                assert_eq!(snapshot(&rig.base), before);
                for (path, bytes) in paths.iter().zip(&originals) {
                    fs::write(path, bytes).unwrap();
                }
            }
            assert_eq!(
                rig.undo(&Attempt::default()).await,
                Ok(UndoOutcome::Completed),
                "{fault}"
            );
            rig.start(&Attempt::default()).await.unwrap();
            assert_eq!(snapshot(&rig.live()), original);
            rig.acknowledged();
        }
    }
}
