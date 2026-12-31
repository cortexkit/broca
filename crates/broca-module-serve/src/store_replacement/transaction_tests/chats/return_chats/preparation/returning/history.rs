use broca_module::store_open::replacement::{prepare, Outcome};
use broca_session_store::codec::hex;

use super::super::super::super::outgoing_fixture::{assert_published_sends, tear_last_send};
use super::super::super::{delivered, sender, Attempt, Fingerprints, Record, CIPHERS};
use super::super::{
    assert_refused, prepare_return, read_staged_return, LocalBackend, Session, AT, DAMAGED,
};
use super::residence::replace_outgoing;
use super::*;
use crate::store_replacement::evidence::TreeKind;
use crate::store_replacement::tree::copy_tree;

#[tokio::test]
async fn place_then_undo_returns_the_original_chats_complete_records_before_a_torn_end() {
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.live(), "torn-original", &key, &delivered("first")).await;
        let mut writer = Session::load(
            LocalBackend::new(rig.live()),
            chat.addr.clone(),
            &chat.triple,
            &key,
        )
        .await
        .unwrap();
        writer.append(&delivered("second"), true).await.unwrap();
        writer.close().await.unwrap();
        tear_last_send(&rig, &chat, &key).await;
        restore(&rig, &key).await;
        assert_published_sends(&rig, &chat, &["first", "second"]);
        replace_outgoing(&rig, &chat, "torn-original", &key).await;
        stage_rig(&rig).await;
        rig.start_return(
            &Attempt {
                keys: Some(&|| Ok(settled(&key))),
                ..Attempt::default()
            },
            AT + 1,
        )
        .await
        .unwrap();
        let view = chat.view(&rig.live(), &key).await;
        let mut runs = Vec::new();
        view.visit_records(|_, record| {
            if let Record::Input(input) = record {
                runs.push(input.run_id.clone());
            }
        })
        .await
        .unwrap();
        assert_eq!(runs, ["first", "second"]);
        let proof = Fingerprints::collect(&view).await.unwrap();
        assert_eq!(proof.entries().len(), 2);
        for id in ["first", "second"] {
            assert!(proof.contains(&sender("fixture-sender"), id).unwrap());
        }
    }
}

#[tokio::test]
async fn prepare_return_refuses_an_original_that_needs_repair() {
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.live(), "damaged", &key, &delivered("first")).await;
        let mut writer = Session::load(
            LocalBackend::new(rig.live()),
            chat.addr.clone(),
            &chat.triple,
            &key,
        )
        .await
        .unwrap();
        writer.append(&delivered("sealed"), true).await.unwrap();
        writer.append(&delivered("open"), true).await.unwrap();
        let sealed = writer
            .seal_at_entry(writer.conversation.placed, &Default::default(), AT)
            .await
            .unwrap()
            .unwrap();
        assert!(sealed.transcript_records > 0);
        writer.close().await.unwrap();
        // A transcript-only loss can leave the send ledger readable but would still cause
        // ordinary replacement preparation to roll back to an older head.
        fs::remove_file(
            rig.live()
                .join("objects")
                .join(&chat.addr.0)
                .join(hex(&sealed.change.0))
                .join("t"),
        )
        .unwrap();
        let view = chat.view(&rig.live(), &key).await;
        view.visit_complete_ledger(|_| {}).await.unwrap();
        drop(view);
        // The ordinary replacement preparer is allowed to repair a detached copy. Verify
        // that the rollback fixture reaches that decision instead of failing its first read.
        let damaged = snapshot(&rig.live());
        let scratch = rig.base.join("repair-control");
        fs::create_dir(&scratch).unwrap();
        copy_tree(&rig.live(), &class(&scratch), TreeKind::Class, |_| Ok(())).unwrap();
        fs::write(
            scratch.join("preparing-replacement"),
            b"broca-replacement/v1\n",
        )
        .unwrap();
        let control = prepare(
            &scratch,
            std::slice::from_ref(&chat.addr),
            settled(&key).deployment,
            AT,
            |_| Ok::<_, ()>(()),
        )
        .await
        .unwrap();
        match &control.chats[&chat.addr].outcome {
            Outcome::Repaired(report) => assert!(report.to < report.from),
            outcome => panic!("unexpected outcome: {outcome:?}"),
        }
        assert!(control.unverified_parts.is_empty());
        assert_eq!(snapshot(&rig.live()), damaged);
        restore(&rig, &key).await;
        replace_outgoing(&rig, &chat, "damaged", &key).await;
        stage_rig(&rig).await;
        retire_service(&rig, true);
        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        assert_eq!(snapshot(staged.original().unwrap().0), damaged);
        assert_ne!(snapshot(staged.live().0), damaged);
        let before = snapshot(&rig.base);
        let mut reports = 0;
        let refused = prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&key))),
            |units| {
                reports += 1;
                match reports {
                    1 => assert_eq!(units, 2),
                    2 => {
                        assert!(units > 0);
                        let paths = attempts(&rig);
                        assert_eq!(paths.len(), 1);
                        assert_eq!(snapshot(&class(&paths[0])), damaged);
                    }
                    _ => panic!("a damaged original must not reach the final report"),
                }
                Ok(())
            },
        )
        .await;
        assert_refused(refused, DAMAGED);
        assert_eq!(reports, 2);
        assert!(attempts(&rig).is_empty());
        assert_eq!(snapshot(&rig.base), before);
    }
}
