use super::{addr, deployment, input, log_bytes, step_start, triple, Cipher, Record, Session};
use crate::backend::MemoryBackend;
use crate::codec::{hex, Message as _};
use crate::record::Delivery;
use crate::session::Recovery;
use futures::executor::block_on;

mod cases;

// Repaired operational state, then original sequence and body of each kept ledger record.
// The delivery has a pending steer but no stored receipt sequence.
const ORDINARY_REPAIR: &str = concat!(
    "12391201727200e2011b2003320d1002220922071205737465657262086f6c642d73656e64820200a00201",
    "e2020d120172220612017022016d4001a20108220612017022016dc2010a120612017022016d6000900200",
    "b2021310013001620d120172220612017022016d4001820306920103703a6dc00301\n",
    "2:120172220612017022016d4001\n",
    "3:1201722001\n",
    "4:1201722001520a687474705f6572726f726092038201206161616161616161616161616161616161616161616161616161616161616161a201206262626262626262626262626262626262626262626262626262626262626262\n",
    "5:12086f6c642d73656e6422017232057374656572420d10022209220712057374656572",
);

cipher_tests!(ordinary_repair_keeps_captured_operations_and_record_bodies);

fn ordinary_repair_keeps_captured_operations_and_record_bodies(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::Input(input) = input("steer") else {
            unreachable!()
        };
        let first = session
            .append(
                &[
                    Record::RunStart(Box::new(super::RunStart::decode(super::START).unwrap())),
                    step_start(),
                    Record::decode(68, super::ATTEMPT_V28).unwrap(),
                    Record::Delivery(Delivery {
                        submission_id: "old-send".into(),
                        run_id: "r".into(),
                        mode: "steer".into(),
                        input: vec![(*input.message).clone()],
                        tool_call_id: None,
                        appended_text: None,
                        written_at_ms: None,
                        tags_v1: None,
                        input_listed: None,
                        message: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        session.append(&[super::input("kept")], true).await.unwrap();
        let log = session.open_log().0;
        let mut bytes = log_bytes(&session).await;
        drop(session);
        bytes[60] ^= 0x40; // Damage only the checkpoint, whose state can be rebuilt.
        store.set_log(&addr(), &log, bytes);
        let Recovery::Recovered(recovered) =
            Session::recover(&store, addr(), &triple(), &key, 1_000)
                .await
                .unwrap()
        else {
            panic!("expected checkpoint repair");
        };
        assert!(!recovered.loss_aware);
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let mut capture = vec![hex(&session.operations.encode())];
        for seq in first..first + 4 {
            let record = session.ledger_record(seq).await.unwrap().unwrap();
            capture.push(format!("{seq}:{}", hex(&record.encode_body())));
        }
        assert_eq!(capture.join("\n"), ORDINARY_REPAIR);
    });
}
