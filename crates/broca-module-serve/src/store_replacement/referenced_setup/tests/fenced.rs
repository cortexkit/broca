use broca_session_store::segment::{Segment, BLOCK_TARGET};

use super::*;

#[tokio::test]
async fn whole_fenced_copies_contribute_plain_and_encrypted_setup_without_changing_the_fence() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for position in [Position::Moved, Position::Archived] {
            let mut rig = Rig::new(cipher);
            let (part, path) = rig.part(b"kept by the fenced chat").await;
            let (queued_part, _) = rig.part(b"only a queued send names this").await;
            let [start, end] = run("run", vec![part], None);
            let (addr, _) = rig
                .chat(1, &[start, end, queued("waiting", vec![queued_part])])
                .await;
            rig.ready(&addr, position).await;
            let head = rig.store.read_head(&addr).await.unwrap().unwrap();
            assert!(match position {
                Position::Moved =>
                    matches!(rig.prepared.chats[&addr].residence, Residence::Moved(_)),
                Position::Archived =>
                    matches!(rig.prepared.chats[&addr].residence, Residence::Archived(_)),
                _ => false,
            });
            let mut work = 0;
            let selected = collect(&rig.root, &rig.prepared, Arc::clone(&rig.key), |delta| {
                work += delta;
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(selected, BTreeSet::from([path]));
            assert_eq!(work, 1);
            assert_eq!(rig.store.read_head(&addr).await.unwrap(), Some(head));
            assert_eq!(
                collect(&rig.root, &rig.prepared, Arc::clone(&rig.key), |_| Err(
                    CheckError::NotFinished
                ))
                .await,
                Err(STOPPED)
            );
        }
    }
}

#[derive(Clone, Copy)]
enum Damage {
    Missing,
    CorruptPayload,
    LateBlock,
}

#[tokio::test]
async fn damaged_fenced_copies_contribute_nothing_but_another_chat_can_prove_a_shared_part() {
    for position in [Position::Moved, Position::Archived] {
        for damage in [Damage::Missing, Damage::CorruptPayload, Damage::LateBlock] {
            let mut rig = Rig::new(Cipher::XChaCha20Poly1305);
            let (shared, shared_path) = rig.part(b"shared with another chat").await;
            let (unique, unique_path) = rig.part(b"named only by the damaged chat").await;
            let mut records = run("early", vec![shared.clone(), unique], None).to_vec();
            records.extend(run("late", vec![], Some("a".repeat(2 * BLOCK_TARGET))));
            let (addr, triple) = rig.chat(1, &records).await;
            let name = seal_ledger(&rig, &addr, &triple).await;
            rig.ready(&addr, position).await;
            assert_eq!(
                rig.collect().await.unwrap(),
                BTreeSet::from([shared_path.clone(), unique_path.clone()])
            );
            let head = rig.store.read_head(&addr).await.unwrap().unwrap();
            let unique_path = rig.class.join(unique_path);
            match damage {
                Damage::Missing => fs::remove_file(unique_path).unwrap(),
                Damage::CorruptPayload => fs::write(unique_path, b"corrupt payload").unwrap(),
                Damage::LateBlock => damage_late_block(&rig, &addr, &head.0, &name),
            }
            assert_eq!(
                collect(&rig.root, &rig.prepared, Arc::clone(&rig.key), |_| panic!(
                    "damaged chat reported as collected"
                ))
                .await
                .unwrap(),
                BTreeSet::new()
            );
            let (other, _) = rig.chat(2, &run("other", vec![shared], None)).await;
            rig.ready(&other, Position::Local).await;
            assert_eq!(rig.collect().await.unwrap(), BTreeSet::from([shared_path]));
            assert_eq!(rig.store.read_head(&addr).await.unwrap(), Some(head));
        }
    }
}

async fn seal_ledger(rig: &Rig, addr: &SessionAddr, triple: &SessionTriple) -> String {
    let mut session = Session::load(&rig.store, addr.clone(), triple, &rig.key)
        .await
        .unwrap();
    let sealed = session.seal(None, 42).await.unwrap();
    format!("{}/l", hex(&sealed.change.0))
}

fn damage_late_block(rig: &Rig, addr: &SessionAddr, head_bytes: &[u8], name: &str) {
    let path = rig.class.join("objects").join(&addr.0).join(name);
    let mut bytes = fs::read(&path).unwrap();
    let (_, key) = head::open(head_bytes, &rig.key).unwrap();
    let key = key.frame_key();
    let segment = Segment::open(&bytes, &key, name.as_bytes()).unwrap();
    let count = segment.index.blocks.len();
    assert!(count > 1);
    assert!((0..count - 1).any(|position| {
        segment
            .block(position)
            .unwrap()
            .iter()
            .any(|(_, record)| matches!(record, Record::RunStart(start) if !start.setup.is_empty()))
    }));
    let last = segment.index.blocks.last().unwrap();
    let at = usize::try_from(last.offset + last.len - 1).unwrap();
    bytes[at] ^= 1;
    fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn fenced_io_and_unavailable_keys_are_not_reported_as_incomplete_copies() {
    for position in [Position::Moved, Position::Archived] {
        let mut rig = Rig::new(Cipher::XChaCha20Poly1305);
        let (part, path) = rig.part(b"fenced setup").await;
        let (addr, _) = rig.chat(1, &run("run", vec![part], None)).await;
        rig.ready(&addr, position).await;
        assert_eq!(rig.collect().await.unwrap(), BTreeSet::from([path.clone()]));
        let unavailable = Arc::new(DeploymentKey::unloaded(Some(7)));
        assert_eq!(
            collect(&rig.root, &rig.prepared, unavailable, |_| Ok(())).await,
            Err(SetupError::KeyUnavailable)
        );
        let path = rig.class.join(path);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert_eq!(rig.collect().await, Err(STOPPED));
    }
}
