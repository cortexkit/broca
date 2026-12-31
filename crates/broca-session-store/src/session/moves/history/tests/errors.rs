use super::{Verdict::*, *};
use crate::{directory::Pages, record::PartKind, setup::SetupStore};

cipher_tests!(late_damage_is_an_error_before_any_difference);

fn late_damage_is_an_error_before_any_difference(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        fixture.create(&store).await.close().await.unwrap();
        let seed = fixture.export(&store).await;
        let key = fixture.deployment.setup_key_for(cipher).unwrap();
        let (part, _) = SetupStore::new(&store, &key)
            .put(PartKind::SystemText, b"synthetic setup")
            .await
            .unwrap();
        let mut session = fixture.open(&store).await;
        session
            .append(
                &[
                    Record::RunStart(Box::new(start("run", vec![part]))),
                    input("run", &"a".repeat(18_000)),
                    input("run", &"b".repeat(18_000)),
                    ended("run"),
                ],
                true,
            )
            .await
            .unwrap();
        let next = session
            .append(
                &[started("next"), input("next", "keep open"), ended("next")],
                true,
            )
            .await
            .unwrap();
        session.seal(Some(next + 1), 300).await.unwrap();
        let good = fixture.export(&store).await;
        let mut other_class = fixture.copy(&good);
        other_class.header.class = "durable".into();
        let different = fixture
            .extend(
                &seed,
                &[
                    started("run"),
                    input("run", "another message"),
                    ended("run"),
                ],
            )
            .await;
        fixture
            .check("all dependencies present", &good, &good, Preserved)
            .await;
        fixture
            .check(
                "the readable class difference",
                &good,
                &other_class,
                Different,
            )
            .await;
        fixture
            .check(
                "the readable transcript difference",
                &good,
                &different,
                Different,
            )
            .await;

        let frame = session.key.frame_key();
        let pages = Pages {
            backend: &store,
            addr: &fixture.addr,
            session: session.head().session_id,
            key: &frame,
            fanout: crate::directory::FANOUT,
        };
        let entries = pages
            .entries_between(session.head().transcript_dir.as_ref(), 0, u64::MAX)
            .await
            .unwrap();
        let object = &entries.last().unwrap().object;
        let layout = session
            .sealed_layout(object, &frame)
            .await
            .unwrap()
            .unwrap();
        assert!(
            layout.index.blocks.len() > 1,
            "the corruption must be in a later block"
        );
        let (offset, _) = layout.block_span(layout.index.blocks.len() - 1).unwrap();
        let mut corrupt_block = fixture.copy(&good);
        corrupt_block
            .files
            .get_mut(&format!("objects/{}/{object}", fixture.addr.0))
            .unwrap()[offset as usize] ^= 0x80;

        let mut missing_setup = fixture.copy(&good);
        let setup = missing_setup
            .files
            .keys()
            .find(|name| name.starts_with("setup/") || name.starts_with("setup-plain/"))
            .unwrap()
            .clone();
        assert!(missing_setup.files.remove(&setup).is_some());

        session
            .append(&[input("next", "unsynced batch")], false)
            .await
            .unwrap();
        let complete = fixture.export(&store).await;
        fixture
            .check("complete tail", &complete, &good, Preserved)
            .await;
        let log = format!(
            "logs/{}/{}",
            fixture.addr.0,
            crate::codec::hex(&session.log.0)
        );
        let mut torn = fixture.copy(&complete);
        let bytes = torn.files.get_mut(&log).unwrap();
        bytes.pop();
        assert!(bytes.len() > session.head().open_log.as_ref().unwrap().synced_len as usize);

        for (label, damaged) in [
            ("late sealed block", corrupt_block),
            ("reachable setup part", missing_setup),
            ("incomplete open batch", torn),
        ] {
            for clean in [&good, &other_class, &different] {
                fixture.check(label, &damaged, clean, Unreadable).await;
                fixture.check(label, clean, &damaged, Unreadable).await;
            }
        }
    });
}
