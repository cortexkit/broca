//! Parts of a session that enrolled in the current compaction contract: the enrollment counted
//! the part numbers of the messages before it again.

use broca_protocol::content::{Message, Role};
use futures::executor::block_on;

use super::*;
use crate::record::{CompactionEnrolled, EnrolledEntries, EnrolledEntry, Placement, Record};

cipher_tests!(the_enrollments_numbers_name_the_part);

/// Four questions, each placed under facts with a number that means nothing on the contract.
/// The enrollment counts them from 10 and hides the first.
const BEFORE: u64 = 4;

fn question(ordinal: u64, tag_base: u64) -> [Record; 2] {
    let role = if ordinal == 1 {
        Role::System
    } else {
        Role::User
    };
    let message = Message::new(role, vec![text(&format!("question {ordinal}"))]);
    [
        input("run", Placement::RunInput, message),
        facts(ordinal, format!("m{}", ordinal - 1), tag_base, true),
    ]
}

fn the_enrollments_numbers_name_the_part(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = create(&backend, cipher).await;
        for ordinal in 1..=BEFORE {
            session.append(&question(ordinal, 0), true).await.unwrap();
        }
        let seal = |ordinal| (ordinal, crate::session::Carry::default());
        let (ordinal, carry) = seal(3);
        session.seal_at_entry(ordinal, &carry, 1).await.unwrap();
        let before = session.sealed_part().await.unwrap().unwrap();
        assert_eq!(before.through.tag_checkpoint, 1);

        let decided = |ordinal| EnrolledEntry {
            ordinal,
            tag_base: if ordinal == 1 { 10 } else { 8 + ordinal },
            written_at_ms: 100,
            suppressed: ordinal == 1,
            notice: None,
        };
        let entries = EnrolledEntries {
            entries: (1..=BEFORE).map(decided).collect(),
        };
        let overlay = session.put_enrollment(&entries).await.unwrap();
        let [asked, asked_facts] = question(5, 13);
        session
            .append(
                &[
                    start("run-5", false),
                    asked,
                    asked_facts,
                    Record::CompactionEnrolled(CompactionEnrolled {
                        through_ordinal: BEFORE,
                        tag_floor: 10,
                        tag_high: 13,
                        overlay,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        session.append(&question(6, 14), true).await.unwrap();
        // Its sealed history doesn't know of the new count yet, so nothing can be named by it.
        assert!(matches!(
            session.sealed_part().await.unwrap_err(),
            NoPartRef::EnrollmentNotSealed
        ));

        for (kept, last, checkpoint, reads) in [(4, 3, 12, 12), (6, 5, 14, 11)] {
            let (ordinal, carry) = seal(kept);
            session.seal_at_entry(ordinal, &carry, 1).await.unwrap();
            let part = session.sealed_part().await.unwrap().unwrap();
            assert_eq!(
                (part.through.ordinal, part.through.tag_checkpoint),
                (last, checkpoint)
            );
            let watched = Watched::new(&backend);
            let opened = open(&watched, cipher, &part).await.unwrap();
            // One read more while the last message is one the enrollment decided about.
            assert_eq!(watched.take_reads(), (1, reads), "through {last}");
            let limit = last as usize;
            assert_eq!(
                opened
                    .entries(1, PageDirection::Forward, ALL)
                    .await
                    .unwrap(),
                session.entries(1, limit).await.unwrap()
            );
            let served = opened
                .compaction_entries(1, PageDirection::Forward, ALL)
                .await
                .unwrap();
            assert_eq!(served, session.compaction_entries(1, limit).await.unwrap());
            assert!(served[0].message.content.is_empty());
            // The hidden message takes no number. The count starts after it.
            assert_eq!(opened.block_by_number(1).await.unwrap(), None);
            assert_eq!(opened.block_by_number(10).await.unwrap(), None);
            for number in 11..=checkpoint {
                let found = opened.block_by_number(number).await.unwrap().unwrap();
                assert_eq!((found.entry.ordinal, found.block), (number - 9, 0));
                assert_eq!(found.entry, served[number as usize - 10]);
            }
            watched.only_read();
        }
        // A reference from before the enrollment names numbers that no longer hold.
        assert_eq!(reason(&backend, cipher, &before).await, PartError::Mismatch);
    });
}
