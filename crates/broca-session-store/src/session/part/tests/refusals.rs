//! Every reason a part doesn't open or read, each as its own case.

use std::sync::atomic::Ordering;

use broca_protocol::content::{Message, Role};
use futures::executor::block_on;

use super::*;
use crate::codec::Id128;
use crate::head::{ArchiveResidence, MoveResidence, Residence};
use crate::keys::DeploymentKey;
use crate::record::Placement;
use crate::session::Carry;

cipher_tests!(
    a_key_that_isnt_there_is_named,
    storage_that_cant_be_read_now_is_worth_a_retry,
    a_part_that_isnt_here_is_missing,
    a_changed_or_lost_file_is_damage,
    what_a_newer_writer_wrote_is_unsupported,
    a_part_opens_with_every_readable_format_and_no_other,
    a_part_tells_the_number_of_the_format_it_needs,
    the_formats_of_a_part_come_from_its_head_alone,
    every_member_of_a_reference_is_compared,
    two_sessions_at_one_address_dont_open_each_others_part,
    a_message_without_facts_is_never_a_border,
    a_call_answered_after_the_border_is_never_a_border,
);

fn a_key_that_isnt_there_is_named(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 1, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        for key in [
            DeploymentKey::unloaded(None),
            DeploymentKey::new(2, &[5; 32]),
        ] {
            let opened = SealedPart::open(&backend, &key, &part).await;
            match cipher {
                // A plain session has no key to miss.
                Cipher::None => assert!(opened.is_ok()),
                Cipher::XChaCha20Poly1305 => {
                    let error = opened.err().unwrap();
                    assert_eq!(error, PartError::KeyUnavailable);
                    assert!(error.retryable());
                }
            }
        }
    });
}

fn storage_that_cant_be_read_now_is_worth_a_retry(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 1, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let watched = Watched::new(&backend);
        let opened = open(&watched, cipher, &part).await.unwrap();
        watched.broken.store(true, Ordering::SeqCst);
        let error = opened.entry(1).await.unwrap_err();
        assert_eq!(error, PartError::Io);
        assert!(error.retryable());
        // The failure's own text held a path.
        for said in [format!("{error}"), format!("{error:?}")] {
            assert!(!said.contains(PROJECT_ROOT), "{said}");
        }
        assert_eq!(reason(&watched, cipher, &part).await, PartError::Io);
        watched.broken.store(false, Ordering::SeqCst);
        assert!(opened.entry(1).await.unwrap().is_some());

        // The owner began something only it can finish.
        for residence in [
            Residence::Creating(Id128([1; 16])),
            Residence::Recovering(Id128([1; 16])),
        ] {
            rewrite_head(&backend, &deployment(cipher), |head| {
                head.residence = residence;
            })
            .await;
            assert_eq!(reason(&backend, cipher, &part).await, PartError::Io);
        }
        // A move that hasn't finished leaves the session readable.
        rewrite_head(&backend, &deployment(cipher), |head| {
            head.residence = Residence::Moving("cut".into());
        })
        .await;
        assert!(open(&backend, cipher, &part).await.is_ok());
    });
}

fn a_part_that_isnt_here_is_missing(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 1, 1).await;
        let earlier = backend.snapshot();
        rounds(&mut session, 2..3, "").await;
        seal_before(&mut session, 2).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        // The same session, whose sealed history ends sooner.
        assert_eq!(reason(&earlier, cipher, &part).await, PartError::Missing);
        assert_eq!(
            reason(&MemoryBackend::default(), cipher, &part).await,
            PartError::Missing
        );
        for residence in [
            Residence::Moved(MoveResidence {
                holder: "another computer".into(),
                cut_id: "cut".into(),
                holder_box: None,
            }),
            Residence::Archived(ArchiveResidence {
                archive: "archive".into(),
                cut_id: "cut".into(),
            }),
        ] {
            rewrite_head(&backend, &deployment(cipher), |head| {
                head.residence = residence;
            })
            .await;
            let error = reason(&backend, cipher, &part).await;
            assert_eq!(error, PartError::Missing);
            assert!(!error.retryable());
        }
    });
}

/// Where a segment's index starts, from its footer.
fn index_offset(segment: &[u8]) -> usize {
    let footer = segment.len() - 16;
    u64::from_le_bytes(segment[footer..footer + 8].try_into().unwrap()) as usize
}

fn a_changed_or_lost_file_is_damage(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 1, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let named = |end: &str| {
            backend
                .object_names(&addr())
                .into_iter()
                .find(|name| name.ends_with(end))
                .unwrap()
        };
        let (transcript, ledger) = (named("/t"), named("/l"));
        // One changed byte at a time: in the last block, the index, a directory page, and the
        // ledger segment's index.
        type At = fn(&[u8]) -> usize;
        let changes: [(String, At); 5] = [
            (transcript.clone(), |bytes| index_offset(bytes) - 1),
            (transcript.clone(), |bytes| index_offset(bytes) + 1),
            (named("/dt-1"), |bytes| bytes.len() / 2),
            (named("/dl-1"), |bytes| bytes.len() / 2),
            (ledger, |bytes| index_offset(bytes) + 1),
        ];
        for (name, at) in changes {
            let copy = backend.snapshot();
            let mut bytes = copy.get_object(&addr(), &name).await.unwrap().unwrap();
            let at = at(&bytes);
            bytes[at] ^= 1;
            copy.set_object(&addr(), &name, bytes);
            assert_eq!(
                reason(&copy, cipher, &part).await,
                PartError::Damaged,
                "{name}"
            );
        }
        for name in [&transcript, &named("/dt-1")] {
            let copy = backend.snapshot();
            let version = copy.read_head(&addr()).await.unwrap().unwrap().1;
            copy.delete_object(&addr(), name, version).await.unwrap();
            let watched = Watched::new(&copy);
            assert_eq!(reason(&watched, cipher, &part).await, PartError::Damaged);
            assert_eq!(watched.take_reads().0, 2, "the head is read again once");
            watched.only_read();
        }
        let copy = backend.snapshot();
        damage_head(&copy, |stored| stored[0] ^= 1).await;
        assert_eq!(reason(&copy, cipher, &part).await, PartError::Damaged);
        damage_head(&copy, |stored| stored.truncate(10)).await;
        assert_eq!(reason(&copy, cipher, &part).await, PartError::Damaged);

        // A medium is checked when it is read; the part opens without it.
        let media = backend
            .object_names(&addr())
            .into_iter()
            .filter(|name| name.contains("-media-"));
        let lost = backend.snapshot();
        let changed = backend.snapshot();
        let version = lost.read_head(&addr()).await.unwrap().unwrap().1;
        for name in media {
            lost.delete_object(&addr(), &name, version).await.unwrap();
            let mut bytes = changed.get_object(&addr(), &name).await.unwrap().unwrap();
            bytes[0] ^= 1;
            changed.set_object(&addr(), &name, bytes);
        }
        for copy in [lost, changed] {
            let opened = open(&copy, cipher, &part).await.unwrap();
            let medium = opened.media(1, 1, None).await;
            assert_eq!(medium.unwrap_err(), PartError::Damaged);
        }
    });
}

fn what_a_newer_writer_wrote_is_unsupported(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 1, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let copy = backend.snapshot();
        rewrite_head(&copy, &deployment(cipher), |head| head.format += 1).await;
        assert_eq!(reason(&copy, cipher, &part).await, PartError::Unsupported);
        let copy = backend.snapshot();
        rewrite_head(&copy, &deployment(cipher), |head| {
            head.features.push("a-later-format/v1".into());
        })
        .await;
        assert_eq!(reason(&copy, cipher, &part).await, PartError::Unsupported);
        let copy = backend.snapshot();
        damage_head(&copy, |stored| {
            crate::codec::put_one(stored, 500, true, &1u64);
        })
        .await;
        assert_eq!(reason(&copy, cipher, &part).await, PartError::Unsupported);

        let later = |text: &str| format!("{}2{}", &text[..1], &text[2..]);
        for part in [
            PartRef {
                locator: later(&part.locator),
                ..part.clone()
            },
            PartRef {
                position: later(&part.position),
                ..part.clone()
            },
            PartRef {
                locator: "/".into(),
                ..part.clone()
            },
        ] {
            assert_eq!(
                reason(&backend, cipher, &part).await,
                PartError::Unsupported
            );
        }
    });
}

fn every_member_of_a_reference_is_compared(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let earlier = through(&session, ROUND).await;
        let changed: [fn(&mut PartRef, &PartRef); 12] = [
            |part, _| part.locator.replace_range(20..21, "x"),
            // Another session's identity, at this address.
            |part, _| {
                let other = match &part.locator[20..21] {
                    "0" => "1",
                    _ => "0",
                };
                part.locator.replace_range(20..21, other);
            },
            |part, _| part.locator = "p1.../../secret".into(),
            |part, _| part.incarnation = "0".repeat(32),
            |part, _| part.incarnation = String::new(),
            |part, _| part.position = "s1.1".into(),
            |part, _| part.position = "s1.-1".into(),
            |part, _| part.first = 2,
            |part, _| part.tag_before = 1,
            |part, _| part.through.mid = "m6".into(),
            |part, _| part.through.tag_checkpoint -= 1,
            // A number of this history with the state of another message.
            |part, earlier| part.through = earlier.through.clone(),
        ];
        for (at, change) in changed.into_iter().enumerate() {
            let mut other = part.clone();
            change(&mut other, &earlier);
            assert_ne!(other, part);
            let error = reason(&backend, cipher, &other).await;
            assert_eq!(error, PartError::Mismatch, "change {at}");
        }
        let mut before_first = part.clone();
        before_first.through.ordinal = 0;
        assert_eq!(
            reason(&backend, cipher, &before_first).await,
            PartError::Mismatch
        );
        // A repaired history has the same address and identity, and another incarnation.
        rewrite_head(&backend, &deployment(cipher), |head| {
            head.incarnation = Id128([7; 16]);
        })
        .await;
        assert_eq!(reason(&backend, cipher, &part).await, PartError::Mismatch);
    });
}

fn two_sessions_at_one_address_dont_open_each_others_part(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 1, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        // A second session whose identity hashes to the same address, the same in everything
        // else a reference names.
        let same_address = backend.snapshot();
        rewrite_head(&same_address, &deployment(cipher), |head| {
            head.triple.project_root = "/Users/somebody/other".into();
        })
        .await;
        assert_eq!(
            reason(&same_address, cipher, &part).await,
            PartError::Mismatch
        );
    });
}

fn a_message_without_facts_is_never_a_border(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = create(&backend, cipher).await;
        for n in 0..3 {
            let question = Message::new(Role::User, vec![text(&format!("old {n}"))]);
            session
                .append(&[input("old", Placement::RunInput, question)], true)
                .await
                .unwrap();
        }
        session
            .seal_at_entry(3, &Carry::default(), 1)
            .await
            .unwrap()
            .unwrap();
        let refused = session.sealed_part().await.unwrap_err();
        assert!(matches!(refused, NoPartRef::NoFacts { ordinal: 2 }));
    });
}

fn a_call_answered_after_the_border_is_never_a_border(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        // An import into a session that isn't an archive: its result row is an input of its own,
        // and a cut can fall before it.
        let mut session = create(&backend, cipher).await;
        let rows = [
            Message::new(Role::User, vec![text("asks")]),
            Message::new(Role::Assistant, vec![call("a"), call("b")]),
            Message::new(Role::Tool, vec![result("a", "one", None)]),
            Message::new(Role::Tool, vec![result("b", "two", None)]),
            Message::new(Role::Assistant, vec![text("done")]),
            Message::new(Role::User, vec![text("thanks")]),
        ];
        let mut seqs = Vec::new();
        for (ordinal, row) in (1..).zip(rows) {
            let seq = session
                .append(
                    &[
                        input("import", Placement::Imported, row),
                        facts(ordinal, source_id(ordinal), ordinal, false),
                    ],
                    true,
                )
                .await
                .unwrap();
            seqs.push(seq);
        }
        let mut named = None;
        for (last, border) in [(1, true), (2, false), (3, false), (4, true), (5, true)] {
            session.seal(Some(seqs[last]), 1).await.unwrap();
            let part = session.sealed_part().await;
            if border {
                let part = part.unwrap().unwrap();
                assert_eq!(part.through.ordinal, last as u64);
                assert!(open(&backend, cipher, &part).await.is_ok());
                named = Some(part);
                continue;
            }
            match part.unwrap_err() {
                NoPartRef::CallsUnanswered { ordinal } => assert_eq!(ordinal, last as u64),
                other => panic!("{other:?}"),
            }
            // A reference that names such a border all the same doesn't open.
            let mut part = named.clone().unwrap();
            part.through.ordinal = last as u64;
            part.through.mid = source_id(last as u64);
            assert_eq!(
                reason(&backend, cipher, &part).await,
                PartError::Unsupported
            );
        }
    });
}

/// An archive with one import: every format name can stand in its head.
async fn sealed_archive(backend: &MemoryBackend, cipher: Cipher) -> PartRef {
    let mut session = archive(backend, cipher).await;
    import(&mut session, 0, &[("key", Some(CARRIER))]).await;
    session.seal_import_end(1).await.unwrap();
    session.sealed_part().await.unwrap().unwrap()
}

/// The number follows from the names in the part's head, not from what this build can read.
fn a_part_tells_the_number_of_the_format_it_needs(cipher: Cipher) {
    use crate::session::format_number;
    use broca_records::floor::{FORMAT_FEATURES, SEALED_IMPORT_FEATURE, SESSIONS_FORMAT};

    let backend = MemoryBackend::default();
    block_on(async {
        let part = sealed_archive(&backend, cipher).await;
        let needs = SealedPart::features_of(&backend, &deployment(cipher), &part).await;
        let mut needs = needs.unwrap();
        assert_eq!(needs, [SEALED_IMPORT_FEATURE]);
        // The number that the first released program with such parts gave them.
        assert_eq!(format_number(&needs), Some(20));
        needs.push(FORMAT_FEATURES[2].into());
        assert_eq!(format_number(&needs), Some(20));
        needs.push((*FORMAT_FEATURES.last().unwrap()).into());
        assert_eq!(format_number(&needs), Some(SESSIONS_FORMAT));
        needs.push("record-fields/v9999".into());
        assert_eq!(format_number(&needs), None);
        assert_eq!(format_number(&[]), Some(0));
    });
}

fn a_part_opens_with_every_readable_format_and_no_other(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let part = sealed_archive(&backend, cipher).await;
        let readable = crate::session::readable_features();
        let all: Vec<String> = readable.iter().map(|name| (*name).to_owned()).collect();
        rewrite_head(&backend, &deployment(cipher), |head| {
            head.features = all.clone();
        })
        .await;
        let opened = open(&backend, cipher, &part).await.unwrap();
        assert_eq!(opened.features(), all);
        for name in broca_records::floor::placement_features().chain(["record-fields/v9999"]) {
            if readable.contains(&name) {
                continue;
            }
            let copy = backend.snapshot();
            rewrite_head(&copy, &deployment(cipher), |head| {
                head.features.push(name.into());
            })
            .await;
            assert_eq!(
                reason(&copy, cipher, &part).await,
                PartError::Unsupported,
                "{name}"
            );
            // What the part needs is told all the same: another build may know the name.
            let needs = SealedPart::features_of(&copy, &deployment(cipher), &part).await;
            assert_eq!(needs.unwrap().last().unwrap(), name);
        }
    });
}

fn the_formats_of_a_part_come_from_its_head_alone(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let part = sealed_archive(&backend, cipher).await;
        let key = deployment(cipher);
        let watched = Watched::new(&backend);
        let needs = SealedPart::features_of(&watched, &key, &part).await;
        assert_eq!(
            needs.unwrap(),
            [broca_records::floor::SEALED_IMPORT_FEATURE]
        );
        assert_eq!(watched.take_reads(), (1, 0));
        watched.only_read();

        let refused = async |backend: &MemoryBackend, part: &PartRef| {
            let needs = SealedPart::features_of(backend, &key, part).await;
            needs.unwrap_err()
        };
        assert_eq!(
            refused(&MemoryBackend::default(), &part).await,
            PartError::Missing
        );
        // The head of another session, of another incarnation, or of an older copy says nothing
        // of the part.
        let changes: [fn(&mut crate::head::Head); 3] = [
            |head| head.triple.session = "another".into(),
            |head| head.incarnation = Id128([7; 16]),
            |head| head.transcript_dir = None,
        ];
        for change in changes {
            let copy = backend.snapshot();
            rewrite_head(&copy, &key, change).await;
            assert_ne!(refused(&copy, &part).await, PartError::Unsupported);
        }
        damage_head(&backend, |stored| stored[0] ^= 1).await;
        assert_eq!(refused(&backend, &part).await, PartError::Damaged);
    });
}
