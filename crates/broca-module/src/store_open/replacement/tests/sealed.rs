use super::*;

use broca_records::floor::{HARNESS_FREEZE_FEATURE, SEALED_IMPORT_FEATURE};
use broca_session_store::codec::hex;
use broca_session_store::head::EarlierParts;
use broca_session_store::record::{HarnessFrozen, Record};
use broca_session_store::segment::Segment;
use broca_session_store::session::{Carry, PageDirection, PartSession, SealedPart};
use broca_session_store::synthetic::{self, Shape};

use crate::store_open::triple;

pub(super) struct Source {
    pub(super) addr: SessionAddr,
    pub(super) bind: BindIdentity,
    pub(super) part: PartRef,
    segment: String,
}

pub(super) async fn source(rig: &Rig, class: StorageClass, key: &DeploymentKey) -> Source {
    let bind = bind(rig, "source");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let mut session = Session::create(
        LocalBackend::for_state_root(rig.root.join(class.store_dir()), &rig.root),
        addr.clone(),
        triple(&bind),
        key,
        false,
    )
    .await
    .unwrap();
    synthetic::write(&mut session, &Shape::production(48))
        .await
        .unwrap();
    let sealed = session
        .seal_at_entry(41, &Carry::default(), 5)
        .await
        .unwrap()
        .unwrap();
    let part = session.sealed_part().await.unwrap().unwrap();
    session
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "old-move".into(),
                request_key: "freeze-1".into(),
            })],
            true,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    Source {
        addr,
        bind,
        part,
        segment: format!("{}/t", hex(&sealed.change.0)),
    }
}

fn moved() -> Residence {
    Residence::Moved(MoveResidence {
        holder: "other-computer".into(),
        cut_id: "cut".into(),
        holder_box: None,
    })
}

fn moving() -> Residence {
    Residence::Moving("cut".into())
}

pub(super) async fn referring(
    rig: &Rig,
    name: &str,
    earlier: EarlierPart,
    residence: Residence,
) -> SessionAddr {
    referring_with_key(rig, name, earlier, residence, &plain()).await
}

pub(super) async fn referring_with_key(
    rig: &Rig,
    name: &str,
    earlier: EarlierPart,
    residence: Residence,
    key: &DeploymentKey,
) -> SessionAddr {
    let bind = bind(rig, name);
    let addr = SessionAddr(broca_core::session_addr(&bind));
    Session::create_at_ordinal(
        LocalBackend::for_state_root(&rig.class, &rig.root),
        addr.clone(),
        triple(&bind),
        key,
        false,
        earlier.part.through.ordinal + 1,
        earlier.part.through.tag_checkpoint,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    rig.change_head(&addr, key, |head, _| {
        head.earlier = Some(EarlierParts {
            parts: vec![earlier],
        });
        head.residence = residence;
    });
    addr
}

pub(super) fn local_part(part: &PartRef) -> EarlierPart {
    EarlierPart {
        store: PART_STORE.into(),
        part: part.clone(),
    }
}

pub(super) fn checked_events(addresses: &[SessionAddr]) -> Vec<Progress> {
    addresses
        .iter()
        .cloned()
        .map(|addr| Progress::HeadChecked { addr })
        .collect()
}

pub(super) fn segment_path(rig: &Rig, source: &Source) -> PathBuf {
    rig.class
        .join("objects")
        .join(&source.addr.0)
        .join(&source.segment)
}

fn middle_block(rig: &Rig, source: &Source) -> (std::ops::Range<usize>, u64) {
    let bytes = fs::read(segment_path(rig, source)).unwrap();
    let key = DataKey::plain().frame_key();
    let segment = Segment::open(&bytes, &key, source.segment.as_bytes()).unwrap();
    assert!(segment.index.blocks.len() >= 3);
    let block = &segment.index.blocks[segment.index.blocks.len() / 2];
    (
        block.offset as usize..(block.offset + block.len) as usize,
        block.first_ordinal.unwrap(),
    )
}

#[tokio::test]
async fn fenced_copies_share_one_page_walk_and_keep_the_same_frozen_part() {
    let rig = Rig::new();
    let key = plain();
    let source = source(&rig, StorageClass::Durable, &key).await;
    middle_block(&rig, &source);
    rig.change_head(&source.addr, &key, |head, _| head.residence = moving());

    let own = local_part(&source.part);
    let a = referring(&rig, "one", own.clone(), moved()).await;
    let b = referring(&rig, "two", own.clone(), moved()).await;
    let other = EarlierPart {
        store: "other-runner".into(),
        part: PartRef {
            locator: "opaque locator".into(),
            incarnation: "other incarnation".into(),
            position: "other position".into(),
            ..source.part.clone()
        },
    };
    let c = referring(&rig, "other", other.clone(), moved()).await;
    let mut addresses = [source.addr.clone(), a.clone(), b.clone(), c.clone()];
    addresses.sort();

    let read = async || {
        let part = SealedPart::open(LocalBackend::new(&rig.class), &key, &source.part)
            .await
            .unwrap();
        let view = Session::view(
            LocalBackend::new(&rig.class),
            source.addr.clone(),
            &triple(&source.bind),
            &key,
        )
        .await
        .unwrap();
        assert_eq!(view.sealed_part().await.unwrap().unwrap(), source.part);
        let freeze = *view.operations.harness_freeze.clone().unwrap();
        let messages = part
            .entries(source.part.first, PageDirection::Forward, 48)
            .await
            .unwrap();
        assert_eq!(
            messages.last().unwrap().ordinal,
            source.part.through.ordinal
        );
        (part.reference().clone(), messages, freeze)
    };
    let original = read().await;
    let before = snapshot(&rig.root);
    let (result, events) = rig.run(&addresses, plain()).await;
    let prepared = result.unwrap();
    rig.assert_only_marker_used(before);
    assert_eq!(read().await, original);

    let mut expected = checked_events(&addresses);
    // The part is longer than one page and appears in two heads, but each page is read once.
    assert!(original.1.len() > 16);
    expected.extend(original.1.chunks(16).map(|page| Progress::PartPageRead {
        part: source.part.clone(),
        first: page.first().unwrap().ordinal,
        last: page.last().unwrap().ordinal,
    }));
    assert_eq!(events, expected);
    assert_eq!(prepared.unverified_parts, std::slice::from_ref(&other));
    assert_eq!(prepared.chats.len(), addresses.len());
    assert_eq!(prepared.chats[&source.addr].triple, triple(&source.bind));
    assert_eq!(prepared.chats[&source.addr].residence, moving());
    assert_eq!(prepared.chats[&a].earlier, std::slice::from_ref(&own));
    assert_eq!(prepared.chats[&b].earlier, [own]);
    assert_eq!(prepared.chats[&c].earlier, [other]);
    assert!(prepared
        .chats
        .values()
        .all(|chat| chat.outcome == Outcome::Fenced));
    assert!(prepared.required_features.contains(HARNESS_FREEZE_FEATURE));
    assert!(prepared.required_features.contains(SEALED_IMPORT_FEATURE));
    assert_eq!(
        prepared.required_features,
        prepared
            .chats
            .values()
            .flat_map(|chat| chat.features.iter().cloned())
            .collect(),
    );
    assert!(rig
        .expect(&addresses, plain(), PrepareError::BadInput)
        .await
        .is_empty());
}

#[tokio::test]
async fn a_missing_middle_block_fails_even_though_exact_open_reads_the_intact_end() {
    let rig = Rig::new();
    let key = plain();
    let source = source(&rig, StorageClass::Durable, &key).await;
    rig.change_head(&source.addr, &key, |head, _| head.residence = moving());
    let continued = referring(&rig, "continuing", local_part(&source.part), moved()).await;
    let eligible = rig.create(&bind(&rig, "can-settle"), &key).await;
    rig.change_head(&eligible, &key, |head, _| head.residence = moving());
    let mut addresses = [source.addr.clone(), continued, eligible];
    addresses.sort();

    // Remove only the middle block's bytes, preserving the offsets and checks for all others.
    let (span, middle) = middle_block(&rig, &source);
    let path = segment_path(&rig, &source);
    let mut bytes = fs::read(&path).unwrap();
    bytes[span].fill(0);
    fs::write(path, bytes).unwrap();

    let part = SealedPart::open(LocalBackend::new(&rig.class), &key, &source.part)
        .await
        .unwrap();
    assert!(part.entry(source.part.first).await.unwrap().is_some());
    assert!(part
        .entry(source.part.through.ordinal)
        .await
        .unwrap()
        .is_some());
    assert!(part.entry(middle).await.is_err());

    let events = rig
        .expect(&addresses, plain(), PrepareError::UnrestorableChat)
        .await;
    assert!(events.starts_with(&checked_events(&addresses)));
    assert!(events[addresses.len()..].iter().all(|event| matches!(event,
        Progress::PartPageRead { last, .. } if *last < middle
    )));
}

#[tokio::test]
async fn a_page_callback_can_stop_before_the_marker_is_consumed() {
    let rig = Rig::new();
    let source = source(&rig, StorageClass::Durable, &plain()).await;
    rig.change_head(&source.addr, &plain(), |head, _| head.residence = moving());
    let continued = referring(&rig, "continuing", local_part(&source.part), moved()).await;
    let mut addresses = [source.addr, continued];
    addresses.sort();
    let before = snapshot(&rig.root);
    let mut events = Vec::new();
    let result = prepare(&rig.root, &addresses, Arc::new(plain()), 7, |event| {
        let page = matches!(event, Progress::PartPageRead { .. });
        events.push(event);
        if page {
            Err("caller refused progress")
        } else {
            Ok(())
        }
    })
    .await;
    assert_eq!(result, Err(PrepareError::InterruptedProgress));
    assert_eq!(&events[..2], &checked_events(&addresses));
    assert_eq!(
        events[2..],
        [Progress::PartPageRead {
            part: source.part,
            first: 1,
            last: 16
        }]
    );
    assert_eq!(snapshot(&rig.root), before);
}

enum UnavailableSource {
    OtherClass,
    Deleted,
    Moved,
    Archived,
}

async fn refuses_source(unavailable: UnavailableSource) {
    // Both an active and a fenced referring head depend on the complete part.
    for residence in [Residence::Local(()), moved()] {
        let rig = Rig::new();
        let key = plain();
        let class = match unavailable {
            UnavailableSource::OtherClass => StorageClass::Ordinary,
            _ => StorageClass::Durable,
        };
        let source = source(&rig, class, &key).await;
        let continued = referring(&rig, "continuing", local_part(&source.part), residence).await;
        let mut addresses = vec![continued];
        match unavailable {
            UnavailableSource::OtherClass => {}
            UnavailableSource::Deleted => fs::remove_file(rig.head_path(&source.addr)).unwrap(),
            UnavailableSource::Moved | UnavailableSource::Archived => {
                rig.change_head(&source.addr, &key, |head, _| {
                    head.residence = match unavailable {
                        UnavailableSource::Moved => moved(),
                        _ => Residence::Archived(ArchiveResidence {
                            archive: "archive".into(),
                            cut_id: "cut".into(),
                        }),
                    };
                });
                addresses.push(source.addr);
            }
        }
        addresses.sort();
        assert_eq!(
            rig.expect(&addresses, plain(), PrepareError::UnrestorableChat)
                .await,
            checked_events(&addresses),
        );
    }
}

#[tokio::test]
async fn refuses_source_in_another_class_even_for_a_moved_referrer() {
    refuses_source(UnavailableSource::OtherClass).await;
}

#[tokio::test]
async fn refuses_deleted_source_even_for_a_moved_referrer() {
    refuses_source(UnavailableSource::Deleted).await;
}

#[tokio::test]
async fn refuses_moved_source_even_for_a_moved_referrer() {
    refuses_source(UnavailableSource::Moved).await;
}

#[tokio::test]
async fn refuses_archived_source_even_for_a_moved_referrer() {
    refuses_source(UnavailableSource::Archived).await;
}

async fn refuses_reference(change: impl FnOnce(&Rig, &mut Source), expected: PrepareError) {
    let rig = Rig::new();
    let mut source = source(&rig, StorageClass::Durable, &plain()).await;
    rig.change_head(&source.addr, &plain(), |head, _| head.residence = moving());
    change(&rig, &mut source);
    let continued = referring(&rig, "continuing", local_part(&source.part), moved()).await;
    let mut addresses = [source.addr, continued];
    addresses.sort();
    assert_eq!(
        rig.expect(&addresses, plain(), expected).await,
        checked_events(&addresses)
    );
}

#[tokio::test]
async fn refuses_a_part_missing_from_an_existing_source() {
    refuses_reference(
        |rig, source| fs::remove_file(segment_path(rig, source)).unwrap(),
        PrepareError::UnrestorableChat,
    )
    .await;
}

#[tokio::test]
async fn refuses_a_changed_reference() {
    refuses_reference(
        |_, source| source.part.through.mid.push_str("-other"),
        PrepareError::UnrestorableChat,
    )
    .await;
}

#[tokio::test]
async fn refuses_a_foreign_reference_at_a_checked_address() {
    refuses_reference(
        |rig, source| {
            source.part.locator =
                PartSession::locator(&source.addr, &triple(&bind(rig, "foreign")));
        },
        PrepareError::UnrestorableChat,
    )
    .await;
}

#[tokio::test]
async fn a_newer_part_position_is_unsupported_format() {
    refuses_reference(
        |_, source| source.part.position = "s2.7".into(),
        PrepareError::UnsupportedFormat,
    )
    .await;
}

#[tokio::test]
async fn exact_reopen_reports_a_missing_key_and_rejects_a_new_incarnation() {
    let rig = Rig::new();
    let key = DeploymentKey::new(12, &[8; 32]);
    let source = source(&rig, StorageClass::Durable, &key).await;
    rig.change_head(&source.addr, &key, |head, _| head.residence = moving());
    let continued = referring(&rig, "continuing", local_part(&source.part), moved()).await;
    let mut addresses = [source.addr.clone(), continued];
    addresses.sort();
    let heads = check_heads(&rig.class, &addresses, &key, true, &mut |_| {
        Ok::<_, Infallible>(())
    })
    .unwrap();

    // A recheck must open the named part from disk, not reuse its old reader.
    let before = snapshot(&rig.root);
    let exact = async |_: SealedPart<LocalBackend>| Ok(());
    assert_eq!(
        earlier::open_each(&rig.class, &heads, &plain(), false, exact).await,
        Err(PrepareError::MissingKey)
    );
    assert_eq!(
        earlier::open_each(&rig.class, &heads, &key, false, exact).await,
        Ok(HashSet::from([source.addr.clone()]))
    );
    assert_eq!(snapshot(&rig.root), before);
    rig.change_head(&source.addr, &key, |head, _| {
        head.incarnation.0[0] ^= 1;
    });
    let before = snapshot(&rig.root);
    assert_eq!(
        earlier::open_each(&rig.class, &heads, &key, false, exact).await,
        Err(PrepareError::UnrestorableChat)
    );
    assert_eq!(snapshot(&rig.root), before);
}

#[tokio::test]
async fn cutting_a_source_after_the_page_walk_invalidates_its_earlier_part() {
    let rig = Rig::new();
    let key = plain();
    let source = source(&rig, StorageClass::Durable, &key).await;
    let continued = referring(&rig, "continuing", local_part(&source.part), moved()).await;
    let mut writer = Session::load(
        LocalBackend::for_state_root(&rig.class, &rig.root),
        source.addr.clone(),
        &triple(&source.bind),
        &key,
    )
    .await
    .unwrap();
    let before = writer.head().incarnation;
    let (_, media) = super::repairs::append_missing_medium(&rig, &mut writer, &[]).await;
    writer.close().await.unwrap();
    fs::remove_file(media).unwrap();

    let mut addresses = [source.addr.clone(), continued];
    addresses.sort();
    let (result, events) = rig.run(&addresses, plain()).await;
    assert_eq!(result, Err(PrepareError::UnrestorableChat));
    assert!(events.starts_with(&checked_events(&addresses)));
    assert!(
        matches!(&events[events.len() - 2], Progress::PartPageRead { part, last, .. }
        if part == &source.part && *last == part.through.ordinal)
    );
    assert_eq!(
        events.last(),
        Some(&Progress::Completed {
            addr: source.addr.clone()
        })
    );

    let view = Session::view(
        LocalBackend::new(&rig.class),
        source.addr,
        &triple(&source.bind),
        &key,
    )
    .await
    .unwrap();
    assert_ne!(view.head().incarnation, before);
    let freeze = view.operations.harness_freeze.as_ref().unwrap();
    assert_eq!(
        (freeze.move_id(), freeze.request_key()),
        ("old-move", "freeze-1")
    );
}

#[tokio::test]
async fn a_local_archive_with_a_finished_import_settles_without_changing_its_mode_or_earlier_part()
{
    use broca_session_store::record::Record::RestoreBoundary;

    let rig = Rig::new();
    let source = source(&rig, StorageClass::Durable, &plain()).await;
    let earlier = local_part(&source.part);
    let addr = referring(&rig, "local-import", earlier.clone(), Residence::Local(())).await;
    let backend = || LocalBackend::for_state_root(&rig.class, &rig.root);
    let triple = triple(&bind(&rig, "local-import"));
    let mut writer = Session::load(backend(), addr.clone(), &triple, &plain())
        .await
        .unwrap();
    super::original::write_import(&mut writer, true).await;
    writer.close().await.unwrap();
    let before = Session::view(backend(), addr.clone(), &triple, &plain())
        .await
        .unwrap();
    assert!(before
        .operations
        .run
        .as_ref()
        .is_some_and(|run| run.seeded && run.finished.is_some()));
    let entries = before.entries(before.first_ordinal(), 16).await.unwrap();
    let sealed_bytes = fs::read(segment_path(&rig, &source)).unwrap();
    let mut addresses = [source.addr.clone(), addr.clone()];
    addresses.sort();
    let (result, events) = rig.run(&addresses, plain()).await;
    let prepared = result.unwrap();
    assert_eq!(
        prepared.chats[&addr].earlier,
        std::slice::from_ref(&earlier)
    );
    assert!(prepared.unverified_parts.is_empty());
    assert!(events.starts_with(&checked_events(&addresses)));
    assert_eq!(
        events[events.len() - 2..],
        addresses.map(|addr| Progress::Completed { addr })
    );
    assert_eq!(fs::read(segment_path(&rig, &source)).unwrap(), sealed_bytes);
    let after = Session::view(backend(), addr, &triple, &plain())
        .await
        .unwrap();
    assert_eq!(after.head().start, before.head().start);
    assert_eq!(after.earlier(), [earlier]);
    assert_eq!(
        after.entries(after.first_ordinal(), 16).await.unwrap(),
        entries
    );
    assert!(
        matches!(&after.ledger_tail_until(|_| true).await.unwrap()[0].1, RestoreBoundary(boundary) if boundary.at_ms == 7)
    );
}
