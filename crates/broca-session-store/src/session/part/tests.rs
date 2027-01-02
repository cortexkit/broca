//! References to sealed parts, and the reader that opens them.

use futures::executor::block_on;

use self::fixture::*;
use super::*;
use crate::backend::MemoryBackend;
use crate::idindex::IdKind;
use crate::keys::Cipher;

mod archives;
mod costs;
mod cuts;
mod enrolled;
mod files;
mod fixture;
mod history_identity;
mod import_costs;
mod media_bytes;
mod numbering;
mod reading_copies;
mod refusals;

cipher_tests!(
    a_reference_says_nothing_about_the_session,
    nothing_is_named_before_a_seal,
    every_read_answers_what_the_session_answers,
    a_part_holds_only_the_messages_it_names,
    calls_a_session_dispatched_are_found_by_key,
    a_reference_outlives_every_change_that_keeps_its_messages,
    a_reference_ends_with_the_message_it_names,
    an_undone_message_is_not_found,
    facts_after_an_undo_into_a_segment_are_the_new_messages_own,
    facts_over_a_shortened_segment_and_a_new_one_are_the_branchs_own,
    a_reader_goes_on_after_the_owner_replaced_a_page,
);

pub(super) const ALL: usize = usize::MAX;

pub(super) async fn open<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    part: &PartRef,
) -> Result<SealedPart<B>, PartError> {
    SealedPart::open(backend, &deployment(cipher), part).await
}

/// The reason a part doesn't open.
pub(super) async fn reason<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    part: &PartRef,
) -> PartError {
    match open(backend, cipher, part).await {
        Ok(_) => panic!("the part opened"),
        Err(error) => error,
    }
}

/// A reference that ends at sealed message `ordinal`, as the session gave it when that was its
/// last sealed message.
pub(super) async fn through<B: SessionBackend>(session: &Session<B>, ordinal: u64) -> PartRef {
    let place = session.place();
    let state = SealedState::read(place).await.unwrap();
    let last = LastMessage::read(place, &state, ordinal, &mut PageMemo::default())
        .await
        .unwrap();
    PartRef {
        position: names::position(last.seq),
        through: last.through,
        ..session.sealed_part().await.unwrap().unwrap()
    }
}

fn a_reference_says_nothing_about_the_session(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        assert_eq!(
            (part.first, part.tag_before, &part.through),
            (
                1,
                0,
                &PartThrough {
                    ordinal: 8,
                    mid: "m7".into(),
                    tag_checkpoint: 8,
                }
            )
        );
        // Everything that leaves the store, as text.
        let texts = [&part.locator, &part.incarnation, &part.position];
        for text in texts {
            for word in [PROJECT_ROOT, HARNESS, SESSION, "/", "secret"] {
                assert!(!text.contains(word), "{text} holds {word}");
            }
        }
        assert!(part.locator.starts_with("p1.0123456789abcdef."));
        assert!(part.position.starts_with("s1."));
        assert!(part.locator.len() <= 1_024);
        assert!(part.incarnation.len() <= 128 && part.position.len() <= 256);
        let from_text = PartRef {
            locator: part.locator.as_str().to_owned(),
            incarnation: part.incarnation.as_str().to_owned(),
            position: part.position.as_str().to_owned(),
            ..part.clone()
        };
        let opened = open(&backend, cipher, &from_text).await.unwrap();
        assert_eq!(opened.reference(), &part);
    });
}

fn nothing_is_named_before_a_seal(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = create(&backend, cipher).await;
        assert_eq!(session.sealed_part().await.unwrap(), None);
        rounds(&mut session, 0..1, "").await;
        assert_eq!(session.sealed_part().await.unwrap(), None);
        // This seal moves the ledger only.
        session.seal(None, 1).await.unwrap();
        assert_eq!(session.sealed_part().await.unwrap(), None);
    });
}

fn every_read_answers_what_the_session_answers(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        // Large enough for several blocks, over two segments.
        let mut session = create(&backend, cipher).await;
        rounds(&mut session, 0..13, &" padding".repeat(300)).await;
        seal_before(&mut session, 5).await;
        seal_before(&mut session, 12).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let stored = StoredLedger::open(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.sealed_part().await.unwrap().unwrap(), part);

        let watched = Watched::new(&backend);
        let opened = open(&watched, cipher, &part).await.unwrap();
        let all = session.entries(1, 48).await.unwrap();
        assert_eq!(all.len(), 48);
        assert_eq!(
            opened
                .entries(1, PageDirection::Forward, ALL)
                .await
                .unwrap(),
            all
        );
        assert_eq!(
            opened
                .compaction_entries(1, PageDirection::Forward, ALL)
                .await
                .unwrap(),
            session.compaction_entries(1, 48).await.unwrap()
        );
        for limit in [1, 3, 7, 47] {
            let mut paged = Vec::new();
            let mut from = 0;
            while from <= 48 {
                let page = opened
                    .entries(from, PageDirection::Forward, limit)
                    .await
                    .unwrap();
                let Some(last) = page.last() else { break };
                from = last.ordinal + 1;
                paged.extend(page);
            }
            assert_eq!(paged, all, "pages of {limit}");
            let mut paged = Vec::new();
            let mut from = u64::MAX;
            loop {
                let page = opened
                    .entries(from, PageDirection::Backward, limit)
                    .await
                    .unwrap();
                let Some(first) = page.first() else { break };
                from = first.ordinal - 1;
                paged.splice(0..0, page);
            }
            assert_eq!(paged, all, "pages of {limit} backward");
        }
        assert!(opened
            .entries(5, PageDirection::Forward, 0)
            .await
            .unwrap()
            .is_empty());
        assert!(opened
            .entries(5, PageDirection::Backward, 0)
            .await
            .unwrap()
            .is_empty());

        for entry in &all {
            let facts = entry.state.facts.as_ref().unwrap();
            let by_number = opened.entry(entry.ordinal).await.unwrap();
            assert_eq!(by_number.as_ref(), Some(entry));
            let by_mid = opened.entry_by_mid(&facts.mid).await.unwrap();
            assert_eq!(by_mid.as_ref(), Some(entry));
        }
        for n in 0..12 {
            let base = n * ROUND;
            // The question's text, the caller's text and call, and the answer. Pictures and
            // results take no number.
            let numbered = [(base + 1, 0), (base + 2, 0), (base + 2, 1), (base + 4, 0)];
            for (at, (ordinal, block)) in numbered.into_iter().enumerate() {
                let number = base + 1 + at as u64;
                let found = opened.block_by_number(number).await.unwrap().unwrap();
                assert_eq!((found.entry.ordinal, found.block), (ordinal, block));
                assert_eq!(found.entry, all[ordinal as usize - 1]);
            }
            let (asked, answered) = pictures(n);
            let medium = opened.media(base + 1, 1, None).await.unwrap().unwrap();
            assert_eq!(medium.reference, image(&asked));
            assert_eq!(medium.bytes, Some(asked));
            let medium = opened.media(base + 3, 0, Some(1)).await.unwrap().unwrap();
            assert_eq!(medium.bytes, Some(answered));
            let output = opened.tool_output(base + 3, 0).await.unwrap().unwrap();
            assert_eq!(output.tool_call_id.0, "same-model-id");
        }
        // Positions that hold something else, or nothing.
        for (ordinal, block, inner) in [(1, 0, None), (1, 9, None), (3, 0, None), (3, 0, Some(0))] {
            assert_eq!(opened.media(ordinal, block, inner).await.unwrap(), None);
        }
        assert_eq!(opened.tool_output(1, 0).await.unwrap(), None);
        assert_eq!(opened.tool_output(3, 7).await.unwrap(), None);
        for mid in ["m48", "m999", "unknown", "gffffffffffffffff.3", ""] {
            assert_eq!(opened.entry_by_mid(mid).await.unwrap(), None, "{mid}");
        }
        for number in [0, 49, u64::MAX] {
            assert_eq!(opened.block_by_number(number).await.unwrap(), None);
        }
        watched.only_read();
    });
}

/// No read of `opened`, which ends at the end of round `last`, answers from a later round.
async fn holds_nothing_after<B: SessionBackend>(opened: &SealedPart<B>, last: u64) {
    let through = (last + 1) * ROUND;
    let forward = opened
        .entries(1, PageDirection::Forward, ALL)
        .await
        .unwrap();
    let backward = opened
        .entries(u64::MAX, PageDirection::Backward, ALL)
        .await
        .unwrap();
    for entries in [forward, backward] {
        assert_eq!(entries.len() as u64, through);
        assert_eq!(entries.last().unwrap().ordinal, through);
        assert_eq!(entries.last().unwrap().next, None);
    }
    for from in [through + 1, u64::MAX] {
        let page = opened.entries(from, PageDirection::Forward, ALL).await;
        assert!(page.unwrap().is_empty());
    }
    for n in [last + 1, last + 2] {
        let base = n * ROUND;
        for ordinal in base + 1..=base + ROUND {
            assert_eq!(opened.entry(ordinal).await.unwrap(), None);
            let mid = format!("m{}", ordinal - 1);
            assert_eq!(opened.entry_by_mid(&mid).await.unwrap(), None);
            assert_eq!(opened.block_by_number(ordinal).await.unwrap(), None);
        }
        assert_eq!(opened.media(base + 1, 1, None).await.unwrap(), None);
        assert_eq!(opened.media(base + 3, 0, Some(1)).await.unwrap(), None);
        assert_eq!(opened.tool_output(base + 3, 0).await.unwrap(), None);
        let key = call_key(n);
        let by_key = opened.entry_by_call_key(&key, None).await.unwrap();
        assert!(!matches!(by_key, CallLookup::Found(_)), "{by_key:?}");
        let scanned = opened
            .entry_by_call_key_reading_every_message(&key, None)
            .await
            .unwrap();
        assert_eq!(scanned, None);
    }
}

fn a_part_holds_only_the_messages_it_names(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        // Rounds 0 to 3 share one segment and one block, round 4 is in the log.
        let mut session = chat(&backend, cipher, 4, 1).await;
        let part = through(&session, 2 * ROUND).await;
        let opened = open(&backend, cipher, &part).await.unwrap();
        holds_nothing_after(&opened, 1).await;
        // At the segment's end, with the next round in the log only.
        let whole = session.sealed_part().await.unwrap().unwrap();
        let opened = open(&backend, cipher, &whole).await.unwrap();
        holds_nothing_after(&opened, 3).await;
        // With the next rounds in a segment of their own.
        rounds(&mut session, 5..7, "").await;
        seal_before(&mut session, 6).await;
        let opened = open(&backend, cipher, &whole).await.unwrap();
        holds_nothing_after(&opened, 3).await;
    });
}

fn calls_a_session_dispatched_are_found_by_key(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = chat(&backend, cipher, 4, 1).await;
        let part = through(&session, 3 * ROUND).await;
        let opened = open(&backend, cipher, &part).await.unwrap();
        for n in 0..3 {
            let entry = opened.entry(n * ROUND + 2).await.unwrap().unwrap();
            let found = opened.entry_by_call_key(&call_key(n), None).await.unwrap();
            assert_eq!(found, CallLookup::Found(Box::new(entry.clone())));
            let scanned = opened
                .entry_by_call_key_reading_every_message(&call_key(n), None)
                .await
                .unwrap();
            assert_eq!(scanned, Some(entry));
        }
        let (later, inside) = (call_key(3), call_key(1));
        let lookup = |key, carrier| opened.entry_by_call_key(key, carrier);
        // Sealed, but after the part. The index knows the call.
        assert_eq!(lookup(&later, None).await.unwrap(), CallLookup::NotInPart);
        // Nothing says whether an imported message carries these, short of reading them all.
        assert_eq!(
            lookup("unknown", None).await.unwrap(),
            CallLookup::NotIndexed
        );
        assert_eq!(
            lookup(&inside, Some(CARRIER)).await.unwrap(),
            CallLookup::NotIndexed
        );
        let scanned = opened
            .entry_by_call_key_reading_every_message(&call_key(1), Some(CARRIER))
            .await
            .unwrap();
        assert_eq!(scanned, None);
    });
}

/// Every message the part names, as a reader opened now reads it.
async fn read_whole(backend: &MemoryBackend, cipher: Cipher, part: &PartRef) -> Vec<StoredEntry> {
    let opened = open(backend, cipher, part).await.unwrap();
    let entries = opened
        .entries(1, PageDirection::Forward, ALL)
        .await
        .unwrap();
    // The media too: collecting must not have taken them.
    let medium = opened.media(1, 1, None).await.unwrap().unwrap();
    assert_eq!(medium.bytes, Some(pictures(0).0));
    entries
}

fn a_reference_outlives_every_change_that_keeps_its_messages(cipher: Cipher) {
    use crate::codec::ByteBuf;
    use crate::head::WrappedKey;
    use crate::keys::{wrap_with_id, DeploymentKey};
    use crate::session::{collect_stored, Carry, Cold, GRACE_MS};
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let before = read_whole(&backend, cipher, &part).await;
        assert_eq!(before.len(), 8);

        // Growth rewrites the directories' last pages, and enough of it merges index runs.
        for n in 3..13 {
            round(&mut session, n, "").await;
            seal_before(&mut session, n).await;
        }
        assert_eq!(read_whole(&backend, cipher, &part).await, before, "growth");
        let grown = session.sealed_part().await.unwrap().unwrap();
        assert_ne!(grown.position, part.position);
        assert_eq!(
            PartRef {
                position: part.position.clone(),
                through: part.through.clone(),
                ..grown.clone()
            },
            part,
            "a grown part differs only in its state and its last message"
        );

        let cold = session.cold(10_000, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }), "{cold:?}");
        assert_eq!(read_whole(&backend, cipher, &part).await, before, "cold");
        drop(session);

        let collected = collect_stored(&backend, &addr(), &deployment(cipher), 10_000 + GRACE_MS)
            .await
            .unwrap();
        assert!(collected > 0);
        assert_eq!(read_whole(&backend, cipher, &part).await, before, "collect");

        let reopened = load(&backend, cipher).await;
        assert_eq!(reopened.sealed_part().await.unwrap().unwrap(), grown);
        drop(reopened);
        assert_eq!(read_whole(&backend, cipher, &part).await, before, "reopen");

        let other = DeploymentKey::new(2, &[6; 32]).creating(cipher);
        if cipher == Cipher::XChaCha20Poly1305 {
            let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
            let (_, key) = head::open(&stored, &deployment(cipher)).unwrap();
            rewrite_head(&backend, &deployment(cipher), |head| {
                let (deployment, wrapped) = wrap_with_id(&other, &head.session_id, &key).unwrap();
                head.keys = vec![WrappedKey {
                    id: key.id,
                    deployment,
                    wrapped: ByteBuf(wrapped),
                }];
            })
            .await;
            assert_eq!(
                reason(&backend, cipher, &part).await,
                PartError::KeyUnavailable
            );
        }
        let opened = SealedPart::open(&backend, &other, &part).await.unwrap();
        let entries = opened.entries(1, PageDirection::Forward, ALL).await;
        assert_eq!(entries.unwrap(), before, "another key wrap");
    });
}

/// Undoes everything from round 1 on, and writes that round again without its tool call.
async fn undo_to_round_one(session: &mut Session<&MemoryBackend>) {
    // Back to the end of round 0, then the same rounds again under the same ids. The
    // resent question itself gets a new id.
    let resend = vec![
        start("again", false),
        input(
            "again",
            crate::record::Placement::RunInput,
            broca_protocol::content::Message::new(
                broca_protocol::content::Role::User,
                vec![text("question 1")],
            ),
        ),
        facts(0, String::new(), 4, true),
    ];
    session.revert("m4", resend, None, 2).await.unwrap();
    let again = assistant("again", 1, vec![text("calls 1")]);
    session
        .append(&[again, facts(6, "m5".into(), 5, true)], false)
        .await
        .unwrap();
    for ordinal in 6..8 {
        session
            .append(
                &[
                    assistant("again", 1, vec![text("more")]),
                    facts(ordinal + 1, format!("m{ordinal}"), ordinal, true),
                ],
                false,
            )
            .await
            .unwrap();
    }
    session.append(&[end("again")], true).await.unwrap();
}

/// A message that an undo dropped isn't found by its id, though another one has its place now, nor
/// by the key of its call, though the records of the call stay. It makes no difference whether the
/// undone messages were sealed before.
/// An undo into the middle of a sealed segment leaves the segment's object as it is and only ends
/// it earlier, so the undone messages' facts still lie in it, under numbers that the messages
/// written since have, too. Read alone, the facts are those of the messages a reader is served.
fn facts_after_an_undo_into_a_segment_are_the_new_messages_own(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 3, 1).await;
        let before = session.sealed_part().await.unwrap().unwrap();
        let before = open(&backend, cipher, &before).await.unwrap();
        let undone = before.entry(ROUND + 1).await.unwrap().unwrap();
        undo_to_round_one(&mut session).await;
        rounds(&mut session, 2..4, "").await;
        seal_before(&mut session, 3).await;

        let part = session.sealed_part().await.unwrap().unwrap();
        let last = part.through.ordinal;
        let part = open(&backend, cipher, &part).await.unwrap();
        let served = part.entries(1, PageDirection::Forward, ALL).await.unwrap();
        let served: Vec<_> = served
            .into_iter()
            .map(|entry| entry.state.facts.unwrap())
            .collect();
        let read = part.facts_back(last, ALL).await.unwrap();
        let numbers: Vec<_> = read.iter().map(|facts| facts.ordinal).collect();
        assert_eq!(numbers, (1..=last).collect::<Vec<_>>());
        assert_eq!(read, served);
        let resent = &read[ROUND as usize];
        assert_ne!(resent.mid, undone.state.facts.unwrap().mid);
    });
}

/// Seals ordinals 1..=12, undoes ordinals 5..=12 (into the middle of the sealed segment), writes
/// new messages at ordinals 5..=13 and seals before 13 (leaving 13 in the open log). Reading the
/// facts over the whole part, which spans the shortened first segment and the second one, gives
/// each ordinal once and the new messages' facts.
fn facts_over_a_shortened_segment_and_a_new_one_are_the_branchs_own(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 3, 1).await;
        // Round 1's question is ordinal 5 (mid `m4`), inside the first sealed segment.
        let resend = vec![
            start("again", false),
            input(
                "again",
                crate::record::Placement::RunInput,
                broca_protocol::content::Message::new(
                    broca_protocol::content::Role::User,
                    vec![text("the new question")],
                ),
            ),
            facts(0, String::new(), 4, true),
        ];
        session.revert("m4", resend, None, 2).await.unwrap();
        let mut appended = Vec::new();
        for ordinal in 6..=13 {
            appended.push(assistant(
                "again",
                1,
                vec![text(&format!("new words {ordinal}"))],
            ));
            appended.push(facts(
                ordinal,
                format!("new-mid-{ordinal}"),
                ordinal - 1,
                true,
            ));
        }
        appended.push(end("again"));
        session.append(&appended, true).await.unwrap();
        seal_before(&mut session, 3).await;

        let reference = session.sealed_part().await.unwrap().unwrap();
        let last = reference.through.ordinal;
        assert_eq!(last, 12);
        let part = open(&backend, cipher, &reference).await.unwrap();
        let served: Vec<_> = part
            .entries(1, PageDirection::Forward, ALL)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.state.facts.unwrap())
            .collect();
        let read = part.facts_back(last, ALL).await.unwrap();
        let ordinals: Vec<u64> = read.iter().map(|facts| facts.ordinal).collect();
        assert_eq!(
            ordinals,
            (1..=last).collect::<Vec<_>>(),
            "each ordinal once over both segments"
        );
        assert_eq!(
            read, served,
            "the facts of the branch, not of undone records"
        );
        for facts in &read[..4] {
            assert_eq!(facts.mid, format!("m{}", facts.ordinal - 1), "kept ordinal");
        }
        for (at, facts) in read[4..].iter().enumerate() {
            let ordinal = at as u64 + 5;
            if ordinal == 5 {
                // The resend's ordinal and id are filled in by the revert; it is not the old `m4`.
                assert_eq!(facts.ordinal, 5);
                assert_ne!(facts.mid, "m4", "not the undone message's facts");
            } else {
                assert_eq!(
                    facts.mid,
                    format!("new-mid-{ordinal}"),
                    "new message's facts"
                );
            }
        }
    });
}

fn an_undone_message_is_not_found(cipher: Cipher) {
    for sealed in [1, 3] {
        let backend = MemoryBackend::default();
        block_on(async {
            let mut session = chat(&backend, cipher, sealed, 4 - sealed).await;
            let call = call_key(1);
            let dispatched = session.find_id(IdKind::CallKey, &call).await.unwrap();
            assert!(!dispatched.is_empty());
            undo_to_round_one(&mut session).await;
            rounds(&mut session, 2..4, "").await;
            seal_before(&mut session, 3).await;
            let part = session.sealed_part().await.unwrap().unwrap();
            let opened = open(&backend, cipher, &part).await.unwrap();

            let resent = opened.entry(ROUND + 1).await.unwrap().unwrap();
            let own = &resent.state.facts.as_ref().unwrap().mid;
            assert_ne!(own, "m4", "the resent question has an id of its own");
            assert_eq!(opened.entry_by_mid("m4").await.unwrap(), None, "{sealed}");
            let found = opened.entry_by_mid(own).await.unwrap();
            assert_eq!(found, Some(resent), "{sealed}");

            let lookup = opened.entry_by_call_key(&call, None).await.unwrap();
            assert_eq!(lookup, CallLookup::NotInPart, "{sealed}");
            let records = opened.records_by_id(IdKind::CallKey, &call).await.unwrap();
            assert_eq!(records, dispatched, "{sealed}");
        });
    }
}

fn a_reference_ends_with_the_message_it_names(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 3, 1).await;
        let short = through(&session, ROUND).await;
        let long = session.sealed_part().await.unwrap().unwrap();
        let opened_before = open(&backend, cipher, &long).await.unwrap();
        undo_to_round_one(&mut session).await;
        rounds(&mut session, 2..4, "").await;
        seal_before(&mut session, 3).await;

        let now = session.sealed_part().await.unwrap().unwrap();
        assert_eq!(now.through, long.through, "the same number, id and count");
        assert_ne!(now.position, long.position);
        assert_eq!(reason(&backend, cipher, &long).await, PartError::Mismatch);
        assert!(open(&backend, cipher, &now).await.is_ok());
        // What the revert kept is still named by the older, shorter reference.
        let kept = open(&backend, cipher, &short).await.unwrap();
        assert_eq!(kept.entry(ROUND).await.unwrap().unwrap().ordinal, ROUND);
        // The dropped call's record is still in the ledger; its message isn't the part's.
        let current = open(&backend, cipher, &now).await.unwrap();
        assert_eq!(
            current.entry_by_call_key(&call_key(1), None).await.unwrap(),
            CallLookup::NotInPart
        );
        // A reader that was open keeps what it opened, as long as the files are there.
        let kept = opened_before.entry(7).await.unwrap().unwrap();
        assert_eq!(kept.ordinal, 7);
    });
}

fn a_reader_goes_on_after_the_owner_replaced_a_page(cipher: Cipher) {
    use crate::session::{collect_stored, GRACE_MS};
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = chat(&backend, cipher, 2, 1).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let watched = Watched::new(&backend);
        let opened = open(&watched, cipher, &part).await.unwrap();
        let expected = opened.entry_by_call_key(&call_key(1), None).await.unwrap();
        // A seal replaces the call index's root; the collection deletes the old one.
        round(&mut session, 3, "").await;
        seal_before(&mut session, 3).await;
        drop(session);
        let due = 1 + GRACE_MS;
        collect_stored(&backend, &addr(), &deployment(cipher), due)
            .await
            .unwrap();
        watched.take_reads();
        let found = opened.entry_by_call_key(&call_key(1), None).await;
        assert_eq!(found.unwrap(), expected);
        assert_eq!(watched.take_reads().0, 1, "the head is read again once");
        opened.entry_by_call_key(&call_key(0), None).await.unwrap();
        assert_eq!(watched.take_reads().0, 0, "the reader keeps the new head");

        // The same head again: now the object is lost, not replaced.
        let (stored, version) = backend.read_head(&addr()).await.unwrap().unwrap();
        let (head, _) = head::open(&stored, &deployment(cipher)).unwrap();
        let index = head.id_index.unwrap();
        backend
            .delete_object(&addr(), &index, version)
            .await
            .unwrap();
        let lost = opened.entry_by_call_key(&call_key(1), None).await;
        assert_eq!(lost.unwrap_err(), PartError::Damaged);
        watched.only_read();
    });
}
