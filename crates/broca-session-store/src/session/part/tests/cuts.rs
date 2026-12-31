//! Archives taken back to an earlier import: what the messages kept and their references still
//! give, what no longer finds a dropped message, and what a stopped cut leaves behind.

use std::collections::BTreeSet;
use std::sync::Arc;

use broca_protocol::content::{Message, Role};
use futures::executor::block_on;

use super::*;
use crate::backend::{BackendError, LocalBackend};
use crate::codec::{hex, Message as _};
use crate::fold::conversation::Conversation;
use crate::placement::lifetime_tag_high;
use crate::record::{Placement, QueuedSend, Record};
use crate::session::tests::billing_binding::{assert_binding, named_link};
use crate::session::tests::session_hold::Root as BillingRoot;
use crate::session::{
    collect_stored, restore, Appended, CutRefusal, Recovery, StoredEntry, GRACE_MS,
};
use broca_records::floor::BILLING_BINDING_FEATURE;

cipher_tests!(
    a_cut_keeps_whole_imports_and_their_references,
    dropped_ids_are_free_again_and_kept_ones_are_not,
    a_cut_is_refused_with_nothing_written,
    a_session_with_a_run_of_its_own_is_never_cut,
    keeping_every_message_writes_nothing,
    a_cut_that_stops_leaves_the_archive_before_it_or_after_it,
    a_cut_whose_reply_is_lost_reopens_cut,
    dropped_objects_go_after_the_grace_period_and_no_kept_one,
    a_medium_a_kept_message_shares_with_a_dropped_one_stays,
    a_damaged_log_after_a_cut_is_rebuilt,
    a_message_of_the_sessions_own_after_a_cut_repeats_no_number,
    selected_turn_cut_keeps_its_ended_send_and_reader_floor,
    billing_binding_survives_archive_cut_import,
    payer_validity_archive_cut_preserves_binding_but_revokes,
);

type Archive<'a> = Session<&'a MemoryBackend>;

/// How many imports each layout holds.
const IMPORTS: u64 = 4;

/// After which imports each layout seals: after each one, all of them together, none, and the
/// first two together, then the third, with the last one still in the open log.
const LAYOUTS: [&[u64]; 4] = [&[0, 1, 2, 3], &[3], &[], &[1, 2]];

/// The last message of import `n`.
fn end_of(n: u64) -> u64 {
    FIRST + (n + 1) * ROUND - 1
}

fn selected_turn_cut_keeps_its_ended_send_and_reader_floor(cipher: Cipher) {
    use crate::idindex::IdKind;
    use crate::session::tests::selected_turn_append::{retract, selected};
    use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, SELECTED_TURN_FEATURE};

    block_on(async {
        let folder = broca_test_support::scratch_root()
            .join(format!("archive-cut-{}", hex(&crate::keys::random_id().0)));
        let backend = LocalBackend::new(&folder);
        let mut session = build(&backend, cipher, &[]).await;
        let id = "guard-before-cut";
        let records = [selected(id), retract(id, false)];
        let seq = session.append(&records, true).await.unwrap();
        session.cut_import(end_of(0), 0, 2).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert!(session.head().names(SELECTED_TURN_FEATURE));
        assert!(read_floor(&folder.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(SELECTED_TURN_FEATURE));
        assert_eq!(session.conversation.placed, end_of(0));
        assert!(session.operations.queue.is_empty());
        assert_eq!(
            session.find_id(IdKind::SubmissionId, id).await.unwrap(),
            [(seq, records[0].clone()), (seq + 1, records[1].clone())]
        );
        drop(session);
        drop(backend);
        broca_test_support::remove_rig_dir(&folder);
    });
}

fn all_ids(imports: u64) -> Vec<(String, u64)> {
    (FIRST..=end_of(imports - 1))
        .map(|ordinal| (source_id(ordinal), ordinal))
        .collect()
}

async fn build<B: SessionBackend>(backend: B, cipher: Cipher, seals: &[u64]) -> Session<B> {
    let mut session = archive(backend, cipher).await;
    for n in 0..IMPORTS {
        import(&mut session, n, &[(&call_key(n), Some(CARRIER))]).await;
        if seals.contains(&n) {
            session.seal_import_end(1).await.unwrap();
        }
    }
    session
}

/// Imports other messages as import `n`, with the ids, numbers and call key import `n` has.
async fn import_others<B: SessionBackend>(session: &mut Session<B>, n: u64) {
    Rows::of(
        n,
        &[(&call_key(n), Some(CARRIER))],
        &format!("{n} once more"),
    )
    .append(session, all_ids(n + 1))
    .await
    .unwrap();
}

async fn entries<B: SessionBackend>(session: &Session<B>) -> Vec<StoredEntry> {
    session.entries(0, ALL).await.unwrap()
}

/// Everything the store holds for the session, as bytes or names.
async fn stored(backend: &MemoryBackend) -> Vec<String> {
    let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let mut out = vec![format!("{version} {}", hex(&head))];
    out.extend(backend.object_names(&addr()));
    for log in backend.log_names(&addr()) {
        let end = backend.log_end(&addr(), &log).await.unwrap();
        out.push(hex(&backend.read_log(&addr(), &log, 0..end).await.unwrap()));
    }
    out
}

fn log_names(backend: &MemoryBackend) -> BTreeSet<String> {
    let logs = backend.log_names(&addr());
    logs.iter().map(|log| hex(&log.0)).collect()
}

/// `session` holds `expected` and nothing more, by every way to look a message up.
async fn holds_only<B: SessionBackend>(session: &Session<B>, expected: &[StoredEntry]) {
    assert_eq!(entries(session).await, expected);
    let last = FIRST - 1 + expected.len() as u64;
    assert_eq!(session.conversation.placed, last);
    for ordinal in FIRST..=end_of(IMPORTS - 1) {
        let entry = expected.get((ordinal - FIRST) as usize);
        let message = session.message(ordinal).await.unwrap();
        assert_eq!(message.as_ref(), entry.map(|entry| &entry.message));
        let mid = source_id(ordinal);
        let found = session.find_message(&mid).await.unwrap();
        assert_eq!(found, entry.map(|entry| entry.ordinal), "{mid}");
        assert_eq!(session.entry_by_mid(&mid).await.unwrap().as_ref(), entry);
        let named = session.entries_by_mid(std::slice::from_ref(&mid)).await;
        assert_eq!(named.unwrap().first(), entry);
    }
    // A number is on the last message whose base is below it, so a dropped one leads there.
    for number in TAG_BEFORE + 1..=TAG_BEFORE + imported_before(IMPORTS, 1) + 1 {
        let found = session.compaction_tagged_entry(number).await.unwrap();
        let below = |entry: &&StoredEntry| entry.state.facts.as_ref().unwrap().tag_base < number;
        assert_eq!(found.as_ref(), expected.iter().rfind(below), "{number}");
    }
}

/// A part that ends with `expected` gives those messages by every lookup, and no later one.
async fn part_holds(
    backend: &MemoryBackend,
    cipher: Cipher,
    part: &PartRef,
    expected: &[StoredEntry],
) {
    let opened = open(backend, cipher, part).await.unwrap();
    let read = opened.entries(0, PageDirection::Forward, ALL).await;
    let through = part.through.ordinal;
    let mut expected: Vec<_> = expected
        .iter()
        .filter(|entry| entry.ordinal <= through)
        .cloned()
        .collect();
    if let Some(last) = expected.last_mut() {
        last.next = None;
    }
    assert_eq!(read.unwrap(), expected);
    for n in 0..IMPORTS {
        let asked = FIRST + n * ROUND;
        let held = asked < through;
        let found = opened
            .entry_by_call_key(&call_key(n), Some(CARRIER))
            .await
            .unwrap();
        let made = opened.entry(asked + 1).await.unwrap();
        assert_eq!(made.is_some(), held);
        let expected = made.map_or(CallLookup::NotInPart, |entry| {
            CallLookup::Found(Box::new(entry))
        });
        assert_eq!(found, expected, "call {n}");
        let mid = source_id(asked);
        let found = opened.entry_by_mid(&mid).await.unwrap();
        assert_eq!(found.is_some(), asked <= through, "{mid}");
        let number = TAG_BEFORE + imported_before(n, 1) + 1;
        let found = opened.block_by_number(number).await.unwrap();
        assert_eq!(found.is_some(), asked <= through, "number {number}");
        let medium = opened.media(asked, 1, None).await.unwrap();
        assert_eq!(medium.is_some_and(|m| m.bytes.is_some()), asked <= through);
    }
}

/// The conversation an open log starts from, without what is folded only for reading.
fn state(session: &Archive<'_>) -> Vec<u8> {
    Conversation::encode(&session.conversation)
}

fn billing_binding_survives_archive_cut_import(cipher: Cipher) {
    block_on(async {
        let root = BillingRoot::new();
        let store = LocalBackend::new(&root.0);
        let mut session = archive(&store, cipher).await;
        session.append(&[named_link(false)], true).await.unwrap();
        for n in 0..2 {
            import(&mut session, n, &[(&call_key(n), Some(CARRIER))]).await;
            session.seal_import_end(1).await.unwrap();
        }
        let latch = named_link(true);
        session
            .append(std::slice::from_ref(&latch), true)
            .await
            .unwrap();
        session.cut_import(end_of(0), end_of(0), 2).await.unwrap();
        assert_eq!(entries(&session).await.len(), ROUND as usize);
        assert_binding(&session.operations.owner, &latch);
        assert!(root
            .features()
            .iter()
            .any(|name| name == BILLING_BINDING_FEATURE));
        assert!(session.head().names(BILLING_BINDING_FEATURE));
        session.close().await.unwrap();
        let reopened = load(&store, cipher).await;
        assert_binding(&reopened.operations.owner, &latch);
        assert!(reopened.head().names(BILLING_BINDING_FEATURE));
        reopened.close().await.unwrap();
    });
}

fn payer_validity_archive_cut_preserves_binding_but_revokes(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let mut session = archive(&store, cipher).await;
        let binding = named_link(false);
        session
            .append(std::slice::from_ref(&binding), false)
            .await
            .unwrap();
        for n in 0..2 {
            import(&mut session, n, &[(&call_key(n), Some(CARRIER))]).await;
            session.seal_import_end(1).await.unwrap();
        }
        let token = session.issue_payer_validity_token().unwrap();
        session.cut_import(end_of(1), end_of(0), 2).await.unwrap();
        assert!(
            token.is_valid(),
            "keeping every message does not replace the history"
        );
        session.cut_import(end_of(0), end_of(0), 2).await.unwrap();
        assert_eq!(session.head().history_version, 1);
        assert_binding(&session.operations.owner, &binding);
        assert!(session.issue_payer_validity_token().unwrap().is_valid());
        assert!(!token.is_valid());
    });
}

/// Every layout cut after every import but the last: the kept messages and every reference to
/// them read as before. No lookup finds a dropped one, and a reference to it is a mismatch, both
/// before and after other messages take its number, its id, its part numbers and its call key.
fn a_cut_keeps_whole_imports_and_their_references(cipher: Cipher) {
    block_on(async {
        for (layout, kept) in LAYOUTS
            .iter()
            .flat_map(|l| (0..IMPORTS - 1).map(move |k| (l, k)))
        {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            let before = entries(&session).await;
            let keep = end_of(kept);
            let mut parts = Vec::new();
            if let Some(sealed) = layout.last() {
                for ordinal in [FIRST, FIRST + ROUND]
                    .into_iter()
                    .chain((0..=*sealed).map(end_of))
                {
                    parts.push(through(&session, ordinal).await);
                }
            }
            let kept_rows = &before[..(keep - FIRST + 1) as usize];

            // The floor can be the last message kept.
            session.cut_import(keep, keep, 2).await.unwrap();
            assert_eq!(session.head().history_version, 1);
            assert_eq!(session.operations.history_version, 1);
            assert_eq!(session.operations.transcript_changed, Some(keep + 1));
            assert_eq!(session.conversation.window_start(), keep + 1);
            assert!(!session.conversation.window_pending);
            holds_only(&session, kept_rows).await;

            // The same as an archive that never had more, sealed at its end.
            let shorter = MemoryBackend::default();
            let mut never = archive(&shorter, cipher).await;
            for n in 0..=kept {
                import(&mut never, n, &[(&call_key(n), Some(CARRIER))]).await;
            }
            never.seal_import_end(1).await.unwrap();
            assert_eq!(state(&session), state(&never));

            let whole = session.sealed_part().await.unwrap().unwrap();
            assert_eq!(whole.through.ordinal, keep);
            parts.push(whole);
            async fn check(
                backend: &MemoryBackend,
                cipher: Cipher,
                parts: &[PartRef],
                keep: u64,
                before: &[StoredEntry],
            ) {
                for part in parts {
                    if part.through.ordinal <= keep {
                        part_holds(backend, cipher, part, before).await;
                    } else {
                        assert_eq!(reason(backend, cipher, part).await, PartError::Mismatch);
                    }
                }
            }
            check(&backend, cipher, &parts, keep, &before).await;
            session.close().await.unwrap();
            let mut session = load(&backend, cipher).await;
            holds_only(&session, kept_rows).await;
            check(&backend, cipher, &parts, keep, &before).await;

            for n in kept + 1..IMPORTS {
                import_others(&mut session, n).await;
                check(&backend, cipher, &parts, keep, &before).await;
            }
            let others = entries(&session).await;
            assert_eq!(others[..kept_rows.len()], *kept_rows);
            assert_eq!(others.len(), before.len());
            for (other, dropped) in others.iter().zip(&before).skip(kept_rows.len()) {
                assert_ne!(other.message, dropped.message);
                let same = |entry: &StoredEntry| {
                    let facts = entry.state.facts.as_ref().unwrap();
                    (facts.mid.clone(), facts.tag_base, facts.ordinal)
                };
                assert_eq!(same(other), same(dropped));
            }
            holds_only(&session, &others).await;
            session.seal_import_end(3).await.unwrap();
            holds_only(&session, &others).await;
            check(&backend, cipher, &parts, keep, &before).await;
            let now = session.sealed_part().await.unwrap().unwrap();
            part_holds(&backend, cipher, &now, &others).await;
            if layout.last() == Some(&(IMPORTS - 1)) {
                let long = parts
                    .iter()
                    .find(|part| part.through.ordinal == now.through.ordinal)
                    .unwrap();
                assert_eq!(now.through, long.through, "the same number, id and count");
                assert_ne!(now.position, long.position);
            }
            session.close().await.unwrap();
            holds_only(&load(&backend, cipher).await, &others).await;
        }
    });
}

/// The ids of dropped messages may name other messages or none, in the next import and in the
/// one after it, and the seal agrees. The ids of kept messages stay bound to them.
fn dropped_ids_are_free_again_and_kept_ones_are_not(cipher: Cipher) {
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            session.cut_import(end_of(0), 0, 2).await.unwrap();
            session.close().await.unwrap();
            let mut session = load(&backend, cipher).await;

            // The rows take the ids of dropped messages in another order, and ids of their own.
            let mut rows = Rows::of(1, &[("another key", None)], "other");
            let new_ids = [
                source_id(FIRST + 11),
                "their own".into(),
                source_id(FIRST + 4),
                "the last".into(),
            ];
            let facts = rows.records.iter_mut().filter_map(|record| match record {
                Record::EntryFacts(facts) => Some(Arc::make_mut(facts)),
                _ => None,
            });
            for (facts, mid) in facts.zip(&new_ids) {
                facts.mid.clone_from(mid);
            }
            let mut ids = all_ids(1);
            ids.extend(new_ids.iter().cloned().zip(FIRST + ROUND..));

            let snapshot = stored(&backend).await;
            for (change, said) in [
                (None, "the id map drops"),
                (Some(FIRST + 5), "the id map moves"),
            ] {
                let mut wrong = ids.clone();
                match change {
                    None => drop(wrong.remove(2)),
                    Some(ordinal) => wrong[2].1 = ordinal,
                }
                let error = rows.append(&mut session, wrong).await.unwrap_err();
                assert!(format!("{error:?}").contains(said), "{error:?}");
            }
            assert_eq!(stored(&backend).await, snapshot);

            rows.append(&mut session, ids.clone()).await.unwrap();
            let next = Rows::of(2, &[("one more key", None)], "next");
            ids.extend((FIRST + 2 * ROUND..FIRST + 3 * ROUND).map(|o| (format!("next/{o}"), o)));
            let mut next = next;
            for record in &mut next.records {
                if let Record::EntryFacts(facts) = record {
                    let ordinal = facts.ordinal;
                    Arc::make_mut(facts).mid = format!("next/{ordinal}");
                }
            }
            next.append(&mut session, ids.clone()).await.unwrap();
            for sealed in [false, true] {
                if sealed {
                    session.seal_import_end(3).await.unwrap();
                }
                for (mid, ordinal) in &ids {
                    let found = session.find_message(mid).await.unwrap();
                    assert_eq!(found, Some(*ordinal), "{mid}");
                }
                for dropped in [FIRST + 5, FIRST + 6, FIRST + 12] {
                    let found = session.find_message(&source_id(dropped)).await;
                    assert_eq!(found.unwrap(), None);
                }
            }
        }
    });
}

async fn refused(session: &mut Archive<'_>, keep_through: u64, floor: u64) -> CutRefusal {
    let backend = *session.backend();
    let (before, at) = (stored(backend).await, session.next_seq());
    let error = session.cut_import(keep_through, floor, 2).await;
    let Err(SessionError::CutRefused(refusal)) = error else {
        panic!("{error:?} for a cut after {keep_through}");
    };
    assert_eq!(stored(backend).await, before, "{refusal:?}");
    assert_eq!(session.next_seq(), at);
    assert!(!session.poisoned());
    refusal
}

/// A row that only a recovery writes, to tell the model that records were lost.
fn notice(ordinal: u64) -> [Record; 2] {
    let message = Message::new(Role::User, vec![text("some records were lost")]);
    let base = TAG_BEFORE + imported_before(ordinal, 1);
    [
        input("import-0", Placement::DamageNotice, message),
        facts(ordinal, format!("m{}", ordinal - 1), base, true),
    ]
}

fn a_cut_is_refused_with_nothing_written(cipher: Cipher) {
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            let last = end_of(IMPORTS - 1);
            for ordinal in (FIRST..last).filter(|o| (*o - FIRST) % ROUND != ROUND - 1) {
                let refusal = refused(&mut session, ordinal, 0).await;
                assert_eq!(refusal, CutRefusal::NotImportEnd, "{ordinal}");
            }
            for ordinal in [0, 1, FIRST - 1, last + 1, u64::MAX] {
                let refusal = refused(&mut session, ordinal, 0).await;
                assert_eq!(refusal, CutRefusal::UnknownMessage, "{ordinal}");
            }
            for (keep, floor) in [(0, end_of(0) + 1), (1, end_of(2)), (3, last + 1)] {
                let refusal = refused(&mut session, end_of(keep), floor).await;
                assert_eq!(refusal, CutRefusal::BelowFloor);
            }

            let residence = session.head.residence.clone();
            session.head.residence = crate::head::Residence::Moving("move".into());
            let refusal = refused(&mut session, end_of(0), 0).await;
            assert_eq!(refusal, CutRefusal::NotHeldHere);
            session.head.residence = residence;

            let queued = Record::QueuedSend(QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                named_speaker: None,
                kept_notice: None,
                media: Vec::new(),
                submission_id: "queued".into(),
                send_id: Some("send".into()),
                input: Vec::new(),
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: None,
                request: None,
                receipt: None,
                delivery: None,
                message_marks: None,
            });
            session.append(&[queued], true).await.unwrap();
            let refusal = refused(&mut session, end_of(0), 0).await;
            assert_eq!(refusal, CutRefusal::WorkWaiting);
        }

        // An import that stopped between two batches, alone and after a sealed one.
        for sealed in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let mut n = 0;
            if sealed {
                import(&mut session, 0, &[(&call_key(0), None)]).await;
                session.seal_import_end(1).await.unwrap();
                n = 1;
            }
            let rows = Rows::of(n, &[(&call_key(n), None)], "stopped");
            let (media, ids) = (rows.media.clone(), all_ids(n + 1));
            let prepared = session
                .prepare_import(&rows.records, media, ids, &import_receipt(), None)
                .await
                .unwrap();
            session
                .append_import_batch(&prepared, &prepared.records[..3])
                .await
                .unwrap();
            for ordinal in [end_of(0), FIRST + n * ROUND] {
                let refusal = refused(&mut session, ordinal, 0).await;
                assert_eq!(refusal, CutRefusal::ImportUnfinished);
            }
        }

        let backend = MemoryBackend::default();
        let mut session = chat(&backend, cipher, 2, 1).await;
        let refusal = refused(&mut session, ROUND, 0).await;
        assert_eq!(refusal, CutRefusal::NotAnArchive);

        // A recovery's notice stands between two imports without being one's end.
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        import(&mut session, 0, &[(&call_key(0), None)]).await;
        session.seal_import_end(1).await.unwrap();
        let after = end_of(0) + 1;
        session.append(&notice(after), true).await.unwrap();
        session.append(&notice(after + 1), true).await.unwrap();
        let refusal = refused(&mut session, after, 0).await;
        assert_eq!(refusal, CutRefusal::NotImportEnd);
        session.cut_import(end_of(0), 0, 2).await.unwrap();
        assert_eq!(session.conversation.placed, end_of(0));
    });
}

/// A run of the session's own is found while it runs, after it ended, and when imports and seals
/// followed it, also when it placed no message.
fn a_session_with_a_run_of_its_own_is_never_cut(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher).await;
        import(&mut session, 0, &[(&call_key(0), None)]).await;
        import(&mut session, 1, &[(&call_key(1), None)]).await;
        session.seal_import_end(1).await.unwrap();
        session.append(&[start("run", false)], true).await.unwrap();
        let refusal = refused(&mut session, end_of(0), 0).await;
        assert_eq!(refusal, CutRefusal::NativeRun);
        session.append(&[end("run")], true).await.unwrap();
        let refusal = refused(&mut session, end_of(0), 0).await;
        assert_eq!(refusal, CutRefusal::NativeRun);
        session.seal(None, 2).await.unwrap();
        import(&mut session, 2, &[(&call_key(2), None)]).await;
        session.seal_import_end(3).await.unwrap();
        drop(session);
        let mut session = load(&backend, cipher).await;
        assert!(session.operations.run.as_ref().unwrap().seeded);
        // Also when the cut would keep everything.
        for keep in [end_of(1), end_of(2)] {
            let refusal = refused(&mut session, keep, 0).await;
            assert_eq!(refusal, CutRefusal::NativeRun);
        }
    });
}

fn keeping_every_message_writes_nothing(cipher: Cipher) {
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            let before = stored(&backend).await;
            let last = end_of(IMPORTS - 1);
            for floor in [0, last] {
                session.cut_import(last, floor, 2).await.unwrap();
                assert_eq!(stored(&backend).await, before);
                assert_eq!(session.head().history_version, 0);
            }
            // The session goes on as if nobody had asked.
            session.cut_import(end_of(1), 0, 2).await.unwrap();
            let before = stored(&backend).await;
            session.cut_import(end_of(1), 0, 2).await.unwrap();
            assert_eq!(stored(&backend).await, before);
            assert_eq!(session.head().history_version, 1);
        }
    });
}

/// Whichever write of a cut is the last that lands, or the only one that fails, a new writer
/// finds the archive as it was or cut, and finishes the work from there. The same after a power
/// loss, which also takes what was written but not yet synced.
fn a_cut_that_stops_leaves_the_archive_before_it_or_after_it(cipher: Cipher) {
    block_on(async {
        for (layout, for_good, power) in LAYOUTS.iter().flat_map(|layout| {
            [(false, false), (true, false), (true, true)].map(|f| (layout, f.0, f.1))
        }) {
            let (mut uncut, mut cut) = (0, 0);
            for writes in 0.. {
                let backend = MemoryBackend::default();
                let mut session = build(&backend, cipher, layout).await;
                let before = entries(&session).await;
                let objects = backend.object_names(&addr());
                let logs = log_names(&backend);
                if for_good {
                    backend.crash_after(Some(writes));
                } else {
                    backend.fail_once(writes);
                }
                let done = session.cut_import(end_of(0), 0, 2).await.is_ok();
                backend.crash_after(None);
                backend.fail_once(usize::MAX);
                // A writer that could undo the cut itself goes on; any other one is gone.
                if !done && !session.poisoned() {
                    assert_eq!(entries(&session).await, before);
                    assert_eq!(backend.object_names(&addr()), objects);
                }
                drop(session);
                let backend = if power { backend.power_loss() } else { backend };
                let mut session = load(&backend, cipher).await;
                if session.head().history_version == 0 {
                    assert!(!done);
                    uncut += 1;
                    assert_eq!(session.operations.history_version, 0);
                    assert_eq!(session.operations.transcript_changed, None);
                    holds_only(&session, &before).await;
                    assert_eq!(backend.object_names(&addr()), objects, "{writes} writes");
                    assert_eq!(log_names(&backend), logs, "{writes} writes");
                    session.cut_import(end_of(0), 0, 2).await.unwrap();
                } else {
                    cut += 1;
                    assert_eq!(session.head().history_version, 1);
                }
                holds_only(&session, &before[..ROUND as usize]).await;
                import_others(&mut session, 1).await;
                session.seal_import_end(3).await.unwrap();
                session.collect(3 + GRACE_MS).await.unwrap();
                let now = entries(&session).await;
                assert_eq!(now.len() as u64, 2 * ROUND);
                holds_only(&session, &now).await;
                if done {
                    break;
                }
            }
            assert!(
                uncut >= 7 && cut >= 1,
                "{layout:?}: {uncut} uncut, {cut} cut"
            );
        }
    });
}

fn a_cut_whose_reply_is_lost_reopens_cut(cipher: Cipher) {
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            let before = entries(&session).await;
            backend.lose_head_reply();
            let lost = session.cut_import(end_of(1), 0, 2).await;
            assert!(matches!(
                lost,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            assert!(session.poisoned());
            drop(session);
            let mut session = load(&backend, cipher).await;
            holds_only(&session, &before[..2 * ROUND as usize]).await;
            // The caller asks again, and the archive already ends there.
            session.cut_import(end_of(1), 0, 3).await.unwrap();
            assert_eq!(session.head().history_version, 1);
        }
    });
}

/// What the session stored for its imports: media, id maps and receipts.
fn of_imports(names: &[String]) -> BTreeSet<String> {
    let of_import = |name: &&String| name.contains("/a/");
    names.iter().filter(of_import).cloned().collect()
}

/// Until the grace period ends, a reader that opened a dropped part goes on. Then its files are
/// gone, and everything the archive still names is there.
fn dropped_objects_go_after_the_grace_period_and_no_kept_one(cipher: Cipher) {
    block_on(async {
        for (layout, kept) in LAYOUTS
            .iter()
            .flat_map(|l| (0..IMPORTS - 1).map(move |k| (l, k)))
        {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let mut stored_by = Vec::new();
            for n in 0..IMPORTS {
                let before = of_imports(&backend.object_names(&addr()));
                import(&mut session, n, &[(&call_key(n), Some(CARRIER))]).await;
                let after = of_imports(&backend.object_names(&addr()));
                stored_by.push(after.difference(&before).cloned().collect::<Vec<_>>());
                if layout.contains(&n) {
                    session.seal_import_end(1).await.unwrap();
                }
            }
            let segments = |backend: &MemoryBackend| {
                let names = backend.object_names(&addr());
                names.iter().filter(|name| name.ends_with("/t")).count()
            };
            let long = session.sealed_part().await.unwrap();
            let opened = match &long {
                Some(part) => Some(open(&backend, cipher, part).await.unwrap()),
                None => None,
            };
            let keep = end_of(kept);
            session.cut_import(keep, 0, 2).await.unwrap();
            let short = session.sealed_part().await.unwrap().unwrap();
            let opened_short = open(&backend, cipher, &short).await.unwrap();
            let expected = entries(&session).await;

            session.collect(1 + GRACE_MS).await.unwrap();
            if let (Some(opened), Some(long)) = (&opened, &long) {
                let last = long.through.ordinal;
                assert!(opened.entry(last).await.unwrap().is_some());
                let picture = opened.media(last - 3, 1, None).await.unwrap().unwrap();
                assert!(picture.bytes.is_some());
            }
            assert!(session.collect(2 + GRACE_MS).await.unwrap() > 0);

            let left = of_imports(&backend.object_names(&addr()));
            let newest = crate::session::import::id_map_name(
                session.operations.imported_ids.as_ref().unwrap(),
            );
            for (n, names) in stored_by.iter().enumerate() {
                assert_eq!(names.len(), 4, "two pictures, an id map and a receipt");
                for name in names {
                    let stays = if name.ends_with("-imported-ids") {
                        *name == newest
                    } else {
                        // A receipt says what an import answered; no seal deletes one either.
                        name.ends_with("-import-receipt") || n as u64 <= kept
                    };
                    assert_eq!(left.contains(name), stays, "import {n}: {name}");
                }
            }
            // Each seal at or before the cut made a segment, and one holds what was unsealed.
            let sealed_before = layout.iter().filter(|n| **n <= kept).count();
            let last_whole = layout.contains(&kept);
            assert_eq!(segments(&backend), sealed_before + usize::from(!last_whole));

            holds_only(&session, &expected).await;
            part_holds(&backend, cipher, &short, &expected).await;
            let entry = opened_short.entry(keep).await.unwrap().unwrap();
            assert_eq!(entry.message, expected.last().unwrap().message);
            if let Some(opened) = &opened {
                if long.as_ref().unwrap().through.ordinal > keep {
                    // A page or block the reader kept may still answer; a file that is gone can't.
                    let picture = opened.media(keep + 1, 1, None).await;
                    assert_eq!(picture.unwrap_err(), PartError::Mismatch);
                }
            }
            session.close().await.unwrap();
            let left = collect_stored(&backend, &addr(), &deployment(cipher), 3 + GRACE_MS).await;
            assert_eq!(left.unwrap(), 0);
            holds_only(&load(&backend, cipher).await, &expected).await;
        }

        // A restore walks everything a head names, so it finds a kept file that was deleted.
        for layout in LAYOUTS {
            let folder = broca_test_support::scratch_root()
                .join(format!("archive-cut-{}", hex(&crate::keys::random_id().0)));
            let store = LocalBackend::new(&folder);
            let key = deployment(cipher);
            let mut session = build(&store, cipher, layout).await;
            session.cut_import(end_of(1), 0, 2).await.unwrap();
            let found = restore::check(&store, &addr(), &key).await.unwrap();
            assert_eq!(found, None);
            session.collect(2 + GRACE_MS).await.unwrap();
            let found = restore::check(&store, &addr(), &key).await.unwrap();
            assert_eq!(found, None);
            drop(session);
            std::fs::remove_dir_all(&folder).unwrap();
        }
    });
}

/// Two imports into one log carry the same picture, which is stored once, for the first of them.
fn a_medium_a_kept_message_shares_with_a_dropped_one_stays(cipher: Cipher) {
    block_on(async {
        for sealed in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            for n in 0..2 {
                Rows::of(n, &[(&call_key(n), None)], "the same")
                    .append(&mut session, all_ids(n + 1))
                    .await
                    .unwrap();
            }
            if sealed {
                session.seal_import_end(1).await.unwrap();
            }
            session.cut_import(end_of(0), 0, 2).await.unwrap();
            session.collect(2 + GRACE_MS).await.unwrap();
            let part = session.sealed_part().await.unwrap().unwrap();
            let opened = open(&backend, cipher, &part).await.unwrap();
            let (asked, answered) = pictures("the same");
            let medium = opened.media(FIRST, 1, None).await.unwrap().unwrap();
            assert_eq!(medium.bytes, Some(asked));
            let medium = opened.media(FIRST + 2, 0, Some(1)).await.unwrap().unwrap();
            assert_eq!(medium.bytes, Some(answered));
        }
    });
}

/// A cut leaves an open log that holds only the state it starts from, and stores a copy of that
/// state with the records it seals, so a damaged log can be rebuilt. A log
/// without a message can't prove that it never had one, so the recovery says so in a message of
/// its own, as in any fully sealed archive. A cut at the same place takes that one away again.
fn a_damaged_log_after_a_cut_is_rebuilt(cipher: Cipher) {
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            session.cut_import(end_of(1), 0, 2).await.unwrap();
            let expected = entries(&session).await;
            let part = session.sealed_part().await.unwrap().unwrap();
            session.close().await.unwrap();
            let session = load(&backend, cipher).await;
            let (log, end) = session.open_log();
            session.close().await.unwrap();
            let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
            bytes[60] ^= 0x40;
            backend.set_log(&addr(), &log, bytes);
            let key = deployment(cipher);
            let recovered = Session::recover(&backend, addr(), &triple(), &key, 3).await;
            assert!(matches!(recovered.unwrap(), Recovery::Recovered(_)));

            let mut session = load(&backend, cipher).await;
            let all = entries(&session).await;
            assert_eq!(all[..expected.len()], expected);
            assert_eq!(all.len(), expected.len() + 1);
            part_holds(&backend, cipher, &part, &expected).await;
            session.cut_import(end_of(1), 0, 4).await.unwrap();
            holds_only(&session, &expected).await;
            import_others(&mut session, 2).await;
            session.seal_import_end(5).await.unwrap();
            assert_eq!(session.conversation.placed, end_of(2));
            part_holds(&backend, cipher, &part, &expected).await;
        }
    });
}

/// A model may already have seen a dropped number, so the session's own next message starts above
/// it, while an import brings its numbers with it. Whoever follows the appends hears of the cut.
fn a_message_of_the_sessions_own_after_a_cut_repeats_no_number(cipher: Cipher) {
    fn high(session: &Archive<'_>) -> u64 {
        lifetime_tag_high(&session.conversation, &session.operations).unwrap()
    }
    block_on(async {
        for layout in LAYOUTS {
            let backend = MemoryBackend::default();
            let mut session = build(&backend, cipher, layout).await;
            let highest = TAG_BEFORE + imported_before(IMPORTS, 1);
            assert_eq!(high(&session), highest);
            let told = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let heard = Arc::clone(&told);
            session.observe_appends(Box::new(move |appended| {
                if matches!(appended, Appended::Replaced) {
                    heard.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }));
            session.cut_import(end_of(0), 0, 2).await.unwrap();
            assert!(told.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(high(&session), highest);
            session.close().await.unwrap();
            assert_eq!(high(&load(&backend, cipher).await), highest);
        }
    });
}
