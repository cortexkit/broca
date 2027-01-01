//! A closed session's deadline read from its ledger alone, against the one its whole view gives.

use super::leaving::{mark_as_left, user_message};
use super::*;
use crate::store_reads::query;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::record::{Fork, ForkEvent, HarnessFrozen, Retention, RetentionEvent};
use broca_session_store::session::Carry;
use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

pub(super) const CLASS: StorageClass = StorageClass::Ephemeral;
pub(super) const DAY_MS: u64 = 86_400_000;

/// The message with ordinal `ordinal` of run `r1`, of `bytes` bytes, written at `at_ms`.
pub(super) fn message(ordinal: u64, at_ms: u64, bytes: usize) -> [Record; 2] {
    let mut records = user_message(ordinal, ordinal - 1);
    for record in &mut records {
        match record {
            Record::Input(input) => {
                input.written_at_ms = Some(at_ms);
                input.message = Arc::new(Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "x".repeat(bytes).into(),
                    }],
                ));
            }
            Record::EntryFacts(facts) => {
                let facts = Arc::get_mut(facts).unwrap();
                facts.written_at_ms = Some(at_ms);
                // An id of this form names the message by its position, which counts from 0.
                facts.mid = format!("m{}", ordinal - 1);
            }
            _ => unreachable!("a message is an input and its facts"),
        }
    }
    records
}

fn retention(event: RetentionEvent, policy: Option<serde_json::Value>) -> Record {
    Record::Retention(Retention {
        event,
        at_ms: STARTED_MS,
        policy,
    })
}

pub(super) fn kept(keep: Keep) -> Record {
    let policy = RetentionPolicy::new(keep, 0, false, false);
    retention(
        RetentionEvent::Set,
        Some(serde_json::to_value(policy).unwrap()),
    )
}

/// A finished run of four messages, the third of them written at `third_ms`, then `last`.
fn chat(seconds: Option<u64>, third_ms: u64, last: Vec<Record>) -> Vec<Record> {
    let mut records = vec![store_start("r1", seconds, STARTED_MS)];
    for ordinal in 1..=4 {
        let at_ms = if ordinal == 3 { third_ms } else { STARTED_MS };
        records.extend(message(ordinal, at_ms, 10));
    }
    records.extend([store_end("r1", ENDED_MS), store_billed("r1")]);
    records.extend(last);
    records
}

/// Creates the session `key` holding `records`. With `cut`, its ledger and the messages before
/// the fourth are sealed.
async fn seed_cut(rig: &Rig, key: &BindIdentity, records: &[Record], cut: bool) {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    if !records.is_empty() {
        session.append(records, true).await.unwrap();
    }
    if cut {
        session
            .seal_at_entry(4, &Carry::default(), ENDED_MS)
            .await
            .unwrap()
            .expect("three messages are sealed");
    }
    session.close().await.unwrap();
}

async fn position(rig: &Rig, key: &BindIdentity) -> broca_session_store::session::Position {
    Session::stored_position(&rig.runtime.backend(CLASS), &addr(key), &deployment())
        .await
        .unwrap()
        .unwrap()
}

/// A retention service that knows no deadline yet, as after a restart.
fn restarted(rig: &Rig) -> RetentionService {
    let leases = Arc::new(FileLeaseStore::new(rig.root.join("leases")));
    RetentionService::new(&rig.root, leases).unwrap()
}

/// How a session's deadline is told.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Told {
    Ledger,
    /// The ledger can't tell, and the check reads the whole session.
    View,
}

/// Checks that the ledger of the session `key` gives the deadline `expected`, or leaves it to
/// the view, which gives it; and that the expiry check answers by it on both sides of it.
async fn assert_deadline(
    rig: &Rig,
    name: &str,
    key: &BindIdentity,
    from: Told,
    expected: Option<u64>,
) {
    let at = position(rig, key).await;
    let short = rig
        .runtime
        .deadline_at(key, CLASS, at, &restarted(rig))
        .await;
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    let full = rig.runtime.deadline_of(key, &view, None).await.unwrap();
    assert_eq!(full, expected, "{name}: from the whole session");
    match from {
        Told::Ledger => assert_eq!(short, Some(full), "{name}: from the ledger"),
        Told::View => assert_eq!(short, None, "{name}: the ledger can't tell"),
    }
    drop(view);
    let due = expected.unwrap_or(u64::MAX);
    for now_ms in [due - 1, due] {
        let (deadline, _) = rig
            .runtime
            .expiry_with_view(key, None, now_ms, false, Some(&restarted(rig)), None)
            .await
            .unwrap();
        assert_eq!(
            deadline,
            expected.filter(|due| *due <= now_ms),
            "{name}: checked at {now_ms}"
        );
    }
}

/// Every kind of session the rule tells apart gets the same deadline from its ledger as from its
/// whole view, or is left to the view.
#[tokio::test]
async fn the_ledger_gives_the_deadline_the_whole_session_gives() {
    use Told::{Ledger, View};
    let rig = Rig::new("ledger-deadline", Duration::from_secs(600)).await;
    let freeze = || {
        Record::HarnessFrozen(HarnessFrozen {
            move_id: "move-one".into(),
            request_key: "freeze-one".into(),
        })
    };
    let released = || retention(RetentionEvent::Released, None);
    let moved = |source_activity_ms| {
        Record::Moved(Moved {
            source_lineage: None,
            move_id: "store-move:test".into(),
            source_activity_ms,
        })
    };
    let fork = |event, at_ms, first: bool| {
        Record::Fork(Fork {
            fork_id: "fork-1".into(),
            event,
            at_ms,
            ask_id: None,
            attempt: None,
            question: None,
            answer: None,
            finish: None,
            usage: None,
            principal: first.then(|| "colliculus".into()),
            base: first.then(|| serde_json::json!({"run_id": "r1"})),
            admission_id: None,
            idle_ms: first.then_some(5_000),
            retain_ms: first.then_some(60_000),
            detail: None,
            effort: None,
            effort_applied: None,
        })
    };
    let (seconds, end) = (Some(SECONDS), ENDED_MS);
    let late = ENDED_MS + 5_000;
    let unfinished = |policy: Vec<Record>, pause: Vec<Record>| {
        let mut records = vec![store_start("r1", Some(SECONDS), STARTED_MS)];
        records.extend((1..=4).flat_map(|ordinal| message(ordinal, STARTED_MS, 10)));
        records.extend(policy);
        records.extend(pause);
        records
    };
    let day = || vec![kept(Keep::days(1))];
    let after_a_day = Some(end + DAY_MS);
    let cases = [
        ("no retention", chat(None, end, vec![]), Ledger, None),
        (
            "seconds",
            chat(seconds, end, vec![]),
            Ledger,
            Some(DEADLINE_MS),
        ),
        (
            "seconds, a later message",
            chat(seconds, late, vec![]),
            Ledger,
            Some(DEADLINE_MS),
        ),
        (
            "seconds, shortened by a later run",
            chat(
                seconds,
                end,
                vec![
                    store_start("r2", Some(30), end),
                    store_steered(Some(20), end),
                    store_end("r2", late),
                ],
            ),
            Ledger,
            Some(late + 20_000),
        ),
        ("days", chat(None, end, day()), Ledger, after_a_day),
        (
            "days over seconds",
            chat(seconds, end, day()),
            Ledger,
            after_a_day,
        ),
        (
            "until released",
            chat(None, end, vec![kept(Keep::None)]),
            Ledger,
            Some(end + crate::retention::policy::MAX_UNRELEASED_HOLD_MS),
        ),
        (
            "forever",
            chat(seconds, end, vec![kept(Keep::forever())]),
            Ledger,
            None,
        ),
        (
            "a policy that doesn't decode",
            chat(
                seconds,
                end,
                vec![retention(
                    RetentionEvent::Set,
                    Some(serde_json::json!({"keep": 7})),
                )],
            ),
            View,
            None,
        ),
        (
            "released",
            chat(None, end, vec![released()]),
            Ledger,
            Some(end),
        ),
        (
            "released before its seconds pass",
            chat(seconds, end, vec![released()]),
            Ledger,
            Some(end),
        ),
        ("frozen", chat(seconds, end, vec![freeze()]), Ledger, None),
        (
            "frozen and released",
            chat(seconds, end, vec![freeze(), released()]),
            Ledger,
            Some(end),
        ),
        (
            "a queued send",
            chat(
                seconds,
                end,
                [day(), vec![store_queued(None, late)]].concat(),
            ),
            Ledger,
            None,
        ),
        ("running", unfinished(vec![], vec![]), Ledger, None),
        ("running, days", unfinished(day(), vec![]), Ledger, None),
        (
            "paused",
            unfinished(vec![], vec![store_paused("r1", end)]),
            Ledger,
            None,
        ),
        (
            "paused, days",
            unfinished(day(), vec![store_paused("r1", end)]),
            Ledger,
            None,
        ),
        (
            "moved into the store",
            chat(None, late, [day(), vec![moved(end)]].concat()),
            View,
            Some(late + DAY_MS),
        ),
    ];
    for (name, records, from, expected) in cases {
        for cut in [false, true] {
            let key = rig.key(&format!("{name}, cut: {cut}"));
            seed_cut(&rig, &key, &records, cut).await;
            // With every message still in the open log, the read of the ledger sees them all.
            let from = if name.starts_with("moved") && !cut {
                Ledger
            } else {
                from
            };
            assert_deadline(&rig, &key.session, &key, from, expected).await;
        }
    }

    // Only the sealed messages hold the newest time: the ledger must not decide without them.
    let key = rig.key("days, a later message");
    let records = chat(None, late, day());
    seed_cut(&rig, &key, &records, true).await;
    assert_deadline(&rig, &key.session, &key, View, Some(late + DAY_MS)).await;
    let key = rig.key("days, a later message in the open log");
    seed_cut(&rig, &key, &records, false).await;
    assert_deadline(&rig, &key.session, &key, Ledger, Some(late + DAY_MS)).await;

    let key = rig.key("fork");
    let forked = [
        fork(ForkEvent::Prepared, STARTED_MS, true),
        fork(ForkEvent::Ended, end, false),
    ];
    seed_cut(&rig, &key, &forked, false).await;
    assert_deadline(&rig, "fork", &key, Ledger, Some(end + 5_000 + 60_000)).await;
    let key = rig.key("empty");
    seed_cut(&rig, &key, &[], false).await;
    assert_deadline(&rig, "empty", &key, Ledger, None).await;
}

/// What a head or a log says beside its records leaves the deadline to the whole session: a
/// revert, a move to another computer, and a write a crash tore. The check of one that was left
/// answers as a check of the whole session does. One that must be repaired first is decided by
/// neither: the check leaves it to whoever opens the session.
#[tokio::test]
async fn a_session_whose_ledger_cannot_tell_is_checked_as_a_whole() {
    let rig = Rig::new("ledger-cannot-tell", Duration::from_secs(600)).await;
    let records = chat(None, ENDED_MS, vec![kept(Keep::days(1))]);
    let seeded = |name: &'static str| {
        let (key, records) = (rig.key(name), records.clone());
        let rig = &rig;
        async move {
            seed_cut(rig, &key, &records, true).await;
            key
        }
    };
    let due = ENDED_MS + DAY_MS;

    let key = seeded("reverted").await;
    let late = ENDED_MS + 5_000;
    let backend = rig.runtime.backend(CLASS);
    let mut session = Session::load(&backend, addr(&key), &triple(&key), &deployment())
        .await
        .unwrap();
    let Record::RunStart(mut start) = store_start("r2", None, ENDED_MS) else {
        unreachable!("`store_start` builds a run start");
    };
    start.send_id = Some("send-r2".into());
    let [Record::Input(mut input), Record::EntryFacts(facts)] = message(4, ENDED_MS, 10) else {
        unreachable!("a message is an input and its facts");
    };
    input.run_id = "r2".into();
    let mut facts = facts;
    Arc::make_mut(&mut facts).run_id = Some("r2".into());
    session
        .revert(
            "m3",
            vec![
                Record::RunStart(start),
                Record::Input(input),
                Record::EntryFacts(facts),
            ],
            None,
            ENDED_MS,
        )
        .await
        .unwrap();
    session
        .append(&[store_end("r2", late), store_billed("r2")], true)
        .await
        .unwrap();
    session.close().await.unwrap();
    assert_deadline(&rig, "reverted", &key, Told::View, Some(late + DAY_MS)).await;

    let key = seeded("moving").await;
    let at = position(&rig, &key).await;
    broca_session_store::session::moves::freeze(
        &backend,
        &addr(&key),
        at.version,
        "cut-one",
        &deployment(),
    )
    .await
    .unwrap();
    assert_deadline(&rig, "moving", &key, Told::View, Some(due)).await;

    let log = async |key: &BindIdentity| {
        let open = position(&rig, key).await.log;
        let logs = rig.ephemeral().join("logs").join(addr(key).0);
        logs.join(broca_session_store::codec::hex(&open.0))
    };
    let key = seeded("torn").await;
    let path = log(&key).await;
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(&[0x17; 5]);
    std::fs::write(&path, &bytes).unwrap();
    assert_deadline(&rig, "torn", &key, Told::View, Some(due)).await;

    // A session that was left never expires, even once its policy makes it due.
    let key = seeded("left").await;
    mark_as_left(&rig, &key, false);
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    assert_eq!(
        rig.runtime.deadline_of(&key, &view, None).await.unwrap(),
        None
    );
    drop(view);
    for now_ms in [due - 1, due, u64::MAX] {
        let (deadline, _) = rig
            .runtime
            .expiry_with_view(&key, None, now_ms, false, Some(&restarted(&rig)), None)
            .await
            .unwrap();
        assert_eq!(deadline, None, "left, checked at {now_ms}");
    }

    // The last record's bytes are damaged, so the session is repaired before anything can be told
    // from it, though its policy made it due.
    let key = seeded("damaged").await;
    let path = log(&key).await;
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 20;
    bytes[last] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();
    assert!(rig.runtime.current_view(&key).await.is_err());
    let checked = rig
        .runtime
        .expiry_with_position(&key, None, due, false, Some(&restarted(&rig)), None)
        .await
        .unwrap();
    assert!(checked.needs_repair);
    assert_eq!((checked.deadline, checked.view.is_some()), (None, false));
}

/// The expiry check of a chat with a large sealed history reads none of its messages: it answers
/// with their objects gone from the disk, loads no view and keeps nothing.
#[tokio::test]
async fn the_expiry_check_of_a_long_chat_reads_no_message() {
    const MESSAGE_BYTES: usize = 1024 * 1024;
    let rig = Rig::new("ledger-long-chat", Duration::from_secs(600)).await;
    for (name, seconds, policy, due) in [
        ("seconds", Some(SECONDS), None, DEADLINE_MS),
        ("days", None, Some(kept(Keep::days(1))), ENDED_MS + DAY_MS),
    ] {
        let key = rig.key(name);
        let mut records = vec![store_start("r1", seconds, STARTED_MS)];
        for ordinal in 1..=4 {
            let bytes = if ordinal < 4 { MESSAGE_BYTES } else { 10 };
            records.extend(message(ordinal, STARTED_MS, bytes));
        }
        records.extend([store_end("r1", ENDED_MS), store_billed("r1")]);
        records.extend(policy);
        seed_cut(&rig, &key, &records, true).await;
        let removed = remove_messages(&rig, &key);
        assert!(removed > 0, "{name}: the messages are sealed");
        let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
        assert!(
            view.records_from(0).await.is_err(),
            "{name}: a read of the messages is refused"
        );
        drop(view);

        let before = rig.runtime.views().memory(|_| 0);
        for now_ms in [due - 1, due - 1] {
            let (deadline, view) = rig
                .runtime
                .expiry_with_view(&key, None, now_ms, false, Some(&rig.service), None)
                .await
                .unwrap();
            assert_eq!((deadline, view.is_some()), (None, false), "{name}");
        }
        let at = position(&rig, &key).await;
        assert_eq!(
            rig.service.kept_deadline(&addr(&key).0, &at),
            Some(Some(due)),
            "{name}"
        );
        let after = rig.runtime.views().memory(|_| 0);
        assert_eq!(
            (after.loads, after.loaded_bytes, after.hits),
            (before.loads, before.loaded_bytes, before.hits),
            "{name}: the check loads no view and is served none"
        );
    }
}

/// Removes the sealed transcript segments of the session `key`, and says how many there were.
pub(super) fn remove_messages(rig: &Rig, key: &BindIdentity) -> usize {
    remove_messages_in(rig, CLASS, key)
}

/// [`remove_messages`] of a session in the root of `class`.
pub(super) fn remove_messages_in(rig: &Rig, class: StorageClass, key: &BindIdentity) -> usize {
    let mut folders = vec![class
        .store_root(&rig.root)
        .join("objects")
        .join(addr(key).0)];
    let mut removed = 0;
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                folders.push(entry.path());
            } else if entry.file_name() == "t" {
                std::fs::remove_file(entry.path()).unwrap();
                removed += 1;
            }
        }
    }
    removed
}

/// An actor that opens a session lets go of the view kept for it, while a read that was served
/// the view finishes with it.
#[tokio::test]
async fn opening_a_session_lets_go_of_its_view() {
    let rig = Rig::new("open-lets-go", Duration::from_secs(600)).await;
    let (key, other) = (rig.key("opened"), rig.key("other"));
    let records = chat(None, ENDED_MS, vec![]);
    for key in [&key, &other] {
        seed_cut(&rig, key, &records, true).await;
    }
    let reading = rig.runtime.current_view(&key).await.unwrap().unwrap();
    let kept = rig.runtime.current_view(&other).await.unwrap().unwrap();
    let held = reading.records_from(0).await.unwrap();
    let (views, bytes) = rig.runtime.views().usage();
    assert_eq!(views, 2);
    let loads = rig.runtime.views().memory(|_| 0).loads;

    let _actor = rig.registry.actor_for(&key).await.unwrap();
    let (views, left) = rig.runtime.views().usage();
    assert_eq!(views, 1, "the opened session's view is let go");
    assert!(left < bytes, "{left} of {bytes} bytes are left");
    assert_eq!(rig.runtime.views().memory(|_| 0).loads, loads);
    assert_eq!(
        reading.records_from(0).await.unwrap(),
        held,
        "the read goes on over the view it was served"
    );
    let again = rig.runtime.current_view(&other).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&kept, &again), "another session's view stays");
}

/// A read that found no actor and loads its view only once one has opened the session keeps
/// nothing either.
#[tokio::test]
async fn a_read_that_overlaps_an_open_keeps_no_view() {
    let _capacity_test = crate::closed_view_load::CAPACITY_TEST.lock().await;
    let rig = Rig::new("open-under-read", Duration::from_secs(600)).await;
    let key = rig.key("opened");
    // Outside the ephemeral root, so that the open itself needs none of the load slots.
    let records = chat(None, ENDED_MS, vec![]);
    rig.seed_in(StorageClass::Ordinary, &key, &records, false)
        .await;

    // With every load slot taken, the read has asked for its view and waits.
    let mut slots = Vec::new();
    for _ in 0..crate::closed_view_load::MAX_BUILDS {
        slots.push(crate::closed_view_load::acquire("test", "test").await);
    }
    let (runtime, registry, read_key) = (rig.runtime.clone(), rig.registry.clone(), key.clone());
    let read = tokio::spawn(async move {
        let request = query::Entries { from: 0, limit: 10 };
        runtime.read(&registry, &read_key, request).await
    });
    broca_test_support::wait_until("the read asked for its view", || async {
        match rig.runtime.views().usage().0 {
            0 => Err("no view is loading".into()),
            _ => Ok(()),
        }
    })
    .await;
    let _actor = rig.registry.actor_for(&key).await.unwrap();
    assert_eq!(rig.runtime.views().usage(), (0, 0), "after the open");
    drop(slots);
    let Ok(Some(Ok(entries))) = read.await.unwrap() else {
        panic!("the read is not answered");
    };
    assert_eq!(entries.len(), 4);
    assert_eq!(rig.runtime.views().usage(), (0, 0), "after the read");
}

#[tokio::test]
async fn retention_keeps_marked_chats_without_reporting_a_failed_deletion() {
    let rig = Rig::new("closed-restore-retention", Duration::from_secs(600)).await;
    let marked = rig.key("marked");
    let readable = rig.key("readable");
    let damaged = rig.key("damaged");
    let class = StorageClass::Durable;
    let root = class.store_root(&rig.root);
    let records = chat(None, ENDED_MS, vec![kept(Keep::days(1))]);
    for key in [&marked, &readable, &damaged] {
        rig.seed_in(class, key, &records, false).await;
        crate::retention::store::marks::mark(&root, &addr(key)).unwrap();
    }
    let head = |key| root.join("heads").join(addr(key).0).join("head");
    std::fs::write(head(&damaged), b"not a head").unwrap();
    LocalBackend::new(&root)
        .mark_restore_key_absent(&addr(&marked))
        .unwrap();
    let before = std::fs::read(head(&marked)).unwrap();

    let (deleted, logs) = broca_test_support::capture_logs(rig.service.sweep_store(
        &rig.runtime,
        ENDED_MS + DAY_MS,
        true,
    ))
    .await;
    assert_eq!(deleted.as_slice(), std::slice::from_ref(&readable));
    assert!(!head(&readable).exists());
    assert_eq!(std::fs::read(head(&marked)).unwrap(), before);
    let deferred = |key: &BindIdentity| {
        logs.iter().any(|entry| {
            entry.target == "retention"
                && entry.message().starts_with("deletion deferred;")
                && entry.fields.get("session") == Some(&addr(key).0)
        })
    };
    assert!(deferred(&damaged), "{logs:?}");
    assert!(!deferred(&marked), "{logs:?}");
}

/// The first pass after a start reads the deadline of a chat that isn't due from its ledger too:
/// it decides chats whose messages it could not have read, and keeps what it found.
#[tokio::test]
async fn a_pass_over_long_chats_that_are_not_due_reads_no_message() {
    let rig = Rig::new("pass-long-chats", Duration::from_secs(600)).await;
    let mut chats = Vec::new();
    for (name, seconds, last, due) in [
        ("seconds", Some(SECONDS), vec![], DEADLINE_MS),
        ("days", None, vec![kept(Keep::days(1))], ENDED_MS + DAY_MS),
        (
            "days, again",
            None,
            vec![kept(Keep::days(1))],
            ENDED_MS + DAY_MS,
        ),
    ] {
        let key = rig.key(name);
        seed_cut(&rig, &key, &chat(seconds, ENDED_MS, last), true).await;
        assert!(remove_messages(&rig, &key) > 0, "{name}: sealed messages");
        chats.push((key, due));
    }
    let deleted = rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS - 1, true)
        .await;
    assert!(deleted.is_empty());
    assert_eq!(rig.service.unreadable_sessions(), 0);
    for (key, due) in &chats {
        let at = position(&rig, key).await;
        let known = rig.service.kept_deadline(&addr(key).0, &at);
        assert_eq!(known, Some(Some(*due)), "{}", key.session);
    }

    // A chat that is due is judged from its whole history before it goes: this one can't be read.
    let deleted = rig
        .service
        .sweep_store(&rig.runtime, DEADLINE_MS, false)
        .await;
    assert!(deleted.is_empty());
    assert!(rig.holds(&chats[0].0));
    assert_eq!(rig.service.unreadable_sessions(), 1);
}
