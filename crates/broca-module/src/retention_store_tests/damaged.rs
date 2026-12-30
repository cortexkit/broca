//! Chats kept for a limited time whose log a power cut damaged: the check of their deadline leaves
//! them to the open that repairs them, and one that was due before the repair stays due.

use super::ledger_deadline::{kept, message, CLASS, DAY_MS};
use super::*;
use crate::store_reads::query;
use broca_session_store::keys::Cipher;
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::session_retention::Keep;

const CIPHERS: [Cipher; 2] = [Cipher::XChaCha20Poly1305, Cipher::None];

fn now_ms() -> u64 {
    crate::store_awaits::now_ms()
}

/// How a chat's time is limited, and what its reads answer once that time is over.
#[derive(Debug, Clone, Copy)]
enum Limit {
    /// A storage policy of one day. Its reads then answer as if no such chat had ever existed.
    Policy,
    /// The older retention seconds, one day of them. Its reads then answer that it expired.
    Seconds,
}

const LIMITS: [Limit; 2] = [Limit::Policy, Limit::Seconds];

/// A finished run of three messages that ended at `at_ms`, kept for a day.
fn chat(limit: Limit, at_ms: u64) -> Vec<Record> {
    let seconds = match limit {
        Limit::Policy => None,
        Limit::Seconds => Some(DAY_MS / 1_000),
    };
    let mut records = vec![store_start("r1", seconds, at_ms)];
    records.extend((1..=3).flat_map(|ordinal| message(ordinal, at_ms, 10)));
    records.extend([store_end("r1", at_ms), store_billed("r1")]);
    if matches!(limit, Limit::Policy) {
        records.push(kept(Keep::days(1)));
    }
    records
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Damage {
    None,
    /// In the last message, which no sync had confirmed.
    Unconfirmed,
    /// In the records before it, which a sync had confirmed.
    Confirmed,
}

/// Creates the chat `name` with `records`, and a fourth message at `at_ms` that no sync confirms,
/// and damages its log on disk.
async fn seed(
    rig: &Rig,
    name: &str,
    cipher: Cipher,
    records: &[Record],
    at_ms: u64,
    damage: Damage,
) -> BindIdentity {
    let key = rig.key(name);
    let deployment = deployment().creating(cipher);
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(&key), triple(&key), &deployment, false)
        .await
        .unwrap();
    session.append(records, true).await.unwrap();
    let (log, confirmed) = session.open_log();
    session.append(&message(4, at_ms, 10), false).await.unwrap();
    drop(session);
    let path = rig
        .ephemeral()
        .join("logs")
        .join(addr(&key).0)
        .join(broca_session_store::codec::hex(&log.0));
    let mut bytes = std::fs::read(&path).unwrap();
    match damage {
        Damage::None => {}
        Damage::Unconfirmed => bytes[confirmed as usize + 60] ^= 0x40,
        Damage::Confirmed => bytes[confirmed as usize - 20] ^= 0x40,
    }
    std::fs::write(&path, bytes).unwrap();
    let stored = rig.runtime.current_view_in(&key, CLASS, "test").await;
    match damage {
        Damage::None => assert!(stored.is_ok()),
        Damage::Unconfirmed => assert!(matches!(stored, Err(SessionError::NeedsRecovery))),
        Damage::Confirmed => assert!(matches!(stored, Err(SessionError::Corrupt { .. }))),
    }
    key
}

/// What a read of the chat's messages answers: how many there are, or the refusal.
async fn read(rig: &Rig, key: &BindIdentity) -> Result<usize, String> {
    let request = query::Entries { from: 0, limit: 10 };
    match rig.runtime.read(&rig.registry, key, request).await {
        Ok(Some(Ok(entries))) => Ok(entries.len()),
        Ok(Some(Err(error))) => panic!("the entries read failed: {error:?}"),
        Ok(None) => Err("no chat".into()),
        Err(error) => Err(format!("{error:?}")),
    }
}

/// Whether the chat's stored records still name everything in `records`.
async fn assert_keeps(rig: &Rig, key: &BindIdentity, records: &[Record]) {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    let stored = view.records_from(0).await.unwrap();
    for record in records {
        assert!(
            stored.iter().any(|(_, stored)| stored == record),
            "{}: the repair lost {record:?}",
            key.session
        );
    }
}

/// A damaged chat whose time isn't over is repaired by the first read and by the first open, and
/// keeps every record the damage didn't take. The read finds the message that says so in place of
/// the damaged one.
#[tokio::test]
async fn a_damaged_chat_that_is_not_due_is_repaired_and_read() {
    let rig = Rig::new("damaged-kept", Duration::from_secs(600)).await;
    let at_ms = now_ms() - 60_000;
    for cipher in CIPHERS {
        for limit in LIMITS {
            let records = chat(limit, at_ms);
            let name = |by| format!("{by}, {limit:?}, {cipher:?}");
            let damaged = Damage::Unconfirmed;
            let key = seed(&rig, &name("read"), cipher, &records, at_ms, damaged).await;
            assert_eq!(read(&rig, &key).await, Ok(4), "{}", key.session);
            assert_keeps(&rig, &key, &records).await;

            let key = seed(&rig, &name("open"), cipher, &records, at_ms, damaged).await;
            let opened = rig.registry.actor_for(&key).await;
            assert!(opened.is_ok(), "{}: {:?}", key.session, opened.err());
            assert_keeps(&rig, &key, &records).await;

            // A pass repairs one that nobody opens, and leaves it there.
            let key = seed(&rig, &name("pass"), cipher, &records, at_ms, damaged).await;
            assert_eq!(rig.registry.sweep_once(now_ms()).await.unwrap(), 0);
            assert!(rig.registry.slot_state(&key).is_none());
            assert_keeps(&rig, &key, &records).await;
            assert_eq!(read(&rig, &key).await, Ok(4), "{}", key.session);
        }
    }
    assert_eq!(rig.service.unreadable_sessions(), 0);
    assert!(rig.registry.stop_and_seal().await);
}

/// A read that needs the chat's repair while a pass makes it waits for the pass. Refused, a start's
/// sweep over paused turns would leave the turn of such a chat until somebody opened it.
#[tokio::test]
async fn a_read_waits_for_the_pass_that_repairs_its_chat() {
    let rig = Rig::new("damaged-waits", Duration::from_secs(600)).await;
    let at_ms = now_ms() - 60_000;
    let records = chat(Limit::Policy, at_ms);
    let cipher = Cipher::XChaCha20Poly1305;
    let key = seed(&rig, "read", cipher, &records, at_ms, Damage::Unconfirmed).await;
    let lease = rig.service.lease(&key).unwrap();
    let repairing = super::super::Deleting::start(&rig.service.store.repairing, &key);
    let pass = async {
        // Long enough for the read to find the lease held.
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(lease);
        drop(repairing);
    };
    let (answer, ()) = tokio::join!(read(&rig, &key), pass);
    assert_eq!(answer, Ok(4));
    assert!(rig.registry.stop_and_seal().await);
}

/// A damaged chat whose time is over is refused exactly as an undamaged one, at every read, and
/// the pass deletes it. The message its repair writes doesn't give it its whole time again.
#[tokio::test]
async fn a_damaged_chat_that_is_due_is_refused_and_deleted_as_an_undamaged_one() {
    let rig = Rig::new("damaged-due", Duration::from_secs(600)).await;
    let at_ms = now_ms() - 2 * DAY_MS;
    for cipher in CIPHERS {
        for limit in LIMITS {
            let records = chat(limit, at_ms);
            let name = |what| format!("{what}, {limit:?}, {cipher:?}");
            let whole = seed(&rig, &name("whole"), cipher, &records, at_ms, Damage::None).await;
            let refused = read(&rig, &whole).await.unwrap_err();
            let expected = match limit {
                Limit::Policy => "UnknownSession".to_owned(),
                Limit::Seconds => format!("Expired {{ expired_at_ms: {} }}", at_ms + DAY_MS),
            };
            assert_eq!(refused, expected, "{}", whole.session);

            let damaged = Damage::Unconfirmed;
            let key = seed(&rig, &name("read"), cipher, &records, at_ms, damaged).await;
            for tried in 1..=3 {
                let answer = read(&rig, &key).await;
                assert_eq!(answer, Err(refused.clone()), "{}: {tried}", key.session);
            }
            assert!(rig.holds(&key), "a read deletes nothing");
            // One that no read met is repaired and deleted by the pass alone.
            let unread = seed(&rig, &name("unread"), cipher, &records, at_ms, damaged).await;

            assert_eq!(rig.registry.sweep_once(now_ms()).await.unwrap(), 3);
            for key in [&whole, &key, &unread] {
                assert!(!rig.holds(key), "{}", key.session);
                let answer = read(&rig, key).await;
                assert_eq!(answer, Err(refused.clone()), "{}: deleted", key.session);
            }

            // A send to it starts a new chat.
            let key = seed(&rig, &name("sent to"), cipher, &records, at_ms, damaged).await;
            rig.open_for_retained_send(&key).await;
            let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
            assert!(view.operations.owner.first_start.is_none(), "a new chat");
        }
    }
    assert_eq!(rig.service.unreadable_sessions(), 0);
    assert!(rig.registry.stop_and_seal().await);
}

/// The process ends after a read had a due chat repaired and before a pass deletes it. The next
/// one still refuses the chat and deletes it: the repair gave it no new time.
#[tokio::test]
async fn a_due_chat_stays_due_when_the_process_ends_after_its_repair() {
    let at_ms = now_ms() - 2 * DAY_MS;
    for limit in LIMITS {
        let rig = Rig::new("damaged-restart", Duration::from_secs(600)).await;
        let records = chat(limit, at_ms);
        let cipher = Cipher::XChaCha20Poly1305;
        let key = seed(&rig, "due", cipher, &records, at_ms, Damage::Unconfirmed).await;
        let refused = read(&rig, &key).await.unwrap_err();
        assert!(rig.registry.stop_and_seal().await);

        let idle = Duration::from_secs(600);
        let mut next = Rig::at(rig.root.clone(), idle, Arc::new(NoRuns)).await;
        next.borrowed_root = true;
        assert_eq!(read(&next, &key).await, Err(refused), "{limit:?}");
        assert_eq!(next.registry.sweep_once(now_ms()).await.unwrap(), 1);
        assert!(!next.holds(&key), "{limit:?}");
        assert!(next.registry.stop_and_seal().await);
    }
}

/// A chat whose damage lies in confirmed bytes is refused by a read, an open and a pass, which
/// leave it as it is. The pass still deletes the due chats beside it.
#[tokio::test]
async fn a_corrupt_chat_is_refused_and_blocks_no_other() {
    let rig = Rig::new("damaged-corrupt", Duration::from_secs(600)).await;
    let at_ms = now_ms() - 2 * DAY_MS;
    for cipher in CIPHERS {
        let records = chat(Limit::Policy, at_ms);
        let name = |what| format!("{what}, {cipher:?}");
        let confirmed = Damage::Confirmed;
        let corrupt = seed(&rig, &name("corrupt"), cipher, &records, at_ms, confirmed).await;
        let mut others = Vec::new();
        for what in ["a", "b", "c", "d"] {
            let damage = Damage::Unconfirmed;
            others.push(seed(&rig, &name(what), cipher, &records, at_ms, damage).await);
        }
        let folder = rig.ephemeral().join("logs").join(addr(&corrupt).0);
        let log = || {
            let entry = std::fs::read_dir(&folder).unwrap().next().unwrap();
            std::fs::read(entry.unwrap().path()).unwrap()
        };
        let before = log();
        let refusal = "broca could not read this session. Try again.";
        for _ in 0..2 {
            let answer = read(&rig, &corrupt).await.unwrap_err();
            assert!(answer.contains(refusal), "{answer}");
            let opened = rig.registry.actor_for(&corrupt).await.err().unwrap();
            assert!(opened.to_string().contains(refusal), "{opened}");
            let deleted = rig.registry.sweep_once(now_ms()).await.unwrap();
            assert_eq!(deleted, std::mem::take(&mut others).len());
        }
        assert!(rig.holds(&corrupt));
        assert_eq!(log(), before);
    }
}
