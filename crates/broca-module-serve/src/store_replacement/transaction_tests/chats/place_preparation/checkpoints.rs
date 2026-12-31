use std::cell::Cell;
use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroU128;
use std::path::Path;
use std::rc::Rc;

use broca_module::store_status::outgoing::Fingerprints;
use broca_protocol::BindPrincipal;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head;
use broca_session_store::keys::{self, Cipher};
use cortexkit_restore::call::Call;
use cortexkit_restore::run::Phase;
use serde_json::json;

use super::super::{deployment, turn, Record, Session};
use super::{
    acquire, checkpoint_files, delivered, fs, incoming_key, observe, outgoing_key,
    placed_with_distinct_keys, ready, Arc, Boundary, Chat, DeploymentKey, Evidence, KeyStatus,
    PreparationKeys, Rig, SqliteStore, AT, INCOMING_KEY, INDEX, OUTGOING_KEY, READ_OUTGOING_LEDGER,
    RUN,
};
use crate::store_replacement::candidate::{prepare_checked_place, prepare_return};
use crate::store_replacement::command::UndoOutcome;
use crate::store_replacement::evidence::return_record::RETURN_PREVIOUS;
use crate::store_replacement::evidence::{
    digest_tree, SendCheckpointDirection, SendCheckpointExchange, SendCheckpointPredecessor,
    SendCheckpointSeal, TreeKind,
};
use crate::store_replacement::place::STAGE_DIR;
use crate::store_replacement::transaction_tests::receive_undo;
use crate::store_replacement::transaction_tests::rig::{decode, snapshot, Attempt};
use crate::store_replacement::{CheckError, KeyRequirements};

#[cfg(feature = "test-clock")]
mod forward_then_undo;
mod gate_refusals;
mod installed;
mod refusals;

const DAMAGED: CheckError = CheckError::Refused("here_unreadable");
const EXCHANGE: NonZeroU128 = NonZeroU128::MIN;
const ALTERNATE_KEY: u16 = 43;

fn settled(key: DeploymentKey) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(key),
        status: KeyStatus::Settled,
        absent: Default::default(),
    }
}

#[tokio::test]
async fn checked_place_requests_both_keys_and_only_publishes_when_staged() {
    let rig = placed_with_distinct_keys().await;
    let live_before = snapshot(&rig.live());
    let stage = rig.private().join(STAGE_DIR);
    let stage_before = snapshot(&stage);
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let ledger_reads = Rc::new(Cell::new(0));
    let seen = ledger_reads.clone();
    let _observer = observe(move |point, _| {
        if point == Boundary::Step(READ_OUTGOING_LEDGER) {
            seen.set(seen.get() + 1);
        }
        Ok(())
    });
    let expected = KeyRequirements::from([vec![INCOMING_KEY], vec![OUTGOING_KEY]]);
    let mut requests = Vec::new();
    let error = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |required| {
            requests.push(required);
            ready(Err(io::Error::other("key request failed")))
        },
        |_| Ok(()),
    )
    .await
    .err();
    assert_eq!(error, Some(CheckError::NotFinished));
    assert_eq!(requests, std::slice::from_ref(&expected));
    assert_eq!(ledger_reads.get(), 0);
    assert!(checkpoint_files(&rig).is_empty());
    assert_eq!(snapshot(&rig.live()), live_before);
    assert_eq!(snapshot(&stage), stage_before);

    requests.clear();
    let prepared = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |required| {
            requests.push(required);
            let key = incoming_key();
            assert!(key.install(outgoing_key()));
            ready(Ok(settled(key)))
        },
        |_| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(requests, [expected]);
    assert_eq!(ledger_reads.get(), 1);
    assert!(checkpoint_files(&rig).is_empty());

    let staged = prepared
        .stage_checkpoint(EXCHANGE, SendCheckpointPredecessor::FirstExchange)
        .unwrap();
    let files = checkpoint_files(&rig);
    assert_eq!(files.len(), 1);
    assert!(files[0].is_file());
    evidence.reopen_send_checkpoint(staged.seal()).unwrap();
    assert_eq!(snapshot(&rig.live()), live_before);
    assert_eq!(snapshot(&stage), stage_before);
}

#[tokio::test]
async fn checked_place_refuses_a_bad_outgoing_head_before_requesting_keys() {
    let rig = placed_with_distinct_keys().await;
    let live = rig.live();
    let addr = sole_chat(&live);
    fs::write(live.join("heads").join(addr.0).join("head"), b"bad head").unwrap();
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let error = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |_| -> std::future::Ready<io::Result<PreparationKeys>> {
            panic!("a malformed outgoing head must be refused before the key request")
        },
        |_| Ok(()),
    )
    .await
    .err();
    assert_eq!(error, Some(DAMAGED));
    assert!(checkpoint_files(&rig).is_empty());
    assert_eq!(snapshot(&rig.state), before);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Original {
    Absent,
    Empty,
    Chats,
}

struct CoverageFixture {
    rig: Rig,
    key: DeploymentKey,
    incoming: Chat,
    local: Option<(Chat, Chat)>,
}

impl CoverageFixture {
    async fn placed(cipher: Cipher, original: Original) -> Self {
        let rig = Rig::new(original != Original::Absent);
        if original != Original::Absent {
            fs::remove_file(rig.live().join("local")).unwrap();
            fs::remove_dir(rig.live().join("heads")).unwrap();
            assert!(fs::read_dir(rig.live()).unwrap().next().is_none());
        }
        let key = deployment(cipher);
        let incoming = Chat::create(&rig.entry(), "incoming-only", &key, &[]).await;
        let local = if original == Original::Chats {
            let chat = Chat::create(&rig.live(), "local-sends", &key, &delivered("sealed")).await;
            let mut writer = Session::load(
                LocalBackend::new(rig.live()),
                chat.addr.clone(),
                &chat.triple,
                &key,
            )
            .await
            .unwrap();
            writer.seal(None, AT).await.unwrap();
            assert!(writer.head().ledger_dir.is_some());
            let [_, _, Record::QueuedSend(mut queued)] = turn(vec![]) else {
                unreachable!()
            };
            queued.send_id = Some("queued".into());
            queued.receipt = Some(json!({"principal": fixture_sender()}).into());
            writer
                .append(&[Record::QueuedSend(queued)], true)
                .await
                .unwrap();
            writer.close().await.unwrap();
            let empty = Chat::create(&rig.live(), "no-accepted-ids", &key, &[]).await;
            Some((chat, empty))
        } else {
            None
        };
        rig.seal();
        fs::create_dir_all(&rig.state).unwrap();
        drop(SqliteStore::open(rig.state.join(INDEX)).unwrap());
        rig.place().await.unwrap();
        Self {
            rig,
            key,
            incoming,
            local,
        }
    }

    fn local_batches(&self) -> Vec<(&Chat, &[&str])> {
        match &self.local {
            Some((chat, empty)) => vec![(chat, &["sealed", "queued"]), (empty, &[])],
            None => Vec::new(),
        }
    }

    async fn install(&self) {
        self.rig
            .start(&Attempt {
                keys: Some(&|| Ok(settled(self.key.duplicate_for_worker()))),
                ..Attempt::default()
            })
            .await
            .unwrap();
        self.rig.acknowledged();
    }
}

fn fixture_sender() -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: "fixture-sender".into(),
    }
}

fn assert_batches(
    expected: &[(&Chat, &[&str])],
    batches: &BTreeMap<SessionAddr, Fingerprints>,
) -> Vec<SessionAddr> {
    let mut addresses: Vec<_> = expected.iter().map(|(chat, _)| chat.addr.clone()).collect();
    addresses.sort();
    assert!(batches.keys().eq(&addresses));
    for (chat, ids) in expected {
        let batch = &batches[&chat.addr];
        assert_eq!(batch.entries().len(), ids.len(), "{}", chat.addr.0);
        for id in *ids {
            assert!(batch.contains(&fixture_sender(), id).unwrap(), "{id}");
        }
    }
    addresses
}

fn class_digest(path: &Path) -> String {
    digest_tree(path, TreeKind::Class, |_| Ok(()))
        .unwrap()
        .sha256
}

fn required_for(cipher: Cipher) -> KeyRequirements {
    if cipher == Cipher::None {
        KeyRequirements::new()
    } else {
        [vec![INCOMING_KEY]].into()
    }
}

fn assert_binding_with_empty_chat(
    evidence: &Evidence<'_>,
    seal: &SendCheckpointSeal,
    input: &SendCheckpointExchange<'_>,
    published: &[SessionAddr],
    empty_chat: Option<&Chat>,
) {
    evidence
        .recheck_send_checkpoint_binding(seal, input, published)
        .unwrap();
    if let Some(empty_chat) = empty_chat {
        // A chat with no accepted sends adds no fingerprints, but the seal must include its address.
        let omitted: Vec<_> = published
            .iter()
            .filter(|addr| *addr != &empty_chat.addr)
            .cloned()
            .collect();
        assert_eq!(omitted.len() + 1, published.len());
        assert_eq!(
            evidence.recheck_send_checkpoint_binding(seal, input, &omitted),
            Err(DAMAGED)
        );
    }
}

const ORIGINALS: [Original; 3] = [Original::Absent, Original::Empty, Original::Chats];

fn class_snapshot(path: &Path) -> Option<BTreeMap<String, Vec<u8>>> {
    path.is_dir().then(|| snapshot(path))
}

#[tokio::test]
async fn place_checkpoint_binds_the_original_inventory_not_the_incoming_chats() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for original in ORIGINALS {
            let fixture = CoverageFixture::placed(cipher, original).await;
            let rig = &fixture.rig;
            let live = rig.live();
            let stage = rig.private().join(STAGE_DIR);
            let before = (class_snapshot(&live), snapshot(&stage));
            let outgoing_digest = before.0.as_ref().map(|_| class_digest(&live));
            let lock = acquire(&rig.state).unwrap();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let journal = evidence.read_journal().unwrap().unwrap();
            let mut requests = Vec::new();
            let prepared = prepare_checked_place(
                &lock,
                &evidence,
                &journal,
                AT,
                |required| {
                    requests.push(required);
                    ready(Ok(settled(fixture.key.duplicate_for_worker())))
                },
                |_| Ok(()),
            )
            .await
            .unwrap();
            assert_eq!(requests, [required_for(cipher)]);
            let published = assert_batches(&fixture.local_batches(), prepared.outgoing_batches());
            assert!(prepared.headless_outgoing().is_empty());
            assert_eq!(
                journal.binding.addresses,
                std::slice::from_ref(&fixture.incoming.addr)
            );
            let candidate_digest = class_digest(prepared.candidate().path());
            let input = SendCheckpointExchange {
                binding: &journal.binding,
                direction: SendCheckpointDirection::Place,
                outgoing_digest: outgoing_digest.as_deref(),
                candidate_digest: Some(&candidate_digest),
                exchange: EXCHANGE,
                predecessor: SendCheckpointPredecessor::FirstExchange,
            };
            let staged = prepared
                .stage_checkpoint(EXCHANGE, SendCheckpointPredecessor::FirstExchange)
                .unwrap();
            let seal = staged.seal();
            assert_binding_with_empty_chat(
                &evidence,
                seal,
                &input,
                &published,
                fixture.local.as_ref().map(|(_, empty)| empty),
            );
            let mut with_incoming = published.clone();
            with_incoming.push(fixture.incoming.addr.clone());
            with_incoming.sort();
            assert_eq!(
                evidence.recheck_send_checkpoint_binding(seal, &input, &with_incoming),
                Err(DAMAGED)
            );
            if original == Original::Empty {
                assert!(published.is_empty());
                assert!(input.outgoing_digest.is_some());
                assert!(fs::read_dir(&live).unwrap().next().is_none());
                let absent = SendCheckpointExchange {
                    outgoing_digest: None,
                    ..input
                };
                assert_eq!(
                    evidence.recheck_send_checkpoint_binding(seal, &absent, &published),
                    Err(DAMAGED)
                );
            }
            assert_eq!((class_snapshot(&live), snapshot(&stage)), before);
        }
    }
}

async fn stage_for_return(rig: &Rig) {
    let call = Call::parse(["--undo", rig.undo.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    let outcome = receive_undo(&call, &mut |_| Ok(()), async || {
        Ok(decode(rig.reply(Phase::Undo)))
    })
    .await
    .unwrap();
    assert_eq!(outcome, UndoOutcome::Staged);
}

#[tokio::test]
async fn undo_checkpoint_binds_every_live_chat_and_preserves_original_presence() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for original in ORIGINALS {
            let fixture = CoverageFixture::placed(cipher, original).await;
            let rig = &fixture.rig;
            let live = rig.live();
            let previous = rig.previous();
            let local_original = rig.private().join(RETURN_PREVIOUS);
            let original_before = class_snapshot(&live);
            fixture.install().await;
            assert_eq!(class_snapshot(&previous), original_before);
            let later =
                Chat::create(&live, "new-after-place", &fixture.key, &delivered("new")).await;
            let live_before = snapshot(&live);
            stage_for_return(rig).await;
            assert!(!previous.exists());
            assert_eq!(class_snapshot(&local_original), original_before);
            let receipt = rig.receipt();
            let lock = acquire(&rig.state).unwrap();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let outgoing_digest = class_digest(&live);
            let mut requests = Vec::new();
            let prepared = prepare_return(
                &lock,
                AT,
                |required| {
                    requests.push(required);
                    ready(Ok(settled(fixture.key.duplicate_for_worker())))
                },
                |_| Ok(()),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(requests, [required_for(cipher)]);
            let mut expected = fixture.local_batches();
            expected.extend([(&fixture.incoming, &[][..]), (&later, &["new"][..])]);
            let published = assert_batches(&expected, prepared.outgoing_batches());
            assert!(prepared.headless_outgoing().is_empty());
            let candidate_digest = prepared.working_path().map(class_digest);
            assert_eq!(candidate_digest.is_some(), original != Original::Absent);
            let input = SendCheckpointExchange {
                binding: &receipt.binding,
                direction: SendCheckpointDirection::Undo,
                outgoing_digest: Some(&outgoing_digest),
                candidate_digest: candidate_digest.as_deref(),
                exchange: EXCHANGE,
                predecessor: SendCheckpointPredecessor::FirstExchange,
            };
            let staged = prepared
                .stage_checkpoint(EXCHANGE, SendCheckpointPredecessor::FirstExchange)
                .unwrap();
            let seal = staged.seal();
            assert_binding_with_empty_chat(
                &evidence,
                seal,
                &input,
                &published,
                Some(&fixture.incoming),
            );
            if let Some((_, empty)) = &fixture.local {
                assert_binding_with_empty_chat(&evidence, seal, &input, &published, Some(empty));
            }
            if original == Original::Empty {
                assert!(fs::read_dir(&local_original).unwrap().next().is_none());
                let absent = SendCheckpointExchange {
                    candidate_digest: None,
                    ..input
                };
                assert_eq!(
                    evidence.recheck_send_checkpoint_binding(seal, &absent, &published),
                    Err(DAMAGED)
                );
            }
            assert_eq!(snapshot(&live), live_before);
            assert!(!previous.exists());
            assert_eq!(class_snapshot(&local_original), original_before);
        }
    }
}

fn sole_chat(class: &Path) -> SessionAddr {
    let [addr]: [SessionAddr; 1] = LocalBackend::new(class)
        .stored_sessions()
        .unwrap()
        .try_into()
        .unwrap();
    addr
}

fn add_alternative(class: &Path, addr: &SessionAddr) {
    let (stored, version) = LocalBackend::new(class)
        .read_stored_head(addr)
        .unwrap()
        .unwrap();
    let (mut current, data) = head::open(&stored, &outgoing_key()).unwrap();
    assert_eq!(current.keys.len(), 1);
    assert_eq!(current.keys[0].deployment, OUTGOING_KEY);
    let mut wrapped = current.keys[0].clone();
    wrapped.deployment = ALTERNATE_KEY;
    wrapped.wrapped.0 = keys::wrap(&alternate_key(), &current.session_id, &data).unwrap();
    current.keys.push(wrapped);
    let mut published = version.to_le_bytes().to_vec();
    published.extend(head::seal(&current, &data));
    fs::write(class.join("heads").join(&addr.0).join("head"), published).unwrap();
}

fn alternate_key() -> DeploymentKey {
    DeploymentKey::new(ALTERNATE_KEY, &[43; 32])
}

fn load_one_alternative(load_alternate: bool) -> PreparationKeys {
    let key = incoming_key();
    let (loaded, unloaded) = if load_alternate {
        (alternate_key(), OUTGOING_KEY)
    } else {
        (outgoing_key(), ALTERNATE_KEY)
    };
    let loaded_id = loaded.id();
    assert!(key.install(loaded));
    key.set_granted([INCOMING_KEY, OUTGOING_KEY, ALTERNATE_KEY].into());
    assert!(key.has_key(INCOMING_KEY));
    assert!(key.has_key(loaded_id));
    assert!(!key.has_key(unloaded));
    settled(key)
}

fn isolated_requirements() -> KeyRequirements {
    [vec![INCOMING_KEY], vec![OUTGOING_KEY, ALTERNATE_KEY]].into()
}

#[tokio::test]
async fn checked_place_accepts_either_key_of_an_isolated_outgoing_head() {
    let rig = placed_with_distinct_keys().await;
    let live = rig.live();
    let addr = sole_chat(&live);
    add_alternative(&live, &addr);
    let stage = rig.private().join(STAGE_DIR);
    let before = (snapshot(&live), snapshot(&stage));
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    for load_alternate in [false, true] {
        let mut requests = Vec::new();
        let prepared = prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |required| {
                requests.push(required);
                ready(Ok(load_one_alternative(load_alternate)))
            },
            |_| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(requests, [isolated_requirements()]);
        let batch = &prepared.outgoing_batches()[&addr];
        assert!(batch.contains(&fixture_sender(), "before-place").unwrap());
        assert_eq!((snapshot(&live), snapshot(&stage)), before);
    }
}

#[tokio::test]
async fn checked_undo_accepts_either_key_of_a_chat_created_after_place() {
    let fixture = CoverageFixture::placed(Cipher::XChaCha20Poly1305, Original::Chats).await;
    fixture.install().await;
    let rig = &fixture.rig;
    let live = rig.live();
    let new = Chat::create(&live, "new-after-place", &outgoing_key(), &delivered("new")).await;
    add_alternative(&live, &new.addr);
    {
        let lock = acquire(&rig.state).unwrap();
        let result = prepare_return(
            &lock,
            AT,
            |_| -> std::future::Ready<io::Result<PreparationKeys>> {
                panic!("Undo preparation without a staged return must not request keys")
            },
            |_| Ok(()),
        )
        .await;
        assert!(matches!(result, Ok(None)));
    }
    stage_for_return(rig).await;
    let previous = rig.previous();
    let local_original = rig.private().join(RETURN_PREVIOUS);
    let before = (
        snapshot(&live),
        snapshot(&previous),
        snapshot(&local_original),
    );
    let lock = acquire(&rig.state).unwrap();
    let mut requests = Vec::new();
    let failed = prepare_return(
        &lock,
        AT,
        |required| {
            requests.push(required);
            ready(Err(io::Error::other("key request failed")))
        },
        |_| panic!("Undo reported work after a failed key request"),
    )
    .await;
    assert_eq!(failed.err(), Some(CheckError::NotFinished));
    assert_eq!(requests, [isolated_requirements()]);
    assert_eq!(
        (
            snapshot(&live),
            snapshot(&previous),
            snapshot(&local_original)
        ),
        before
    );

    let mut expected = fixture.local_batches();
    expected.extend([(&fixture.incoming, &[][..]), (&new, &["new"][..])]);
    for load_alternate in [false, true] {
        requests.clear();
        let prepared = prepare_return(
            &lock,
            AT,
            |required| {
                requests.push(required);
                ready(Ok(load_one_alternative(load_alternate)))
            },
            |_| Ok(()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(requests, [isolated_requirements()]);
        assert_batches(&expected, prepared.outgoing_batches());
        assert_eq!(
            (
                snapshot(&live),
                snapshot(&previous),
                snapshot(&local_original)
            ),
            before
        );
    }
}
