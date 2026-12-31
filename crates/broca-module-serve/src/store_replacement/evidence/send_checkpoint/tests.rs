use std::sync::atomic::{AtomicUsize, Ordering};

use broca_module::session_cmd::SendKey;
use broca_module::store_status::outgoing::SenderList;
use broca_protocol::{BindIdentity, BindPrincipal};
use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::hex;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{QueuedSend, Record};
use broca_session_store::session::Session;
use broca_session_store::OpeningAgentId;
use serde_json::json;

use crate::state_root_lock;
use crate::store_replacement::checks::incoming_heads;
use crate::store_replacement::evidence::{digest_tree, TreeKind};
use crate::store_replacement::transaction_tests::{observe, Boundary, ScopedObserver};

use super::super::CheckError;
use super::*;

const RUN: &str = "fixture-private-restore-5b3";
const NEXT_RUN: &str = "fixture-private-next-restore-e6d";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const OLD_CHAT: &str = "fixture-private-old-chat-3cb";
const NEXT_CHAT: &str = "fixture-private-next-chat-ff6";
const SENDER: &str = "fixture-private-sender-dcb";
const FIRST_SEND: &str = "fixture-private-first-send-0b2";
const PROJECT: &str = "/fixture/private-project-folder-40d";
const IO_MESSAGE: &str = "fixture-private-io-message-531";

struct Rig {
    base: PathBuf,
    root: PathBuf,
}

impl Rig {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "broca-send-checkpoint-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let root = base.join("fixture-private-state-root-884");
        fs::create_dir_all(&root).unwrap();
        Self { base, root }
    }

    fn lock(&self) -> StateRootLock {
        state_root_lock::acquire(&self.root).unwrap()
    }

    fn binding(&self, run: &str, original_present: bool) -> TransactionBinding {
        let undo = self.service(run);
        TransactionBinding {
            run: run.into(),
            plan_sha256: A.into(),
            document_sha256: B.into(),
            destination: self.root.clone(),
            resolved_destination: self.root.canonicalize().unwrap(),
            resolved_undo: self
                .root
                .canonicalize()
                .unwrap()
                .join(undo.file_name().unwrap()),
            undo,
            addresses: vec![SessionAddr("ab".repeat(8))],
            kept: Vec::new(),
            replaced: Vec::new(),
            reserved: Vec::new(),
            original_present,
        }
    }

    fn service(&self, run: &str) -> PathBuf {
        self.root
            .join(format!("fixture-private-service-folder-{run}"))
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.base);
    }
}

fn exchange(binding: &TransactionBinding, id: u128) -> SendCheckpointExchange<'_> {
    SendCheckpointExchange {
        binding,
        direction: SendCheckpointDirection::Place,
        outgoing_digest: binding.original_present.then_some(D),
        candidate_digest: Some(C),
        exchange: NonZeroU128::new(id).unwrap(),
        predecessor: SendCheckpointPredecessor::FirstExchange,
    }
}

fn empty() -> OutgoingSendInventory<'static> {
    OutgoingSendInventory {
        published: &[],
        headless: &[],
        marked: &[],
        batches: BTreeMap::new(),
    }
}

fn cut(step: &'static str) -> ScopedObserver {
    observe(move |at, _| {
        if at == Boundary::Step(step) {
            return Err(io::Error::other(IO_MESSAGE).into());
        }
        Ok(())
    })
}

fn names(evidence: &Evidence<'_>, id: u128) -> Names {
    Names::new(evidence.root(), NonZeroU128::new(id).unwrap()).unwrap()
}

fn sender(module: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module.into(),
    }
}

fn chat(name: &str) -> BindIdentity {
    BindIdentity::new(PROJECT, "broca", name)
}

async fn write_chat(
    class: &Path,
    key: &DeploymentKey,
    bind: &BindIdentity,
    sends: &[(&str, &str)],
) -> SessionAddr {
    let addr = SessionAddr(broca_core::session_addr(bind));
    let session = Session::create(
        LocalBackend::new(class),
        addr.clone(),
        broca_module::store_open::triple(bind),
        key,
        false,
    )
    .await
    .unwrap();
    append_and_close(session, sends).await;
    addr
}

#[cfg(feature = "test-clock")]
async fn write_named_chat(
    class: &Path,
    key: &DeploymentKey,
    bind: &BindIdentity,
    agent: &OpeningAgentId,
    sends: &[(&str, &str)],
) {
    let session = Session::create_with_opening_agent_id(
        LocalBackend::new(class),
        SessionAddr(broca_core::session_addr(bind)),
        broca_module::store_open::triple(bind),
        key,
        false,
        Some(agent.clone()),
    )
    .await
    .unwrap();
    append_and_close(session, sends).await;
}

async fn append_and_close(mut session: Session<LocalBackend>, sends: &[(&str, &str)]) {
    for (i, (id, module)) in sends.iter().enumerate() {
        session
            .append(
                &[Record::QueuedSend(QueuedSend {
                    wait_for_account: None,
                    replaces_send_id: None,
                    refuse_spend_limit: None,
                    named_speaker: None,
                    kept_notice: None,
                    media: vec![],
                    submission_id: format!("fixture-private-submission-{i}"),
                    send_id: Some((*id).into()),
                    input: vec![],
                    setup: vec![],
                    written_at_ms: None,
                    ts_ms: None,
                    request: None,
                    receipt: Some(json!({"principal": sender(module)}).into()),
                    delivery: None,
                    message_marks: None,
                })],
                true,
            )
            .await
            .unwrap();
    }
    session.close().await.unwrap();
}

async fn collect(
    class: &Path,
    key: &DeploymentKey,
) -> (
    Vec<SessionAddr>,
    Vec<SessionAddr>,
    BTreeMap<SessionAddr, Fingerprints>,
) {
    let mut keys = Default::default();
    let heads = incoming_heads(class, &mut keys, DAMAGED, false, |_| Ok(())).unwrap();
    let mut published = Vec::new();
    let mut batches = BTreeMap::new();
    for head in heads.published {
        let view = Session::view(
            LocalBackend::new(class),
            head.addr.clone(),
            &head.triple,
            key,
        )
        .await
        .unwrap();
        let batch = Fingerprints::collect(&view).await.unwrap();
        assert!(batches.insert(head.addr.clone(), batch).is_none());
        published.push(head.addr);
    }
    published.sort();
    (published, heads.headless.unwrap_or_default(), batches)
}

fn tree_hash(path: &Path) -> String {
    digest_tree(path, TreeKind::Class, |_| Ok(()))
        .unwrap()
        .sha256
}

fn hit(
    snapshot: &Snapshot,
    bind: &BindIdentity,
    agent: Option<&OpeningAgentId>,
    id: &str,
    module: &str,
) -> bool {
    snapshot
        .select_names(&broca_module::store_open::triple(bind), None, agent)
        .matches_send(
            &SendKey::SendId(id.into()),
            Some(&sender(module)),
            SenderList::Accepted(&[]),
        )
        .unwrap()
}

fn assert_seal_bytes(seal: &SendCheckpointSeal, disk: &[u8], id: u128) {
    let mut payload = b"BRCPT001".to_vec();
    payload.extend(id.to_be_bytes());
    payload.extend(0u64.to_le_bytes());
    assert_eq!(&disk[32..], &payload);
    assert_eq!(&disk[..32], &seal.binding);
    assert_eq!(disk.len() as u64, seal.length);
    assert_eq!(hex(&Sha256::digest(disk)), hex(&seal.sha256));
}

#[test]
fn pinned_binding_headers_and_exact_seal_json() {
    // The vectors use fixed absolute paths so they do not depend on the machine's scratch path.
    // Computed independently with compact JSON, Python hashlib and big/little-endian integers.
    const FIRST: &str = concat!(
        r#"{"version":1,"exchange":"00000000000000000000000000000001","previous":null,"#,
        r#""addresses":"9c240e013e17c57437e983bdac9cf42712bb8fa96891b82adb7a09aa4fd526b5","length":64,"#,
        r#""sha256":"9aaae75a83b56775f21d00d6d9aec29a2923ec76cd61b97e91a2f43b88dbf905","#,
        r#""binding":"a3b20093a55ed473c600f6742c023e728988226f39946b254e997cc65e8f7d3d"}"#,
    );
    const SECOND: &str = concat!(
        r#"{"version":1,"exchange":"00000000000000000000000000000002","previous":{"#,
        r#""exchange":"00000000000000000000000000000001","commitment":"baa97bca8f838a13444e8db2a9e0256aeff6cc4e4f3930872171cefbe4cb82c3"},"#,
        r#""addresses":"9c240e013e17c57437e983bdac9cf42712bb8fa96891b82adb7a09aa4fd526b5","length":64,"#,
        r#""sha256":"aec803b380e00c8a239c6eb3c0437299cc4f7036f5bd3d69a7d33a120d75aee1","#,
        r#""binding":"fbfc4abbf3b94a190e52b176d4fb584f6f927ec04be3fb5f3a8588e8e6b6fea9"}"#,
    );
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let mut binding = TransactionBinding {
        run: "restore_A".into(),
        destination: "/fixture/durable".into(),
        resolved_destination: "/fixture/durable".into(),
        undo: "/fixture/service".into(),
        resolved_undo: "/fixture/service".into(),
        ..rig.binding(RUN, false)
    };
    let first = exchange(&binding, 1);
    let first_snapshot = Snapshot::for_exchange(first.exchange, []);
    let first_names = names(&evidence, 1);
    let first_seal = first_names
        .stage(
            evidence.root(),
            &first_snapshot,
            64,
            seal_binding(&first, None, &[]).unwrap(),
        )
        .unwrap();
    assert_eq!(serde_json::to_string(&first_seal).unwrap(), FIRST);
    assert_seal_bytes(&first_seal, &fs::read(first_names.committed).unwrap(), 1);
    let deserialized = serde_json::from_str(FIRST).unwrap();
    let previous = evidence.reopen_send_checkpoint(&deserialized).unwrap();

    binding.run = "restore_B".into();
    let second = SendCheckpointExchange {
        direction: SendCheckpointDirection::Undo,
        outgoing_digest: Some(D),
        candidate_digest: None,
        predecessor: SendCheckpointPredecessor::Previous(&previous),
        ..exchange(&binding, 2)
    };
    let second_snapshot = previous
        .snapshot
        .union(&Snapshot::for_exchange(second.exchange, []))
        .unwrap();
    let second_names = names(&evidence, 2);
    let second_seal = second_names
        .stage(
            evidence.root(),
            &second_snapshot,
            64,
            seal_binding(&second, Some(Previous::of(&deserialized).unwrap()), &[]).unwrap(),
        )
        .unwrap();
    assert_eq!(serde_json::to_string(&second_seal).unwrap(), SECOND);
    assert_seal_bytes(&second_seal, &fs::read(second_names.committed).unwrap(), 2);
}

#[test]
fn retries_every_publication_cut_under_a_fresh_lock() {
    let cuts = [
        ("send checkpoint temporary created", Some(0), None),
        ("send checkpoint partial write", Some(32), None),
        ("send checkpoint file synced", Some(64), None),
        ("send checkpoint linked", Some(64), Some(2)),
        ("send checkpoint link synced", Some(64), Some(2)),
        ("send checkpoint temporary unlinked", None, Some(1)),
        ("send checkpoint unlink synced", None, Some(1)),
    ];
    for (step, temp_len, committed_links) in cuts {
        let rig = Rig::new();
        let (names, stamp_before) = {
            let lock = rig.lock();
            let ev = Evidence::new(&lock, RUN).unwrap();
            let names = names(&ev, 8);
            let _cut = cut(step);
            assert_eq!(
                ev.stage_send_checkpoint(&exchange(&rig.binding(RUN, false), 8), empty()),
                Err(CheckError::NotFinished),
                "{step}"
            );
            assert_eq!(
                metadata(&names.temporary).unwrap().map(|m| m.len()),
                temp_len,
                "{step}"
            );
            let stamp = names
                .open_if_present(&names.committed)
                .unwrap()
                .map(|(_, stamp)| stamp);
            assert_eq!(
                stamp.as_ref().map(|stamp| stamp.links),
                committed_links,
                "{step}"
            );
            (names, stamp)
        };
        let expected = {
            let lock = rig.lock();
            let ev = Evidence::new(&lock, RUN).unwrap();
            let expected = ev
                .stage_send_checkpoint(&exchange(&rig.binding(RUN, false), 8), empty())
                .unwrap();
            let (_, stamp) = names.single_committed().unwrap();
            if let Some(before) = stamp_before {
                assert_eq!(
                    stamp.id, before.id,
                    "never replace a published inode: {step}"
                );
            }
            assert_seal_bytes(&expected, &fs::read(&names.committed).unwrap(), 8);
            ev.reopen_send_checkpoint(&expected).unwrap();
            expected
        };
        // The serialized seal is only the test oracle; retry does not supply it to staging.
        let disk_before = fs::read(&names.committed).unwrap();
        let stamp_before = names.single_committed().unwrap().1;
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        assert_eq!(
            ev.stage_send_checkpoint(&exchange(&rig.binding(RUN, false), 8), empty())
                .unwrap(),
            expected
        );
        assert_eq!(names.single_committed().unwrap().1.id, stamp_before.id);
        assert_eq!(fs::read(&names.committed).unwrap(), disk_before);
    }
}

#[cfg(unix)]
#[test]
fn refuses_irregular_and_aliased_retry_states_without_mutation() {
    use std::os::unix::fs::symlink;

    for case in [
        "different files",
        "foreign temp link",
        "foreign committed link",
        "third link",
        "temporary symlink",
        "committed symlink",
        "directory",
    ] {
        let rig = Rig::new();
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        let names = names(&ev, 3);
        let input = rig.binding(RUN, false);
        let input = exchange(&input, 3);
        let initial = ev.stage_send_checkpoint(&input, empty()).unwrap();
        let initial_bytes = fs::read(&names.committed).unwrap();
        let foreign = ev.root().join("foreign");
        match case {
            "different files" => fs::write(&names.temporary, &initial_bytes).unwrap(),
            "foreign temp link" => {
                fs::rename(&names.committed, &names.temporary).unwrap();
                fs::hard_link(&names.temporary, &foreign).unwrap();
            }
            "foreign committed link" => fs::hard_link(&names.committed, &foreign).unwrap(),
            "third link" => {
                fs::hard_link(&names.committed, &names.temporary).unwrap();
                fs::hard_link(&names.committed, &foreign).unwrap();
            }
            "temporary symlink" => symlink(&names.committed, &names.temporary).unwrap(),
            "committed symlink" => {
                fs::rename(&names.committed, &foreign).unwrap();
                symlink(&foreign, &names.committed).unwrap();
            }
            "directory" => fs::create_dir(&names.temporary).unwrap(),
            _ => unreachable!(),
        }
        let paths = [&names.committed, &names.temporary, &foreign];
        let fingerprint = || {
            paths.map(|path| {
                use std::os::unix::fs::MetadataExt;
                fs::symlink_metadata(path).ok().map(|meta| {
                    (
                        meta.ino(),
                        meta.nlink(),
                        meta.file_type(),
                        fs::read_link(path).ok(),
                        fs::read(path).ok(),
                    )
                })
            })
        };
        let before = fingerprint();
        assert!(ev.stage_send_checkpoint(&input, empty()).is_err(), "{case}");
        assert_eq!(fingerprint(), before, "{case}");
        assert!(ev.reopen_send_checkpoint(&initial).is_err(), "{case}");
    }
}

#[test]
fn strict_reopen_checks_structure_id_size_hash_and_header_independently() {
    for case in [
        "missing",
        "truncated",
        "oversize",
        "hash",
        "format",
        "id",
        "header",
        "wrong file",
        "seal version",
        "seal length",
    ] {
        let rig = Rig::new();
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        let binding = rig.binding(RUN, false);
        let mut seal = ev
            .stage_send_checkpoint(&exchange(&binding, 1), empty())
            .unwrap();
        let names = names(&ev, 1);
        let mut bytes = fs::read(&names.committed).unwrap();
        match case {
            "missing" => fs::remove_file(&names.committed).unwrap(),
            "truncated" => fs::write(&names.committed, &bytes[..63]).unwrap(),
            "oversize" => {
                fs::OpenOptions::new()
                    .write(true)
                    .open(&names.committed)
                    .unwrap()
                    .set_len(MAX_FILE_LEN + 1)
                    .unwrap();
                seal.length = MAX_FILE_LEN + 1;
            }
            "wrong file" => {
                ev.stage_send_checkpoint(&exchange(&binding, 2), empty())
                    .unwrap();
                let wrong = Names::new(ev.root(), NonZeroU128::new(2).unwrap()).unwrap();
                fs::copy(&wrong.committed, &names.committed).unwrap();
            }
            "seal version" => seal.version = 2,
            "seal length" => seal.length = 63,
            _ => {
                match case {
                    "hash" => seal.sha256[0] ^= 1,
                    "format" => bytes[32] ^= 1,
                    "id" => bytes[55] = 2,
                    "header" => bytes[0] ^= 1,
                    _ => unreachable!(),
                }
                if case != "hash" {
                    seal.sha256 = Sha256::digest(&bytes).into();
                    fs::write(&names.committed, bytes).unwrap();
                }
            }
        }
        assert!(ev.reopen_send_checkpoint(&seal).is_err(), "{case}");
    }
}

#[test]
fn checks_entire_file_limit_before_publication() {
    assert_eq!(file_length(MAX_FILE_LEN - 32), Ok(MAX_FILE_LEN));
    assert_eq!(file_length(MAX_FILE_LEN - 31), Err(DAMAGED));
    assert_eq!(file_length(u64::MAX), Err(DAMAGED));
}

#[test]
fn refuses_foreign_binding_and_foreign_or_reused_predecessor() {
    let rig = Rig::new();
    let other = Rig::new();
    let lock = rig.lock();
    let other_lock = other.lock();
    let ev = Evidence::new(&lock, RUN).unwrap();
    let other_ev = Evidence::new(&other_lock, RUN).unwrap();
    let binding = rig.binding(RUN, false);
    for wrong in [other.binding(RUN, false), rig.binding(NEXT_RUN, false)] {
        assert_eq!(
            ev.stage_send_checkpoint(&exchange(&wrong, 1), empty()),
            Err(DAMAGED)
        );
    }
    let other_seal = other_ev
        .stage_send_checkpoint(&exchange(&other.binding(RUN, false), 2), empty())
        .unwrap();
    let foreign = other_ev.reopen_send_checkpoint(&other_seal).unwrap();
    let mut input = exchange(&binding, 1);
    input.predecessor = SendCheckpointPredecessor::Previous(&foreign);
    assert_eq!(ev.stage_send_checkpoint(&input, empty()), Err(DAMAGED));
    let first = ev
        .stage_send_checkpoint(&exchange(&binding, 1), empty())
        .unwrap();
    let prior = ev.reopen_send_checkpoint(&first).unwrap();
    input.predecessor = SendCheckpointPredecessor::Previous(&prior);
    assert_eq!(ev.stage_send_checkpoint(&input, empty()), Err(DAMAGED));
    ev.reopen_send_checkpoint(&first).unwrap();
}

#[cfg(unix)]
#[test]
fn refuses_unserializable_binding_path_without_creating_evidence() {
    use std::os::unix::ffi::OsStringExt;

    let rig = Rig::new();
    let lock = rig.lock();
    let ev = Evidence::new(&lock, RUN).unwrap();
    let mut binding = rig.binding(RUN, false);
    binding.undo.push(std::ffi::OsString::from_vec(vec![0xff]));
    let names = names(&ev, 1);
    assert_eq!(
        ev.stage_send_checkpoint(&exchange(&binding, 1), empty()),
        Err(DAMAGED)
    );
    assert!(!names.committed.exists());
    assert!(!names.temporary.exists());
}

#[tokio::test]
async fn validates_outgoing_inventory_including_verified_empty_batches() {
    let rig = Rig::new();
    let lock = rig.lock();
    let ev = Evidence::new(&lock, RUN).unwrap();
    let binding = rig.binding(RUN, true);
    let class = rig.root.join("original");
    let key = DeploymentKey::unloaded(None);
    let present = write_chat(&class, &key, &chat(OLD_CHAT), &[(FIRST_SEND, SENDER)]).await;
    let empty_addr = write_chat(&class, &key, &chat(NEXT_CHAT), &[]).await;
    let headless = SessionAddr("ef".repeat(8));
    let headless_dir = class.join("heads").join(&headless.0);
    fs::create_dir(&headless_dir).unwrap();
    let mut expected = [present, empty_addr.clone()];
    expected.sort();
    for (i, case) in [
        "headless",
        "missing empty batch",
        "surplus",
        "unsorted",
        "duplicate",
        "noncanonical",
        "valid",
    ]
    .into_iter()
    .enumerate()
    {
        let (mut published, headless, mut batches) = collect(&class, &key).await;
        assert_eq!(published, expected);
        assert!(batches[&empty_addr].entries().is_empty());
        let id = (i + 1) as u128;
        let names = names(&ev, id);
        match case {
            "headless" => assert_eq!(headless.len(), 1),
            "missing empty batch" => {
                batches.remove(&empty_addr).unwrap();
            }
            "surplus" => {
                published.pop();
            }
            "unsorted" => published.reverse(),
            "duplicate" => published.insert(0, published[0].clone()),
            "noncanonical" => {
                let bad = SessionAddr("not a canonical address".into());
                let batch = batches.remove(&published[1]).unwrap();
                published[1] = bad.clone();
                batches.insert(bad, batch);
            }
            "valid" => (),
            _ => unreachable!(),
        }
        let hash = tree_hash(&class);
        let request = SendCheckpointExchange {
            outgoing_digest: Some(&hash),
            ..exchange(&binding, id)
        };
        let result = ev.stage_send_checkpoint(
            &request,
            OutgoingSendInventory {
                published: &published,
                headless: &headless,
                marked: &[],
                batches,
            },
        );
        if case == "valid" {
            let reopened = ev.reopen_send_checkpoint(&result.unwrap()).unwrap();
            assert!(hit(
                &reopened.snapshot,
                &chat(OLD_CHAT),
                None,
                FIRST_SEND,
                SENDER
            ));
        } else {
            assert_eq!(result, Err(DAMAGED), "{case}");
            assert!(
                !names.committed.exists() && !names.temporary.exists(),
                "{case}"
            );
        }
        if case == "headless" {
            fs::remove_dir(&headless_dir).unwrap();
        } else {
            assert!(headless.is_empty());
        }
    }
}

#[test]
fn checks_direction_digest_presence_and_canonical_digest_strings() {
    let rig = Rig::new();
    let lock = rig.lock();
    let ev = Evidence::new(&lock, RUN).unwrap();
    let mut id = 0;
    for (direction, original_present, expected) in [
        (SendCheckpointDirection::Place, true, (true, true)),
        (SendCheckpointDirection::Place, false, (false, true)),
        (SendCheckpointDirection::Undo, true, (true, true)),
        (SendCheckpointDirection::Undo, false, (true, false)),
    ] {
        let binding = rig.binding(RUN, original_present);
        for actual in [(true, true), (true, false), (false, true), (false, false)] {
            id += 1;
            let request = SendCheckpointExchange {
                direction,
                outgoing_digest: actual.0.then_some(D),
                candidate_digest: actual.1.then_some(C),
                ..exchange(&binding, id)
            };
            assert_eq!(
                ev.stage_send_checkpoint(&request, empty()).is_ok(),
                expected == actual
            );
        }
    }
    let binding = rig.binding(RUN, true);
    for invalid in [
        "no-digest".to_owned(),
        D.to_uppercase(),
        "z".repeat(64),
        "d".repeat(65),
    ] {
        for request in [
            SendCheckpointExchange {
                outgoing_digest: Some(&invalid),
                ..exchange(&binding, 30)
            },
            SendCheckpointExchange {
                candidate_digest: Some(&invalid),
                ..exchange(&binding, 30)
            },
        ] {
            assert_eq!(ev.stage_send_checkpoint(&request, empty()), Err(DAMAGED));
        }
    }
}

#[tokio::test]
async fn pointer_publication_refuses_a_different_present_predecessor() {
    use super::super::send_pointer::NAME;

    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let absent = rig.binding(RUN, false);
    let old = evidence
        .stage_send_checkpoint(&exchange(&absent, 1), empty())
        .unwrap();
    evidence.publish_send_pointer(&old, 1).unwrap();
    let previous = evidence.reopen_send_checkpoint(&old).unwrap();
    let against_old = SendCheckpointExchange {
        predecessor: SendCheckpointPredecessor::Previous(&previous),
        ..exchange(&absent, 2)
    };
    let stale = evidence
        .stage_send_checkpoint(&against_old, empty())
        .unwrap();
    assert_eq!(evidence.check_send_pointer(&stale), Ok(false));

    let class = rig.root.join("original");
    let key = DeploymentKey::unloaded(None);
    write_chat(&class, &key, &chat(OLD_CHAT), &[(FIRST_SEND, SENDER)]).await;
    let (published, headless, batches) = collect(&class, &key).await;
    let binding = rig.binding(RUN, true);
    let current_exchange = SendCheckpointExchange {
        predecessor: SendCheckpointPredecessor::Previous(&previous),
        ..exchange(&binding, 3)
    };
    let current = evidence
        .stage_send_checkpoint(
            &current_exchange,
            OutgoingSendInventory {
                published: &published,
                headless: &headless,
                marked: &[],
                batches,
            },
        )
        .unwrap();
    assert!(current.length > old.length);
    evidence.publish_send_pointer(&current, 2).unwrap();

    let pointer = rig.root.join(NAME);
    let current_bytes = fs::read(&pointer).unwrap();
    assert_eq!(evidence.publish_send_pointer(&stale, 3), Err(DAMAGED));
    assert_eq!(fs::read(&pointer).unwrap(), current_bytes);

    // Reusing the earlier exchange ID in the pointer does not make the send inventories match.
    let mut conflicting = current;
    conflicting.exchange = old.exchange;
    conflicting.previous = None;
    let conflicting_bytes =
        serde_json::to_vec(&json!({"version": 1, "exchanged_at_ms": 2, "seal": conflicting}))
            .unwrap();
    fs::write(&pointer, &conflicting_bytes).unwrap();
    assert_eq!(evidence.publish_send_pointer(&stale, 3), Err(DAMAGED));
    assert_eq!(fs::read(&pointer).unwrap(), conflicting_bytes);
}

#[tokio::test]
async fn absent_outgoing_refuses_each_source_of_inventory() {
    let rig = Rig::new();
    let lock = rig.lock();
    let ev = Evidence::new(&lock, RUN).unwrap();
    let binding = rig.binding(RUN, false);
    let class = rig.root.join("original");
    let key = DeploymentKey::unloaded(None);
    write_chat(&class, &key, &chat(OLD_CHAT), &[]).await;
    let (published, _, batches) = collect(&class, &key).await;
    for inventory in [
        OutgoingSendInventory {
            published: &published,
            ..empty()
        },
        OutgoingSendInventory {
            headless: &published,
            ..empty()
        },
        OutgoingSendInventory { batches, ..empty() },
    ] {
        assert_eq!(
            ev.stage_send_checkpoint(&exchange(&binding, 1), inventory),
            Err(DAMAGED)
        );
    }
    let names = names(&ev, 1);
    assert!(!names.committed.exists() && !names.temporary.exists());
}

#[tokio::test]
async fn identical_payload_conflicts_refuse_before_touching_either_link() {
    for interrupted in [false, true] {
        let rig = Rig::new();
        let id = 8;
        let (previous_json, different_previous_json) = {
            let lock = rig.lock();
            let ev = Evidence::new(&lock, RUN).unwrap();
            let binding = rig.binding(RUN, true);
            let first = ev
                .stage_send_checkpoint(&exchange(&binding, 6), empty())
                .unwrap();
            let different_previous = ev
                .stage_send_checkpoint(&exchange(&binding, 7), empty())
                .unwrap();
            let previous = ev.reopen_send_checkpoint(&first).unwrap();
            let request = SendCheckpointExchange {
                predecessor: SendCheckpointPredecessor::Previous(&previous),
                ..exchange(&binding, id)
            };
            let _cut = interrupted.then(|| cut("send checkpoint linked"));
            let result = ev.stage_send_checkpoint(&request, empty());
            if interrupted {
                assert_eq!(result, Err(CheckError::NotFinished));
            } else {
                assert!(result.is_ok());
            }
            (
                serde_json::to_string(&first).unwrap(),
                serde_json::to_string(&different_previous).unwrap(),
            )
        };

        // Recreate request inputs from disk after the lost reply, with no remembered staged seal.
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        let other_ev = Evidence::new(&lock, NEXT_RUN).unwrap();
        let binding = rig.binding(RUN, true);
        let other_binding = TransactionBinding {
            run: NEXT_RUN.into(),
            ..binding.clone()
        };
        let names = names(&ev, id);
        let before = fs::read(&names.committed).unwrap();
        let stamp = return_owner::open(&names.committed, names.volume)
            .unwrap()
            .1;
        assert_eq!(stamp.links, if interrupted { 2 } else { 1 });
        assert_eq!(&before[32..40], b"BRCPT001");
        assert_eq!(&before[56..64], &[0; 8]);
        let previous = ev
            .reopen_send_checkpoint(&serde_json::from_str(&previous_json).unwrap())
            .unwrap();
        let different_previous = ev
            .reopen_send_checkpoint(&serde_json::from_str(&different_previous_json).unwrap())
            .unwrap();
        let request = || SendCheckpointExchange {
            predecessor: SendCheckpointPredecessor::Previous(&previous),
            ..exchange(&binding, id)
        };
        for (case, evidence, attempt) in [
            (
                "run",
                &other_ev,
                SendCheckpointExchange {
                    binding: &other_binding,
                    ..request()
                },
            ),
            (
                "direction",
                &ev,
                SendCheckpointExchange {
                    direction: SendCheckpointDirection::Undo,
                    ..request()
                },
            ),
            (
                "outgoing digest",
                &ev,
                SendCheckpointExchange {
                    outgoing_digest: Some(A),
                    ..request()
                },
            ),
            (
                "candidate digest",
                &ev,
                SendCheckpointExchange {
                    candidate_digest: Some(B),
                    ..request()
                },
            ),
            (
                "previous seal",
                &ev,
                SendCheckpointExchange {
                    predecessor: SendCheckpointPredecessor::Previous(&different_previous),
                    ..request()
                },
            ),
        ] {
            assert_eq!(
                evidence.stage_send_checkpoint(&attempt, empty()),
                Err(DAMAGED),
                "{case}"
            );
            assert_unchanged(&names, &stamp, &before, interrupted);
        }

        let class = rig.root.join("original");
        let key = DeploymentKey::unloaded(None);
        write_chat(&class, &key, &chat(OLD_CHAT), &[]).await;
        let (published, headless, batches) = collect(&class, &key).await;
        assert!(batches.values().all(|batch| batch.entries().is_empty()));
        // An empty batch changes only the bound address list, not the snapshot payload.
        assert_eq!(
            ev.stage_send_checkpoint(
                &request(),
                OutgoingSendInventory {
                    published: &published,
                    headless: &headless,
                    marked: &[],
                    batches
                }
            ),
            Err(DAMAGED)
        );
        assert_unchanged(&names, &stamp, &before, interrupted);

        let committed = ev.stage_send_checkpoint(&request(), empty()).unwrap();
        ev.recheck_send_checkpoint_binding(&committed, &request(), &[])
            .unwrap();
        assert_eq!(
            ev.recheck_send_checkpoint_binding(&committed, &request(), &published),
            Err(DAMAGED)
        );
        for changed in [
            SendCheckpointExchange {
                direction: SendCheckpointDirection::Undo,
                ..request()
            },
            SendCheckpointExchange {
                outgoing_digest: Some(A),
                ..request()
            },
            SendCheckpointExchange {
                candidate_digest: Some(B),
                ..request()
            },
            SendCheckpointExchange {
                predecessor: SendCheckpointPredecessor::Previous(&different_previous),
                ..request()
            },
        ] {
            assert_eq!(
                ev.recheck_send_checkpoint_binding(&committed, &changed, &[]),
                Err(DAMAGED)
            );
        }
        assert_eq!(fs::read(&names.committed).unwrap(), before);
        assert_eq!(names.single_committed().unwrap().1.id, stamp.id);
    }
}

fn assert_unchanged(names: &Names, stamp: &Stamp, bytes: &[u8], interrupted: bool) {
    let final_stamp = return_owner::open(&names.committed, names.volume)
        .unwrap()
        .1;
    assert!(final_stamp == *stamp);
    assert_eq!(fs::read(&names.committed).unwrap(), bytes);
    if interrupted {
        let temp_stamp = return_owner::open(&names.temporary, names.volume)
            .unwrap()
            .1;
        assert!(temp_stamp == *stamp);
        assert_eq!(fs::read(&names.temporary).unwrap(), bytes);
    } else {
        assert!(metadata(&names.temporary).unwrap().is_none());
    }
}

#[test]
fn refuses_different_payload_with_same_header_in_both_published_states() {
    for interrupted in [false, true] {
        let rig = Rig::new();
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        let binding = rig.binding(RUN, false);
        let input = exchange(&binding, 1);
        ev.stage_send_checkpoint(&input, empty()).unwrap();
        let names = names(&ev, 1);
        let mut bytes = fs::read(&names.committed).unwrap();
        bytes[55] = 2; // The same binding and length, but an invalid exchange identity.
        fs::write(&names.committed, &bytes).unwrap();
        if interrupted {
            fs::hard_link(&names.committed, &names.temporary).unwrap();
        }
        let stamp = return_owner::open(&names.committed, names.volume)
            .unwrap()
            .1;
        assert_eq!(ev.stage_send_checkpoint(&input, empty()), Err(DAMAGED));
        assert_unchanged(&names, &stamp, &bytes, interrupted);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn real_plain_and_encrypted_outgoing_receipts_survive_a_retired_run() {
    use crate::store_replacement::Refusal;

    const WORKER: &str = "fixture-private-worker-3e1";
    const FONSO: &str = "fixture-private-fonso-8cc";
    const OTHER_SENDER: &str = "fixture-private-other-sender-722";
    const NEXT_SEND: &str = "fixture-private-next-send-9bd";
    const WORKER_SEND: &str = "fixture-private-worker-send-7ea";
    for key in [
        DeploymentKey::unloaded(None),
        DeploymentKey::new(1, &[7; 32]),
    ] {
        let rig = Rig::new();
        let old_class = rig.root.join("original");
        let next_class = rig.root.join("candidate");
        let agent = OpeningAgentId::new(FONSO).unwrap();
        let old = chat(OLD_CHAT);
        let next = chat(NEXT_CHAT);
        let worker = chat(WORKER);
        let lock = rig.lock();
        let ev = Evidence::new(&lock, RUN).unwrap();
        write_named_chat(
            &old_class,
            &key,
            &old,
            &agent,
            &[(FIRST_SEND, SENDER), (FIRST_SEND, OTHER_SENDER)],
        )
        .await;
        write_chat(&old_class, &key, &worker, &[(WORKER_SEND, SENDER)]).await;
        write_named_chat(&next_class, &key, &next, &agent, &[(NEXT_SEND, SENDER)]).await;
        let binding = rig.binding(RUN, true);
        fs::create_dir(&binding.undo).unwrap();
        fs::write(binding.undo.join("service-data"), RUN).unwrap();
        let original_digest = tree_hash(&old_class);
        let candidate_digest = tree_hash(&next_class);
        let first = SendCheckpointExchange {
            outgoing_digest: Some(&original_digest),
            candidate_digest: Some(&candidate_digest),
            ..exchange(&binding, 1)
        };
        let mut private = vec![
            OLD_CHAT,
            NEXT_CHAT,
            WORKER,
            FONSO,
            SENDER,
            OTHER_SENDER,
            FIRST_SEND,
            NEXT_SEND,
            WORKER_SEND,
            PROJECT,
            RUN,
            NEXT_RUN,
            IO_MESSAGE,
            A,
            B,
            binding.undo.to_str().unwrap(),
            binding.resolved_destination.to_str().unwrap(),
            &binding.addresses[0].0,
        ];
        let (published, headless, _) = collect(&old_class, &key).await;
        private.extend(published.iter().map(|addr| addr.0.as_str()));
        assert_ne!(
            published, binding.addresses,
            "incoming and outgoing addresses must differ"
        );
        assert!(headless.is_empty());

        let (retained, logs) = broca_test_support::capture_logs(async {
            let names = names(&ev, 1);
            let cut = cut("send checkpoint file synced");
            let (published, headless, batches) = collect(&old_class, &key).await;
            let failure = ev
                .stage_send_checkpoint(
                    &first,
                    OutgoingSendInventory {
                        published: &published,
                        headless: &headless,
                        marked: &[],
                        batches,
                    },
                )
                .unwrap_err();
            assert_eq!(failure, CheckError::NotFinished);
            // CheckError has no I/O source; user-facing refusals render only a fixed code.
            assert_private(Refusal::from(failure).code().as_bytes(), &private);
            assert_private(format!("{failure:?}").as_bytes(), &private);
            let bytes = fs::read(&names.temporary).unwrap();
            assert_eq!(&bytes[32..40], b"BRCPT001");
            assert_private(&bytes, &private);
            assert!(!names.committed.exists());
            assert_owner_only(&names.temporary);
            drop(cut);

            let (published, headless, batches) = collect(&old_class, &key).await;
            let seal = ev
                .stage_send_checkpoint(
                    &first,
                    OutgoingSendInventory {
                        published: &published,
                        headless: &headless,
                        marked: &[],
                        batches,
                    },
                )
                .unwrap();
            assert_eq!(fs::read(&names.committed).unwrap(), bytes);
            assert_owner_only(&names.committed);
            let retained = serde_json::to_string(&seal).unwrap();
            assert_private(retained.as_bytes(), &private);
            assert_eq!(tree_hash(&old_class), original_digest);
            assert_eq!(tree_hash(&next_class), candidate_digest);
            retained
        })
        .await;
        for event in logs {
            assert_private(event.target.as_bytes(), &private);
            for value in event.fields.values() {
                assert_private(value.as_bytes(), &private);
            }
        }
        drop(lock);
        broca_test_support::remove_rig_dir(&binding.undo);
        assert!(!binding.undo.exists());

        let lock = rig.lock();
        let ev = Evidence::new(&lock, NEXT_RUN).unwrap();
        let first_seal = serde_json::from_str(&retained).unwrap();
        let previous = ev.reopen_send_checkpoint(&first_seal).unwrap();
        let binding = rig.binding(NEXT_RUN, true);
        let second = SendCheckpointExchange {
            direction: SendCheckpointDirection::Undo,
            predecessor: SendCheckpointPredecessor::Previous(&previous),
            outgoing_digest: Some(&candidate_digest),
            candidate_digest: Some(&original_digest),
            ..exchange(&binding, 2)
        };
        let (published, headless, batches) = collect(&next_class, &key).await;
        let seal = ev
            .stage_send_checkpoint(
                &second,
                OutgoingSendInventory {
                    published: &published,
                    headless: &headless,
                    marked: &[],
                    batches,
                },
            )
            .unwrap();
        ev.recheck_send_checkpoint_binding(&seal, &second, &published)
            .unwrap();
        let reopened = ev.reopen_send_checkpoint(&seal).unwrap();
        assert_eq!(reopened.snapshot.exchange_id().get(), 2);
        for module in [SENDER, OTHER_SENDER] {
            assert!(hit(&reopened.snapshot, &old, None, FIRST_SEND, module));
            assert!(hit(
                &reopened.snapshot,
                &next,
                Some(&agent),
                FIRST_SEND,
                module
            ));
        }
        assert!(hit(&reopened.snapshot, &next, None, NEXT_SEND, SENDER));
        assert!(hit(&reopened.snapshot, &worker, None, WORKER_SEND, SENDER));
        assert!(!hit(&reopened.snapshot, &next, None, FIRST_SEND, SENDER));
        assert!(!hit(&reopened.snapshot, &worker, None, FIRST_SEND, SENDER));
        assert!(!hit(
            &reopened.snapshot,
            &next,
            Some(&agent),
            "fresh",
            SENDER
        ));
        assert_eq!(tree_hash(&old_class), original_digest);
        assert_eq!(tree_hash(&next_class), candidate_digest);
        ev.reopen_send_checkpoint(&first_seal).unwrap();
    }
}

#[cfg(feature = "test-clock")]
fn assert_private(bytes: &[u8], private: &[&str]) {
    for secret in private {
        assert!(!bytes
            .windows(secret.len())
            .any(|window| window == secret.as_bytes()));
    }
}

#[cfg(all(unix, feature = "test-clock"))]
fn assert_owner_only(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o077, 0);
}

#[cfg(all(not(unix), feature = "test-clock"))]
fn assert_owner_only(_path: &Path) {}
