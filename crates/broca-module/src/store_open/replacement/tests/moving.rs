use super::super::moving::MoveTrialEvidence;
use super::*;
use crate::store_open::triple;
use broca_session_store::session::{moves, SessionView};
use std::cell::RefCell;

mod interruptions;
mod publication;
mod refusals;
mod settled;

const AT: u64 = 7;
const CUT: &str = "fixture-computer-cut";

type AfterLocalCheck = Box<dyn FnOnce(Outcome)>;

thread_local! {
    static OBSERVE_LOCAL_CHECK: RefCell<Option<AfterLocalCheck>> = const { RefCell::new(None) };
}

pub(in crate::store_open::replacement) fn after_local_check(outcome: Outcome) {
    if let Some(after) = OBSERVE_LOCAL_CHECK.with(|probe| probe.borrow_mut().take()) {
        after(outcome);
    }
}

fn observe_local_check(probe: impl FnOnce(Outcome) + 'static) {
    assert!(OBSERVE_LOCAL_CHECK.with(|slot| slot.replace(Some(Box::new(probe))).is_none()));
}

fn backend(rig: &Rig) -> LocalBackend {
    LocalBackend::for_state_root(&rig.class, &rig.root)
}

fn current(rig: &Rig, addr: &SessionAddr, key: &DeploymentKey) -> (Head, Version) {
    let (bytes, version) = backend(rig).read_stored_head(addr).unwrap().unwrap();
    (head::open(&bytes, key).unwrap().0, version)
}

async fn freeze(rig: &Rig, addr: &SessionAddr, key: &DeploymentKey, cut: &str) {
    let (_, version) = current(rig, addr, key);
    moves::freeze(&backend(rig), addr, version, cut, key)
        .await
        .unwrap();
}

fn files(rig: &Rig, addr: &SessionAddr) -> BTreeMap<PathBuf, Entry> {
    snapshot(&rig.root)
        .into_iter()
        .filter(|(path, _)| {
            path.components()
                .any(|part| part.as_os_str() == addr.0.as_str())
        })
        .collect()
}

async fn view(rig: &Rig, addr: &SessionAddr, key: &DeploymentKey) -> SessionView<LocalBackend> {
    let (head, _) = current(rig, addr, key);
    Session::view(backend(rig), addr.clone(), &head.triple, key)
        .await
        .unwrap()
}

async fn trial(
    rig: &Rig,
    addr: &SessionAddr,
    key: Arc<DeploymentKey>,
) -> Option<MoveTrialEvidence> {
    let (head, version) = current(rig, addr, &key);
    let parts = RootParts::new(&rig.class, &rig.root, Arc::clone(&key));
    super::super::moving::trial(&backend(rig), addr, &head, version, &key, &parts, AT).await
}

async fn keep_one_fence(rig: &Rig, fenced: &SessionAddr, key: DeploymentKey) {
    let eligible = rig.create(&bind(rig, "eligible-neighbor"), &key).await;
    freeze(rig, &eligible, &key, CUT).await;
    let original = current(rig, fenced, &key);
    let before = files(rig, fenced);
    let mut addresses = [eligible.clone(), fenced.clone()];
    addresses.sort();

    let key = Arc::new(key);
    let mut events = Vec::new();
    let prepared = prepare(&rig.root, &addresses, Arc::clone(&key), AT, |event| {
        events.push(event);
        Ok::<_, Infallible>(())
    })
    .await
    .unwrap();
    assert_eq!(prepared.chats[fenced].outcome, Outcome::Fenced);
    assert_eq!(prepared.chats[fenced].residence, original.0.residence);
    assert_eq!(current(rig, fenced, &key), original);
    assert_eq!(files(rig, fenced), before);
    assert!(matches!(
        prepared.chats[&eligible].outcome,
        Outcome::Kept { .. }
    ));
    assert_eq!(prepared.chats[&eligible].residence, Residence::Local(()));
    let mut expected = sealed::checked_events(&addresses);
    expected.push(Progress::Completed { addr: eligible });
    assert_eq!(events, expected);
}
