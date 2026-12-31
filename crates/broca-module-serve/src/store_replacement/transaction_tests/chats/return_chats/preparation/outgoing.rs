use std::collections::BTreeSet;
use std::ffi::OsString;
use std::rc::Rc;

use broca_session_store::head::Residence;

use super::super::super::outgoing_fixture::UNSUPPORTED_RESIDENCES;
use super::super::{sender, Chat};
use super::{
    acquire, assert_refused, edit_head, fs, identity, observe, prepare_return, read_staged_return,
    ready, settled, snapshot, stage, Boundary, Cell, CheckError, CheckResult, Cipher, EditedStore,
    PreparedReturn, StateRootLock, AT, DAMAGED, STOPPED,
};
use crate::store_replacement::evidence::TreeKind;
use crate::store_replacement::transaction_tests::READ_OUTGOING_LEDGER;
use crate::store_replacement::tree::copy_tree;

mod history;

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn staged_undo_finds_a_fonsos_send_after_its_session_changes() {
    use super::{LocalBackend, Session, CIPHERS};
    use crate::store_replacement::evidence::SendCheckpointPredecessor;
    use broca_module::session_cmd::SendKey;
    use broca_module::store_status::outgoing::SenderList;
    use broca_session_store::{backend::SessionAddr, OpeningAgentId};

    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        let bind = broca_protocol::BindIdentity::new("/fixture/old-project", "broca", "named-chat");
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let triple = broca_module::store_open::triple(&bind);
        let name = OpeningAgentId::new("fixture-agent").unwrap();
        let mut writer = Session::create_with_opening_agent_id(
            LocalBackend::for_state_root(rig.live(), &rig.state),
            addr.clone(),
            triple.clone(),
            &store.key,
            false,
            Some(name.clone()),
        )
        .await
        .unwrap();
        writer
            .append(&super::super::delivered("sent-after-restore"), true)
            .await
            .unwrap();
        writer.close().await.unwrap();
        let before = snapshot(&rig.live());
        stage(&store).await;
        super::retire_service(rig, false);
        let lock = acquire(&rig.state).unwrap();
        let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&store))), |_| Ok(()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prepared.outgoing_batches().len(), 4);
        assert_eq!(prepared.outgoing_batches()[&addr].entries().len(), 2);
        prepared.recheck().unwrap();
        // The test supplies the exchange ID and keeps the seal in place of a committed
        // journal. No chat changes places. All receipt lookups read the reopened file.
        let run = prepared.receipt().binding.run.clone();
        let staged = prepared
            .stage_checkpoint(
                std::num::NonZeroU128::MIN,
                SendCheckpointPredecessor::FirstExchange,
            )
            .unwrap();
        let seal = staged.seal().clone();
        drop(staged);
        drop(lock);
        let lock = acquire(&rig.state).unwrap();
        let evidence = crate::store_replacement::evidence::Evidence::new(&lock, &run).unwrap();
        let checkpoint = evidence.reopen_send_checkpoint(&seal).unwrap();
        let receipts = checkpoint.snapshot();
        assert_eq!(receipts.exchange_id(), std::num::NonZeroU128::MIN);
        let owner = sender("fixture-sender");
        let other = sender("other-sender");
        let changed = broca_module::store_open::triple(&broca_protocol::BindIdentity::new(
            "/fixture/new-project",
            "broca",
            "replacement-chat",
        ));
        let hit = |chat, stored, incoming, principal, id: &str| {
            receipts
                .select_names(chat, stored, incoming)
                .matches_send(
                    &SendKey::SendId(id.into()),
                    Some(principal),
                    SenderList::Accepted(&[]),
                )
                .unwrap()
        };
        // Only a change of session requires the agent ID from the opening record or the caller.
        assert!(hit(&triple, None, None, &owner, "sent-after-restore"));
        assert!(hit(
            &changed,
            Some(&name),
            None,
            &owner,
            "sent-after-restore"
        ));
        assert!(hit(
            &changed,
            None,
            Some(&name),
            &owner,
            "sent-after-restore"
        ));
        assert!(!hit(&changed, None, None, &owner, "sent-after-restore"));
        assert!(!hit(
            &changed,
            None,
            Some(&name),
            &other,
            "sent-after-restore"
        ));
        assert!(!hit(&changed, None, Some(&name), &owner, "fresh"));
        assert!(hit(&store.local.triple, None, None, &owner, "sealed"));
        assert!(!hit(&store.later.triple, None, None, &owner, "sealed"));
        assert_eq!(snapshot(&rig.live()), before);
    }
}

pub(super) fn assert_batches(store: &EditedStore, prepared: &PreparedReturn<'_>) {
    let batches = prepared.outgoing_batches();
    let mut expected = [&store.local.addr, &store.later.addr, &store.incoming.addr];
    expected.sort();
    assert_eq!(batches.keys().collect::<Vec<_>>(), expected);
    assert!(prepared.headless_outgoing().is_empty());
    assert!(batches[&store.incoming.addr].entries().is_empty());

    let local = &batches[&store.local.addr];
    let principal = sender("fixture-sender");
    let other = sender("other-sender");
    assert_eq!(local.entries().len(), 3);
    for id in ["before", "sealed", "open"] {
        assert!(local.contains(&principal, id).unwrap());
        assert!(!local.contains(&other, id).unwrap());
    }
    assert!(!local.contains(&principal, "fresh").unwrap());
    let later = &batches[&store.later.addr];
    assert_eq!(later.entries().len(), 1);
    assert!(later.contains(&principal, "new").unwrap());
}

fn private_children(store: &EditedStore) -> BTreeSet<OsString> {
    fs::read_dir(store.rig.private())
        .unwrap()
        .map(|child| child.unwrap().file_name())
        .collect()
}

fn last_chat(store: &EditedStore) -> &Chat {
    [&store.local, &store.later, &store.incoming]
        .into_iter()
        .max_by(|a, b| a.addr.cmp(&b.addr))
        .unwrap()
}

#[derive(Default)]
struct Counts {
    keys: Cell<u64>,
    reads: Cell<u64>,
    reports: Cell<u64>,
}

async fn tracked_prepare<'lock>(
    lock: &'lock StateRootLock,
    store: &EditedStore,
    expected_reads: u64,
    expect_report: bool,
    mut report: impl FnMut() -> CheckResult<()>,
) -> CheckResult<Option<PreparedReturn<'lock>>> {
    let counts = Rc::new(Counts::default());
    let observed = counts.clone();
    let _observer = observe(move |point, _| {
        if point == Boundary::Step(READ_OUTGOING_LEDGER) {
            assert_eq!(observed.keys.get(), 1);
            assert_eq!(observed.reports.get(), 0, "a work report ran during reads");
            observed.reads.set(observed.reads.get() + 1);
        }
        Ok(())
    });
    let result = prepare_return(
        lock,
        AT,
        |required| {
            let expected =
                if store.incoming.head(&store.rig.live(), &store.key).cipher() == Cipher::None {
                    Default::default()
                } else {
                    [vec![9]].into()
                };
            assert_eq!(required, expected);
            counts.keys.set(counts.keys.get() + 1);
            ready(Ok(settled(store)))
        },
        |units| {
            assert!(expect_report, "work reported for an incomplete ledger read");
            assert_eq!(counts.reads.get(), expected_reads);
            assert_eq!(units, expected_reads);
            counts.reports.set(counts.reports.get() + 1);
            report()
        },
    )
    .await;
    assert_eq!(counts.keys.get(), 1);
    assert_eq!(counts.reads.get(), expected_reads);
    assert_eq!(counts.reports.get(), u64::from(expect_report));
    result
}

async fn assert_outgoing_damage(store: &EditedStore) {
    stage(store).await;
    assert_staged_outgoing_damage(store).await;
}

async fn assert_staged_outgoing_damage(store: &EditedStore) {
    let lock = acquire(&store.rig.state).unwrap();
    assert!(read_staged_return(&lock).unwrap().is_some());
    let before = snapshot(&store.rig.state);
    let children = private_children(store);
    // The broken chat is last; the two earlier chats must have completed their reads.
    assert_refused(
        tracked_prepare(&lock, store, 2, false, || Ok(())).await,
        DAMAGED,
    );
    assert_eq!(private_children(store), children);
    assert_eq!(snapshot(&store.rig.state), before);
}

#[tokio::test]
async fn prepare_return_reads_moving_outgoing_chats() {
    let store = EditedStore::new(Cipher::None, false).await;
    edit_head(&store, &store.local.addr, |head, _| {
        head.residence = Residence::Moving("fixture-cut".into());
    });
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.state);
    let children = private_children(&store);
    let prepared = tracked_prepare(&lock, &store, 3, true, || Ok(()))
        .await
        .unwrap()
        .unwrap();
    assert_batches(&store, &prepared);
    prepared.recheck().unwrap();
    drop(prepared);
    assert_eq!(private_children(&store), children);
    assert_eq!(snapshot(&store.rig.state), before);
}

#[tokio::test]
async fn prepare_return_refuses_outgoing_chats_that_do_not_serve_views() {
    for residence in UNSUPPORTED_RESIDENCES {
        let store = EditedStore::new(Cipher::None, false).await;
        stage(&store).await;
        edit_head(&store, &last_chat(&store).addr, |head, _| {
            head.residence = residence(head);
        });
        super::restamp_legacy_return(&store);
        assert_staged_outgoing_damage(&store).await;
    }
}

#[tokio::test]
async fn prepare_return_rechecks_after_the_only_outgoing_report() {
    for with_original in [false, true] {
        let store = EditedStore::new(Cipher::None, with_original).await;
        stage(&store).await;
        let lock = acquire(&store.rig.state).unwrap();
        let before = snapshot(&store.rig.state);
        let children = private_children(&store);
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let path = staged.original().unwrap_or_else(|| staged.live()).0;
        let id = identity(path).unwrap();
        let saved = store.rig.base.join("source-before-report");
        let result = tracked_prepare(&lock, &store, 3, true, || {
            #[cfg(target_os = "linux")]
            for entry in fs::read_dir("/proc/self/fd").unwrap() {
                if let Ok(open) = fs::read_link(entry.unwrap().path()) {
                    assert!(
                        !open.starts_with(store.rig.live()),
                        "open class file: {open:?}"
                    );
                }
            }
            fs::rename(path, &saved).unwrap();
            copy_tree(&saved, path, TreeKind::Class, &mut |_| Ok(())).unwrap();
            assert_ne!(identity(path).unwrap(), id);
            assert!(read_staged_return(&lock).unwrap().is_some());
            Ok(())
        })
        .await;
        assert_refused(result, DAMAGED);
        assert_eq!(private_children(&store), children);
        assert_eq!(snapshot(&store.rig.state), before);
    }
}

#[tokio::test]
async fn prepare_return_failed_outgoing_report_leaves_no_attempt() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.state);
    let children = private_children(&store);
    let failed = tracked_prepare(&lock, &store, 3, true, || {
        Err(CheckError::Refused("fixture-work-failure"))
    })
    .await;
    assert_refused(failed, STOPPED);
    assert_eq!(private_children(&store), children);
    assert_eq!(snapshot(&store.rig.state), before);

    let prepared = tracked_prepare(&lock, &store, 3, true, || Ok(()))
        .await
        .unwrap()
        .unwrap();
    assert_batches(&store, &prepared);
    prepared.recheck().unwrap();
    drop(prepared);
    assert_eq!(private_children(&store), children);
    assert_eq!(snapshot(&store.rig.state), before);
}

#[tokio::test]
async fn prepare_return_result_rechecks_the_staged_source_without_callbacks() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    let prepared = tracked_prepare(&lock, &store, 3, true, || Ok(()))
        .await
        .unwrap()
        .unwrap();
    prepared.recheck().unwrap();
    fs::write(
        store.rig.live().join("changed-after-preparation"),
        b"new file",
    )
    .unwrap();
    let changed = snapshot(&store.rig.state);
    assert_eq!(prepared.recheck(), Err(DAMAGED));
    assert_eq!(snapshot(&store.rig.state), changed);
}
