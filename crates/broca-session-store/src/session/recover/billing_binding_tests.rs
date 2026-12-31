#[path = "legacy_run_survives.rs"]
mod legacy_run_survives;

use super::{addr, block_on, damage, deployment, end, input, load, recover, start, triple};
use crate::backend::{BackendError, MemoryBackend, SessionBackend};
use crate::damage::{self, Debris, Lost, Verdict};
use crate::head::Residence;
use crate::keys::Cipher;
use crate::record::Record;
use crate::session::recover::Recovery;
use crate::session::tests::billing_binding::{assert_binding, binding, named_link};
use crate::session::{chain_base, log_bind, Session, SessionError};
use broca_records::floor::BILLING_BINDING_FEATURE;

cipher_tests!(
    billing_binding_loss_free_repair_keeps_latch,
    billing_binding_loss_aware_repair_keeps_latch,
    billing_binding_checkpoint_rebuild_keeps_latch,
    billing_binding_resumed_repair_keeps_latch,
    billing_binding_damage_below_durable_bound_refuses,
    billing_binding_repair_refuses_a_legacy_lock_without_its_run_start,
    billing_binding_repair_refuses_a_named_latch_without_its_first_binding,
    payer_validity_recovery_opens_a_new_generation,
);

async fn create(store: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::create(store, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap()
}

async fn locked(store: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    let mut session = create(store, cipher).await;
    session.append(&[named_link(false)], true).await.unwrap();
    session.append(&[named_link(true)], true).await.unwrap();
    session
}

fn assert_latched(backend: &MemoryBackend, cipher: Cipher) {
    let reopened = load(backend, cipher).unwrap();
    assert_binding(&reopened.operations.owner, &named_link(true));
    assert!(reopened.head().names(BILLING_BINDING_FEATURE));
}

fn billing_binding_loss_free_repair_keeps_latch(cipher: Cipher) {
    let store = MemoryBackend::default();
    let claim_tag = block_on(async {
        let mut session = locked(&store, cipher).await;
        let claim_at = session.open_log().1;
        // Put a claim-only frame between intact records of both streams. Don't sync the
        // claim itself, so its loss doesn't count as damage below the durable bound.
        let claim = session.encoder.claim().unwrap();
        let (log, _) = session.open_log();
        store
            .append_log(
                &addr(),
                &log,
                &claim.bytes,
                claim_at,
                session.version,
                false,
            )
            .await
            .unwrap();
        session.encoder.written(&claim);
        session
            .append(&[start("a"), input("a", "ask a"), end("a")], false)
            .await
            .unwrap();
        claim_at + claim.bytes.len() as u64 - 1
    });
    damage(&store, claim_tag, cipher);
    let debris = ledger_debris(&store, cipher);
    assert!(debris.loss_free());
    assert!(debris.torn_tail.is_none());
    let Recovery::Recovered(repaired) = recover(&store, 1_000, cipher).unwrap() else {
        panic!("expected a repair of the damaged claim");
    };
    assert!(!repaired.loss_aware);
    assert_latched(&store, cipher);
}

fn lose_unsynced_input(store: &MemoryBackend, cipher: Cipher) {
    let tag = block_on(async {
        let mut session = locked(store, cipher).await;
        session.append(&[start("a")], true).await.unwrap();
        session
            .append(&[input("a", "lost input")], false)
            .await
            .unwrap();
        session.open_log().1 - 1
    });
    damage(store, tag, cipher);
    assert!(matches!(
        load(store, cipher),
        Err(SessionError::NeedsRecovery)
    ));
}

fn billing_binding_loss_aware_repair_keeps_latch(cipher: Cipher) {
    let store = MemoryBackend::default();
    lose_unsynced_input(&store, cipher);
    let Recovery::Recovered(repaired) = recover(&store, 1_000, cipher).unwrap() else {
        panic!("expected a repair of the damaged input");
    };
    assert!(repaired.loss_aware);
    assert_eq!(repaired.interrupted_runs, ["a"]);
    assert_latched(&store, cipher);
}

fn payer_validity_recovery_opens_a_new_generation(cipher: Cipher) {
    let store = MemoryBackend::default();
    let (tag, token) = block_on(async {
        let mut session = create(&store, cipher).await;
        session.append(&[named_link(false)], false).await.unwrap();
        let claim_at = session.open_log().1;
        let claim = session.encoder.claim().unwrap();
        let (log, _) = session.open_log();
        store
            .append_log(
                &addr(),
                &log,
                &claim.bytes,
                claim_at,
                session.version,
                false,
            )
            .await
            .unwrap();
        session.encoder.written(&claim);
        // Intact ledger and transcript records after the damaged claim let recovery prove that
        // no records were lost.
        session
            .append(&[start("a"), input("a", "retained input"), end("a")], false)
            .await
            .unwrap();
        let token = session.issue_payer_validity_token().unwrap();
        assert!(token.is_valid());
        (claim_at + claim.bytes.len() as u64 - 1, token)
    });
    assert!(
        !token.is_valid(),
        "the previous writer is gone before recovery starts"
    );
    damage(&store, tag, cipher);
    let Recovery::Recovered(repaired) = recover(&store, 1_000, cipher).unwrap() else {
        panic!("expected a loss-free repair of the damaged claim");
    };
    assert!(!repaired.loss_aware);
    let mut reopened = load(&store, cipher).unwrap();
    assert_binding(&reopened.operations.owner, &named_link(false));
    assert!(reopened.issue_payer_validity_token().unwrap().is_valid());
    assert!(!token.is_valid());
}

fn billing_binding_checkpoint_rebuild_keeps_latch(cipher: Cipher) {
    for sealed in [false, true] {
        let store = MemoryBackend::default();
        block_on(async {
            let mut session = locked(&store, cipher).await;
            if sealed {
                session.seal(None, 100).await.unwrap();
            }
            assert_eq!(session.head().ledger_dir.is_some(), sealed);
            session
                .append(&[start("a"), input("a", "ask a"), end("a")], true)
                .await
                .unwrap();
            session.close().await.unwrap();
        });
        // The first log starts from an empty checkpoint and replays the billing records.
        // A later log starts from the ledger segment's checkpoint copy, already locked.
        damage(&store, 60, cipher);
        assert!(ledger_debris(&store, cipher).checkpoint.is_none());
        assert!(matches!(
            load(&store, cipher),
            Err(SessionError::NeedsRecovery)
        ));
        let Recovery::Recovered(repaired) = recover(&store, 1_000, cipher).unwrap() else {
            panic!("expected a checkpoint rebuild");
        };
        assert!(!repaired.loss_aware);
        assert_latched(&store, cipher);
    }
}

fn billing_binding_resumed_repair_keeps_latch(cipher: Cipher) {
    let store = MemoryBackend::default();
    lose_unsynced_input(&store, cipher);
    // Let the repair publish its intent, then refuse all further mutations before commit.
    store.crash_after(Some(1));
    assert!(matches!(
        recover(&store, 1_000, cipher),
        Err(SessionError::Backend(BackendError::Io(_)))
    ));
    let (stored, _) = block_on(store.read_head(&addr())).unwrap().unwrap();
    let (interrupted, _) = crate::head::open(&stored, &deployment(cipher)).unwrap();
    assert!(matches!(interrupted.residence, Residence::Recovering(_)));
    store.crash_after(None);
    assert!(matches!(
        load(&store, cipher),
        Err(SessionError::NeedsRecovery)
    ));
    let Recovery::Recovered(repaired) = recover(&store, 1_001, cipher).unwrap() else {
        panic!("expected the interrupted repair to finish");
    };
    assert!(repaired.loss_aware);
    assert_latched(&store, cipher);
}

fn repair(
    store: &MemoryBackend,
    cipher: Cipher,
    display_facts: bool,
) -> Result<Recovery, SessionError> {
    if display_facts {
        block_on(Session::recover_with_display_facts(
            store,
            addr(),
            &triple(),
            &deployment(cipher),
            1_000,
        ))
    } else {
        recover(store, 1_000, cipher)
    }
}

fn billing_binding_damage_below_durable_bound_refuses(cipher: Cipher) {
    let store = MemoryBackend::default();
    let latch_at = block_on(async {
        let mut session = create(&store, cipher).await;
        session.append(&[named_link(false)], true).await.unwrap();
        let at = session.open_log().1;
        session.append(&[named_link(true)], true).await.unwrap();
        let end = session.open_log().1;
        // The claim frame tells repair that the sync covering the billing lock returned.
        session.close().await.unwrap();
        (at, end)
    });
    let (at, end) = latch_at;
    damage(&store, end - 1, cipher);
    let assert_corrupt = |error| {
        assert!(
            matches!(error, SessionError::Corrupt { at: damaged, durable_bound }
            if damaged == at && durable_bound == end),
            "{error:?}"
        );
    };
    for display_facts in [false, true] {
        let copy = store.snapshot();
        for _ in 0..2 {
            assert_corrupt(repair(&copy, cipher, display_facts).unwrap_err());
            assert_corrupt(load(&copy, cipher).err().expect("load must refuse"));
        }
    }
}

fn ledger_debris(store: &MemoryBackend, cipher: Cipher) -> Debris {
    block_on(async {
        let (stored, _) = store.read_head(&addr()).await.unwrap().unwrap();
        let (head, key) = crate::head::open(&stored, &deployment(cipher)).unwrap();
        let open = head.open_log.unwrap();
        let end = store.log_end(&addr(), &open.change).await.unwrap();
        let bytes = store.read_log(&addr(), &open.change, 0..end).await.unwrap();
        let verdict = damage::analyse(
            &bytes,
            &key.frame_key(),
            &log_bind(&head.session_id, &open.change),
            open.synced_len,
            chain_base,
            None,
        )
        .unwrap();
        let Verdict::Debris(debris) = verdict else {
            panic!("expected authenticated recovery debris, not {verdict:?}");
        };
        debris
    })
}

fn lose_first_ledger_frame(
    store: &MemoryBackend,
    cipher: Cipher,
    batch: [Record; 2],
    barrier: bool,
) {
    let (at, middle) = block_on(async {
        let mut session = create(store, cipher).await;
        assert_eq!(session.operations.owner.episodes, 0);
        let (log, at) = session.open_log();
        assert_eq!(session.encoder.synced_through(), at);
        session.append(&batch, barrier).await.unwrap();
        let end = session.open_log().1;
        let length = store.read_log(&addr(), &log, at..at + 4).await.unwrap();
        let middle = at + 4 + u64::from(u32::from_le_bytes(length.try_into().unwrap()));
        assert!(at < middle && middle < end);
        (at, middle)
    });
    // Break the authenticator of exactly one complete frame, not its length or body. Either
    // the whole batch was synced or its sync never ran; no later frame makes a claim for it.
    damage(store, middle - 1, cipher);
    let debris = ledger_debris(store, cipher);
    assert_eq!(debris.durable_bound, at);
    assert!(debris.torn_tail.is_none());
    assert_eq!(debris.regions.len(), 1);
    assert_eq!(debris.regions[0].bytes, at..middle);
    assert_eq!(debris.regions[0].ledger, Lost::CantProve);
    let harvested = debris
        .harvested
        .iter()
        .filter(|frame| frame.at >= at)
        .collect::<Vec<_>>();
    assert_eq!(harvested.len(), 1);
    assert_eq!(harvested[0].at, middle);
    let record = harvested[0].record.as_ref().unwrap();
    assert_eq!(record.kind(), batch[1].kind());
    assert_eq!(record.encode_body(), batch[1].encode_body());
}

fn assert_invalid_repair(store: &MemoryBackend, cipher: Cipher) {
    for display_facts in [false, true] {
        let copy = store.snapshot();
        for _ in 0..2 {
            let result = repair(&copy, cipher, display_facts);
            assert!(
                matches!(result, Err(SessionError::Fold(ref reason))
                if reason == "recovery: BillingBinding(\"a first lock must be unnamed and unlinked on a previously used session\")"),
                "{result:?}"
            );
            assert!(matches!(
                load(&copy, cipher),
                Err(SessionError::NeedsRecovery)
            ));
        }
    }
}

fn billing_binding_repair_refuses_a_legacy_lock_without_its_run_start(cipher: Cipher) {
    for barrier in [false, true] {
        let store = MemoryBackend::default();
        lose_first_ledger_frame(
            &store,
            cipher,
            [start("legacy"), binding(false, None, None, true)],
            barrier,
        );
        assert_invalid_repair(&store, cipher);
    }
}

fn billing_binding_repair_refuses_a_named_latch_without_its_first_binding(cipher: Cipher) {
    for barrier in [false, true] {
        let store = MemoryBackend::default();
        lose_first_ledger_frame(
            &store,
            cipher,
            [named_link(false), named_link(true)],
            barrier,
        );
        assert_invalid_repair(&store, cipher);
    }
}
