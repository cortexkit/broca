use std::time::{SystemTime, UNIX_EPOCH};

use super::{policy::rows, *};

#[derive(Clone, Copy)]
enum End {
    Cancel,
    Window,
    Stamp,
    DropWaiter,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn cancellation_or_expiry_before_acceptance_does_not_open_a_writer() {
    for end in [End::Cancel, End::Window, End::Stamp] {
        end_during_change(end, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn cancellation_expiry_or_lost_waiter_after_acceptance_does_not_cancel_the_write() {
    for end in [End::Cancel, End::Window, End::Stamp, End::DropWaiter] {
        end_during_change(end, true).await;
    }
}

async fn end_during_change(end: End, accepted: bool) {
    let rig = Rig::new("closed-bind-end-at-acceptance", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let cancel = CancellationToken::new();
    let waiter_cancel = cancel.clone();
    let cut = if accepted {
        Probe::TailView
    } else {
        Probe::LogEnd
    };
    let (arrived, resume) = held_cut(&rig, cut);
    let registry = rig.registry.clone();
    let waiter = tokio::spawn(async move {
        let window = if matches!(end, End::Window) {
            Duration::from_secs(1)
        } else {
            EVENT_HANG_GUARD
        };
        let expiry = matches!(end, End::Stamp).then(|| {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            u64::try_from(now.as_millis()).unwrap() + 1_000
        });
        let cmd = request(&auth, &stamp, linked("changed"), window);
        registry
            .observe_closed_owner_payer(auth, cmd, expiry, waiter_cancel)
            .await
    });

    bounded(arrived).await.unwrap();
    assert!(!waiter.is_finished());
    assert_held(&rig.registry, &key);
    assert_eq!(
        position(&rig, CLASS, &key).await,
        before,
        "the cut precedes writer open"
    );
    match end {
        End::Cancel => cancel.cancel(),
        End::DropWaiter => waiter.abort(),
        End::Window | End::Stamp => {}
    }
    let result = bounded(waiter).await;
    if matches!(end, End::DropWaiter) {
        assert!(matches!(result, Err(error) if error.is_cancelled()));
    } else {
        assert_eq!(result.unwrap().err(), Some(OwnerPayerReply::NotAccepted));
    }
    assert_held(&rig.registry, &key);
    resume.send(()).unwrap();
    wait_for_guards(&rig, &key).await;
    if accepted {
        let locked = binding.locked_copy().unwrap();
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (vec![binding, locked], opens + 1)
        );
    } else {
        assert_eq!(position(&rig, CLASS, &key).await, before);
        assert_eq!(rows(&rig, CLASS, &key).await, (vec![binding], opens));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn real_alias_open_and_close_before_acceptance_refuses_without_writing() {
    alias_during_change(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn real_alias_open_and_close_after_acceptance_preserves_write_but_refuses_publication() {
    alias_during_change(true).await;
}

async fn alias_during_change(accepted: bool) {
    let rig = Rig::new("closed-bind-alias-acceptance", Duration::from_millis(50)).await;
    let key = rig.key("closed");
    let alias = BindIdentity::new(key.project_root.join("."), &key.harness, &key.session);
    assert_eq!(key, alias);
    assert_ne!(addr(&key), addr(&alias));
    let stamp = stamped("owner");
    let binding = old(false);
    seed_kept(&rig, &key, &stamp, &binding).await;
    seed_kept(&rig, &alias, &stamp, &binding).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let witness = observe(&rig.registry, &key);
    let cut = if accepted {
        Probe::TailView
    } else {
        Probe::LogEnd
    };
    let (arrived, resume) = held_cut(&rig, cut);
    let registry = rig.registry.clone();
    let waiter =
        tokio::spawn(async move { submit(&registry, auth, &stamp, linked("changed")).await });
    bounded(arrived).await.unwrap();
    assert_held(&rig.registry, &key);
    assert_eq!(position(&rig, CLASS, &key).await, before);

    bounded(rig.registry.actor_for(&alias)).await.unwrap();
    broca_test_support::wait_until("the alias actor to close", || async {
        match rig.registry.slot_state(&alias) {
            None => Ok(()),
            slot => Err(format!("alias slot: {slot:?}")),
        }
    })
    .await;
    assert!(!witness.is_current(&rig.registry));
    assert_held(&rig.registry, &key);
    resume.send(()).unwrap();
    let result = bounded(waiter).await.unwrap();
    if accepted {
        let proof = result.unwrap();
        assert_eq!(proof.payer_status(), Some(OwnerPayerReply::Locked));
        assert_eq!(
            rig.registry
                .publish_closed_bind(proof, || panic!("stale publication"))
                .err(),
            Some(OwnerPayerReply::NotAccepted)
        );
        wait_for_guards(&rig, &key).await;
        let locked = binding.locked_copy().unwrap();
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (vec![binding, locked], opens + 1)
        );
    } else {
        assert_eq!(result.err(), Some(OwnerPayerReply::NotAccepted));
        assert_released(&rig.registry, &key);
        assert_eq!(position(&rig, CLASS, &key).await, before);
        assert_eq!(rows(&rig, CLASS, &key).await, (vec![binding], opens));
    }
}
