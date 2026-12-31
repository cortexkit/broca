//! Binds to a closed chat whose log needs repair. The bind opens the chat, and only the repaired
//! chat can say whose it is.

use broca_session_store::codec::hex;
use broca_session_store::record::HarnessFrozen;

use super::*;

/// Store `records` and then one more record that can't be read.
pub(super) async fn store_damaged(rig: &Rig, records: &[Record]) {
    let mut stored = rig.create().await;
    stored.append(records, true).await.unwrap();
    let (log, complete) = stored.open_log();
    stored
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "lost-freeze".into(),
                request_key: "lost-request".into(),
            })],
            false,
        )
        .await
        .unwrap();
    drop(stored);
    let path = StorageClass::Ordinary
        .store_root(&rig.root)
        .join("logs")
        .join(session_addr(&rig.key))
        .join(hex(&log.0));
    let mut data = std::fs::read(&path).unwrap();
    data[complete as usize + 60] ^= 0x40;
    std::fs::write(&path, data).unwrap();
}

async fn damaged(name: &str, opening: Option<Arc<TestPause>>) -> Rig {
    let rig = Rig::with_pauses(name, opening, None).await;
    let mut records = vec![Record::BillingBinding(incumbent(true))];
    records.extend(episode(Some(&stored_scope())));
    store_damaged(&rig, &records).await;
    rig
}

#[tokio::test]
async fn a_repaired_chat_that_names_no_sender_refuses_the_route() {
    let rig = Rig::new("reopened-no-sender").await;
    store_damaged(&rig, &episode(None)).await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    let completion = ingress.joined().await;
    assert!(matches!(
        completion.refusal,
        Ok(Some(AdoptionRefusal::NoRecordedPrincipal))
    ));
    assert_eq!(completion.payer.recovery_starts, 1);
    assert_eq!(completion.payer.submissions, 0);
    ingress.finish(completion).await;
    ingress.check_reply(1, Reply::OrdinaryError).await;
    assert!(ingress.routes.by_channel.is_empty());
}

#[tokio::test]
async fn another_owner_gets_a_route_only_to_the_chat_that_its_bind_repaired() {
    for replaced in [false, true] {
        let rig = damaged(&format!("reopened-other-{replaced}"), None).await;
        let mut ingress = Ingress::new(&rig);
        let result = Arc::new(TestPause::default());
        ingress.declare(TestTiming {
            before_result: Some(result.clone()),
            ..TestTiming::default()
        });
        ingress
            .bind(1, Input::other(&rig, different_owner(stamp("changed"))))
            .await;
        guarded(result.reached.notified()).await;
        assert_eq!(rig.registry.slot_state(&rig.key), Some("open"));
        if replaced {
            rig.retire().await;
            rig.open().await;
        }
        result.release.notify_one();
        let completion = ingress.joined().await;
        assert_eq!(completion.payer.recovery_starts, 1);
        assert_eq!(completion.payer.submissions, 0);
        ingress.finish(completion).await;
        let reply = if replaced {
            Reply::Transient
        } else {
            Reply::Ack
        };
        ingress.check_reply(1, reply).await;
    }
}

#[tokio::test]
async fn a_stamp_that_expires_while_the_chat_is_repaired_gets_no_route() {
    let opening = Arc::new(TestPause::default());
    let rig = damaged("reopened-expired", Some(opening.clone())).await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let expires = SystemTime::now() + Duration::from_secs(3);
    let mut stamp = different_owner(stamp("changed"));
    stamp.expires_at_ms =
        Some(u64::try_from(expires.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap());
    ingress.bind(1, Input::other(&rig, stamp)).await;
    guarded(opening.reached.notified()).await;
    while SystemTime::now() <= expires {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    opening.release.notify_one();
    ingress.check(1, true, 0, Reply::Transient).await;
    assert!(ingress.routes.by_channel.is_empty());
}

#[tokio::test]
async fn a_cancelled_bind_leaves_the_repair_running_for_the_next_one() {
    let opening = Arc::new(TestPause::default());
    let rig = damaged("reopened-cancelled", Some(opening.clone())).await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(opening.reached.notified()).await;
    ingress.routes.pending_binds[&7].1.cancel();
    // The repair is still held here, so the bind can't have waited for it.
    ingress.check(1, true, 0, Reply::Silent).await;
    opening.release.notify_one();
    rig.open().await;
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(2, true, 1, Reply::Ack).await;
}
