use super::*;

async fn position(rig: &Rig) -> Option<broca_session_store::session::Position> {
    Session::stored_position(
        &rig.backend(),
        &SessionAddr(session_addr(&rig.key)),
        &Rig::deployment(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_cold_owner_bind_does_not_create_a_new_chat() {
    let rig = Rig::new("frame-absent").await;
    let mut peer = Peer::connect(&rig, long_window()).await;
    assert_eq!(position(&rig).await, None);
    peer.bind(&rig, BIND, stamp("changed")).await;
    acknowledged(&peer.recv().await, BIND);
    peer.route_probe(BIND, true).await;
    peer.finish().await;
    assert_eq!(rig.registry.slot_state(&rig.key), None);
    assert_eq!(position(&rig).await, None);
}

#[tokio::test]
async fn a_cold_owner_bind_with_the_same_payer_writes_nothing() {
    for cipher in Cipher::ALL {
        let rig = Rig::new(&format!("frame-cold-same-{}", cipher.label())).await;
        let original = incumbent(true);
        rig.seed_with(
            &Rig::deployment().creating(cipher),
            Some(&stored_scope()),
            std::slice::from_ref(&original),
            &[],
        )
        .await;
        let before = position(&rig).await.unwrap();
        let mut peer = Peer::connect(&rig, long_window()).await;
        peer.bind(&rig, BIND, stamp("incumbent")).await;
        acknowledged(&peer.recv().await, BIND);
        peer.route_probe(BIND, true).await;
        peer.finish().await;
        assert_eq!(rig.registry.slot_state(&rig.key), None);
        assert_eq!(position(&rig).await, Some(before));
        rig.records(&[original]).await;
    }
}

#[tokio::test]
async fn a_cold_owner_bind_remembers_a_changed_payer_even_if_the_first_returns() {
    for cipher in Cipher::ALL {
        let rig = Rig::new(&format!("frame-cold-changed-{}", cipher.label())).await;
        let original = incumbent(true);
        rig.seed_with(
            &Rig::deployment().creating(cipher),
            Some(&stored_scope()),
            std::slice::from_ref(&original),
            &[],
        )
        .await;
        // A route that only reads can be the sole observation of the second payer.
        let mut peer = Peer::connect(&rig, long_window()).await;
        for (corr, payer) in [
            (BIND, "incumbent"),
            (BIND + 1, "changed"),
            (BIND + 2, "incumbent"),
        ] {
            peer.bind(&rig, corr, stamp(payer)).await;
            acknowledged(&peer.recv().await, corr);
            peer.route_probe(corr, true).await;
            peer.goodbye(ROUTE, corr.try_into().unwrap()).await;
            peer.health(corr + 500).await;
        }
        assert_eq!(peer.scope_lookups, 0);
        peer.finish().await;
        assert_eq!(rig.registry.slot_state(&rig.key), None);
        check_lock(&rig, cipher, original).await;
    }
}
