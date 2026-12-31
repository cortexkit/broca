use std::time::Duration;

use futures::poll;
use tokio::sync::oneshot;
use tokio::time::advance;

use super::*;

#[tokio::test(start_paused = true)]
async fn each_prepare_spends_one_deadline_across_all_three_waits() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let initial_seq = session.next_seq();
    let first_source = Source::new(same(), false);
    let second_source = Source::new(changed(), false);
    let first = adapter(&client, first_source.clone());
    let second = adapter(&client, second_source.clone());
    let begun = Instant::now();
    let mut holding_lane = first.prepare();
    assert!(poll!(&mut holding_lane).is_pending());
    assert_eq!(first_source.deadline(), Some(begun + CHECK_BOUND));

    let quarter = CHECK_BOUND / 4;
    advance(quarter).await;
    let mut waiting = second.prepare();
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(second_source.deadline(), None);

    advance(quarter).await;
    first_source.release.add_permits(1);
    assert!(poll!(&mut holding_lane).is_pending());
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(
        second_source.deadline(),
        None,
        "submission still owns the permit"
    );
    guarded(serve_one(&mut link, &mut session)).await;
    holding_lane.await.unwrap().claim().unwrap();

    let second_deadline = begun + quarter + CHECK_BOUND;
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(second_source.deadline(), Some(second_deadline));
    advance(second_deadline - Instant::now() - Duration::from_millis(1)).await;
    second_source.release.add_permits(1);
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(session.next_seq(), initial_seq);

    advance(Duration::from_millis(1)).await;
    assert_local(&refused(waiting.await));
    guarded(serve_one(&mut link, &mut session)).await;
    assert_eq!(session.next_seq(), initial_seq + 1);
    assert!(locked(&session), "the timely, accepted answer still locks");
}

#[tokio::test(start_paused = true)]
async fn expiry_at_admission_or_lookup_does_not_submit_a_change() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let before = session.next_seq();
    let holding = Source::new(changed(), false);
    let blocked = Source::new(changed(), true);
    let first = adapter(&client, holding.clone());
    let second = adapter(&client, blocked.clone());
    let mut in_lookup = first.prepare();
    let mut in_admission = second.prepare();
    assert!(poll!(&mut in_lookup).is_pending());
    assert!(poll!(&mut in_admission).is_pending());
    assert_eq!(holding.deadline(), Some(Instant::now() + CHECK_BOUND));
    assert_eq!(blocked.deadline(), None);

    advance(CHECK_BOUND).await;
    holding.release.add_permits(1);
    assert_local(&refused(in_lookup.await));
    assert_local(&refused(in_admission.await));
    assert_eq!(blocked.deadline(), None);
    assert!(poll!(Box::pin(link.next()).as_mut()).is_pending());
    assert_eq!(session.next_seq(), before);
    assert!(!locked(&session));

    let good = adapter(&client, Source::new(same(), true));
    prepared(&good, &mut link, &mut session)
        .await
        .unwrap()
        .claim()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancelling_admission_and_lookup_releases_the_lane_without_actor_work() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let before = session.next_seq();
    let holding = Source::new(changed(), false);
    let blocked = Source::new(changed(), true);
    let first = adapter(&client, holding.clone());
    let second = adapter(&client, blocked.clone());
    let mut in_lookup = first.prepare();
    let mut in_admission = second.prepare();
    assert!(poll!(&mut in_lookup).is_pending());
    assert!(poll!(&mut in_admission).is_pending());
    assert!(holding.deadline().is_some());
    assert_eq!(blocked.deadline(), None);

    let (snapshot, ()) = guarded(async {
        tokio::join!(client.writer_snapshot(), serve_one(&mut link, &mut session))
    })
    .await;
    assert_eq!(snapshot.unwrap().triple, triple());
    drop(in_admission);
    drop(in_lookup);
    holding.release.add_permits(1);
    assert_eq!(blocked.deadline(), None);
    assert!(poll!(Box::pin(link.next()).as_mut()).is_pending());
    assert_eq!(session.next_seq(), before);

    let source = Source::new(same(), true);
    let good = adapter(&client, source.clone());
    let claim = prepared(&good, &mut link, &mut session).await.unwrap();
    drop(good);
    assert_eq!(
        Arc::strong_count(&source),
        1,
        "claim retained the service source"
    );
    claim.claim().unwrap();
    assert!(!locked(&session));
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_actor_wait_does_not_cancel_an_inflight_lock() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let before = session.next_seq();
    let good = adapter(&client, Source::new(same(), true));
    let claim = prepared(&good, &mut link, &mut session).await.unwrap();
    let mismatch = adapter(&client, Source::new(changed(), true));
    let mut preparing = mismatch.prepare();
    assert!(poll!(&mut preparing).is_pending());

    let (release, barrier) = oneshot::channel();
    session
        .append_waits()
        .push(Box::pin(async { barrier.await.unwrap() }));
    let mut lock = Box::pin(serve_one(&mut link, &mut session));
    assert!(poll!(lock.as_mut()).is_pending());
    assert_local(&claim.claim().unwrap_err());
    drop(preparing);
    release.send(()).unwrap();
    guarded(lock).await;
    assert_eq!(session.next_seq(), before + 1);
    assert!(locked(&session));
    let saved = store.power_loss();
    let reopened = crate::session_payer::tests::reopen(&saved, Cipher::None).await;
    assert!(locked(&reopened));
}

#[tokio::test(start_paused = true)]
async fn the_claim_cannot_outlive_the_preparation_deadline_or_either_endpoint() {
    for ending in ["expires", "writer drops", "link drops"] {
        let store = MemoryBackend::default();
        let (mut session, client, mut link) = armed(&store).await;
        let good = adapter(&client, Source::new(same(), true));
        prepared(&good, &mut link, &mut session)
            .await
            .unwrap()
            .claim()
            .unwrap();
        let claim = prepared(
            &adapter(&client, Source::new(same(), true)),
            &mut link,
            &mut session,
        )
        .await
        .unwrap();
        match ending {
            "expires" => advance(CHECK_BOUND).await,
            "writer drops" => drop(client),
            "link drops" => drop(link),
            _ => unreachable!(),
        }
        assert_local(&claim.claim().unwrap_err());
        assert!(!locked(&session), "{ending}");
    }
}
