use super::spend_check_exact::declined::terminal;
use super::*;

#[path = "declined/head_error_projection.rs"]
mod head_error_projection;
use broca_session_store::keys::{Cipher, DeploymentKey};

pub(super) fn detail() -> SpendLimitReached {
    let mut value = serde_json::to_value(limit(21)).unwrap();
    value["held_nanos"] = json!(9);
    value["reason"] = json!("declined");
    SpendLimitReached::new(serde_json::from_value(value).unwrap())
        .with_causes(json!([{"code":"not_for_receipts"}]))
}

async fn fixture(name: &str, lane: Lane, cipher: Cipher, replies: Vec<BudgetReply>) -> Fixture {
    Fixture::with_deployment(
        RUN,
        name,
        lane,
        replies,
        DeploymentKey::new(1, &[7; 32]).creating(cipher),
    )
    .await
}

#[tokio::test]
async fn declined_fresh_admission_ends_without_pausing_or_asking_the_model() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f = fixture(
            &format!("declined-fresh-{name}"),
            Lane::Admission,
            cipher,
            vec![],
        )
        .await;
        *f.executor.decline_admission.lock().unwrap() = Some(StoreRunMode::Fresh);
        f.start().await;
        terminal(&f, false).await;
        assert!(f.actor.session.newest_pause(RUN).await.unwrap().is_none());
        assert_eq!(f.count_sends(), 0);
        assert!(f.executor.budget.requests.lock().unwrap().is_empty());
        assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn declined_saved_admission_ends_without_refreezing_or_another_question() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f = fixture(
            &format!("declined-saved-{name}"),
            Lane::Admission,
            cipher,
            vec![],
        )
        .await;
        f.start().await;
        assert!(f.actor.session.newest_pause(RUN).await.unwrap().is_some());
        *f.executor.decline_admission.lock().unwrap() = Some(StoreRunMode::RecheckSpendLimit);
        f.tick(f.actor.spend_deadline().unwrap()).await;
        terminal(&f, false).await;
        assert_eq!(f.count_sends(), 0);
        assert!(f.executor.budget.requests.lock().unwrap().is_empty());
        assert_eq!(f.executor.rechecks.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn declined_saved_continuation_keeps_the_attempt_and_returns_the_hold() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let holds = || BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
        let mut f = fixture(
            &format!("declined-continuation-{name}"),
            Lane::Continuation,
            cipher,
            vec![holds(), holds()],
        )
        .await;
        f.start().await;
        let (seq, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        assert!(matches!(
            pause.spend_limit.as_ref().unwrap().question,
            SpendLimitQuestion::RoutingContinuation { .. }
        ));
        f.executor
            .decline_continuation
            .store(true, Ordering::SeqCst);
        f.tick(f.actor.spend_deadline().unwrap()).await;
        terminal(&f, false).await;
        {
            let walls = f.executor.walls.lock().unwrap();
            assert_eq!(walls.len(), 2);
            assert_eq!(walls[0], walls[1]);
        }
        assert_eq!(
            f.actor.session.newest_pause(RUN).await.unwrap().unwrap().0,
            seq
        );
        assert_eq!(f.count_sends(), 1);
        assert_eq!(
            *f.executor.budget.released.lock().unwrap(),
            [(RUN.into(), "run-hold".into())]
        );
    }
}

#[tokio::test]
async fn declined_legacy_card_ends_without_a_second_ask_or_model_request() {
    let mut f = fixture(
        "declined-legacy-card",
        Lane::Api,
        Cipher::None,
        vec![
            BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000)),
            BudgetReply::answer(Verdict::Pending {
                limit: limit(21),
                card_id: "old-card".into(),
            }),
            BudgetReply::answer(Verdict::Refuse {
                limit: detail().limit,
            }),
        ],
    )
    .await;
    f.start().await;
    assert_eq!(f.count_sends(), 0);
    f.tick(f.actor.spend_deadline().unwrap()).await;
    terminal(&f, false).await;
    let asks = f.executor.budget.requests.lock().unwrap();
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[1], asks[2]);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "run-hold".into())]
    );
}
