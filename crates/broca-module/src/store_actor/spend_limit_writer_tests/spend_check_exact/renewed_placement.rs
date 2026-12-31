use super::*;

enum Reply {
    Bare,
    Hold,
    Unanswered,
}

async fn run(name: &str, reply: Reply) -> (Fixture, String) {
    use Reply::*;
    let (mut f, placement) = super::super::withdrawal::marked_fixture(name).await;
    let replies = match reply {
        Bare => vec![allow(None), allow(None)],
        Hold => {
            f.executor
                .first_tool_after_admission
                .store(true, Ordering::SeqCst);
            vec![
                allow(None),
                allow(Some("renewed-hold")),
                allow(Some("renewed-hold")),
            ]
        }
        Unanswered => vec![SpendCheckReply::Unanswered],
    };
    install_tracker(&f, true, replies);
    f = f.reopen().await;
    // The fixture's first Routing recheck keeps the card open; its second approves the
    // existing placement. Neither recheck is a verdict for the step's full price.
    for _ in 0..2 {
        f.tick(f.actor.spend_deadline().unwrap()).await;
    }
    (f, placement)
}

fn assert_lookup(question: &Value, placement: &str) {
    assert_eq!(question["request_id"], placement);
    assert_eq!(question["est_cost_nanos"], 0);
    assert_eq!(question["card"], "never");
    assert!(question.get("hold_id").is_none());
}

fn assert_placement(question: &Value, placement: &str) {
    assert_eq!(question["request_id"], placement);
    assert!(question["est_cost_nanos"].as_u64().unwrap() > 0);
    assert!(question.get("hold_id").is_none());
}

#[tokio::test]
async fn renewed_exact_placement_can_allow_the_step_without_a_hold() {
    let (f, placement) = run("renewed-exact-bare", Reply::Bare).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 2);
    assert_lookup(&asks[0], &placement);
    assert_placement(&asks[1], &placement);
    assert_eq!(f.count_sends(), 1);
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn renewed_exact_placement_with_a_hold_extends_and_releases_it() {
    let (f, placement) = run("renewed-exact-held", Reply::Hold).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 3);
    assert_lookup(&asks[0], &placement);
    assert_placement(&asks[1], &placement);
    assert_eq!(asks[2]["hold_id"], "renewed-hold");
    assert_ne!(asks[2]["request_id"], placement);
    assert_eq!(f.count_sends(), 2);
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "renewed-hold".into())]
    );
}

#[tokio::test]
async fn renewed_exact_placement_waits_for_an_unanswered_lookup() {
    let (f, placement) = run("renewed-exact-unanswered", Reply::Unanswered).await;
    let asks = asked(&f);
    assert_eq!(asks.len(), 1);
    assert_lookup(&asks[0], &placement);
    let run = f.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendCheck));
    assert_eq!(
        run.step_spend_question().unwrap().phase(),
        StepSpendPhase::Lookup
    );
    assert_eq!(f.count_sends(), 0);
    assert!(f.executor.budget.released.lock().unwrap().is_empty());
}
