use super::*;

async fn projected(
    name: &str,
    session: &Session<&'static MemoryBackend>,
    parts: &dyn broca_session_loop::parts::Parts,
    live: bool,
    nothing_ran: Option<bool>,
    spending: bool,
) {
    let head = crate::store_head::build(session, parts, live)
        .await
        .unwrap();
    let head = json!(head.reply);
    let reader = crate::store_status::Reader {
        parts,
        live,
        labels: Default::default(),
        settled: None,
        session_name: "test",
        live_step: None,
    };
    let run = RunId(RUN.into());
    let status = json!(reader.run_status(session, &run).await.unwrap());
    let result = json!(reader.run_result(session, &run).await.unwrap());
    let when = if live { "open" } else { "reopened" };
    for (kind, answer) in [
        ("head", &head),
        ("run_status", &status),
        ("run_result", &result),
    ] {
        save_sample(&format!("{name}.{when}.{kind}"), answer);
    }
    for error in [&head["last_run_error"], &status["error"], &result["error"]] {
        assert!(error.is_object());
        assert_eq!(
            error.get("nothing_ran"),
            nothing_ran.map(Value::Bool).as_ref()
        );
    }
    assert_eq!(
        head["last_run_error"].get("spend_limit").is_some(),
        spending
    );
    if spending {
        let detail = &head["last_run_error"]["spend_limit"];
        assert_eq!(detail["limit"]["reason"], "declined");
        assert!(detail["limit"].get("held_nanos").is_none());
        assert!(detail.get("causes").is_none());
        assert_eq!(detail, &status["error"]["detail"]);
        assert_eq!(detail, &result["error"]["detail"]);
    }
}

async fn open_and_closed(name: &str, mut f: Fixture, nothing_ran: Option<bool>, spending: bool) {
    projected(
        name,
        &f.actor.session,
        &f.parts,
        true,
        nothing_ran,
        spending,
    )
    .await;
    f.actor.session.seal(None, RESET).await.unwrap();
    f.actor.session.close().await.unwrap();
    let view = Session::view(
        f.backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &f.deployment,
    )
    .await
    .unwrap();
    projected(name, &view, &f.parts, false, nothing_ran, spending).await;
}

#[tokio::test]
async fn head_terminal_projection_knows_a_first_card_decline_sent_nothing() {
    let hold = BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
    let decline = BudgetReply::answer(Verdict::Refuse {
        limit: detail().limit,
    });
    let mut f = fixture(
        "head-first-card",
        Lane::Api,
        Cipher::None,
        vec![hold, decline],
    )
    .await;
    f.start().await;
    assert_eq!(f.count_sends(), 0);
    open_and_closed("declined-before-the-first-request", f, Some(true), true).await;
}

#[tokio::test]
async fn head_terminal_projection_knows_a_middle_decline_sent_a_request() {
    let hold = || BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
    let decline = BudgetReply::answer(Verdict::Refuse {
        limit: detail().limit,
    });
    let mut f = fixture(
        "head-middle",
        Lane::Tool,
        Cipher::None,
        vec![hold(), hold(), decline],
    )
    .await;
    f.start().await;
    assert_eq!(f.count_sends(), 1);
    open_and_closed("declined-after-a-step", f, None, true).await;
}

#[tokio::test]
async fn head_terminal_projection_does_not_confuse_a_sent_quota_wall_with_no_request() {
    let hold = || BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
    let mut f = fixture(
        "head-broken-first",
        Lane::Continuation,
        Cipher::None,
        vec![hold(), hold()],
    )
    .await;
    f.start().await;
    f.executor
        .decline_continuation
        .store(true, Ordering::SeqCst);
    f.tick(f.actor.spend_deadline().unwrap()).await;
    let run = f.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.completed_steps, 0);
    assert!(run.end_usage.is_none());
    assert_eq!(f.count_sends(), 1);
    open_and_closed("declined-after-a-full-account", f, None, true).await;
}

#[tokio::test]
async fn head_terminal_projection_knows_a_non_spending_input_refusal_sent_nothing() {
    let mut f = fixture("head-input-refused", Lane::Api, Cipher::None, vec![]).await;
    f.executor.input_refused.store(true, Ordering::SeqCst);
    f.start().await;
    assert_eq!(f.count_sends(), 0);
    open_and_closed("refused-by-a-hook", f, Some(true), false).await;
}
