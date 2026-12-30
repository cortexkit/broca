use super::*;
use broca_core::compaction_v2::protocol::read::ReadPage;
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_session_store::session::COMPACTION_PAGE_ENTRIES_IN_MEMORY;
use serde_json::value::{to_raw_value, RawValue};

async fn actor_reply(side: &Side, method: &str, params: &Value) -> Box<RawValue> {
    assert!(side.registry.open_handle(&side.key).is_some());
    side.registry
        .route_compaction_v2(
            &side.key,
            Some("ck-mc".into()),
            method.into(),
            to_raw_value(params).unwrap(),
        )
        .await
        .unwrap()
}

async fn stored_reply(side: &Side, method: &str, params: &Value) -> Box<RawValue> {
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    crate::store_entries::serve_compaction(
        runtime.parts_for(class, view.head().cipher()),
        Some(&view),
        &side.key,
        Some("ck-mc"),
        method,
        &to_raw_value(params).unwrap(),
        &crate::store_entries::EntryAttribution::Known(false),
        None,
    )
    .await
    .unwrap()
}

async fn view_reads(side: &Side) -> (u64, u64) {
    let counts = side
        .registry
        .memory_report()
        .await
        .closed_session_views
        .loads_by_reason
        .unwrap_or_default();
    counts
        .get("compaction")
        .map_or((0, 0), |c| (c.loads, c.hits))
}

async fn run(side: &Side, id: &str) {
    assert!(matches!(
        side.send_request(
            id,
            untooled("another message"),
            Some(planned("plan-1", None))
        )
        .await,
        SendOutcome::Active { .. } | SendOutcome::Pending { .. }
    ));
    side.settled(id).await;
    side.assert_completed(id).await;
}

async fn accept(side: &Side, view: &View) {
    assert_eq!(
        side.compaction(Some("ck-mc"), "session.apply_view", json!({ "view": view }))
            .await,
        Ok(json!({"answer": "accepted"}))
    );
}

async fn mid(side: &Side, ordinal: u64) -> String {
    let reply = actor_reply(
        side,
        "session.entries",
        &json!({"select":{"by":"after","after_ordinal":ordinal-1,"limit":1},"detail":"full"}),
    )
    .await;
    let page: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(page["entries"][0]["ordinal"], ordinal);
    page["entries"][0]["mid"].as_str().unwrap().to_owned()
}

async fn sealed_session() -> Side {
    sealed_session_with(64, 72).await
}

async fn sealed_session_with(fill_runs: u64, seal_through: u64) -> Side {
    let steps = (0..=fill_runs)
        .map(|n| text_step(&format!("seal-{n}"), "another answer"))
        .collect();
    let side = contract_sessions_with(false, steps, Duration::from_secs(60)).await;
    for n in 0..fill_runs {
        run(&side, &format!("fill-{n}")).await;
    }
    let through = mid(&side, seal_through).await;
    accept(
        &side,
        &View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]),
    )
    .await;
    run(&side, "after-cut").await;
    // The history before the cut is sealed once the run that applied it has ended, so the run
    // reads as completed a moment before. The actor is idle after both.
    broca_test_support::wait_until("the cut's history is sealed", || async {
        match side.registry.route_status(&side.key).await {
            Ok(crate::session_cmd::LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    side
}

#[tokio::test]
async fn compaction_page_at_the_advertised_limit_does_not_load_a_whole_view() {
    let side = sealed_session().await;
    let limit = (COMPACTION_PAGE_ENTRIES_IN_MEMORY - 1) as u64;
    let before = view_reads(&side).await;
    let reply = actor_reply(
        &side,
        "session.entries",
        &json!({"select":{"by":"after","after_ordinal":2,"limit":limit},"detail":"compact"}),
    )
    .await;
    let page: ReadPage = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(page.entries.len() as u64, limit);
    assert_eq!(page.next_after, Some(limit + 2));
    assert_eq!(
        view_reads(&side).await,
        before,
        "the actor used a whole view"
    );
}

#[tokio::test]
async fn compaction_pages_walk_sealed_and_open_entries_without_loading_a_whole_view() {
    let fill_runs = 200;
    let seal_through = 270;
    let side = sealed_session_with(fill_runs, seal_through).await;
    // Six entries from the fixture's first two runs, then two per fill run and two after the cut.
    let total = 6 + 2 * fill_runs + 2;
    let limit = (COMPACTION_PAGE_ENTRIES_IN_MEMORY - 1) as u64;
    let window_start = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .conversation
        .window_start();
    assert_eq!(window_start, seal_through + 1);

    let before = view_reads(&side).await;
    let mut after = 0;
    loop {
        let reply = actor_reply(
            &side,
            "session.entries",
            &json!({
                "select": {"by": "after", "after_ordinal": after, "limit": limit},
                "detail": "compact",
                "max_bytes": 1024 * 1024,
            }),
        )
        .await;
        let page: ReadPage = serde_json::from_str(reply.get()).unwrap();
        let last = (after + limit).min(total);
        assert_eq!(page.entries.len() as u64, last - after, "after {after}");
        for (ordinal, entry) in (after + 1..=last).zip(&page.entries) {
            assert_eq!(entry.ordinal, ordinal);
        }
        assert_eq!(page.next_after, (last < total).then_some(last));
        match page.next_after {
            Some(next_after) => after = next_after,
            None => break,
        }
    }
    assert_eq!(
        view_reads(&side).await,
        before,
        "the actor used a whole view"
    );
}

#[tokio::test]
async fn sealed_compaction_entries_do_not_load_a_whole_view() {
    let side = sealed_session().await;
    let method = "session.entries";
    let count = json!({"select":{"by":"after","after_ordinal":2,"limit":37},"detail":"compact"});
    let before = view_reads(&side).await;
    let counted = actor_reply(&side, method, &count).await;
    let page: Value = serde_json::from_str(counted.get()).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 37);
    assert_eq!(page["next_after"], 39);
    let cap = serde_json::to_vec(&page["entries"]).unwrap().len();
    let bytes =
        json!({"select":{"by":"after","after_ordinal":2},"detail":"compact","max_bytes":cap});
    let capped = actor_reply(&side, method, &bytes).await;
    assert_eq!(capped.get(), counted.get());
    assert_eq!(
        view_reads(&side).await,
        before,
        "the actor used a whole view"
    );
}

#[tokio::test]
async fn sealed_compaction_entries_match_stored_reply_bytes() {
    let side = sealed_session().await;
    let method = "session.entries";
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    assert_eq!(view.conversation.window_start(), 73);
    for params in [
        // First read crosses a chunk boundary at the look-ahead, and the second crosses the seal.
        json!({"select":{"by":"after","after_ordinal":1,"limit":32},"detail":"full"}),
        json!({"select":{"by":"after","after_ordinal":2,"limit":115},"detail":"compact"}),
        json!({"select":{"by":"after","after_ordinal":2},"detail":"compact","max_bytes":12000}),
        json!({"select":{"by":"after","after_ordinal":2},"detail":"full","max_bytes":1}),
        // Both count and byte requests that need more work than the actor allows stay full-size.
        json!({"select":{"by":"after","limit":128},"detail":"full"}),
        json!({"select":{"by":"after"},"detail":"full","max_bytes":1000000}),
    ] {
        let actor = actor_reply(&side, method, &params).await;
        let stored = stored_reply(&side, method, &params).await;
        assert_eq!(actor.get(), stored.get(), "{params}");
    }
}

/// A provider sends a count limit and a byte cap with every page. The page is cut by whichever is
/// reached first, and is the one that reading every entry up to the count limit and cutting it to
/// the cap afterwards makes: the same entries with the same token counts, the first one even when
/// it alone is too large, and the same place to go on from. The open session's actor and a read
/// of the session as stored serve the same page.
#[tokio::test]
async fn pages_with_both_limits_are_cut_as_the_whole_count_would_be() {
    let side = sealed_session().await;
    let method = "session.entries";
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let start = view.operations.run.as_ref().unwrap().start.as_ref();
    let admission = broca_session_loop::run::admission_of_start(
        start.unwrap(),
        runtime.parts_for(class, view.head().cipher()),
    )
    .unwrap();
    let mut counts = broca_core::compaction_v2::tokens::Counts::default();
    counts.configure(
        &broca_session_loop::compaction::frozen(&admission),
        admission.manifest.as_deref(),
    );
    // Both starts lie before the seal, and the second page crosses it and reaches the newest entry.
    for after_ordinal in [2, 70] {
        for detail in [Detail::Full, Detail::Compact] {
            for limit in [1, 33, 127] {
                let select = Select::After {
                    after_ordinal: Some(after_ordinal),
                    limit: Some(limit),
                };
                let counted = ReadRequest::new(select.clone(), Detail::Full);
                let whole = crate::store_entries::entries_page(&view, &counted)
                    .await
                    .unwrap();
                let uncut = counts.finish_page(whole.clone(), &ReadRequest::new(select, detail));
                assert!(!uncut.entries.is_empty());
                let some = &uncut.entries[..uncut.entries.len().min(3)];
                let some = serde_json::to_vec(some).unwrap().len() as u64;
                for max_bytes in [1, some - 1, some, some + 1, 12_000, 1 << 20] {
                    let mut request = counted.clone();
                    request.detail = detail;
                    request.max_bytes = Some(max_bytes);
                    let expected = counts.finish_page(whole.clone(), &request);
                    let expected = serde_json::to_value(expected).unwrap();
                    let params = serde_json::to_value(&request).unwrap();
                    let actor = actor_reply(&side, method, &params).await;
                    let stored = stored_reply(&side, method, &params).await;
                    assert_eq!(actor.get(), stored.get(), "{params}");
                    let served: Value = serde_json::from_str(actor.get()).unwrap();
                    assert_eq!(served, expected, "{params}");
                }
            }
        }
    }
}

/// A page with both limits stops growing once its bytes are full: neither the open session's
/// actor nor a read of the session as stored projects every entry up to the count limit.
#[tokio::test]
async fn a_full_page_with_a_count_limit_projects_about_what_it_holds() {
    let side = sealed_session().await;
    let limit = COMPACTION_PAGE_ENTRIES_IN_MEMORY - 1;
    let params = json!({
        "select": {"by": "after", "after_ordinal": 2, "limit": limit},
        "detail": "full",
        "max_bytes": 4000,
    });
    let projected = || crate::store_entries::PROJECTED.with(|count| count.replace(0));
    projected();
    let actor = actor_reply(&side, "session.entries", &params).await;
    let by_actor = projected();
    let stored = stored_reply(&side, "session.entries", &params).await;
    let from_store = projected();
    let page: ReadPage = serde_json::from_str(actor.get()).unwrap();
    assert_eq!(actor.get(), stored.get());
    assert!((1..limit / 4).contains(&page.entries.len()), "{page:?}");
    for projected in [by_actor, from_store] {
        assert!(
            (1..limit / 2).contains(&projected),
            "projected {by_actor} and {from_store} entries for a page of {}",
            page.entries.len()
        );
    }
}

async fn applied_session() -> Side {
    let side = contract_sessions_with(
        false,
        vec![text_step("applied", "after the view")],
        Duration::from_secs(60),
    )
    .await;
    let dropped = mid(&side, 2).await;
    let built_through = mid(&side, 6).await;
    let view = |version| {
        View::seal_with_policy(
            version,
            vec![Edit::new(
                1,
                EditOp::Drop {
                    mid: dropped.clone(),
                    part: None,
                },
            )],
            Some(built_through.clone()),
            Some("strip".into()),
        )
    };
    accept(&side, &view(1)).await;
    run(&side, "after-view").await;
    // Accepting a newer view must not change the applied-view read before the next step.
    accept(&side, &view(2)).await;
    side
}

#[tokio::test]
async fn applied_compaction_view_does_not_load_a_whole_view() {
    let side = applied_session().await;
    let before = view_reads(&side).await;
    let reply = actor_reply(&side, "session.applied_view", &json!({})).await;
    let answer: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(answer["view"]["version"], 1);
    assert_eq!(answer["applied_by"], "ck-mc");
    assert_eq!(
        view_reads(&side).await,
        before,
        "the actor used a whole view"
    );
}

#[tokio::test]
async fn applied_compaction_view_matches_replayed_reply_bytes() {
    let side = applied_session().await;
    let method = "session.applied_view";
    let params = json!({});
    let actor = actor_reply(&side, method, &params).await;
    let stored = stored_reply(&side, method, &params).await;
    assert_eq!(actor.get(), stored.get());
}
