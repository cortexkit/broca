//! A compacted Claude session on a model the view library doesn't list as bound, whose catalog
//! starts stating `preserved_reasoning: true` between two runs. The view applied before the
//! change edits the history before a signed reply, which the unbound rules allow and the bound
//! rules refuse, so the first bound run must leave the older signed thinking out.

use super::preserved_reasoning::recorded_floor;
use super::revision14::{body, route, signed, start};
use super::view_binding::compacted;
use super::*;
use broca_core::compaction_v2::received::ReceivedView;
use cortexkit_role_compaction::view::{Edit, EditOp, View};

/// A model without a row in the view library's list of bound models: only the catalog's fact
/// binds its signed thinking.
const UNLISTED: &str = "claude-opus-5-6";

type Route = (ModelHandle, FrozenRenderConfig);

fn stating(model: &str, fact: Option<bool>) -> Route {
    let (model, mut config) = route(model, 4);
    config.preserved_reasoning = fact;
    (model, config)
}

async fn send(
    route: &Route,
    run: &'static str,
    prior: Option<Start>,
    steps: Vec<Vec<NormalizedEvent>>,
) -> Source {
    let scenario = compacted_scenario(steps);
    compacted(
        route.clone(),
        FRESH_RUN.scope(
            run,
            Box::pin(new_source(&scenario, prior, scenario.steps.clone())),
        ),
    )
    .await
}

/// The session after three runs without the fact: a text reply, a signed reply, and a run that
/// applied a view dropping the first reply and still sent the signed one.
async fn edited(unknown: &Route) -> Source {
    let first = send(
        unknown,
        "r1",
        None,
        vec![attempted(
            text_step("a1", "dropped by the view"),
            vec![attempt(1, 200, "complete")],
        )],
    )
    .await;
    let second = send(
        unknown,
        "r2",
        Some(start(first)),
        vec![signed("old", false)],
    )
    .await;
    let dropped = second
        .records
        .iter()
        .find_map(|record| match record {
            Record::EntryFacts(entry) if entry.ordinal == 2 => Some(entry.mid.clone()),
            _ => None,
        })
        .unwrap();
    let view = ReceivedView::from(View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: dropped,
                part: None,
            },
        )],
    ));
    let mut prior = start(second);
    prior
        .records
        .push(broca_session_loop::compaction::view_record(None, &view, None).unwrap());
    let third = send(unknown, "r3", Some(prior), vec![signed("edited", false)]).await;
    assert!(third
        .records
        .iter()
        .any(|record| matches!(record, Record::ViewApplied(view) if view.version == 1)));
    let sent = body(&unknown.1, &third.outcome.requests[0]);
    assert!(!sent.contains("dropped by the view"), "{sent}");
    assert!(sent.contains("signature-old"), "{sent}");
    third
}

/// The ordinal of the last entry before run `run`'s input.
fn before_input(source: &Source, run: &str) -> u64 {
    let start = source
        .records
        .iter()
        .position(|record| matches!(record, Record::RunStart(start) if start.run_id == run))
        .unwrap();
    source.records[start..]
        .iter()
        .find_map(|record| match record {
            Record::EntryFacts(entry) => Some(entry.ordinal - 1),
            _ => None,
        })
        .unwrap()
}

#[tokio::test]
async fn a_run_that_starts_binding_drops_older_signatures_and_keeps_its_own() {
    let unknown = stating(UNLISTED, None);
    let bound = stating(UNLISTED, Some(true));
    let steps = || vec![signed("own", true), signed("done", false)];
    let first = send(&bound, "r4", Some(start(edited(&unknown).await)), steps()).await;
    let requests = &first.outcome.requests;
    assert_eq!(requests.len(), 2);
    for request in requests {
        let sent = body(&bound.1, request);
        assert!(!sent.contains("dropped by the view"), "{sent}");
        assert!(
            !sent.contains("signature-old") && !sent.contains("signature-edited"),
            "{sent}"
        );
    }
    let sent = body(&bound.1, &requests[1]);
    assert!(sent.contains("signature-own"), "{sent}");
    let floors = recorded_floor(&first, "r4");
    assert_eq!(floors.len(), 2);
    assert!(floors[0].is_some() && floors[0] == floors[1], "{floors:?}");

    // A resume from before the second attempt sends the bytes the live run sent.
    let last_attempt = first
        .records
        .iter()
        .rposition(|record| matches!(record, Record::Attempt(attempt) if attempt.run_id == "r4"))
        .unwrap();
    let replay = compacted_scenario(vec![signed("done", false)]);
    let resumed = compacted(
        bound.clone(),
        new_source(&replay, Some(first.cut(last_attempt)), replay.steps.clone()),
    )
    .await;
    assert_eq!(resumed.outcome.requests.len(), 1);
    assert_eq!(body(&bound.1, &resumed.outcome.requests[0]), sent);

    // The cut moves once: the next bound run sends the first bound run's signatures again.
    let floor = requests[1].render_episodes.signed_floor;
    assert!(floor.is_some());
    let next = send(
        &bound,
        "r5",
        Some(start(first)),
        vec![signed("next", false)],
    )
    .await;
    assert_eq!(next.outcome.requests[0].render_episodes.signed_floor, floor);
    let sent = body(&bound.1, &next.outcome.requests[0]);
    assert!(
        sent.contains("signature-own") && sent.contains("signature-done"),
        "{sent}"
    );
    assert!(
        !sent.contains("signature-old") && !sent.contains("signature-edited"),
        "{sent}"
    );
}

/// `prior` continued by runs under `route` that each end before any request.
async fn unsent(route: &Route, mut prior: Source, runs: &[&'static str]) -> Source {
    for &run in runs {
        prior = READY
            .scope(
                Some(ReadyScript::Fails),
                Box::pin(send(
                    route,
                    run,
                    Some(start(prior)),
                    vec![signed("unsent", false)],
                )),
            )
            .await;
        assert!(prior.outcome.requests.is_empty());
        assert!(prior
            .records
            .iter()
            .any(|record| matches!(record, Record::RunEnd(end) if end.run_id == run)));
        assert!(!prior
            .records
            .iter()
            .any(|record| matches!(record, Record::Attempt(attempt) if attempt.run_id == run)));
    }
    prior
}

/// Runs that start bound and end before any request leave the cut where the first of them
/// started, whether one or several fail, so the run that finally sends recovers the session.
#[tokio::test]
async fn a_session_recovers_after_bound_runs_that_sent_nothing() {
    let unknown = stating(UNLISTED, None);
    let bound = stating(UNLISTED, Some(true));
    for failed in [&["r4"][..], &["r4", "r5", "r6"]] {
        let prior = unsent(&bound, edited(&unknown).await, failed).await;
        let boundary = before_input(&prior, "r4");
        let recovered = send(
            &bound,
            "r7",
            Some(start(prior)),
            vec![signed("recovered", false)],
        )
        .await;
        let request = &recovered.outcome.requests[0];
        assert_eq!(request.render_episodes.signed_floor, Some(boundary));
        let sent = body(&bound.1, request);
        assert!(
            !sent.contains("signature-old") && !sent.contains("signature-edited"),
            "{sent}"
        );
        let next = send(
            &bound,
            "r8",
            Some(start(recovered)),
            vec![signed("next", false)],
        )
        .await;
        let request = &next.outcome.requests[0];
        assert_eq!(request.render_episodes.signed_floor, Some(boundary));
        assert!(body(&bound.1, request).contains("signature-recovered"));
    }
}

/// The preview that decides whether a delivered plan note still renders takes the cut the first
/// bound run will take: a reply that is only signed thinking disappears from the bound request, so
/// the note before it no longer precedes a reply.
#[tokio::test]
async fn the_preview_of_the_first_bound_run_takes_its_cut() {
    let unknown = stating(UNLISTED, None);
    let bound = stating(UNLISTED, Some(true));
    let thinking = vec![ContentBlock::Reasoning {
        text: "only visible when echoed".into(),
        signature: Some("signature-old".into()),
    }];
    let history = send(
        &unknown,
        "r1",
        None,
        vec![attempted(
            answer("thinking", thinking, FinishReason::Stop),
            vec![attempt(1, 200, "complete")],
        )],
    )
    .await;
    assert!(preview_shows_note(&history, &unknown).await);
    assert!(!preview_shows_note(&history, &bound).await);
    // A bound run that sent nothing has already taken the bound config, which must not hide
    // from the preview that the session's last request was unbound.
    let history = unsent(&bound, history, &["r2"]).await;
    assert!(!preview_shows_note(&history, &bound).await);
}

/// Whether a plan note delivered after the session's first input still renders there in the
/// preview of the next run's request on `route`.
async fn preview_shows_note(history: &Source, route: &Route) -> bool {
    let mut records = history.records.clone();
    let mut delivery = writer_start(history, "anthropic_tool_addition", 1);
    records.push(delivery.records.pop().unwrap());
    let session = historical::session_at(&records).await;
    let config = serde_json::to_value(&route.1).unwrap();
    broca_session_loop::run::next_note_anchors_for(
        &session,
        &MemoryParts {
            parts: history.parts.clone(),
        },
        &bind(),
        Some((&route.0, &config)),
    )
    .await
    .unwrap()
    .contains(&1)
}

/// A model the view library already binds without the fact changes nothing when the catalog
/// starts stating it, so its older signed thinking stays.
#[tokio::test]
async fn a_model_already_bound_keeps_its_signatures_when_the_fact_appears() {
    let unknown = stating("claude-opus-5-5", None);
    let bound = stating("claude-opus-5-5", Some(true));
    let first = send(&unknown, "r1", None, vec![signed("old", false)]).await;
    let next = send(
        &bound,
        "r2",
        Some(start(first)),
        vec![signed("next", false)],
    )
    .await;
    let request = &next.outcome.requests[0];
    assert_eq!(request.render_episodes.signed_floor, None);
    assert!(body(&bound.1, request).contains("signature-old"));
}
