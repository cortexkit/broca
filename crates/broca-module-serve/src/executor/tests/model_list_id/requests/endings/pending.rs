use super::*;
use cortexkit_role_llm_runner::{errors, run::RunError};

#[tokio::test]
async fn pending_ends_started_runs_without_changing_their_settings_usage_or_steps() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::pending::pending_ends_started_runs_without_changing_their_settings_usage_or_steps",
    ) {
        return;
    }

    for (id, remembered) in [
        (Some(A), false),
        (Some(A), true),
        (None, false),
        (None, true),
    ] {
        let _list = install_catalog(list(id, 1111));
        let label = format!("pending-started-{}-{remembered}", id.is_some());
        let computer = Computer::new(&label).await;
        let mut model = Model::start().await;
        // A verified list with since_ms=0 still permits settings without an id.
        let broca = computer
            .start(&model.url, record(CatalogTrustState::Verified, A, 0))
            .await;
        broca.start_run("r1", "hello").await;
        let answer = model.next().await.calling_a_tool().await;
        if remembered {
            remember_withdrawal(&broca.trust).await;
        }
        turn(&broca.trust, Some(pending_after_reset()));
        answer.finish().await;

        let live = broca.answers("r1").await;
        assert_one_answers_usage(&live["status"]);
        assert_one_answers_usage(&live["result"]);
        let seen = journal(&broca.records().await, "r1");
        let time = seen.ended_at_ms.unwrap();
        assert_eq!(
            seen,
            Journal {
                trust_id: id.map(str::to_owned),
                steps_started: 1,
                steps_ended: 1,
                attempts: vec![Some(200)],
                ended_at_ms: Some(time),
            }
        );
        if id.is_some() {
            assert_ended_with(
                &live,
                &sampled(Some(errors::causes::MODEL_LIST_REPLACED)),
                time,
            );
            if !remembered {
                capture_sample("pending-started", &live);
            }
        } else {
            let ordinary = broca_module::serve::admission_refusal::no_catalog_error();
            let expected = RunError::new("transient", ordinary.message, errors::TRANSIENT);
            let awaits = serde_json::to_value(errors::ending_awaits(&expected, time)).unwrap();
            assert!(awaits.get("next_ms").is_none());
            assert_ending_answers(&live, &serde_json::to_value(expected).unwrap(), &awaits);
        }
        model.assert_no_request();
        broca.stop().await;

        let broca = computer.start(&model.url, pending_after_reset()).await;
        assert_eq!(broca.answers("r1").await, live);
        assert_downgrade_after_reset(&broca.trust, remembered).await;
        model.assert_no_request();
        broca.stop().await;
    }
}
