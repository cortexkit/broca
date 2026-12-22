//! A step that applied a cut sealed its own start before its attempt was recorded. A warm, or the
//! first send after a start of broca, rebuilds that step's request while the actor is held, from
//! the log the step started in, not from the chat's first record on.

use super::long_chat::{chat, mid, reopen};
use super::*;
use crate::store_actor::recorded_warm::{recorded_request, request_as_of, Through};
use broca_provider::families::{openai_responses_frozen_config, OpenAiResponses};
use broca_provider::wire::WireFamily;
use broca_session_store::synthetic::Long;

/// A reply whose attempt the provider reports, as a real one does.
fn sent_step() -> Vec<NormalizedEvent> {
    let mut step = text_step("a1", "Done.");
    let attempt = serde_json::from_value(json!({
        "attempt": 1, "request_body_len": 40, "request_body_sha256": "00".repeat(32),
        "response_body_len": 30, "response_body_sha256": "11".repeat(32),
        "outcome": "complete", "ts_ms": 10, "sent_at_ms": 1, "http_status": 200,
        "transport": "https",
    }))
    .unwrap();
    step.insert(
        step.len() - 1,
        NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }),
    );
    step
}

fn body(opts: &broca_protocol::CallOptions) -> Vec<u8> {
    OpenAiResponses.render(&openai_responses_frozen_config("gpt-5"), opts)
}

#[tokio::test]
async fn a_step_that_sealed_its_own_start_is_rebuilt_from_that_log() {
    let mut read = Vec::new();
    for messages in [600, 3_600] {
        let long = Long {
            window: 100,
            ..Long::new(messages)
        };
        let (backend, parts, session) = chat(&long, Some("ck-mc")).await;
        let start = session.conversation.window_start();
        let through = mid(&session, start + 19).await;
        session.close().await.unwrap();
        let loops = Arc::new(Loops {
            store: Gated {
                inner: broca_core::provider::StubProvider::new(vec![sent_step()]),
                gate: None,
                render_config: None,
                notes_sends: false,
                hold: None,
                attempt_digest: None,
                draft_shape: None,
            },
            compaction: Some(Arc::new(ReadyProvider)),
            hooks: None,
        });
        let actor = StoreActor::new(
            bind(),
            reopen(backend).await,
            loops.clone() as Arc<dyn RunExecutor>,
            Box::new(parts.clone()),
        )
        .with_readers(Arc::new(move || backend));
        let (commands, served) = serve(actor, backend);
        let view = View::seal(2, vec![Edit::new(2, EditOp::Cut { through })]);
        let outcome = apply(&commands, view).await;
        assert!(
            matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
            "{outcome:?}"
        );
        let sent = send_planned(&commands, "live", untooled("continue"), "plan-1", None).await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        completed(&commands, "live").await;
        drop(commands);
        let session = served.await.unwrap();
        let open = session.open_log_records().await.unwrap();
        let of_step =
            |record: &Record| matches!(record, Record::StepStart(start) if start.run_id == "live");
        let of_attempt = |record: &Record| matches!(record, Record::Attempt(attempt) if attempt.run_id == "live");
        assert!(!open.iter().any(|(_, record)| of_step(record)));
        assert!(open.iter().any(|(_, record)| of_attempt(record)));

        let bytes = backend.object_bytes_read();
        let key = bind();
        let rebuilt = |through| {
            recorded_request(
                &session,
                Some(backend),
                &parts,
                &key,
                "live",
                None,
                through,
            )
        };
        let bounded = rebuilt(Through::Request).await.unwrap();
        read.push(backend.object_bytes_read() - bytes);
        let history = session
            .stored_records(backend)
            .records_between(1, session.next_seq() - 1)
            .await
            .unwrap();
        let whole = request_as_of(&session, &history, &parts, &bind(), "live", 1)
            .await
            .unwrap();
        let live = body(&loops.store.inner.calls()[0]);
        assert!(body(&bounded.request.opts) == live, "the request as sent");
        assert!(body(&whole.opts) == live, "as rebuilt from every record");
        assert_eq!(bounded.request.step_id, whole.step_id);
        assert_eq!(
            bounded.request.request_body_sha256,
            whole.request_body_sha256
        );
        assert_eq!(bounded.request.config, whole.config);
        let answered = body(&rebuilt(Through::Answer).await.unwrap().request.opts);
        assert!(answered.len() > live.len(), "its reply follows the request");
    }
    assert!(
        read[1] < read[0] * 2,
        "a chat six times as long read {} sealed bytes against {}",
        read[1],
        read[0]
    );
}
