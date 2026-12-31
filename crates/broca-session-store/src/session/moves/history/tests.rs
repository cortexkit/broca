use std::{path::PathBuf, sync::Arc};

use broca_protocol::{
    caller::RunFinishReason,
    content::{ContentBlock, Message, Role},
    ids::MessageId,
    request::ModelHandle,
};
use futures::executor::block_on;

use super::*;
use crate::{
    backend::{LocalBackend, SessionBackend as _},
    head::{self, SessionTriple},
    keys::{random_id, Cipher},
    record::{Assistant, Input, PartRef, Placement, RunEnd, RunStart},
};

mod errors;
mod placements;
mod queue;
mod reverts;
mod transcript;

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        Self(broca_test_support::scratch_root().join(format!(
            "restored-history-{}",
            crate::codec::hex(&random_id().0)
        )))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixture {
    deployment: DeploymentKey,
    addr: SessionAddr,
    triple: SessionTriple,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Verdict {
    Preserved,
    Different,
    Unreadable,
}

impl Fixture {
    fn new(cipher: Cipher) -> Self {
        Self {
            deployment: DeploymentKey::new(7, &[4; 32]).creating(cipher),
            addr: SessionAddr("synthetic-history".into()),
            triple: SessionTriple {
                project_root: "/synthetic".into(),
                harness: "test".into(),
                session: "history".into(),
            },
        }
    }

    async fn create<'a>(&self, store: &'a LocalBackend) -> Session<&'a LocalBackend> {
        Session::create(
            store,
            self.addr.clone(),
            self.triple.clone(),
            &self.deployment,
            false,
        )
        .await
        .unwrap()
    }

    async fn empty(&self) -> Export {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        self.create(&store).await.close().await.unwrap();
        self.export(&store).await
    }

    async fn open<'a>(&self, store: &'a LocalBackend) -> Session<&'a LocalBackend> {
        Session::load(store, self.addr.clone(), &self.triple, &self.deployment)
            .await
            .unwrap()
    }

    async fn export(&self, store: &LocalBackend) -> Export {
        let (_, version) = store.read_head(&self.addr).await.unwrap().unwrap();
        Export::pinned(store, &self.addr, version, "ordinary", &self.deployment)
            .await
            .unwrap()
    }

    async fn install(&self, export: &Export, root: &Root) -> LocalBackend {
        export
            .stage(&root.0, &self.addr, &self.deployment)
            .await
            .unwrap();
        LocalBackend::new(&root.0)
    }

    async fn extend(&self, seed: &Export, records: &[Record]) -> Export {
        let root = Root::new();
        let store = self.install(seed, &root).await;
        let mut session = self.open(&store).await;
        session.append(records, true).await.unwrap();
        session.close().await.unwrap();
        self.export(&store).await
    }

    fn copy(&self, export: &Export) -> Export {
        Export::decode(&export.encode(), &self.addr, &self.deployment).unwrap()
    }

    async fn check(&self, label: &str, incoming: &Export, restored: &Export, expected: Verdict) {
        let (before_incoming, before_restored) = (incoming.encode(), restored.encode());
        let actual = match incoming
            .preserves_restored_history(restored, &self.addr, &self.deployment)
            .await
        {
            Ok(true) => Verdict::Preserved,
            Ok(false) => Verdict::Different,
            Err(_) => Verdict::Unreadable,
        };
        assert_eq!(actual, expected, "{label}");
        assert!(incoming.encode() == before_incoming && restored.encode() == before_restored);
    }
}

fn input(run: &str, text: &str) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement: Placement::RunInput,
        message: Arc::new(text_message(text)),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

fn text_message(text: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }])
}

fn start(run: &str, setup: Vec<PartRef>) -> RunStart {
    RunStart {
        run_id: run.into(),
        model: ModelHandle::new("synthetic", "model"),
        setup,
        renderer_version: 1,
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        message_marks: None,
        submission_id: None,
        send_id: Some(format!("send-{run}")),
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        model_follow: None,
        refuse_spend_limit: None,
    }
}

fn started(run: &str) -> Record {
    Record::RunStart(Box::new(start(run, Vec::new())))
}

fn ended(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn facts(placed: &Record, ordinal: u64, mid: &str) -> EntryFacts {
    crate::placement::entry_facts(placed, ordinal, mid.into(), None, 0, false)
}

fn entry(facts: EntryFacts) -> Record {
    Record::EntryFacts(Arc::new(facts))
}

fn assistant(run: &str, blocks: Vec<ContentBlock>) -> Record {
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: 1,
        provider_message_id: MessageId("synthetic-reply".into()),
        message: Arc::new(Message::assistant_from(
            blocks,
            ModelHandle::new("synthetic", "model"),
        )),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        tags_v1: None,
        budget_finalize: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

fn tool_turn(run: &str, calls: &[&str]) -> Record {
    use broca_protocol::{content::ToolCall, ids::ToolCallId};
    assistant(
        run,
        calls
            .iter()
            .map(|id| {
                ContentBlock::ToolCall(ToolCall {
                    tool_call_id: ToolCallId((*id).into()),
                    tool_name: "fixture-tool".into(),
                    input: serde_json::json!({}).into(),
                    thought_signature: None,
                    provider_state: None,
                })
            })
            .collect(),
    )
}

fn reply(run: &str, id: &str, text: &str) -> Record {
    use broca_protocol::{
        content::{ToolOutput, ToolResult},
        ids::ToolCallId,
    };
    Record::ToolReply(crate::record::ToolReply {
        run_id: run.into(),
        batch_id: None,
        result: ToolResult {
            tool_call_id: ToolCallId(id.into()),
            output: ToolOutput::Text { text: text.into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
        finished_at_ms: None,
        tags_v1: None,
        media: Vec::new(),
    })
}
