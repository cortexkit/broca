use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::request::Tool;
use broca_protocol::ToolCallId;
use broca_records::record::PlanManifest;
use broca_session_loop::parts::{MemoryParts, Parts};
use broca_session_loop::run::manifest_parts;
use broca_session_store::backend::{
    BackendError, MemoryBackend, SessionAddr, SessionBackend, Version,
};
use broca_session_store::codec::{Digest, Id128};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    PartKind, PartRef, Record, RefreshApplied, RunEnd, SessionRefresh, StepStart, ToolIntent,
};
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};
use serde_json::{json, Value};

use super::Targets;
use crate::stop_all::StopTarget;
use crate::store_actor::tests::{bind, executor};
use crate::store_actor::StoreActor;

/// A `MemoryBackend` that counts how many times a log's bytes are read from storage, so the
/// fast paths' skips are checked directly rather than inferred.
struct ReadCounter {
    inner: MemoryBackend,
    log_reads: Arc<AtomicUsize>,
}

impl SessionBackend for ReadCounter {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        self.inner.require_features(features)
    }

    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.inner.write_head(s, head, expected, next).await
    }

    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.create_log(s, log, at).await
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.log_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_log(s, log, range).await
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.inner.log_end(s, log).await
    }

    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError> {
        self.inner
            .append_log(s, log, bytes, expected_end, at, barrier)
            .await
    }

    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.truncate_log(s, log, to, expected_end, at).await
    }

    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_log(s, log, at).await
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.put_object(s, name, bytes, at).await
    }

    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.sync_objects(s, change, at).await
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_object(s, name).await
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        self.inner.object_size(s, name).await
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_object_range(s, name, range).await
    }

    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_object(s, name, at).await
    }

    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_change(s, change, at).await
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.inner.delete_session(s, at).await
    }

    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.inner.put_setup(name, bytes).await
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_setup(name).await
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.inner.list_setup().await
    }
}

fn tool(name: &str, module: &str) -> Tool {
    Tool {
        name: name.to_owned(),
        description: String::new(),
        input_schema: json!({"type": "object"}).into(),
        module: Some(module.to_owned()),
        execution_mode: Default::default(),
        reply: None,
    }
}

fn route_item(provider: &str, values: &[(&str, &str)]) -> Value {
    json!({
        "provider": provider,
        "params": {},
        "routes": {
            "argument": "machine",
            "description": "Computer to run on",
            "values": values
                .iter()
                .map(|(value, target)| json!({"value": value, "provider": target}))
                .collect::<Vec<_>>(),
        },
    })
}

fn manifest(plan: Value, tools: Vec<Tool>) -> PlanManifest {
    let route_providers: Vec<String> = plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item.get("routes").is_some())
        .filter_map(|item| item["provider"].as_str().map(str::to_owned))
        .collect();
    serde_json::from_value(json!({
        "plan": plan.to_string(),
        "plan_identity": "fixture",
        "composition_digest": "fixture",
        "route_providers": route_providers,
        "fetches": [],
        "tools": tools,
        "system_text": "",
        "system_digest": "fixture",
        "join_version": 1,
        "role_versions": {},
    }))
    .unwrap()
}

fn target(provider: &str, peer: Option<&str>, module: &str, session_identity: bool) -> StopTarget {
    StopTarget {
        provider: provider.to_owned(),
        peer: peer.map(str::to_owned),
        module: module.to_owned(),
        session_identity,
    }
}

/// Builds a run's ledger records around `Runs`' input messages: `Runs` keeps message ordinals
/// and `mid`s consistent for the run's `Input`/`EntryFacts` pair, while steps, refreshes and
/// tool intents are placed at the exact order a scenario needs them in.
struct Script {
    runs: Runs,
    records: Vec<Record>,
}

impl Script {
    fn new() -> Self {
        let shape = Shape {
            messages: 64,
            runs: 1,
            calls_per_1000: 0,
            tool_result_bytes: 32,
            assistant_text_bytes: 16,
            input_text_bytes: 16,
            input_keys: 1,
        };
        Self {
            runs: Runs::new(&shape, 0),
            records: Vec::new(),
        }
    }

    fn start_run(
        &mut self,
        run_id: &str,
        manifest: &PlanManifest,
        mid_run_apply: bool,
        parts: &mut MemoryParts,
    ) {
        let mut batches = self.runs.start(run_id);
        let Record::RunStart(start) = &mut batches[0][0] else {
            panic!("a run's opening batch starts with its RunStart");
        };
        let mut setup = Vec::new();
        let rest = manifest_parts(manifest, parts, &mut setup).unwrap();
        start.setup = setup;
        start.run_choices =
            Some(json!({"manifest": rest, "config": {"mid_run_apply": mid_run_apply}}));
        for batch in batches {
            self.records.extend(batch);
        }
    }

    fn step(&mut self, run_id: &str, step_id: u64) {
        self.records.push(Record::StepStart(StepStart {
            answer_check: None,
            run_id: run_id.to_owned(),
            step_id,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        }));
    }

    fn apply(
        &mut self,
        generation: u64,
        manifest: &PlanManifest,
        at_step: Option<u64>,
        parts: &mut MemoryParts,
    ) {
        let mut setup = Vec::new();
        let stored = manifest_parts(manifest, parts, &mut setup).unwrap();
        self.records.push(Record::SessionRefresh(SessionRefresh {
            generation,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            run_in_progress: at_step.is_some(),
            applies_from_next_run: false,
            setup,
            manifest: stored,
            selection: None,
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
            model_timing: None,
        }));
        self.refresh_applied(generation, at_step);
    }

    fn refresh_applied(&mut self, generation: u64, at_step: Option<u64>) {
        self.records.push(Record::RefreshApplied(RefreshApplied {
            generation,
            applied_by: "fold".into(),
            manifest_digest: format!("digest-{generation}"),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step,
            removals: Vec::new(),
        }));
    }

    fn call(
        &mut self,
        run_id: &str,
        tool: Option<&str>,
        module_id: Option<&str>,
        route_value: Option<&str>,
    ) {
        self.raw_call(
            run_id,
            tool,
            module_id,
            route_value.map(|value| json!({"argument": "machine", "value": value})),
        );
    }

    fn raw_call(
        &mut self,
        run_id: &str,
        tool: Option<&str>,
        module_id: Option<&str>,
        route: Option<Value>,
    ) {
        let n = self.records.len();
        self.records.push(Record::ToolIntent(ToolIntent {
            run_id: run_id.to_owned(),
            batch_id: format!("batch-{run_id}-{n}"),
            tool_call_id: ToolCallId(format!("call-{run_id}-{n}")),
            tool_name: tool.map(str::to_owned),
            module_id: module_id.map(str::to_owned),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(format!("key-{run_id}-{n}")),
            approval_digest: None,
            dispatched_at_ms: Some(1),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: route.map(Into::into),
            wake_at_ms: None,
        }));
    }

    fn end_run(&mut self, run_id: &str) {
        self.records.push(Record::RunEnd(RunEnd {
            run_id: run_id.to_owned(),
            reason: RunFinishReason::Cancelled,
            usage: None,
            ts_ms: Some(1),
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }));
    }
}

struct PartReads {
    inner: MemoryParts,
    watch: Digest,
    watched_reads: Arc<AtomicUsize>,
}

impl Parts for PartReads {
    fn put(&mut self, kind: PartKind, value: &Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<Value, String> {
        if part.digest == self.watch {
            self.watched_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(part)
    }
}

async fn actor_with(
    script: Script,
    parts: Box<dyn Parts>,
) -> (StoreActor<ReadCounter>, Arc<AtomicUsize>) {
    let log_reads = Arc::new(AtomicUsize::new(0));
    let backend = ReadCounter {
        inner: MemoryBackend::default(),
        log_reads: Arc::clone(&log_reads),
    };
    let key = bind();
    let addr = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(backend, addr, triple, &deployment, true)
        .await
        .unwrap();
    if !script.records.is_empty() {
        session.append(&script.records, true).await.unwrap();
    }
    let actor = StoreActor::new(key, session, Arc::new(executor(vec![], None)), parts);
    (actor, log_reads)
}

impl Script {
    fn take_records(&mut self) -> Vec<Record> {
        std::mem::take(&mut self.records)
    }
}

#[tokio::test]
async fn a_peer_called_only_under_an_intermediate_plan_is_still_asked() {
    // A has no routes. B adds routes and a local-only module, and a call goes to B's "laptop"
    // peer while B's other routes stay unused. C removes the routes again.
    let a = manifest(
        json!({"tool_items": [{"provider": "local-start"}]}),
        vec![tool("shell", "local-start")],
    );
    let b = manifest(
        json!({"tool_items": [
            {"provider": "intermediate-local"},
            route_item("aft", &[("laptop", "fed:peer-laptop:aft"), ("desktop", "fed:peer-desktop:aft")]),
            route_item("unused-provider", &[("unused-peer", "fed:unused:unused-provider")]),
        ]}),
        vec![tool("shell", "intermediate-local"), tool("read", "aft")],
    );
    let c = manifest(
        json!({"tool_items": [{"provider": "local-current"}]}),
        vec![tool("shell", "local-current")],
    );
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &a, true, &mut parts);
    script.step("run-1", 1);
    script.step("run-1", 2);
    script.apply(1, &b, Some(2), &mut parts);
    script.call(
        "run-1",
        Some("read"),
        Some("fed:peer-laptop:aft"),
        Some("laptop"),
    );
    // A local call under B: B's own local module must not join either local list.
    script.call("run-1", Some("shell"), Some("intermediate-local"), None);
    script.step("run-1", 3);
    script.apply(2, &c, Some(3), &mut parts);
    let first_records = script.take_records();

    // A second run, whose own intermediate plan E calls a different peer.
    let d = manifest(
        json!({"tool_items": [{"provider": "local-run2"}]}),
        vec![tool("shell", "local-run2")],
    );
    let e = manifest(
        json!({"tool_items": [route_item("run2-prov", &[("run2-peer", "fed:run2:peer")])]}),
        vec![tool("run2-tool", "run2-prov")],
    );
    script.end_run("run-1");
    script.start_run("run-2", &d, true, &mut parts);
    script.step("run-2", 1);
    script.step("run-2", 2);
    script.apply(3, &e, Some(2), &mut parts);
    script.call(
        "run-2",
        Some("run2-tool"),
        Some("fed:run2:peer"),
        Some("run2-peer"),
    );
    script.step("run-2", 3);
    script.apply(4, &c, Some(3), &mut parts);
    script.end_run("run-2");
    let second_records = script.take_records();

    let (mut actor, _reads) = actor_with(
        Script {
            runs: script.runs,
            records: first_records,
        },
        Box::new(parts),
    )
    .await;

    // While `run-1` is the latest run, both without `run_id` and for `run-1` itself.
    let expected_run_1 = vec![
        target("local-start", None, "local-start", false),
        target("aft", Some("laptop"), "fed:peer-laptop:aft", false),
        target("local-current", None, "local-current", false),
    ];
    assert_eq!(actor.modules_to_stop(None).await.unwrap(), expected_run_1);
    assert_eq!(
        actor.modules_to_stop(Some("run-1")).await.unwrap(),
        expected_run_1
    );

    // Once `run-2` is the latest run, an older named `run-1` still sees its own called peer
    // and not `run-2`'s, and `run-2` sees its own and not `run-1`'s. The plan in force is C.
    actor.session.append(&second_records, true).await.unwrap();
    assert_eq!(
        actor.modules_to_stop(Some("run-1")).await.unwrap(),
        expected_run_1,
        "an older named run is addressed by its own records and frozen plan"
    );
    let expected_run_2 = vec![
        target("local-run2", None, "local-run2", false),
        target("run2-prov", Some("run2-peer"), "fed:run2:peer", false),
        target("local-current", None, "local-current", false),
    ];
    assert_eq!(
        actor.modules_to_stop(Some("run-2")).await.unwrap(),
        expected_run_2
    );
    assert_eq!(actor.modules_to_stop(None).await.unwrap(), expected_run_2);
}

#[tokio::test]
async fn each_routed_call_uses_the_manifest_at_its_own_sequence() {
    let a = manifest(
        json!({"tool_items": [route_item("prov-a", &[("step1", "fed:a:step1"), ("laptop", "fed:a:laptop")])]}),
        vec![tool("t", "prov-a")],
    );
    // B makes the selected peer's module share session identity through compaction; C and D do not.
    let b = manifest(
        json!({
            "compaction_item": {"provider": "fed:b:desktop"},
            "tool_items": [route_item("prov-b", &[
                ("laptop", "fed:b:laptop"),
                ("desktop", "fed:b:desktop"),
                ("still-b", "fed:b:still"),
            ])],
        }),
        vec![tool("t", "prov-b")],
    );
    let c = manifest(
        json!({"tool_items": [route_item("prov-c", &[
            ("laptop", "fed:c:laptop"),
            ("repeat-c", "fed:c:repeat"),
        ])]}),
        vec![tool("t", "prov-c")],
    );
    let d = manifest(
        json!({"tool_items": [route_item("prov-d", &[
            ("d-peer", "fed:d:peer"),
            ("here", "prov-d"),
            ("cur-only", "fed:d:cur-only"),
        ])]}),
        vec![tool("t", "prov-d")],
    );
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &a, true, &mut parts);
    script.step("run-1", 1);
    script.call("run-1", Some("t"), Some("fed:a:step1"), Some("step1"));

    // Step 2 starts under A; B's RefreshApplied lands after StepStart(2) but before B's call.
    // The call between them must still read A, not B (which boundary_seq or step matching picks).
    script.step("run-1", 2);
    script.call("run-1", Some("t"), Some("fed:a:laptop"), Some("laptop"));
    script.apply(1, &b, Some(2), &mut parts);
    script.call("run-1", Some("t"), Some("fed:b:laptop"), Some("laptop"));
    script.call("run-1", Some("t"), Some("fed:b:desktop"), Some("desktop"));

    script.step("run-1", 3);
    script.call("run-1", Some("t"), Some("fed:b:still"), Some("still-b"));
    script.apply(2, &c, Some(3), &mut parts);
    script.call("run-1", Some("t"), Some("fed:c:laptop"), Some("laptop"));

    // A repeated start of step 3 and a second apply whose at_step is again 3: only apply_seq
    // separates the calls before and after the second apply.
    script.step("run-1", 3);
    script.call("run-1", Some("t"), Some("fed:c:repeat"), Some("repeat-c"));
    script.apply(3, &d, Some(3), &mut parts);
    script.call("run-1", Some("t"), Some("fed:d:peer"), Some("d-peer"));

    let (actor, _reads) = actor_with(script, Box::new(parts)).await;
    let expected = vec![
        // Local modules: RunStart's and current plan's, never intermediate plans'.
        target("prov-a", None, "prov-a", false),
        target("prov-a", Some("step1"), "fed:a:step1", false),
        target("prov-a", Some("laptop"), "fed:a:laptop", false),
        target("prov-b", Some("laptop"), "fed:b:laptop", false),
        target("prov-b", Some("desktop"), "fed:b:desktop", true),
        target("prov-b", Some("still-b"), "fed:b:still", false),
        target("prov-c", Some("laptop"), "fed:c:laptop", false),
        target("prov-c", Some("repeat-c"), "fed:c:repeat", false),
        // `d-peer` is also a route of current plan D; it appears once.
        target("prov-d", Some("d-peer"), "fed:d:peer", false),
        target("prov-d", None, "prov-d", false),
        target("prov-d", Some("cur-only"), "fed:d:cur-only", false),
    ];
    assert_eq!(
        actor.modules_to_stop(Some("run-1")).await.unwrap(),
        expected
    );
}

async fn assert_refused(name: &str, a: &PlanManifest, add: impl FnOnce(&mut Script)) {
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", a, false, &mut parts);
    script.step("run-1", 1);
    add(&mut script);
    let (actor, _reads) = actor_with(script, Box::new(parts)).await;
    assert!(actor.modules_to_stop(None).await.is_err(), "{name}");
}

#[tokio::test]
async fn unreadable_evidence_is_refused_not_dropped() {
    let a = manifest(
        json!({"tool_items": [route_item("prov", &[("laptop", "fed:prov:laptop")])]}),
        vec![tool("read", "prov")],
    );
    assert_refused("unreadable tool_route", &a, |script| {
        script.raw_call(
            "run-1",
            Some("read"),
            Some("fed:prov:laptop"),
            Some(json!({"argument": 42})),
        );
    })
    .await;
    assert_refused("routed intent without module_id", &a, |script| {
        script.raw_call(
            "run-1",
            Some("read"),
            None,
            Some(json!({"argument": "machine", "value": "laptop"})),
        );
    })
    .await;
    assert_refused(
        "routed intent whose tool is not in the manifest",
        &a,
        |script| {
            script.raw_call(
                "run-1",
                Some("other"),
                Some("fed:prov:laptop"),
                Some(json!({"argument": "machine", "value": "laptop"})),
            );
        },
    )
    .await;
    assert_refused("routed intent without tool_name", &a, |script| {
        script.raw_call(
            "run-1",
            None,
            Some("fed:prov:laptop"),
            Some(json!({"argument": "machine", "value": "laptop"})),
        );
    })
    .await;

    // A mid-run apply whose manifest acceptance is missing fails the applies read, even when
    // the run started with no routes and the run's calls themselves are unreadable.
    let plain = manifest(
        json!({"tool_items": [{"provider": "local-a"}]}),
        vec![tool("shell", "local-a")],
    );
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &plain, true, &mut parts);
    script.step("run-1", 2);
    script.refresh_applied(77, Some(2));
    script.raw_call("run-1", None, None, Some(json!("garbage")));
    let (actor, _reads) = actor_with(script, Box::new(parts)).await;
    assert!(actor.modules_to_stop(None).await.is_err());
}

#[tokio::test]
async fn fast_paths_skip_unneeded_applies_reads_and_record_walks() {
    let plain = manifest(
        json!({"tool_items": [{"provider": "local-a"}]}),
        vec![tool("shell", "local-a")],
    );

    // `run-1` declares mid-run applies and keeps its start in memory with no RefreshApplied at a
    // step: `mid_run_applies` is not read, and with no routes the run's records are not walked
    // either (a broken tool_route in them is never reached).
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &plain, true, &mut parts);
    script.step("run-1", 1);
    script.raw_call(
        "run-1",
        Some("shell"),
        Some("local-a"),
        Some(json!("broken")),
    );
    let (actor, reads) = actor_with(script, Box::new(parts)).await;
    reads.store(0, Ordering::SeqCst);
    assert_eq!(
        actor.modules_to_stop(None).await.unwrap(),
        vec![target("local-a", None, "local-a", false)]
    );
    assert_eq!(
        reads.load(Ordering::SeqCst),
        0,
        "no log read on the fast path"
    );

    // Without `mid_run_apply` declared on RunStart, even an at_step RefreshApplied cannot be a
    // mid-run apply of this run, so `mid_run_applies` is not consulted.
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &plain, false, &mut parts);
    script.refresh_applied(9, Some(99));
    script.raw_call(
        "run-1",
        Some("shell"),
        Some("local-a"),
        Some(json!("broken")),
    );
    let (actor, reads) = actor_with(script, Box::new(parts)).await;
    reads.store(0, Ordering::SeqCst);
    assert_eq!(
        actor.modules_to_stop(None).await.unwrap(),
        vec![target("local-a", None, "local-a", false)]
    );
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    // An apply did happen, so `mid_run_applies` is read; but it brought no routes, so the run's
    // records still aren't walked (the broken tool_route would fail if they were).
    let applied_no_routes = manifest(
        json!({"tool_items": [{"provider": "local-applied"}]}),
        vec![tool("shell", "local-applied")],
    );
    let mut parts = MemoryParts::default();
    let mut script = Script::new();
    script.start_run("run-1", &plain, true, &mut parts);
    script.step("run-1", 1);
    script.step("run-1", 2);
    script.apply(1, &applied_no_routes, Some(2), &mut parts);
    script.raw_call("run-1", None, None, Some(json!({"argument": 1})));
    let tools_part = parts
        .put(
            PartKind::Tools,
            &serde_json::to_value(&applied_no_routes.tools).unwrap(),
        )
        .unwrap()
        .digest;
    let applied_part_reads = Arc::new(AtomicUsize::new(0));
    let counted = PartReads {
        inner: parts,
        watch: tools_part,
        watched_reads: Arc::clone(&applied_part_reads),
    };
    let (actor, _reads) = actor_with(script, Box::new(counted)).await;
    applied_part_reads.store(0, Ordering::SeqCst);
    assert_eq!(
        actor.modules_to_stop(None).await.unwrap(),
        vec![
            target("local-a", None, "local-a", false),
            target("local-applied", None, "local-applied", false),
        ]
    );
    assert!(
        applied_part_reads.load(Ordering::SeqCst) > 0,
        "the applied manifest was resolved"
    );
}

#[tokio::test]
async fn an_empty_session_has_nothing_to_stop() {
    let (actor, reads) = actor_with(Script::new(), Box::new(MemoryParts::default())).await;
    assert_eq!(actor.modules_to_stop(None).await.unwrap(), Vec::new());
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}

#[test]
fn targets_deduplicate_by_provider_and_peer_and_keep_same_name_cases() {
    let manifest = manifest(
        json!({"tool_items": [
            route_item("aft", &[
                ("laptop", "fed:p1:aft"),
                ("here", "aft"),
                ("shared-route", "fed:shared:mod"),
            ]),
            route_item("alt-provider", &[
                ("laptop", "fed:p1:alt"),
                ("same-target", "fed:shared:mod"),
            ]),
        ]}),
        vec![
            tool("a", "aft"),
            tool("b", "alt-provider"),
            tool("c", "prefrontal-core"),
        ],
    );
    let mut targets = Targets::default();
    let identity = targets.add_tools(&manifest).unwrap();
    targets.add_routes(&manifest, &identity).unwrap();

    // Same (provider, peer) again, through any module spelling, is one entry.
    targets.add("aft", Some("laptop"), "fed:p1:aft", &identity);
    targets.add("aft", None, "another-module-id", &identity);
    // A renamed module's two ids are one provider on this computer.
    targets.add("prefrontal", None, "prefrontal", &identity);
    // Same provider on a second peer is another entry, even with the same dispatch module id.
    targets.add("aft", Some("desktop"), "fed:p1:aft", &identity);
    // Same peer name for another provider is another entry.
    targets.add(
        "alt-provider",
        Some("shared-route"),
        "fed:other:mod",
        &identity,
    );

    assert_eq!(
        targets.0,
        vec![
            target("aft", None, "aft", false),
            target("alt-provider", None, "alt-provider", false),
            target("prefrontal-core", None, "prefrontal-core", false),
            target("aft", Some("laptop"), "fed:p1:aft", false),
            target("aft", Some("shared-route"), "fed:shared:mod", false),
            target("alt-provider", Some("laptop"), "fed:p1:alt", false),
            // Shares its dispatch module with `("aft", Some("shared-route"))`, different key.
            target("alt-provider", Some("same-target"), "fed:shared:mod", false),
            target("aft", Some("desktop"), "fed:p1:aft", false),
            target("alt-provider", Some("shared-route"), "fed:other:mod", false),
        ]
    );
}
