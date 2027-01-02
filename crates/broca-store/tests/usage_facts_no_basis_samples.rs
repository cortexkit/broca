//! Records the synthetic sample pack of usage facts written without the charge-basis fields,
//! from the bytes the writers actually store: segment and attempt rows from the usage export's
//! `segment_json`, and a System One fact that went through the outbox and its flush into the
//! export.
//!
//! Every input that reaches the bytes is fixed: the export's source instance, the project root,
//! record sequences, clocks and the System One batch identity. The test captures the pack twice,
//! each time into its own fresh databases, and requires the two captures to be byte-identical
//! without normalizing any JSON. With `BROCA_USAGE_FACTS_SAMPLE_DIR` set it also writes the pack,
//! its manifest and its SHA256SUMS into that folder.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use broca_core::billing::attempt::AttemptEvidence;
use broca_core::billing::{BillingEvent, BillingRecord};
use broca_protocol::{
    caller::RunFinishReason,
    request::{GenerationConfig, ModelHandle, ResponseFormat, ToolChoice},
    BindIdentity, RunId, StepId, Usage,
};
use broca_records::record::{AuthSelection, RunConfig};
use broca_store::export_index::SystemOneFactEmission;
use broca_store::system_one::{
    BatchClaim, BatchScope, Claimed, FactContext, Outcome, PaidRecord, StoredOutcome,
};
use broca_store::{SqliteStore, SystemOneStore};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// The export's source instance, fixed so fact ids do not depend on when the store was made.
const SOURCE_INSTANCE: &str = "00000000-0000-4000-8000-00000000b0a5";
const PROJECT_ROOT: &str = "/synthetic/usage-facts-no-basis";
const CREDENTIAL_ID: &str = "apikey:anthropic:synthetic-work";
const RESOLVED_CREDENTIAL_ID: &str = "vault-credential-synthetic-1";
const ACCOUNT_REF: &str = "synthetic-account";
const BASIS_KEYS: [&str; 3] = [
    "charge_basis",
    "charge_basis_mapping_version",
    "charge_basis_overrides",
];

fn selection() -> AuthSelection {
    AuthSelection {
        billing_vault_facts: None,
        auth_method: Some("apikey".into()),
        credential_id: CREDENTIAL_ID.into(),
        account_ref: Some(ACCOUNT_REF.into()),
        resolved_credential_id: Some(RESOLVED_CREDENTIAL_ID.into()),
        vault_request: None,
        account_decision: None,
    }
}

fn run_config(auth_selection: Option<AuthSelection>) -> RunConfig {
    RunConfig {
        global_system: None,
        account_route: None,
        route_decision_id: None,
        served_provider: None,
        account_limit_pause: false,
        turn_directives_v1: None,
        model: ModelHandle::new("anthropic", "claude-synthetic"),
        tools: vec![].into(),
        tool_choice: ToolChoice::Auto,
        generation: GenerationConfig::default(),
        response_format: ResponseFormat::default(),
        provider_options: Value::Null,
        cache_tiers: Value::Null,
        context_epoch: 0,
        renderer_version: 1,
        frozen_render_config: Value::Null,
        auth_selection,
        tools_were_omitted: false,
        budget: None,
        context_limit: None,
        work_class: None,
        variant: None,
        service_tier: None,
        stop_when: vec![],
        context_management: None,
        render_tags: false,
        computed_tags: None,
        trust_id: None,
    }
}

fn session() -> BindIdentity {
    BindIdentity::new(PROJECT_ROOT, "synthetic-harness", "synthetic-session")
}

fn started(seq: u64, run: &str, auth_selection: Option<AuthSelection>) -> BillingRecord {
    BillingRecord {
        seq,
        event: BillingEvent::RunStarted {
            run_id: RunId(run.into()),
            queued_placement_id: None,
            session: session(),
            config: Box::new(run_config(auth_selection)),
            ts_ms: Some(1_790_000_000_000 + seq),
            scope: None,
        },
    }
}

fn step(seq: u64, input_tokens: u64, output_tokens: u64) -> BillingRecord {
    BillingRecord {
        seq,
        event: BillingEvent::StepFinished {
            reply_mid: None,
            step_id: StepId(1),
            written_at_ms: Some(1_790_000_000_000 + seq),
            usage: Usage {
                input_tokens: Some(input_tokens),
                output_tokens: Some(output_tokens),
                ..Usage::default()
            },
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            fallback: Default::default(),
            usage_owned_by_attempt: false,
            credit_details: Default::default(),
        },
    }
}

fn finished(seq: u64) -> BillingRecord {
    BillingRecord {
        seq,
        event: BillingEvent::RunFinished {
            reason: RunFinishReason::Completed,
            ts_ms: Some(1_790_000_000_000 + seq),
            retries_used: 0,
        },
    }
}

fn attempt(seq: u64, outcome: &str, answered: bool) -> AttemptEvidence {
    AttemptEvidence {
        service_tiers: None,
        credit_details: Default::default(),
        seq,
        step_id: 1,
        attempt: 1,
        attempt_id: Some(format!("synthetic-attempt-{seq}")),
        outcome: outcome.into(),
        http_status: answered.then_some(200),
        response_bytes: if answered { 512 } else { 0 },
        content_received: answered,
        sent_at_ms: Some(1_790_000_000_000 + seq),
        recorded_at_ms: 1_790_000_000_000 + seq,
        served_account_ref: None,
        input_transformations: None,
        routed_model: None,
        estimated: Vec::new(),
        stopped_usage: None,
    }
}

/// Every stored export row as `(fact_id, segment_json bytes)`, read from the database file.
fn stored_rows(db: &Path) -> BTreeMap<String, Vec<u8>> {
    let conn = rusqlite::Connection::open(db).unwrap();
    let mut statement = conn
        .prepare("SELECT fact_id, CAST(segment_json AS BLOB) FROM export_facts")
        .unwrap();
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

fn parsed(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

/// The one stored row whose JSON satisfies `pick`.
fn one_row(rows: &BTreeMap<String, Vec<u8>>, pick: impl Fn(&Value) -> bool) -> Vec<u8> {
    let found: Vec<_> = rows.values().filter(|bytes| pick(&parsed(bytes))).collect();
    assert_eq!(found.len(), 1, "expected one matching row");
    found[0].clone()
}

fn of_run(run: &'static str, kind: &'static str) -> impl Fn(&Value) -> bool {
    move |fact| {
        fact["run_id"] == run
            && match kind {
                "attempt" => fact["kind"] == "model_attempt",
                "warm" => fact["warm"] == true,
                _ => fact.get("kind").is_none() && fact.get("warm").is_none(),
            }
    }
}

/// One capture of the pack into fresh databases under `dir`: file name to stored bytes.
fn capture(dir: &Path) -> BTreeMap<&'static str, Vec<u8>> {
    std::fs::create_dir_all(dir).unwrap();
    let db = dir.join("run-index.db");
    {
        // The export mints a random source instance on first open; give it a fixed one.
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE export_meta (
                 id                  INTEGER PRIMARY KEY CHECK (id = 1),
                 source_epoch       INTEGER NOT NULL DEFAULT 1,
                 source_instance_id TEXT NOT NULL,
                 high_water         INTEGER NOT NULL DEFAULT 0
             );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO export_meta (id, source_epoch, source_instance_id, high_water)
             VALUES (1, 1, ?1, 0)",
            [SOURCE_INSTANCE],
        )
        .unwrap();
    }
    let export = SqliteStore::open(&db).unwrap();
    assert_eq!(export.source_instance_id(), SOURCE_INSTANCE);

    // The billed set: one measured step and the attempt that answered it.
    let billed = RunId("billed".into());
    export
        .emit_export_run_with_attempts(
            &[
                started(10, &billed.0, Some(selection())),
                step(30, 1_200, 340),
                finished(40),
            ],
            &billed,
            &[attempt(20, "complete", true)],
        )
        .unwrap();
    // A request that got no answer: its attempt carries no usage at all, which is unknown.
    let unmeasured = RunId("unmeasured".into());
    export
        .emit_export_run_with_attempts(
            &[
                started(110, &unmeasured.0, Some(selection())),
                finished(130),
            ],
            &unmeasured,
            &[attempt(120, "connect_failed", false)],
        )
        .unwrap();
    // A run admitted before its sign-in was chosen, exported the way a session's run is, with
    // its model attempts: the span before the choice sent no request and bills nothing.
    let preselected = RunId("preselected".into());
    export
        .emit_export_run_with_attempts(
            &[
                started(210, &preselected.0, None),
                BillingRecord {
                    seq: 220,
                    event: BillingEvent::AuthRefrozen {
                        replacement_admission_id: None,
                        ts_ms: Some(1_790_000_000_220),
                        auth_selection: selection(),
                    },
                },
                step(230, 800, 90),
                finished(240),
            ],
            &preselected,
            &[attempt(225, "complete", true)],
        )
        .unwrap();
    // A cache warm re-sending the run's step, billed as its own fact.
    let warmed = RunId("warmed".into());
    export
        .emit_export_run(
            &[
                started(310, &warmed.0, Some(selection())),
                step(320, 900, 60),
                finished(330),
                BillingRecord {
                    seq: 340,
                    event: BillingEvent::Warmed {
                        source_payer: None,
                        admission_id: None,
                        run_id: warmed.clone(),
                        step_id: StepId(1),
                        usage: Usage {
                            input_tokens: Some(4),
                            cached_input_tokens: Some(900),
                            output_tokens: Some(1),
                            ..Usage::default()
                        },
                        sent_at_ms: 1_790_000_000_340,
                        envelope: None,
                        credit_details: Default::default(),
                        trigger: None,
                    },
                },
            ],
            &warmed,
        )
        .unwrap();

    // A paid System One item goes through the outbox, as the service records it, then its
    // flush into the export.
    let outbox = SystemOneStore::open(dir.join("system-one.db")).unwrap();
    let scope = BatchScope::Flow {
        flow_id: "synthetic-flow".into(),
    };
    assert_eq!(
        outbox
            .claim(&BatchClaim {
                role: "classifier",
                batch_id: "synthetic-paid",
                model: "typesafe/jev-1.13.0",
                identity: "{}",
                body_digest: "synthetic-digest",
                frozen_row: "{}",
                trust_id: None,
                scope: &scope,
                ceiling_nanos: None,
                owner: "synthetic-process",
                now_ms: 1_790_000_000_400,
            })
            .unwrap(),
        Claimed::Fresh
    );
    let context = FactContext {
        source_instance_id: SOURCE_INSTANCE.into(),
        provider: "typesafe".into(),
        model: "jev-1.13.0".into(),
        auth_selection: Some("apikey:typesafe:synthetic".into()),
        account_ref: Some("synthetic".into()),
        spend_nanos: 4_200,
    };
    assert!(outbox
        .record_paid(
            "classifier",
            "synthetic-paid",
            "synthetic-process",
            &StoredOutcome {
                index: 0,
                outcome: Outcome::Answered("{}".into()),
                input_tokens: Some(100),
                output_tokens: Some(3),
            },
            &PaidRecord {
                spend_nanos: 4_200,
                now_ms: 1_790_000_000_410,
                fact: Some(&context),
            },
        )
        .unwrap());
    let pending = outbox.pending_facts().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        export.emit_system_one_fact(&pending[0].fact).unwrap(),
        SystemOneFactEmission::Inserted
    );
    outbox.acknowledge_fact(&pending[0].fact.fact_id).unwrap();
    assert!(outbox.pending_facts().unwrap().is_empty());
    drop(outbox);
    drop(export);

    let rows = stored_rows(&db);
    let pack = BTreeMap::from([
        (
            "billed.segment.json",
            one_row(&rows, of_run("billed", "segment")),
        ),
        (
            "billed.model_attempt.json",
            one_row(&rows, of_run("billed", "attempt")),
        ),
        (
            "unmeasured.model_attempt.json",
            one_row(&rows, of_run("unmeasured", "attempt")),
        ),
        (
            "preselection.segment.json",
            one_row(&rows, |fact| {
                fact["run_id"] == "preselected" && fact["usage"] == json!({})
            }),
        ),
        (
            "warm.segment.json",
            one_row(&rows, of_run("warmed", "warm")),
        ),
        (
            "system_one.paid.json",
            one_row(&rows, |fact| fact["kind"] == "system_one"),
        ),
    ]);
    check(&pack);
    pack
}

/// What the pack must show, checked on the stored bytes themselves.
fn check(pack: &BTreeMap<&'static str, Vec<u8>>) {
    let fact = |name: &str| parsed(&pack[name]);
    for (name, bytes) in pack {
        let value = parsed(bytes);
        for key in BASIS_KEYS {
            assert!(value.get(key).is_none(), "{name} carries {key}: {value}");
        }
    }
    for name in [
        "billed.segment.json",
        "billed.model_attempt.json",
        "warm.segment.json",
    ] {
        let value = fact(name);
        assert_eq!(value["auth_selection"], CREDENTIAL_ID, "{name}");
        assert_eq!(
            value["resolved_credential_id"], RESOLVED_CREDENTIAL_ID,
            "{name}"
        );
        assert_eq!(value["account_ref"], ACCOUNT_REF, "{name}");
    }
    // The set: the segment is counted in its attempt, whose one share names it, with the same
    // nonzero usage. A reader prices the attempt and records the segment without pricing it.
    let segment = fact("billed.segment.json");
    let attempt = fact("billed.model_attempt.json");
    assert_eq!(segment["usage_in_attempts"], true);
    let shares = attempt["usage_by_model"].as_array().unwrap();
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0]["segment_fact_id"], segment["fact_id"]);
    assert_eq!(shares[0]["usage"], segment["usage"]);
    assert_eq!(
        segment["usage"],
        json!({"input_tokens": 1_200, "output_tokens": 340})
    );
    let unmeasured = fact("unmeasured.model_attempt.json");
    assert_eq!(unmeasured["outcome"], "connect_failed");
    assert!(unmeasured.get("usage_by_model").is_none(), "{unmeasured}");
    let empty = fact("preselection.segment.json");
    assert_eq!(empty["auth_selection"], Value::Null);
    assert_eq!(empty["usage"], json!({}));
    // No request reached a provider before the sign-in was chosen, so the segment is counted
    // in attempts (none) rather than read as one call with unknown usage.
    assert_eq!(empty["usage_in_attempts"], true, "{empty}");
    let warm = fact("warm.segment.json");
    assert_eq!(warm["warm"], true);
    assert!(warm.get("usage_in_attempts").is_none(), "{warm}");
    assert_eq!(warm["usage"]["input_tokens"], 4);
    let system_one = fact("system_one.paid.json");
    assert_eq!(system_one["kind"], "system_one");
    assert_eq!(system_one["auth_selection"], "apikey:typesafe:synthetic");
    assert_eq!(system_one["account_ref"], "synthetic");
    assert_eq!(
        system_one["usage"],
        json!({"input_tokens": 100, "output_tokens": 3})
    );
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The manifest: which files form a set, which stand alone, and how to regenerate them.
fn manifest(pack: &BTreeMap<&'static str, Vec<u8>>) -> Vec<u8> {
    let files: serde_json::Map<String, Value> = pack
        .iter()
        .map(|(name, bytes)| ((*name).to_string(), json!(sha256(bytes))))
        .collect();
    let manifest = json!({
        "format": "usage-facts-no-basis-v1",
        "feature_floor": "usage-facts/v1",
        "description": "Synthetic usage facts as broca stores them without charge_basis, \
            charge_basis_mapping_version or charge_basis_overrides. Each file holds the exact \
            segment_json bytes of one stored export row.",
        "sets": [{
            "name": "billed",
            "files": ["billed.segment.json", "billed.model_attempt.json"],
            "rule": "The segment has usage_in_attempts true and the attempt's only usage share \
                names it by segment_fact_id. Price the attempt and record the segment without \
                pricing it, in either reading order: the set is one charge, from the attempt."
        }],
        "independent_inputs": {
            "unmeasured.model_attempt.json": "A request that got no answer: no usage shares, \
                so its usage is unknown, not zero.",
            "preselection.segment.json": "The span of a run before its sign-in was chosen: \
                no credential and empty usage. No request reached a provider in it, so it is \
                marked usage_in_attempts true with no attempt sharing it: record it, price \
                nothing.",
            "warm.segment.json": "One cache warm, priced from its own usage.",
            "system_one.paid.json": "A paid System One item, through the outbox and its flush."
        },
        "sha256": files,
        "regenerate": "BROCA_USAGE_FACTS_SAMPLE_DIR=<folder> cargo nextest run --locked \
            -p broca-store -E 'test(=usage_facts_written_without_the_charge_basis_reproduce_byte_for_byte)'. \
            The recorder captures twice into fresh databases and fails unless both captures are \
            byte-identical."
    });
    let mut bytes = serde_json::to_vec_pretty(&manifest).unwrap();
    bytes.push(b'\n');
    bytes
}

fn scratch(name: &str) -> PathBuf {
    let dir = broca_test_support::scratch_root().join(format!(
        "usage-facts-no-basis-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn usage_facts_written_without_the_charge_basis_reproduce_byte_for_byte() {
    let (first_dir, second_dir) = (scratch("first"), scratch("second"));
    let first = capture(&first_dir);
    let second = capture(&second_dir);
    assert_eq!(
        first, second,
        "two isolated captures must store the same bytes"
    );
    std::fs::remove_dir_all(first_dir).unwrap();
    std::fs::remove_dir_all(second_dir).unwrap();

    let Some(out) = std::env::var_os("BROCA_USAGE_FACTS_SAMPLE_DIR") else {
        return;
    };
    let out = PathBuf::from(out);
    std::fs::create_dir_all(&out).unwrap();
    let mut files = first;
    let manifest = manifest(&files);
    files.insert("manifest.json", manifest);
    let mut sums = String::new();
    for (name, bytes) in &files {
        std::fs::write(out.join(name), bytes).unwrap();
        sums.push_str(&format!("{}  {name}\n", sha256(bytes)));
    }
    std::fs::write(out.join("SHA256SUMS"), sums).unwrap();
}
