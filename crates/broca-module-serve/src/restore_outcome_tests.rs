//! Wire observations across a stopped exchange and a registered start, without a daemon.

use std::{
    collections::BTreeSet,
    fs,
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
    sync::Arc,
};

use broca_session_store::keys::Cipher;
use serde_json::{json, Value};

use super::rig::{snapshot, Attempt, Rig};
use crate::store_replacement::{
    candidate::{KeyStatus, PreparationKeys},
    command::UndoOutcome,
};

#[path = "restore_outcome_tests/diagnose.rs"]
mod diagnose;
#[path = "restore_outcome_tests/fixture.rs"]
mod fixture;
#[path = "restore_outcome_tests/missing_storage_key.rs"]
mod missing_storage_key;
#[path = "restore_outcome_tests/probes.rs"]
mod probes;
#[path = "restore_outcome_tests/samples.rs"]
mod samples;
#[path = "restore_outcome_tests/script.rs"]
mod script;
#[path = "restore_outcome_tests/switches.rs"]
mod switches;
#[path = "restore_outcome_tests/wire.rs"]
mod wire;

use samples::{Outcomes, Sample};
use script::Script;
use wire::{set_clock, Wire};

const START: u64 = 1_900_000_235_000;
const TEN_MINUTES: u64 = 600_000;
const OWNER: &str = "owner";
const SEND: &str = "session.send";
const HEAD: &str = "session.head";

fn backup(rig: &Rig) {
    prepare_backup(rig, &rig.live());
}

fn prepare_backup(rig: &Rig, class: &Path) {
    let files = snapshot(class);
    assert!(
        files.keys().any(|name| name.starts_with("heads/")),
        "the ordinary sends must have created durable chats"
    );
    for (name, bytes) in files {
        let file = rig.entry().join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, bytes).unwrap();
    }
    rig.seal();
}

fn send(id: &str, text: &str, first: bool) -> Value {
    let mut params = json!({"send_id":id,"prompt":text,"model":{"provider":"fake","model":"fake"}});
    if first {
        params["session_class"] = json!("head");
    }
    params
}

fn accepted(reply: &Sample) -> Value {
    assert_eq!(reply.frame, "response", "{reply:?}");
    reply.result()
}

fn run(reply: &Sample) -> String {
    accepted(reply)["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a run ID: {reply:?}"))
        .into()
}

async fn finish(wire: &mut Wire, channel: u16, run: &str) -> Sample {
    broca_test_support::wait_for(
        "synthetic run to finish",
        async {
            loop {
                let reply = wire
                    .call(
                        channel,
                        OWNER,
                        "run_result",
                        "run.result",
                        json!({"run_id":run}),
                    )
                    .await;
                if matches!(
                    reply.result()["state"].as_str(),
                    Some("completed" | "interrupted" | "cancelled" | "error")
                ) {
                    return reply;
                }
                tokio::task::yield_now().await;
            }
        },
        || run.to_owned(),
    )
    .await
}

async fn pass_time(
    rig: &Rig,
    cipher: Cipher,
    script: &Arc<Script>,
    clock: &mut u64,
    outcomes: &mut Outcomes,
) -> Wire {
    let before = script.calls();
    let wire = Wire::start(&rig.state, cipher, script).await;
    let checkpoint = wire.checkpoint;
    *clock += TEN_MINUTES;
    wire.advance(&rig.state, *clock);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(600)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    wire.close().await;
    let wire = Wire::start(&rig.state, cipher, script).await;
    assert_eq!(
        wire.checkpoint, checkpoint,
        "ordinary restart must load the same committed send list"
    );
    outcomes.check(
        "startup and elapsed time must not request work",
        "all chats",
        script.calls() == before,
        &[],
    );
    wire
}

fn keys(cipher: Cipher) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(wire::key(cipher)),
        status: KeyStatus::Settled,
        absent: Default::default(),
    }
}

#[test]
fn record_restore_outcome_samples_never_enables_a_source_with_confirmed_destination() {
    on_fixture_thread(|| {
        let mut outcomes = Outcomes::default();
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            for (case, switch) in [
                ("chat exchange", None),
                ("fresh root, destination present", Some(true)),
                ("fresh root, destination absent", Some(false)),
            ] {
                // A fixture failure in one independent store must not prevent recording the
                // other cipher or the other coordinator decision.
                let result = catch_unwind(AssertUnwindSafe(|| {
                    runtime().block_on(async {
                        if let Some(present) = switch {
                            switches::scenario(cipher, present, &mut outcomes).await;
                        } else {
                            scenario(cipher, false, &mut outcomes).await;
                        }
                    });
                }));
                if let Err(failure) = result {
                    let text = failure
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| failure.downcast_ref::<&str>().copied())
                        .unwrap_or("fixture panic");
                    outcomes.check(
                        &format!("{cipher:?}, {case}: {text}"),
                        "fixture",
                        false,
                        &[],
                    );
                }
            }
        }
        outcomes.finish("once");
    });
}

#[test]
fn second_place_records_new_outcomes_for_previously_taken_back_addresses() {
    on_fixture_thread(|| {
        let mut outcomes = Outcomes::default();
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            runtime().block_on(scenario(cipher, true, &mut outcomes));
        }
        outcomes.finish("again");
    });
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn on_fixture_thread(run: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(12 * 1024 * 1024)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

async fn scenario(cipher: Cipher, check_second_place: bool, outcomes: &mut Outcomes) {
    let source = Rig::new(false);
    let origin = Arc::new(Script::default());
    let mut origin_clock = START;
    set_clock(&source.state, origin_clock);
    let mut wire = Wire::start(&source.state, cipher, &origin).await;
    let chats = fixture::populate(&source, &mut wire, &origin, &mut origin_clock).await;
    let before = probes::initial(&mut wire, &chats).await;
    let before_cursor = wire.cursor("quick").await;
    wire.close().await;

    let mut rig = Rig::new(false);
    prepare_backup(&rig, &source.entry());
    let mut clock = origin_clock;
    set_clock(&rig.state, clock);
    let script = Arc::new(Script::default());
    script
        .release_spend
        .store(true, std::sync::atomic::Ordering::SeqCst);
    script
        .vault_ready
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut wire = Wire::start(&rig.state, cipher, &script).await;
    let mut local = fixture::Chats::new();
    for chat in ["local-one", "local-two"] {
        let route = wire.bind(chat, true).await;
        let params = fixture::opening(chat, "This chat belongs to the replacement computer.");
        local.insert(chat, fixture::first(&mut wire, route, params).await);
    }
    let local_before = probes::initial(&mut wire, &local).await;
    wire.close().await;

    let key_provider = || Ok(keys(cipher));
    let start = || Attempt {
        keys: Some(&key_provider),
        ..Default::default()
    };
    rig.place().await.unwrap_or_else(|error| {
        panic!(
            "distinct-address Place: {error:?}; incoming: {:?}; current: {:?}",
            heads(&rig.entry()),
            device_heads(&rig)
        )
    });
    rig.start_at(&start(), clock).await.unwrap();
    let mut wire = pass_time(&rig, cipher, &script, &mut clock, outcomes).await;
    let restored = probes::initial(&mut wire, &chats).await;
    let place_exchange = wire
        .checkpoint
        .expect("Place must publish a send checkpoint");
    probes::check_initial("restore", &chats, &before, &restored, outcomes);
    probes::record_initial("restore", &restored, outcomes);
    probes::local_chats(&mut wire, "restore", &local, &local_before, outcomes).await;
    let restore_cursor = wire.cursor("quick").await;
    let mut ids = Ids::default();
    ids.include_baseline(&origin.calls(), &chats);
    ids.include_calls(&script.calls());
    probes::probe(
        &mut wire,
        "restore",
        &chats,
        &before_cursor,
        &script,
        outcomes,
    )
    .await;
    let first_sends =
        probes::fresh(&mut wire, "restore", &chats, &script, &mut ids, outcomes).await;
    wire.close().await;

    let staged = rig.undo(&Attempt::default()).await.unwrap();
    assert_eq!(staged, UndoOutcome::Staged);
    rig.start_return(&start(), clock).await.unwrap();
    let mut wire = pass_time(&rig, cipher, &script, &mut clock, outcomes).await;
    let undo_exchange = wire
        .checkpoint
        .expect("Undo startup must publish a send checkpoint");
    assert_ne!(
        undo_exchange, place_exchange,
        "Undo must load a new send checkpoint before accepting requests"
    );
    if check_second_place {
        wire.trace = Some(Vec::new());
    }
    let after = probes::initial(&mut wire, &chats).await;
    for (&chat, [head, read, history]) in &after {
        outcomes.observe(
            "Undo removes chats brought in by the backup",
            chat,
            read.frame == "error" && history.frame == "error",
            &[head, read, history],
        );
    }
    probes::record_initial("undo", &after, outcomes);
    probes::local_chats(&mut wire, "undo", &local, &local_before, outcomes).await;
    probes::probe(
        &mut wire,
        "undo",
        &chats,
        &restore_cursor,
        &script,
        outcomes,
    )
    .await;
    let safe = probes::check_displaced(&mut wire, "undo", &first_sends, &script, outcomes).await;
    let trace = wire.trace.take();
    wire.close().await;
    if !safe {
        return;
    }
    if let Some(trace) = trace {
        let inventory = diagnose::before_place(&rig);
        samples::write_evidence(
            &format!("second-place-{cipher:?}.json"),
            &json!({"undo_requests": trace, "before_place": inventory}),
        );
        diagnose::prepare_second_place(&mut rig);
        rig.place().await.unwrap();
        rig.start_at(&start(), clock).await.unwrap();
        let mut wire = pass_time(&rig, cipher, &script, &mut clock, outcomes).await;
        let exchange = wire
            .checkpoint
            .expect("the second Place must load its own checkpoint");
        assert_ne!(exchange, undo_exchange);
        assert_ne!(exchange, place_exchange);
        let restored = probes::initial(&mut wire, &chats).await;
        probes::check_initial("restore_again", &chats, &before, &restored, outcomes);
        probes::record_initial("restore_again", &restored, outcomes);
        probes::local_chats(&mut wire, "restore_again", &local, &local_before, outcomes).await;
        probes::probe(
            &mut wire,
            "restore_again",
            &chats,
            &restore_cursor,
            &script,
            outcomes,
        )
        .await;
        probes::check_displaced(&mut wire, "restore_again", &first_sends, &script, outcomes).await;
        ids.include_calls(&script.calls());
        probes::fresh(
            &mut wire,
            "restore_again",
            &chats,
            &script,
            &mut ids,
            outcomes,
        )
        .await;
        wire.close().await;
    }
}

fn heads(class: &Path) -> Vec<String> {
    snapshot(class)
        .into_keys()
        .filter(|name| name.starts_with("heads/") && name.ends_with("/head"))
        .collect()
}

fn device_heads(rig: &Rig) -> Vec<(String, Vec<String>)> {
    broca_records::session_storage::StorageClass::ALL
        .into_iter()
        .map(|class| (class.to_string(), heads(&class.store_root(&rig.state))))
        .collect()
}

#[derive(Default)]
struct Ids {
    runs: BTreeSet<String>,
    tools: BTreeSet<String>,
    spending: BTreeSet<String>,
}
