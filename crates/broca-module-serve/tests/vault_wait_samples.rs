//! Records what readers see while a queued send waits for a restarting credential vault and after it
//! waited in vain, from the in-process module's serve connection. The vault's refusal is the rig's
//! to give; the wait, its end and every reply are the module's own.
#![cfg(all(debug_assertions, feature = "test-clock"))]

mod delivery_rig;

use broca_session_store::record::Record;
use cortexkit_role_llm_runner::awaits::RunAwaits;
use cortexkit_role_llm_runner::send::{SendReply, CREDENTIAL_VAULT_WAIT_MS};
use delivery_rig::{result, Rig};
use regex::Regex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use subc_protocol::Frame;

const START: u64 = 1_800_000_000_000;
const DEADLINE: u64 = START + CREDENTIAL_VAULT_WAIT_MS;

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-vault-wait-v1")
}

fn updating() -> bool {
    std::env::var_os("BROCA_UPDATE_GOLDEN").is_some()
}

fn capture(name: &str, text: &str) {
    let path = folder().join(name);
    if updating() {
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
}

/// Fixes what differs from run to run: ids, the cursor's digest and the readings of the computer's
/// own clock. The two times of the wait come from the test's clock and stay, as does every other
/// byte.
fn fixed(frame: &Frame, runs: &[(&str, &str)], head: &Value) -> String {
    let incarnation = head["incarnation"].as_str().unwrap();
    let mut text = delivery_rig::normalize_cursor_digests(&frame.body, incarnation)
        .replace("@CURSOR_DIGEST@", "0000000000000000");
    for (run, name) in runs {
        text = text.replace(run, name);
    }
    for id in ["lineage_id", "incarnation"] {
        if let Some(id) = head[id].as_str() {
            text = text.replace(id, "00000000000000000000000000000001");
        }
    }
    let version = Regex::new(r#""history_version":\d+"#).unwrap();
    let text = version.replace_all(&text, r#""history_version":1"#);
    let time = Regex::new(r#"("[a-z_]+":)(1[6-9]\d{11})\b"#).unwrap();
    time.replace_all(&text, |found: &regex::Captures<'_>| {
        let own = [START, DEADLINE].map(|time| time.to_string());
        let at = if own.contains(&found[2].to_owned()) {
            &found[2]
        } else {
            &own[0]
        };
        format!("{}{at}", &found[1])
    })
    .into_owned()
}

async fn until_stored(rig: &Rig, what: &str, wanted: fn(&Record) -> bool) {
    broca_test_support::wait_until(what, || async {
        let records = rig.records().await;
        if records.iter().any(wanted) {
            Ok(())
        } else {
            Err(format!("{records:?}"))
        }
    })
    .await;
}

/// The same send again, its status, and the head, as they are answered now.
async fn answers(rig: &mut Rig) -> [Frame; 3] {
    [
        rig.send("waiting", "synthetic question", Some("queue"))
            .await,
        rig.request(
            7,
            json!({"method": "session.send_status", "params": {"send_id": "waiting"}}),
        )
        .await,
        rig.request(7, json!({"method": "session.head", "params": {}}))
            .await,
    ]
}

#[tokio::test]
async fn vault_wait_reader_samples() {
    let mut rig = Rig::start("vault-wait").await;
    let clock = rig.dir.join("test-clock");
    std::fs::write(&clock, json!({"now_ms": START}).to_string()).unwrap();
    // The module's sessions take their time from this service's clock.
    let service = std::sync::Arc::new(
        broca_module::retention::RetentionService::new(
            &rig.dir,
            std::sync::Arc::new(broca_core::FileLeaseStore::new(rig.dir.join("leases"))),
        )
        .unwrap(),
    );
    rig.registry().set_retention_service(service.clone());

    // The send waits behind a turn that is going, so it is queued. Its own run is due when that
    // turn ends.
    rig.script.hold_model(true);
    let earlier = rig.send("earlier", "synthetic greeting", None).await;
    let earlier_run = result(&earlier)["run_id"].as_str().unwrap().to_owned();
    rig.wait_entered().await;
    let queued = rig
        .send("waiting", "synthetic question", Some("queue"))
        .await;
    assert_eq!(result(&queued)["state"], "pending");
    assert!(result(&queued).get("send_awaits").is_none());
    *rig.script.vault_reloads.lock().unwrap() = true;
    rig.script.hold_model(false);
    until_stored(&rig, "the wait is stored", |record| {
        matches!(record, Record::SendWaiting(_))
    })
    .await;

    let waiting = answers(&mut rig).await;
    let head = result(&waiting[2]);
    for reply in &waiting[..2] {
        let body = result(reply);
        let reply: SendReply = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(reply.state, "pending");
        assert_eq!(
            reply.send_awaits,
            Some(RunAwaits::credential_vault_unavailable(START))
        );
        assert_eq!(serde_json::to_value(reply).unwrap(), body);
    }
    assert_eq!(head["last_run_state"]["run_id"], earlier_run);
    assert_eq!(head["last_run_state"]["state"], "completed");

    std::fs::write(&clock, json!({"now_ms": DEADLINE}).to_string()).unwrap();
    service.clock.refresh().unwrap();
    until_stored(&rig, "the wait ends", |record| {
        matches!(record, Record::Retraction(_))
    })
    .await;
    let ended = answers(&mut rig).await;
    for reply in &ended[..2] {
        let body = result(reply);
        let reply: SendReply = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(reply.state, "not_delivered");
        assert_eq!(
            reply.reason.as_deref(),
            Some("credential_vault_unavailable")
        );
        assert!(reply.send_awaits.is_none());
        assert_eq!(serde_json::to_value(reply).unwrap(), body);
    }
    let run = result(&ended[1])["run_id"].as_str().unwrap().to_owned();
    let status = rig
        .request(
            7,
            json!({"method": "run.status", "params": {"run_id": run}}),
        )
        .await;
    let error = &result(&status)["error"];
    assert_eq!(error["class"], "credential_vault_unavailable");
    assert_eq!(error["provider_code"], "credential_vault_unavailable");
    assert_eq!(error["cause"], "module_reloading");
    let last = &result(&ended[2])["last_run_state"];
    assert_eq!(
        (&last["run_id"], &last["state"]),
        (&json!(run), &json!("error"))
    );
    rig.finish().await;

    let runs = [
        (earlier_run.as_str(), "sample-earlier-run"),
        (run.as_str(), "sample-waiting-run"),
    ];
    if updating() {
        std::fs::create_dir_all(folder()).unwrap();
    }
    for (when, frames) in [("waiting", &waiting), ("ended", &ended)] {
        for (operation, frame) in ["session_send", "session_send_status", "session_head"]
            .iter()
            .zip(frames)
        {
            capture(
                &format!("{when}.{operation}.json"),
                &fixed(frame, &runs, &head),
            );
        }
    }
    capture("ended.run_status.json", &fixed(&status, &runs, &head));
    let mut names: Vec<_> = std::fs::read_dir(folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(
        names.len(),
        8,
        "the seven samples and the README: {names:?}"
    );
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(folder().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    capture("SHA256SUMS", &sums);
}
