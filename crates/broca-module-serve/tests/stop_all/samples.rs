//! Records what an app gets from `session.stop_all`, from the in-process module's serve connection.

use super::*;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-stop-all-v1")
}

fn capture(name: &str, text: &str) {
    let path = folder().join(name);
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(folder()).unwrap();
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
}

/// The requests and their replies, in the order they were made.
#[derive(Default)]
struct Samples(Vec<(String, String)>);

impl Samples {
    async fn ask(&mut self, chat: &mut Chat, channel: u16, name: &str, params: Value) -> Value {
        let request = stop_request(params);
        let reply = chat.rig.request(channel, request.clone()).await;
        self.0.push((
            format!("{name}.session.stop_all.request.json"),
            request.to_string(),
        ));
        self.0.push((
            format!("{name}.session.stop_all.reply.json"),
            String::from_utf8(reply.body.clone()).unwrap(),
        ));
        serde_json::from_slice(&reply.body).unwrap()
    }
}

#[tokio::test]
async fn stop_all_samples() {
    let mut samples = Samples::default();
    let mut chat = Chat::new("samples").await;
    let modules = ["aft", "calendar", "mail", "old-notes"];
    chat.start_turn("one", Some(plan(&modules, true))).await;
    chat.modules.act(
        "aft",
        Act::Answers(
            json!([
                {"kind": "shell", "id": "bash-1", "label": "Run the tests", "outcome": "stopped"},
                {"kind": "remote_build", "id": "job-1", "label": "Linux build", "outcome": "stopped"},
                {"kind": "shell", "id": "bash-2", "label": "Local server",
                 "outcome": "could_not_stop", "reason": "the process did not end"},
            ]),
            Some(2),
        ),
    );
    chat.modules.act("mail", Act::Is(ModuleStop::NoAnswer));
    chat.modules
        .act("calendar", Act::Is(ModuleStop::Unreachable));
    chat.modules
        .act("old-notes", Act::Is(ModuleStop::NotDeclared));
    let stop = json!({"request_id": "stop-1"});
    let first = samples
        .ask(&mut chat, 7, "turn.1-stopped", stop.clone())
        .await;
    assert_eq!(
        of(&first["result"], "aft")["outcome"],
        "answered",
        "{first}"
    );
    let repeat = samples.ask(&mut chat, 7, "turn.2-repeat", stop).await;
    assert_eq!(repeat, first);

    // Nothing runs any more.
    for module in modules {
        chat.modules.act(module, Act::Answers(json!([]), None));
    }
    let again = json!({"request_id": "stop-2"});
    samples.ask(&mut chat, 7, "idle.1-nothing-ran", again).await;

    let foreign = json!({"request_id": "stop-3", "run_id": "run-of-another-chat"});
    let refused = samples
        .ask(&mut chat, 7, "refused.1-foreign-run", foreign)
        .await;
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    let unknown = json!({"request_id": "stop-3", "session": "delivery"});
    samples
        .ask(&mut chat, 7, "refused.2-unknown-member", unknown)
        .await;
    chat.rig.bind_as(9, module("other-app")).await;
    let plain = json!({"request_id": "stop-3"});
    let refused = samples
        .ask(&mut chat, 9, "refused.3-another-caller", plain.clone())
        .await;
    assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");

    chat.rig.script.hold_model(false);
    chat.rig
        .script
        .push(&[Step::Call("slow"), Step::Text("never")]);
    chat.rig.script.hold_tool(true);
    chat.send("two", json!({})).await;
    chat.rig.wait_entered().await;
    let refused = samples
        .ask(&mut chat, 7, "refused.4-turn-not-ended", plain.clone())
        .await;
    assert_eq!(refused["code"], "stop_all_turn_not_ended", "{refused}");

    chat.rig.script.hold_tool(false);
    chat.rig.wait_idle().await;
    chat.start_turn("three", None).await;
    let refused = samples
        .ask(&mut chat, 7, "refused.5-later-turn", plain)
        .await;
    assert_eq!(refused["code"], "stop_all_superseded", "{refused}");

    chat.alter_store(
        "CREATE TRIGGER refuse_rows BEFORE INSERT ON stop_all_reply
         BEGIN SELECT RAISE(ABORT, 'no room'); END;",
    );
    let unrecorded = json!({"request_id": "stop-4"});
    let refused = samples
        .ask(&mut chat, 7, "refused.6-not-confirmed", unrecorded)
        .await;
    assert_eq!(refused, unconfirmed());
    chat.rig.finish().await;

    for (name, text) in &samples.0 {
        capture(name, text);
    }
    let mut names: Vec<_> = std::fs::read_dir(folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(
        names.len(),
        samples.0.len() + 1,
        "the samples and the README"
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
