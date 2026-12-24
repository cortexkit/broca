//! A chat of real runs that goes on in a second session: its closed messages stay, and the ones in
//! use come through the import.

use cortexkit_role_llm_runner::tag_read::TagReadRequest;

use super::super::tag_map_tests::{later_run, noted_session, seal_before, writer};
use super::super::tag_read_tests::{
    mover, movers_run, published_exports, refusal_code, serve_tag_read, session_to_import,
    tag_read, the_call,
};
use super::named::cited;
use super::*;
use crate::store_actor::move_in_tests::{reference, samples::sample, Packed};
use broca_core::compaction_v2::protocol::view::{Edit, View};

/// The note that went out with the tool's result.
const NOTE: &str = "a note for the tool";

/// Moves `side`'s chat into a new session, in which the messages from run `run`'s input `text` on
/// are in use. `side` names the new session afterwards. The answer is the key of the old one and
/// the number of the last closed message.
pub(super) async fn moved(side: &mut Side, run: &str, text: &str) -> (BindIdentity, u64) {
    seal_before(side, run, text).await;
    let session = writer(side).await;
    let part = session.sealed_part().await.unwrap().unwrap();
    session.close().await.unwrap();
    let store = side.registry.store_runtime().unwrap();
    let view = store.current_view(&side.key).await.unwrap().unwrap();
    let class = store.class_of(&side.key).unwrap().unwrap();
    let parts = store.parts_for(class, view.head().cipher());
    let messages = crate::store_export::neutral_messages(
        &view,
        parts,
        part.through.ordinal,
        view.conversation.placed,
        &crate::store_export::tests::unread(),
    )
    .await
    .unwrap();
    let entries = broca_neutral::package::to_package(&messages).unwrap();
    let header = json!({
        "tag_floor": 100,
        "sealed": {"parts": [reference(&part)]},
        "source": {"runner_module": "broca", "harness": "broca", "session": "old",
            "session_ref": "old",
            "model": {"provider": "provider", "model": "model"}},
    });
    let packed = Packed::of(&entries, &Default::default(), header);
    let old = side.key.clone();
    take(side, packed).await;
    (old, part.through.ordinal)
}

/// Takes `packed` into a new session, which `side` names afterwards.
pub(super) async fn take(side: &mut Side, packed: Packed) {
    let key = BindIdentity::new(&side.key.project_root, &side.key.harness, "goes-on");
    let mut request = packed.request();
    request.session_name = Some(key.session.clone());
    side.registry.read_own_packages_from(Arc::new(packed));
    let (owner, scope) = mover();
    let scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope,
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let taken = side
        .registry
        .move_in(&key, Some(&owner), &scope, None, request);
    Box::pin(taken).await.unwrap();
    side.key = key;
}

/// The module that moved the chat owns the new session from the first moment on, before anything
/// was sent there. So it can ask what a number in a call meant, and nobody else can.
#[test]
fn whoever_takes_a_chat_in_owns_it() {
    on_a_large_stack("whoever_takes_a_chat_in_owns_it", || async {
        let mut side = noted_session(vec![text_step("a4", "Third.")]).await;
        later_run(&side, "r3", "third").await;
        let (call, shown) = the_call(&side).await;
        let tag = *shown.first().unwrap();
        let before = json!(tag_read(&side, tag, &call).await.unwrap());
        moved(&mut side, "r3", "third").await;

        let request = TagReadRequest::new(tag, &call);
        let plain = broca_protocol::SendScope::Unstamped;
        let after = serve_tag_read(&side, &request, &mover().0, &plain).await;
        let after = json!(after.unwrap());
        assert!(before["entry"]["message"].is_object());
        assert_eq!(after["entry"]["message"], before["entry"]["message"]);
        assert_eq!(after["entry"]["mid"], before["entry"]["mid"]);
        let other = broca_protocol::BindPrincipal::Reserved {
            module_id: "somebody-else".into(),
        };
        let refused = serve_tag_read(&side, &request, &other, &plain).await;
        assert_eq!(refusal_code(refused), "scope_owner_mismatch");
    });
}

/// How often the note is in what a read answers about the messages after `border`.
async fn notes(side: &Side, key: &BindIdentity, border: u64) -> [usize; 2] {
    let count = |text: String| text.matches(NOTE).count();
    let mut request = SessionReadRequest::new(key.clone(), None, None);
    request.include_sealed = true;
    request.include_display_facts = true;
    let page = side.registry.read(request).await.unwrap();
    let read = page.messages.iter().map(|at| json!(at).to_string());
    let page = entries(side, key, json!({"by": "after", "after_ordinal": border})).await;
    let page = page.unwrap();
    [read.map(count).sum(), count(page["entries"].to_string())]
}

/// A text that went out with a tool's result goes out with it again, and a reader sees it once.
#[test]
fn a_text_sent_with_a_result_is_sent_with_it_again() {
    on_a_large_stack(
        "a_text_sent_with_a_result_is_sent_with_it_again",
        || async {
            let steps = vec![text_step("a4", "Third."), text_step("b1", "On it goes.")];
            let mut side = noted_session(steps).await;
            later_run(&side, "r3", "third").await;
            let sent = side.sent();
            let asked = |prompt: &Vec<broca_protocol::Message>| {
                serde_json::to_string(prompt).unwrap().matches(NOTE).count()
            };
            let before = asked(&sent.last().unwrap().prompt);
            assert_eq!(before, 1);
            let (old, border) = moved(&mut side, "r2", "read a").await;
            let seen = notes(&side, &old, border).await;
            assert_eq!(seen[1], 1, "the call's entry shows it");
            movers_run(&side, "m1", "go on", Some(compacting_manifest(true))).await;
            assert_eq!(asked(&side.sent().last().unwrap().prompt), 1);
            assert_eq!(notes(&side, &side.key, border).await, seen);
        },
    );
}

/// A reply that came along names its run, but this session never ran it. It knows neither what the
/// run was admitted with nor which part each number stood for. So the reply's row has no
/// references, which says that they can't be told, and a question for them is refused. An empty set
/// would say that the reply names nothing, and one made here that it names what doesn't exist.
#[test]
fn a_reply_that_came_along_has_no_references() {
    on_a_large_stack("a_reply_that_came_along_has_no_references", || async {
        let steps = vec![
            text_step("a4", "It says $$tc(5)."),
            text_step("b1", "On it goes."),
        ];
        let mut side = noted_session(steps).await;
        later_run(&side, "r3", "third").await;
        let shown = async |side: &Side, ordinal: u64| {
            let request = json!({"form": "display", "from_ordinal": ordinal, "limit": 1});
            let page = history(side, &side.key, request).await;
            page["messages"][0]["row"].clone()
        };
        let newest = side
            .registry
            .read(SessionReadRequest::new(side.key.clone(), None, None));
        let newest = newest.await.unwrap().messages.pop().unwrap();
        let before = shown(&side, newest.ordinal).await;
        assert_eq!(before["output_refs"]["count"], 1);

        moved(&mut side, "r3", "third").await;
        let after = shown(&side, newest.ordinal).await;
        assert_eq!(after["text"], before["text"]);
        assert_eq!(after.get("output_refs"), None);
        let read = read_one(&side, &side.key, newest.ordinal).await;
        assert_eq!(read["mid"], json!(newest.mid));
        assert_eq!(read["run"]["run_id"], "r3");

        movers_run(&side, "m1", "go on", Some(compacting_manifest(true))).await;
        let own = shown(&side, newest.ordinal + 2).await;
        let own = own["output_refs"]["set_id"].as_str().unwrap();
        let (session, message) = own.split_once('/').unwrap();
        assert_eq!(message, format!("m{}", newest.ordinal + 1));
        let ask = async |ordinal: u64| {
            let set = format!("{session}/m{}", ordinal - 1);
            let list = serde_json::from_value(json!({"set_id": set})).unwrap();
            side.registry.output_refs(&side.key, &list).await.unwrap()
        };
        assert!(ask(newest.ordinal + 2).await.is_ok());
        assert!(ask(newest.ordinal).await.is_err());
    });
}

/// Another model's thinking has no signature that is usable here. A person still reads it, with
/// the model that thought it. DeepSeek, which gets the reasoning of its own replies as plain text,
/// doesn't get this one, and a second move takes the words along.
#[test]
fn another_models_reasoning_is_for_people_only() {
    on_a_large_stack("another_models_reasoning_is_for_people_only", || async {
        use broca_provider::families::{openai_chat_frozen_config, OpenAiChat};
        use broca_provider::wire::WireFamily as _;
        let mut side = side(Vec::new(), false, true).await;
        let made_by = json!({"provider": "anthropic", "model": "claude-opus-5"});
        let header = json!({
            "tag_floor": 0,
            "source": {"runner_module": "broca", "harness": "claude-code",
                "session_ref": "sample-chat", "model": made_by},
        });
        take(&mut side, sample("claude-code", header)).await;
        let key = side.key.clone();
        let store = side.registry.store_runtime().unwrap();
        let view = store.current_view(&key).await.unwrap().unwrap();
        let stored = view.entries(1, 100).await.unwrap();
        let mut thoughts = Vec::new();
        for entry in &stored {
            let read = read_one(&side, &key, entry.ordinal).await;
            assert!(!read.to_string().contains("moved:"), "{read}");
            for block in read["message"]["content"].as_array().unwrap() {
                if block["type"] == "reasoning" {
                    thoughts.push(block["text"].as_str().unwrap().to_owned());
                    let origin = json!({
                        "provider_module_id": "anthropic", "model_id": "claude-opus-5",
                    });
                    assert_eq!(read["message"]["origin"], origin);
                }
            }
        }
        assert!(!thoughts.is_empty() && thoughts.iter().all(|text| !text.is_empty()));
        for form in ["raw", "display"] {
            let page = history(&side, &key, json!({"form": form, "limit": 100})).await;
            let page = page.to_string();
            assert!(
                page.contains(&thoughts[0]) && !page.contains("moved:"),
                "{form}"
            );
        }
        // As a compaction provider is told them.
        let told: Vec<_> = stored
            .iter()
            .map(|entry| json!(crate::store_entries::project(entry).unwrap()).to_string())
            .collect();
        let told = told.concat();
        assert!(told.contains(&thoughts[0]) && !told.contains("moved:"));

        let mut prompt: Vec<_> = stored
            .iter()
            .map(|entry| broca_protocol::Message::clone(&entry.message))
            .collect();
        let deepseek = broca_protocol::ModelHandle::new("deepseek", "deepseek-v4-flash");
        prompt.push(broca_protocol::Message::assistant_from(
            vec![ContentBlock::Reasoning {
                text: "its own thought".into(),
                signature: None,
            }],
            deepseek.clone(),
        ));
        let mut frozen = openai_chat_frozen_config(&deepseek.model_id);
        frozen.reasoning_echo = Some(broca_provider::policy::ReasoningEchoPolicy::DEEPSEEK);
        let mut opts = broca_protocol::CallOptions::new(prompt);
        opts.target_model = Some(deepseek);
        let sent = OpenAiChat.shape(&frozen, &opts);
        let replies = sent["messages"].as_array().unwrap().iter();
        let echoed: Vec<_> = replies
            .filter(|message| message["role"] == "assistant")
            .map(|message| message["reasoning_content"].as_str().unwrap())
            .collect();
        let (own, came) = echoed.split_last().unwrap();
        assert_eq!(*own, "its own thought");
        assert!(came.iter().all(|text| text.is_empty()), "{came:?}");
        assert!(!sent.to_string().contains(&thoughts[0]));

        let class = store.class_of(&key).unwrap().unwrap();
        let parts = store.parts_for(class, view.head().cipher());
        let newest = view.conversation.placed;
        let unread = crate::store_export::tests::unread();
        let again = crate::store_export::neutral_messages(&view, parts, 0, newest, &unread)
            .await
            .unwrap();
        let again = json!(broca_neutral::package::to_package(&again).unwrap()).to_string();
        assert!(again.contains(&thoughts[0]) && !again.contains("moved:"));
    });
}

/// A move's list tells the compaction provider the digest of the last closed message, so that the
/// provider can compare it with the message it knows. It is the one `session.entries` serves then,
/// whichever module wrote the part.
#[test]
fn the_border_of_a_move_has_the_digest_that_entries_serve() {
    on_a_large_stack("the_border_of_a_move_has_the_digest", || async {
        let chat = chat(Vec::new()).await;
        let store = chat.store();
        for (at, part) in chat.parts.iter().enumerate() {
            let opened = crate::move_in::PartStores::open(&*store, part).await;
            let newest = opened.unwrap().newest().await.unwrap();

            let border = part.part.through.ordinal;
            let select = json!({"by": "after", "after_ordinal": border - 1, "limit": 1});
            let page = entries(&chat.side, &chat.side.key, select).await.unwrap();
            let served = &page["entries"][0];
            assert_eq!(served["ordinal"], newest.ordinal, "part {at}");
            assert_eq!(served["mid"], json!(newest.mid), "part {at}");
            assert_eq!(served["digest"], json!(newest.digest), "part {at}");
        }
    });
}

/// Hands the view `edits` over, which applies at the next request.
pub(super) async fn apply(side: &Side, version: u64, edits: Vec<Edit>) {
    let view = json!({"view": View::seal(version, edits)});
    let accepted = side
        .compaction(Some("ck-mc"), "session.apply_view", view)
        .await;
    assert_eq!(accepted.unwrap(), json!({"answer": "accepted"}));
}

/// The one reference in the newest reply, with the text of the output that it opens.
pub(super) async fn newest_citation(side: &Side) -> (Value, Option<String>) {
    let page = history(side, &side.key, json!({"form": "display", "limit": 1})).await;
    let newest = page["messages"][0]["ordinal"].as_u64().unwrap();
    let mut cited = cited(side, &side.key, newest).await;
    assert_eq!(cited.len(), 1);
    cited.remove(0)
}

/// A tool's output that is still in use keeps its number when the chat moves, and requests show it.
/// So a reply can name it, as it could before.
#[test]
fn a_reply_names_an_output_that_came_along() {
    on_a_large_stack("a_reply_names_an_output_that_came_along", || async {
        let steps = vec![
            text_step("a4", "It says $$tc(5)."),
            text_step("b1", "It says $$tc(5)."),
            text_step("b2", "It says $$tc(5)."),
        ];
        let mut side = noted_session(steps).await;
        later_run(&side, "r3", "third").await;
        let (before, _) = newest_citation(&side).await;
        moved(&mut side, "r2", "read a").await;
        movers_run(&side, "m1", "go on", Some(compacting_manifest(true))).await;
        let shown = serde_json::to_string(&side.sent().last().unwrap().prompt).unwrap();
        assert!(shown.contains("file contents"), "{shown}");
        let (record, output) = newest_citation(&side).await;
        assert_eq!(output.as_deref(), Some("file contents"));
        for member in ["tag", "tool", "state", "sha256", "bytes", "format"] {
            assert_eq!(record[member], before[member], "{member}: {record}");
        }

        // It does so too once the output is sealed.
        seal_before(&side, "m1", "go on").await;
        movers_run(&side, "m2", "again", Some(compacting_manifest(true))).await;
        let (_, output) = newest_citation(&side).await;
        assert_eq!(output.as_deref(), Some("file contents"));
    });
}

/// A number that the reply's own request didn't show names nothing, wherever the view that hid it
/// is stored. A reply from before that view keeps what it named.
#[test]
fn a_reply_names_no_output_that_its_view_hid() {
    on_a_large_stack("a_reply_names_no_output_that_its_view_hid", || async {
        for hidden in ["cut", "message", "part", "output"] {
            let cites = |step| text_step(step, "It says $$tc(5).");
            let steps = vec![cites("b1"), cites("b2"), cites("b3")];
            let mut side = noted_session(steps).await;
            let (_, border) = moved(&mut side, "r2", "read a").await;
            let plan = || Some(compacting_manifest(true));
            movers_run(&side, "m1", "go on", plan()).await;
            let last_closed = read_one(&side, &side.key, border).await["mid"].clone();
            let select = json!({"by": "after", "after_ordinal": border});
            let page = entries(&side, &side.key, select).await.unwrap();
            let read = page["entries"].as_array().unwrap().iter();
            let mut read = read.flat_map(|entry| {
                let parts = entry["parts"].as_array().unwrap().iter();
                parts.map(move |part| (entry, part))
            });
            let (message, part) = read.find(|(_, part)| part["tag"] == 5).unwrap();
            let (mid, id) = (&message["mid"], &part["id"]);
            let mut through = &last_closed;
            let mut edits = match hidden {
                "cut" => {
                    through = mid;
                    vec![]
                }
                "message" => vec![json!({"op": "drop", "mid": mid})],
                "part" => vec![json!({"op": "drop", "mid": mid, "part": id})],
                _ => vec![
                    json!({"op": "replace", "mid": mid, "part": id, "field": "output",
                    "value": "left out", "expect": part["digest"]}),
                ],
            };
            // The view of a chat with closed messages always has a cut, at the last of them or later.
            edits.push(json!({"op": "cut", "through": through}));
            let edits = edits.into_iter().map(|mut edit| {
                edit["since"] = json!(1);
                serde_json::from_value(edit).unwrap()
            });
            apply(&side, 1, edits.collect()).await;
            movers_run(&side, "m2", "and now", plan()).await;
            let (record, output) = newest_citation(&side).await;
            assert_eq!(record["reason"], "unknown_tag", "{hidden}: {record}");
            assert_eq!(output, None);
            let page = history(&side, &side.key, json!({"form": "display", "limit": 3})).await;
            let earlier = page["messages"][0]["ordinal"].as_u64().unwrap();
            let before = cited(&side, &side.key, earlier).await;
            assert_eq!(before[0].1.as_deref(), Some("file contents"), "{hidden}");
        }
    });
}

/// The outputs of a chat that came as a file have the numbers that requests show, too.
#[test]
fn a_reply_names_an_output_that_a_file_brought() {
    on_a_large_stack("a_reply_names_an_output_that_a_file_brought", || async {
        let imported = async |reply: &str| {
            let mut exports = published_exports().into_iter();
            let export = exports.find(|(name, _)| name == "thalamus-export-calls-v1/opencode2");
            let steps = vec![text_step("b1", reply)];
            let (side, import) = session_to_import(steps, export.unwrap().1).await;
            let done = side.registry.route_store_command(&side.key, import());
            let done = done.await.unwrap();
            assert!(matches!(
                done,
                crate::store_import::StoreOutcome::Imported(_)
            ));
            movers_run(&side, "r1", "go on", Some(compacting_manifest(true))).await;
            side
        };
        let side = imported("Which output?").await;
        let select = json!({"by": "after", "after_ordinal": 0});
        let page = entries(&side, &side.key, select).await.unwrap();
        let parts = page["entries"].as_array().unwrap().iter();
        let mut parts = parts.flat_map(|entry| entry["parts"].as_array().unwrap());
        let part = parts.find(|part| part["output"].as_str().is_some_and(|text| !text.is_empty()));
        let part = part.expect("the file has a tool's output");
        let side = imported(&format!("It says $$tc({}).", part["tag"])).await;
        let (record, output) = newest_citation(&side).await;
        assert_eq!(output.as_deref(), part["output"].as_str(), "{record}");
        assert_eq!(record["tool"], part["name"]);
    });
}
