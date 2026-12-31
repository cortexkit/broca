//! Moving a chat that has no sealed messages.

use super::*;
use crate::harness_move::{MoveAnswer, MoveCaller, MoveRequest};
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_core::compaction_v2::received::ReceivedView;
use broca_protocol::content::{ToolOutput, ToolOutputPart};
use broca_session_store::codec::hex;
use broca_session_store::record::{Marker, ViewApplied};
use broca_session_store::session::NewMedia;
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::harness_move::Model;
use cortexkit_role_llm_runner::sealed::{
    check_successor, ExportAnswer, ExportRequest, FreezeAnswer, FreezeDestination, FreezeRequest,
    FreezeSealedRequest, ImportPackage, ImportRequest, SealedParts,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};

/// Two messages, frozen, with `more` after them.
fn records(more: Vec<Record>) -> Vec<Record> {
    let mut records = vec![started("r1", None)];
    records.extend((1..=2).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1")]);
    records.extend(more);
    records.push(freeze());
    records
}

pub(super) async fn frozen(rig: &Rig, key: &BindIdentity) -> FreezeAnswer {
    let model = Model::new("p".into(), "m".into());
    let mut request = FreezeRequest::new(MOVE, "freeze-one");
    let to = FreezeDestination::new("broca", model);
    request.sealed = Some(FreezeSealedRequest::new(to, None));
    let caller = MoveCaller {
        principal: Some(owner()),
        scope: SendScope::Internal,
    };
    let request = MoveRequest::Freeze(request);
    match rig.registry.route_harness_move(key, caller, request).await {
        Ok(MoveAnswer::Freeze(answer)) => answer,
        other => panic!("{other:?}"),
    }
}

fn export(sealed: bool) -> ExportRequest {
    let mut request = ExportRequest::new(MOVE.into(), "m2".into(), "broca".into(), "k".into());
    request.sealed = sealed;
    request
}

/// The applied view cuts within the chat's first call and its results, which are never parted, so
/// nothing could be sealed before the cut. An empty list would say that the view has no cut.
#[tokio::test]
async fn a_cut_that_nothing_is_sealed_before_names_no_parts() {
    let rig = Rig::new("unsealed-cut", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let through = "m1".to_owned();
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let checksum = view.checksum.to_string();
    let accepted = ReceivedView::from(view);
    let accepted = broca_session_loop::compaction::view_record(None, &accepted, Some("compactor"));
    let applied = Record::ViewApplied(ViewApplied {
        step_id: 0,
        version: 1,
        checksum,
        head_kept: None,
    });
    let marker = Record::Marker(Marker {
        view_version: 1,
        first_kept_mid: "m1".into(),
        first_kept_ordinal: 1,
        checkpoint: 0,
        harness: Some(key.harness.clone()),
        session: Some(key.session.clone()),
    });
    let records = records(vec![accepted.unwrap(), applied, marker]);
    rig.seed_in(CLASS, &key, &records, false).await;

    let answer = frozen(&rig, &key).await;
    assert!(answer.idle, "{answer:?}");
    assert_eq!(answer.sealed, None);
    let ask = async |request: ExportRequest| {
        let scope = SendScope::Internal;
        rig.registry
            .export_session(&key, Some(&owner()), &scope, &request)
            .await
    };
    let refused = ask(export(true)).await.unwrap_err();
    assert_eq!(refused.code(), "sealed_history_unavailable");
    assert_eq!(refused.detail(), Some(json!({"reason": "cut_not_sealed"})));
    // The whole chat can still go.
    assert_eq!(ask(export(false)).await.unwrap().entries, 2);
}

/// The package would name another harness than the one the chat's compaction provider knows.
#[tokio::test]
async fn a_session_of_another_harness_is_not_exported() {
    let rig = Rig::new("other-harness", Duration::from_secs(600)).await;
    let mut key = rig.key("chat");
    key.harness = "elsewhere".into();
    rig.seed_in(CLASS, &key, &records(Vec::new()), false).await;
    let refused = rig
        .registry
        .export_session(&key, Some(&owner()), &SendScope::Internal, &export(false))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "harness_move_unsupported");
    assert_eq!(refused.detail(), Some(json!({"harness": "elsewhere"})));
}

/// The newest message of [`seed_young`]'s chat.
const LAST: &str = "m-syn-00000004";

/// A chat of four messages, none of them sealed: a question, a call, its result with a file, and
/// the answer.
async fn seed_young(rig: &Rig, key: &BindIdentity, store_file: bool) {
    let mut runs = Runs::new(&Shape::production(0), 0);
    let mut batches = runs.start("r1");
    batches.extend(runs.tool_step("r1", 1, 1));
    batches.extend(runs.finish("r1", 2));
    batches.push(vec![store_billed("r1"), freeze()]);
    let Record::RunStart(start) = &mut batches[0][0] else {
        unreachable!("a run begins with its start");
    };
    start.principal = Some(serde_json::to_value(owner()).unwrap());
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    for mut batch in batches {
        let mut media = Vec::new();
        for (record, reply) in batch.iter_mut().enumerate() {
            let Record::ToolReply(reply) = reply else {
                continue;
            };
            let bytes = exporting::picture();
            let file = broca_core::media_validation::validate_media(&bytes, "application/pdf");
            let text = "Here it is.".into();
            let media_part = ToolOutputPart::Media {
                media: file.unwrap(),
            };
            reply.result.output = ToolOutput::Parts {
                parts: vec![ToolOutputPart::Text { text }, media_part],
            };
            if store_file {
                media.push(NewMedia {
                    record,
                    part: 1,
                    bytes,
                });
            }
        }
        session.append_media(&batch, media, true).await.unwrap();
    }
    session.close().await.unwrap();
}

/// Exports the frozen chat for this module, after the parts that its freeze named.
async fn handed_over(rig: &Rig, key: &BindIdentity) -> ExportAnswer {
    let mut request = ExportRequest::new(MOVE.into(), LAST.into(), "broca".into(), "export".into());
    request.sealed = true;
    let (owner, scope) = (owner(), SendScope::Internal);
    let export = rig
        .registry
        .export_session(key, Some(&owner), &scope, &request);
    export.await.unwrap()
}

async fn take(rig: &Rig, exported: ExportAnswer, parts: SealedParts, into: &BindIdentity) {
    let package = ImportPackage::new(
        "broca".into(),
        exported.package_id,
        exported.bytes,
        exported.sha256,
    );
    let model = Model::new("provider".into(), "model".into());
    let key = format!("import-{}", into.session);
    let mut request = ImportRequest::new(package, MOVE.into(), "broca".into(), model, key);
    request.session_name = Some(into.session.clone());
    request.sealed = Some(parts);
    moving_in::take(rig, into, &request).await.unwrap();
}

/// The ids of the messages that the session itself holds, from its first one on.
async fn mids(rig: &Rig, key: &BindIdentity) -> Vec<(u64, String)> {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    let entries = view.entries(1, 100).await.unwrap();
    let facts = entries.iter().map(|entry| {
        let facts = entry.state.facts.as_ref().unwrap();
        (entry.ordinal, facts.mid.clone())
    });
    facts.collect()
}

/// A chat that never closed a message moves whole and stands on its own afterwards. Once it is cut
/// there, its next move names a part, which goes on from the empty list of the first one.
#[tokio::test]
async fn a_chat_that_never_closed_a_message_moves_and_moves_again() {
    let rig = Rig::new("unsealed-moves", Duration::from_secs(600)).await;
    let [first, second, third] = ["first", "second", "third"].map(|name| rig.key(name));
    seed_young(&rig, &first, true).await;
    let none = frozen(&rig, &first).await.sealed.unwrap();
    assert!(none.parts.is_empty());
    let exported = handed_over(&rig, &first).await;
    assert_eq!((exported.entries, exported.media.count), (4, 1));

    // The export is answered the same by a module that starts again, and still served.
    rig.registry.stop_and_seal().await;
    let rig = rig.restarted().await;
    assert_eq!(handed_over(&rig, &first).await, exported);
    take(&rig, exported, SealedParts::new(Vec::new()), &second).await;
    let before = mids(&rig, &first).await;
    assert_eq!(before.last(), Some(&(4, LAST.to_owned())));
    assert_eq!(mids(&rig, &second).await, before);
    let view = rig.runtime.current_view(&second).await.unwrap().unwrap();
    assert!(view.head().earlier().is_empty());
    let picture = hex(&Sha256::digest(exporting::picture()));
    assert!(view.open_log_medium(&picture).unwrap().stored());
    let result = view.entries(3, 1).await.unwrap().remove(0);
    let result = serde_json::to_string(&*result.message).unwrap();
    assert!(result.contains("Here it is."), "{result}");
    drop(view);
    rig.leave(&first).await.unwrap();

    // Nothing of the first session is needed any more, and the chat is cut in the second one.
    rig.registry.stop_and_seal().await;
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::load(&backend, addr(&second), &triple(&second), &deployment())
        .await
        .unwrap();
    let sealed = session.seal_at_entry(4, &Carry::default(), ENDED_MS).await;
    sealed.unwrap().expect("three messages are sealed");
    session.append(&[freeze()], true).await.unwrap();
    session.close().await.unwrap();
    let rig = rig.restarted().await;
    let one = frozen(&rig, &second).await.sealed.unwrap();
    assert_eq!(one.parts.len(), 1);
    assert_eq!((one.parts[0].first, one.parts[0].through.ordinal), (1, 3));
    check_successor(&none.parts, &one.parts).unwrap();
    let exported = handed_over(&rig, &second).await;
    assert_eq!(exported.entries, 1);
    take(&rig, exported, SealedParts::new(one.parts), &third).await;
    assert_eq!(mids(&rig, &third).await, before[3..]);
    let view = rig.runtime.current_view(&third).await.unwrap().unwrap();
    assert_eq!(view.head().earlier().len(), 1);
}

#[tokio::test]
async fn a_chat_with_a_gone_result_file_can_move_there_and_back() {
    let rig = Rig::new("moves-with-gone-file", Duration::from_secs(600)).await;
    let [first, second, back] = ["first", "second", "back"].map(|name| rig.key(name));
    seed_young(&rig, &first, false).await;
    let before = mids(&rig, &first).await;
    let picture = hex(&Sha256::digest(exporting::picture()));
    let read = json!({"sha256": picture, "offset": 0, "length": 1});

    for (from, to) in [(&first, &second), (&second, &back)] {
        let parts = frozen(&rig, from).await.sealed.unwrap();
        assert!(parts.parts.is_empty());
        let exported = handed_over(&rig, from).await;
        assert_eq!((exported.entries, exported.media.count), (4, 1));
        take(&rig, exported, SealedParts::new(parts.parts), to).await;
        assert_eq!(mids(&rig, to).await, before);
        let view = rig.runtime.current_view(to).await.unwrap().unwrap();
        let named = view.named_media(&picture).await.unwrap().unwrap();
        assert!(!named.stored());
        let result = view.entries(3, 1).await.unwrap().remove(0);
        let result = serde_json::to_string(&*result.message).unwrap();
        assert!(
            result.contains("Here it is.") && result.contains(&picture),
            "{result}"
        );
        let missing = crate::uploads::media_read(&rig.registry, to, read.clone())
            .await
            .unwrap_err();
        assert!(matches!(missing, ServeError::Upload(error) if error.code == "unknown_media"));
    }
}
