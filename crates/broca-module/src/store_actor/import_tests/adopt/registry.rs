use std::path::Path;

use broca_fetch_plan::Refusal;
use broca_session_store::{keys::Cipher, record::Record};

use super::super::{
    bind, imported,
    staged::{module, Module},
    Source,
};
use super::*;

async fn preflight(rig: &Module) -> Option<adopt::Opening<broca_protocol::SessionScope>> {
    rig.registry
        .adopt_open_scope(&bind(), Some(&core()), &stamped(core()))
        .await
        .unwrap()
}

async fn submit(
    rig: &Module,
    request: AdoptRequest,
    opening: Option<OpeningPlan>,
) -> Result<AdoptReply, AdoptError> {
    rig.registry
        .route_adopt(
            &bind(),
            Some(core()),
            stamped(core()),
            request,
            opening,
            false,
        )
        .await
}

async fn ledger(rig: &Module) -> Vec<Record> {
    rig.view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn reopen(rig: Module, root: &Path, cipher: Cipher) -> Module {
    assert!(rig.registry.stop_and_seal().await);
    drop(rig);
    module(root, cipher).await
}

#[tokio::test]
async fn import_adoption_cannot_create_a_chat_when_the_import_is_gone() {
    let source = Source::new("adoption-vanished");
    let import = module(&source.dir.join("import"), Cipher::None).await;
    imported(import.import(&source, "original-chat").await);
    let first = preflight(&import).await.unwrap();
    assert!(first.import_generation.is_some());
    let before = ledger(&import).await;
    // At delivery the address is absent. A plan fetched for an import is not permission to
    // create a fresh session there.
    let empty = module(&source.dir.join("empty"), Cipher::None).await;
    let request = adoption("opening", "m");
    let digest = adopt::plan_identity(&request).unwrap();
    let plan = first.with(manifest(&request));
    let answer = submit(&empty, request, Some(plan)).await;
    assert!(
        matches!(answer, Err(AdoptError::Serve(ServeError::PlanRefused(Refusal::PlanDrift {
        frozen: None, ref sent,
    }))) if sent == &digest),
        "expected plan_drift for an absent chat, got {answer:?}"
    );
    assert!(empty.runtime.current_view(&bind()).await.unwrap().is_none());
    assert_eq!(ledger(&import).await, before);
    assert!(empty.registry.stop_and_seal().await);
    assert!(import.registry.stop_and_seal().await);
}

#[tokio::test]
async fn import_adoption_refuses_a_stale_generation_even_when_the_replacement_uses_its_plan() {
    let source = Source::new("adoption-replaced");
    let original = module(&source.dir.join("first"), Cipher::None).await;
    imported(original.import(&source, "original-chat").await);
    let first = preflight(&original).await.unwrap();
    let stale = adoption("stale-opening", "m");
    let stale_plan = first.with(manifest(&stale));

    let successor = Source::new("adoption-successor");
    let replacement = module(&successor.dir.join("store"), Cipher::None).await;
    imported(replacement.import(&successor, "replacement-chat").await);
    let second = preflight(&replacement).await.unwrap();
    assert!(second.import_generation.is_some());
    assert_ne!(first.import_generation, second.import_generation);
    let adopt = adoption("current-opening", "m");
    let plan = second.with(manifest(&adopt));
    let adopted = submit(&replacement, adopt, Some(plan)).await.unwrap();
    assert_eq!(
        adopted.applied_plan_digest,
        adopt::plan_identity(&stale).unwrap()
    );
    assert!(preflight(&replacement).await.is_none());

    // A confirmation without a fetch token could succeed now: only the generation in the
    // stale token tells the actor that this adoption was for a different chat.
    let before = ledger(&replacement).await;
    transient(
        submit(&replacement, stale, Some(stale_plan)).await,
        "the imported chat changed during plan admission",
    );
    assert_eq!(ledger(&replacement).await, before);
    assert!(replacement.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

const CIPHERS: [Cipher; 2] = [Cipher::None, Cipher::XChaCha20Poly1305];

#[tokio::test]
async fn import_adoption_replays_its_durable_opening_after_reopen() {
    for cipher in CIPHERS {
        let source = Source::new("adoption-receipt");
        let root = source.dir.join("store");
        let rig = module(&root, cipher).await;
        let saved = imported(rig.import(&source, "imported-chat").await);
        let before = ledger(&rig).await;
        let request = adoption("opening", "m");
        let fetch = preflight(&rig).await.unwrap();
        let generation = fetch.import_generation.unwrap();
        let plan = fetch.with(manifest(&request));
        let expected = AdoptReply::new(adopt::plan_identity(&request).unwrap())
            .with_last_ordinal(saved.imported_messages);
        // A receipt that drops the generation would instead try to open an already recorded
        // session as though it were empty. The writer must accept and keep the import opening.
        let result = submit(&rig, request.clone(), Some(plan)).await;
        assert_eq!(result.unwrap(), expected, "{cipher:?}");

        let rig = reopen(rig, &root, cipher).await;
        let adopted = ledger(&rig).await;
        assert_eq!(&adopted[..before.len()], before);
        assert!(
            matches!(&adopted[before.len()..], [Record::SessionAdopted(receipt)]
            if receipt.opening.as_ref().and_then(|opening| opening.import_generation) == Some(generation)),
            "expected exactly the import-opening receipt, got {:?}",
            &adopted[before.len()..]
        );
        assert!(
            preflight(&rig).await.is_none(),
            "don't fetch again after adoption"
        );
        assert_eq!(submit(&rig, request, None).await.unwrap(), expected);
        let reuse = submit(&rig, adoption("opening", "another-model"), None).await;
        assert!(
            matches!(reuse, Err(AdoptError::Serve(ServeError::SendIdReuse { ref differing }))
            if differing == "plan"),
            "expected send_id_reuse, got {reuse:?}"
        );
        assert_eq!(ledger(&rig).await, adopted);
        assert!(rig.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn import_adoption_fetches_an_unclaimed_import_plan_after_reopen() {
    for cipher in CIPHERS {
        let source = Source::new("adoption-reopened-import");
        let root = source.dir.join("store");
        let rig = module(&root, cipher).await;
        let saved = imported(rig.import(&source, "imported-chat").await);
        let before = ledger(&rig).await;
        let rig = reopen(rig, &root, cipher).await;

        let request = adoption("opening", "m");
        let candidate = preflight(&rig)
            .await
            .map(|scope| scope.with(manifest(&request)));
        assert_eq!(
            ledger(&rig).await,
            before,
            "preflight does not open the chat"
        );
        let expected = AdoptReply::new(adopt::plan_identity(&request).unwrap())
            .with_last_ordinal(saved.imported_messages);
        // If preflight misses that the import still needs its first plan, it skips the fetch.
        // The actor then refuses the otherwise valid request because its opening plan is missing.
        let result = submit(&rig, request, candidate).await;
        assert_eq!(result.unwrap(), expected, "{cipher:?}");
        let adopted = ledger(&rig).await;
        assert_eq!(&adopted[..before.len()], before);
        assert!(
            matches!(&adopted[before.len()..], [Record::SessionAdopted(receipt)] if receipt.opening.is_some())
        );
        assert!(rig.registry.stop_and_seal().await);
    }
}
