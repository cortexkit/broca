use super::*;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::Record,
    synthetic::Shape,
};

#[tokio::test]
async fn one_runs_stored_steps_keep_their_own_rich_ui_on_every_read_page() {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "stamped-steps".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let new_session = || {
        Session::create(
            MemoryBackend::default(),
            addr.clone(),
            triple.clone(),
            &key,
            true,
        )
    };
    let mut source = new_session().await.unwrap();
    broca_session_store::synthetic::write(
        &mut source,
        &Shape {
            runs: 1,
            ..Shape::production(12)
        },
    )
    .await
    .unwrap();
    let old = "a".repeat(64);
    let new = "b".repeat(64);
    let mut assistant = None;
    let mut stamped_assistants = Vec::new();
    let mut records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    for record in &mut records {
        match record {
            Record::Assistant(reply) => assistant = Some(reply.step_id),
            Record::EntryFacts(facts) => {
                if let Some(step) = assistant.take() {
                    let digest = match step {
                        1 => Some(&old),
                        2 => Some(&new),
                        _ => None,
                    };
                    let facts = std::sync::Arc::make_mut(facts);
                    facts.rich_ui = digest.map(|digest| {
                        broca_session_store::record::RichUi {
                            dialect: "1.0".into(),
                            catalog_digest: digest.clone(),
                        }
                        .into()
                    });
                    stamped_assistants.push((facts.ordinal, digest.cloned()));
                }
            }
            _ => {}
        }
    }
    assert!(stamped_assistants.len() >= 3);
    let mut writer = new_session().await.unwrap();
    writer.append(&records, true).await.unwrap();
    let restored = Session::load(writer.backend().power_loss(), addr, &triple, &key)
        .await
        .unwrap();
    let parts = broca_session_loop::parts::MemoryParts::default();
    let request = crate::store_reads::PageRequest {
        from_ordinal: Some(1),
        limit: Some(20),
        include_rich_ui: true,
        ..Default::default()
    };
    let digest = |entry: &broca_wire::SessionReadMessage| {
        entry
            .rich_ui
            .as_ref()
            .map(|stamp| stamp.catalog_digest().to_owned())
    };
    let full = page(&restored, &parts, None, &request, Some(None))
        .await
        .unwrap()
        .response;
    for (ordinal, expected) in stamped_assistants {
        let single = page(
            &restored,
            &parts,
            None,
            &crate::store_reads::PageRequest {
                from_ordinal: Some(ordinal),
                limit: Some(1),
                ..request.clone()
            },
            Some(None),
        )
        .await
        .unwrap()
        .response;
        assert_eq!(digest(&single.messages[0]), expected);
        let entry = full
            .messages
            .iter()
            .find(|entry| entry.ordinal == ordinal)
            .unwrap();
        assert_eq!(entry.message.role, broca_protocol::Role::Assistant);
        assert_eq!(
            digest(entry),
            expected,
            "the assistant must not inherit another step's stamp on a shared page"
        );
    }
    let plain = page(
        &restored,
        &parts,
        None,
        &crate::store_reads::PageRequest {
            include_rich_ui: false,
            ..request
        },
        Some(None),
    )
    .await
    .unwrap()
    .response;
    assert!(plain.messages.iter().all(|entry| entry.rich_ui.is_none()));
}
