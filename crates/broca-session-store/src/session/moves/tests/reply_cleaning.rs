use std::sync::Arc;

use super::*;
use crate::record::Assistant;
use broca_protocol::ids::MessageId;
use broca_protocol::tags::ReplyCleaning;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, REPLY_CLEANING_FEATURE};

#[test]
fn a_native_move_names_the_reply_cleaning_feature_to_an_older_reader() {
    let source = Root::new();
    let staged = Root::new();
    let destination = Root::new();
    let store = LocalBackend::new(&source.0);
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    block_on(async {
        let mut session = Session::create(&store, addr(), triple(), &deployment, false)
            .await
            .unwrap();
        let reply = Record::Assistant(Assistant {
            run_id: "r".into(),
            step_id: 1,
            provider_message_id: MessageId("m".into()),
            message: Arc::new(Message::assistant_from(
                vec![ContentBlock::Text {
                    text: "§ 433 BGB".into(),
                }],
                broca_protocol::request::ModelHandle::new("p", "m"),
            )),
            usage: None,
            written_at_ms: None,
            last_content_at_ms: None,
            budget_finalize: None,
            tags_v1: None,
            pruned: Vec::new(),
            fallback_reasoning: Vec::new(),
        });
        let mut facts = crate::placement::entry_facts(&reply, 1, "reply".into(), None, 0, false);
        facts.clean_reply = true;
        facts.reply_cleaning = Some(ReplyCleaning::SECTION_SIGNS);
        session
            .append(&[reply, Record::EntryFacts(Arc::new(facts))], true)
            .await
            .unwrap();
        let version = session.head_version();
        session.close().await.unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();

        let old: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != REPLY_CLEANING_FEATURE)
            .collect();
        let class = destination.0.join("session-store-durable");
        assert!(
            matches!(export.activate_with_features(&staged.0, &class, &addr(), &deployment, &destination.0, &old), Err(Error::Invalid(reason)) if reason.contains(REPLY_CLEANING_FEATURE))
        );
        assert!(!class.exists());
        assert!(!destination.0.join(FEATURE_FLOOR_FILENAME).exists());

        export
            .activate(&staged.0, &class, &addr(), &deployment, &destination.0)
            .unwrap();
        let receiver = LocalBackend::new(&class);
        let reopened = Session::load(&receiver, addr(), &triple(), &deployment)
            .await
            .unwrap();
        let entries = reopened.entries(1, 1).await.unwrap();
        assert_eq!(
            entries[0].state.facts.as_ref().unwrap().reply_cleaning,
            Some(ReplyCleaning::SECTION_SIGNS)
        );
    });
}
