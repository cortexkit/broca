use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::record::{PartKind, PartRef};
use broca_session_store::session::NewInputMedia;
use broca_session_store::setup::SetupStore;
use sha2::{Digest, Sha256};

use super::*;

async fn with_attachment(
    class: &Path,
    name: &str,
    part: &PartRef,
    key: &DeploymentKey,
) -> (Chat, String) {
    let chat = Chat::create(class, name, key, &[]).await;
    let mut records = delivered(name);
    let [Record::RunStart(start), Record::Input(input), _] = &mut records else {
        unreachable!()
    };
    start.setup = vec![part.clone()];
    let digest = hex(&Sha256::digest(name));
    input.message = Arc::new(Message::new(
        Role::User,
        vec![ContentBlock::Media(
            serde_json::from_value(json!({
                "kind":"image", "mime":"image/png", "byte_size":name.len(), "sha256":digest,
                "width":1, "height":1,
            }))
            .unwrap(),
        )],
    ));
    let mut writer = Session::load(
        LocalBackend::new(class),
        chat.addr.clone(),
        chat.triple(),
        key,
    )
    .await
    .unwrap();
    writer
        .append_input_media(
            &records,
            vec![NewInputMedia {
                record: 1,
                message: 0,
                block: 0,
                part: None,
                bytes: name.as_bytes().to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    (chat, digest)
}

#[tokio::test]
async fn a_mixed_place_keeps_exact_chat_files_and_loads_every_attachment_and_shared_part() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let setup_key = key.setup_key_for(cipher).unwrap();
        let backend = LocalBackend::new(rig.entry());
        let (part, _) = SetupStore::new(&backend, &setup_key)
            .put(PartKind::Tools, b"[]")
            .await
            .unwrap();
        let kept = with_attachment(&rig.entry(), "kept", &part, &key).await;
        let replaced = with_attachment(&rig.entry(), "replaced", &part, &key).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        let unrelated = with_attachment(&rig.live(), "unrelated", &part, &key).await;
        close_local(&rig, &replaced.0, &key, Fate::Moved).await;
        let new = with_attachment(&rig.entry(), "new", &part, &key).await;
        let original = snapshot(&rig.live());
        rig.seal();
        assert_eq!(
            preview(&rig).await.unwrap()["comes_back"][0]["count"],
            json!(2)
        );
        rig.place().await.unwrap();
        let binding = rig.receipt().binding;
        assert_eq!(binding.kept, std::slice::from_ref(&kept.0.addr));
        assert_eq!(binding.replaced, std::slice::from_ref(&replaced.0.addr));
        assert!(binding.addresses.contains(&new.0.addr));
        assert!(!binding.addresses.contains(&unrelated.0.addr));
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        rig.start(&start()).await.unwrap();
        assert_eq!(snapshot(&rig.previous()), original);
        let installed = snapshot(&rig.live());
        for (chat, digest) in [&new, &kept, &replaced, &unrelated] {
            let view = chat.view(&rig.live(), &key).await;
            let medium = view.named_media(digest).await.unwrap().unwrap();
            assert_eq!(
                view.named_media_bytes(&medium).await.unwrap(),
                chat.triple().session.as_bytes()
            );
            assert!(view.records_from(0).await.unwrap().iter().any(|(_, record)| matches!(record, Record::RunStart(start) if start.setup == [part.clone()])));
        }
        for chat in [&kept.0, &unrelated.0] {
            for (name, bytes) in &original {
                if name.split('/').nth(1) == Some(chat.addr.0.as_str()) {
                    assert_eq!(&installed[name], bytes);
                }
            }
        }
        drop(backend);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        check_fate(&rig, &replaced.0, &key, Fate::Moved).await;
        assert!(!rig.live().join("heads").join(new.0.addr.0).exists());
    }
}
