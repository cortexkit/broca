use broca_session_store::head::{EarlierPart, EarlierParts};
use broca_session_store::session::{Carry, PageDirection, SealedPart};
use broca_session_store::synthetic::{self, Shape};

use super::*;

async fn sealed_source(class: &Path, key: &DeploymentKey) -> (Chat, EarlierPart, String) {
    let chat = Chat::create(class, "part-source", key, &[]).await;
    let mut writer = Session::load(
        LocalBackend::new(class),
        chat.addr.clone(),
        chat.triple(),
        key,
    )
    .await
    .unwrap();
    synthetic::write(&mut writer, &Shape::production(48))
        .await
        .unwrap();
    let sealed = writer
        .seal_at_entry(41, &Carry::default(), AT)
        .await
        .unwrap()
        .unwrap();
    let part = writer.sealed_part().await.unwrap().unwrap();
    writer.close().await.unwrap();
    (
        chat,
        EarlierPart {
            store: broca_module::store_open::PART_STORE.into(),
            part,
        },
        format!("{}/t", hex(&sealed.change.0)),
    )
}

async fn name_part(class: &Path, state: &Path, key: &DeploymentKey, earlier: EarlierPart) {
    let bind = broca_protocol::BindIdentity::new("/fixture/old-project", "broca", "part-reader");
    let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(&bind));
    Session::create_at_ordinal(
        LocalBackend::for_state_root(class, state),
        addr.clone(),
        broca_module::store_open::triple(&bind),
        key,
        false,
        earlier.part.through.ordinal + 1,
        earlier.part.through.tag_checkpoint,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    let path = class.join("heads").join(&addr.0).join("head");
    let bytes = fs::read(&path).unwrap();
    let (mut value, key) = head::open(&bytes[8..], key).unwrap();
    value.earlier = Some(EarlierParts {
        parts: vec![earlier],
    });
    let mut sealed = bytes[..8].to_vec();
    sealed.extend(head::seal(&value, &key));
    fs::write(path, sealed).unwrap();
}

#[tokio::test]
async fn parts_crossing_a_replacement_are_read_in_the_finished_candidate() {
    for cipher in CIPHERS {
        for (incoming_names_local, bad_range) in [(false, false), (false, true), (true, false)] {
            let mut rig = Rig::new(false);
            rig.this_computer = !incoming_names_local;
            let key = deployment(cipher);
            let (source, mut reference, segment) = sealed_source(&rig.entry(), &key).await;
            fs::create_dir_all(&rig.state).unwrap();
            copy(&rig.entry(), &rig.live());
            if incoming_names_local {
                // The installed reference must use the local source, not this damaged backup.
                fs::write(
                    rig.entry()
                        .join("objects")
                        .join(&source.addr.0)
                        .join(&segment),
                    b"wrong segment",
                )
                .unwrap();
            }
            let class = if incoming_names_local {
                rig.entry()
            } else {
                rig.live()
            };
            if bad_range {
                reference.part.through.ordinal += 500;
            }
            name_part(&class, &rig.state, &key, reference.clone()).await;
            let original = snapshot(&rig.live());
            rig.seal();
            rig.place().await.unwrap();
            let provider = || Ok(keys(&key));
            let start = || Attempt {
                keys: Some(&provider),
                ..Attempt::default()
            };
            let result = rig.start(&start()).await;
            if bad_range {
                assert!(result.is_err());
                assert_eq!(snapshot(&rig.live()), original);
                assert!(!rig.previous().exists());
                assert_eq!(
                    rig.undo(&Attempt::default()).await,
                    Ok(UndoOutcome::Completed)
                );
                continue;
            }
            result.unwrap();
            let part = SealedPart::open(LocalBackend::new(rig.live()), &key, &reference.part)
                .await
                .unwrap();
            let entries = part
                .entries(reference.part.first, PageDirection::Forward, 128)
                .await
                .unwrap();
            assert_eq!(entries.first().unwrap().ordinal, reference.part.first);
            assert_eq!(
                entries.last().unwrap().ordinal,
                reference.part.through.ordinal
            );
            drop(part);
            assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
            rig.start_return(&start(), AT + 1).await.unwrap();
        }
    }
}
