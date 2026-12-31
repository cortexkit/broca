use std::fs;
use std::path::{Path, PathBuf};

use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::{hex, Id128};
use broca_session_store::head::{self, ArchiveResidence, Head, MoveResidence, Residence};
use broca_session_store::keys::{DataKey, DeploymentKey};

use super::return_chats::delivered;
use super::{Chat, Rig, Session, AT};

pub(super) fn edit_head(
    class: &Path,
    addr: &SessionAddr,
    key: &DeploymentKey,
    edit: impl FnOnce(&mut Head, &DataKey),
) {
    let (bytes, version) = LocalBackend::new(class)
        .read_stored_head(addr)
        .unwrap()
        .unwrap();
    let (mut current, data) = head::open(&bytes, key).unwrap();
    edit(&mut current, &data);
    let mut published = version.to_le_bytes().to_vec();
    published.extend(head::seal(&current, &data));
    fs::write(class.join("heads").join(&addr.0).join("head"), published).unwrap();
}

pub(super) const UNSUPPORTED_RESIDENCES: [fn(&Head) -> Residence; 4] = [
    |_| {
        Residence::Moved(MoveResidence {
            holder: "other-computer".into(),
            cut_id: "cut".into(),
            holder_box: None,
        })
    },
    |_| {
        Residence::Archived(ArchiveResidence {
            archive: "fixture-archive".into(),
            cut_id: "cut".into(),
        })
    },
    |head| Residence::Creating(head.open_log.as_ref().unwrap().change),
    |head| Residence::Recovering(head.generation),
];

pub(super) fn log_path(rig: &Rig, chat: &Chat, change: Id128) -> PathBuf {
    rig.live()
        .join("logs")
        .join(&chat.addr.0)
        .join(hex(&change.0))
}

async fn load(rig: &Rig, chat: &Chat, key: &DeploymentKey) -> Session<LocalBackend> {
    Session::load(
        LocalBackend::for_state_root(rig.live(), &rig.state),
        chat.addr.clone(),
        &chat.triple,
        key,
    )
    .await
    .unwrap()
}

pub(super) async fn append_unsynced(
    rig: &Rig,
    chat: &Chat,
    key: &DeploymentKey,
) -> (PathBuf, usize) {
    let mut writer = load(rig, chat, key).await;
    let (change, start) = writer.open_log();
    writer.append(&delivered("unsynced"), false).await.unwrap();
    assert!(writer.open_log().1 > start);
    drop(writer);
    (log_path(rig, chat, change), start as usize)
}

pub(super) async fn tear_last_send(rig: &Rig, chat: &Chat, key: &DeploymentKey) {
    let (path, start) = append_unsynced(rig, chat, key).await;
    let mut bytes = fs::read(&path).unwrap();
    bytes.pop().unwrap();
    assert!(bytes.len() > start);
    fs::write(path, bytes).unwrap();
}

pub(super) fn assert_published_sends(rig: &Rig, chat: &Chat, complete: &[&str]) {
    use crate::store_replacement::evidence::Evidence;
    use broca_module::session_cmd::SendKey;
    use broca_module::store_status::outgoing::SenderList;
    use broca_protocol::BindPrincipal;

    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, rig.run).unwrap();
    let pointer = evidence.read_send_pointer().unwrap().unwrap();
    let proof = evidence
        .reopen_send_checkpoint(pointer.seal().unwrap())
        .unwrap();
    let proof = proof.snapshot();
    let selected = proof.select_names(&chat.triple, None, None);
    let owner = BindPrincipal::Reserved {
        module_id: "fixture-sender".into(),
    };
    for (id, expected) in complete
        .iter()
        .map(|id| (*id, true))
        .chain([("unsynced", false)])
    {
        assert_eq!(
            selected
                .matches_send(
                    &SendKey::SendId(id.into()),
                    Some(&owner),
                    SenderList::Accepted(&[])
                )
                .unwrap(),
            expected,
            "{id}"
        );
    }
}

pub(super) async fn sealed_part(
    rig: &Rig,
    chat: &Chat,
    key: &DeploymentKey,
    stream: &str,
) -> PathBuf {
    let mut writer = load(rig, chat, key).await;
    writer
        .append(&delivered("sealed-extra"), true)
        .await
        .unwrap();
    writer.append(&delivered("open-extra"), true).await.unwrap();
    let sealed = writer
        .seal_at_entry(writer.conversation.placed, &Default::default(), AT)
        .await
        .unwrap()
        .unwrap();
    assert!(sealed.ledger_records > 0);
    assert!(sealed.transcript_records > 0);
    writer.close().await.unwrap();
    rig.live()
        .join("objects")
        .join(&chat.addr.0)
        .join(hex(&sealed.change.0))
        .join(stream)
}
