use super::*;
use broca_protocol::{BindPrincipal, SessionScope};
use broca_records::session_storage::StorageClass;
use broca_store::session_folder::{
    FolderIdentity, FolderRead, FolderStamp, FolderUpdate, FolderWrite,
};

pub(super) fn plant(rig: &Rig, bind: &BindIdentity) -> FolderIdentity {
    // The local observation can belong to a prior physical chat at this address.
    plant_with_identity(rig, bind, StorageClass::Ephemeral, [0x42; 16], [0x43; 16])
}

pub(super) fn plant_with_identity(
    rig: &Rig,
    bind: &BindIdentity,
    class: StorageClass,
    session_id: [u8; 16],
    incarnation: [u8; 16],
) -> FolderIdentity {
    let identity = FolderIdentity {
        bind: bind.clone(),
        class,
        session_id,
        incarnation,
        scope: SessionScope {
            owner: BindPrincipal::Reserved {
                module_id: "synthetic-folder-owner".into(),
            },
            scope_ref: "synthetic-folder-scope".into(),
            scope_epoch: 7,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        },
    };
    assert!(matches!(
        rig.index.compare_replace_folder_observation(
            &identity,
            None,
            FolderUpdate {
                minimum_epoch: 2,
                stamp: Some(FolderStamp {
                    epoch: 17,
                    head: true,
                    // The index takes only an absolute path, and a leading slash alone isn't one on Windows.
                    workdir: Some(std::env::temp_dir().join("synthetic-folder-evidence")),
                    usable: true,
                }),
                heard_folder: true,
            },
        ),
        Ok(FolderWrite::Applied(_))
    ));
    identity
}

pub(super) fn read(rig: &Rig, identity: &FolderIdentity) -> FolderRead {
    rig.index.read_folder_observation(identity).unwrap()
}
