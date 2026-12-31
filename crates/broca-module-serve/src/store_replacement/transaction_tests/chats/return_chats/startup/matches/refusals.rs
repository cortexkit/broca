use broca_records::session_storage::StorageClass;

use super::*;

#[tokio::test]
async fn preview_and_place_refuse_each_unsafe_local_match_without_writing() {
    let collision = CheckError::Refused("chat_address_in_use");
    for cipher in CIPHERS {
        for this_computer in [true, false] {
            for (fault, refusal) in [
                ("other name", collision),
                ("other reservation", collision),
                ("other class", collision),
                ("headless files", collision),
                ("different history", collision),
                ("unreadable head", DAMAGED),
                ("unreadable index", DAMAGED),
            ] {
                let mut rig = Rig::new(false);
                rig.this_computer = this_computer;
                let key = deployment(cipher);
                let chat =
                    Chat::create(&rig.entry(), "matching-refusal", &key, &delivered("saved")).await;
                fs::create_dir_all(&rig.state).unwrap();
                drop(acquire(&rig.state).unwrap());
                let other = broca_protocol::BindIdentity::new(
                    "/another-project",
                    "broca",
                    "matching-refusal",
                );
                match fault {
                    "other name" => {
                        Session::create(
                            LocalBackend::new(rig.live()),
                            broca_session_store::backend::SessionAddr(broca_core::session_addr(
                                &other,
                            )),
                            broca_module::store_open::triple(&other),
                            &key,
                            false,
                        )
                        .await
                        .unwrap()
                        .close()
                        .await
                        .unwrap();
                    }
                    "other reservation" => {
                        let db = SqliteStore::open(rig.state.join(INDEX)).unwrap();
                        broca_core::SessionInventory::rebuild_inventory(&db, &rig.state).unwrap();
                        db.resolve_session_address(&other, Some(&other.project_root), None)
                            .unwrap();
                    }
                    "other class" => {
                        copy(&rig.entry(), &StorageClass::Ordinary.store_root(&rig.state))
                    }
                    "headless files" => {
                        fs::create_dir_all(rig.live().join("objects").join(&chat.addr.0)).unwrap()
                    }
                    "different history" => {
                        Chat::create(
                            &rig.live(),
                            "matching-refusal",
                            &key,
                            &delivered("new local chat"),
                        )
                        .await;
                    }
                    "unreadable head" => {
                        copy(&rig.entry(), &rig.live());
                        fs::write(
                            rig.live().join("heads").join(&chat.addr.0).join("head"),
                            b"not a head",
                        )
                        .unwrap();
                    }
                    "unreadable index" => {
                        fs::write(rig.state.join(INDEX), b"not an index").unwrap()
                    }
                    _ => unreachable!(),
                }
                rig.seal();
                let before = snapshot(&rig.base);
                assert_eq!(preview(&rig).await, Err(refusal), "{fault}");
                assert_eq!(rig.place().await, Err(refusal), "{fault}");
                assert_eq!(snapshot(&rig.base), before, "{fault}");
            }
        }
    }
}
