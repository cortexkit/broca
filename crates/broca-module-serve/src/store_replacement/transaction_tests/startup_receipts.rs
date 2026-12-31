use std::cell::RefCell;
use std::fs;
use std::rc::Rc;

use broca_module::session_cmd::SendKey;
use broca_module::store_status::outgoing::SenderList;
use broca_protocol::BindPrincipal;
use broca_session_store::keys::Cipher;

use super::chats::{deployment, Chat};
use super::rig::{snapshot, Attempt, Rig};
use super::{cut_at, observe, Boundary, STOP};
use crate::state_root_lock::acquire;
use crate::store_replacement::evidence::load_send_checkpoint;
use crate::store_replacement::{doctor_restore, DoctorMarker};

const POINTER: &str = "restore-sends.json";
const READ_POINTER: Boundary = Boundary::Step("read send checkpoint pointer");
const READ_CHECKPOINT: Boundary = Boundary::Step("reopen named send checkpoint");

fn reads() -> (Rc<RefCell<Vec<Boundary>>>, super::ScopedObserver) {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let record = Rc::clone(&seen);
    let observer = observe(move |at, _| {
        if matches!(at, READ_POINTER | READ_CHECKPOINT) {
            record.borrow_mut().push(at);
        }
        Ok(())
    });
    (seen, observer)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn expired_send_checkpoint_cuts_resume_and_start_never_opens_the_old_list() {
    use super::{rig::AT, test_time};
    use crate::store_replacement::evidence::send_pointer;
    use crate::store_replacement::keeping::KEEP_MS;
    use serde_json::json;

    for (boundary, shortened, removed) in [
        (Boundary::Record("temporary created", POINTER), false, false),
        (Boundary::Record("temporary written", POINTER), false, false),
        (Boundary::Record("temporary synced", POINTER), false, false),
        (Boundary::Record("record renamed", POINTER), true, false),
        (Boundary::Record("record synced", POINTER), true, false),
        (
            Boundary::Step("unreferenced send checkpoint removed"),
            true,
            true,
        ),
        (
            Boundary::Step("unreferenced send checkpoint removal synced"),
            true,
            true,
        ),
    ] {
        let (rig, local) = installed().await;
        let lock = acquire(&rig.state).unwrap();
        let path = rig.state.join(POINTER);
        let full = fs::read(&path).unwrap();
        let pointer: serde_json::Value = serde_json::from_slice(&full).unwrap();
        assert_eq!(pointer["exchanged_at_ms"], AT);
        let id = pointer["seal"]["exchange"].as_str().unwrap();
        let list = rig.state.join(format!("restore-sends/{id}.bin"));
        let day = KEEP_MS / 30;
        let before = test_time(&rig.state, AT + 29 * day);
        send_pointer::expire(&rig.state, before).unwrap();
        assert_eq!(fs::read(&path).unwrap(), full);
        assert!(list.is_file());

        let due = test_time(&rig.state, AT + 31 * day);
        {
            let _cut = observe(move |at, _| if at == boundary { Err(STOP) } else { Ok(()) });
            assert_eq!(
                send_pointer::expire(&rig.state, due),
                Err(STOP),
                "{boundary:?}"
            );
        }
        assert_eq!(fs::read(&path).unwrap() != full, shortened, "{boundary:?}");
        assert_eq!(!list.exists(), removed, "{boundary:?}");
        // A start reads but never reclaims a list left by an interrupted retention pass.
        if shortened && !removed {
            let (seen, _observer) = reads();
            assert!(load_send_checkpoint(&lock).unwrap().is_some());
            assert_eq!(*seen.borrow(), [READ_POINTER]);
            assert!(list.is_file());
        }

        send_pointer::expire(&rig.state, due).unwrap();
        assert!(!list.exists());
        assert!(!rig.state.join(send_pointer::TEMP).exists());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read(path).unwrap()).unwrap(),
            json!({"version": 1, "exchange": id, "exchanged_at_ms": AT, "expired": true})
        );
        let (seen, _observer) = reads();
        let proof = load_send_checkpoint(&lock).unwrap().unwrap();
        assert_eq!(*seen.borrow(), [READ_POINTER]);
        assert_eq!(format!("{:032x}", proof.exchange_id()), id);
        assert!(!proof
            .select_names(local.triple(), None, None)
            .matches_send(
                &SendKey::SendId("saved".into()),
                Some(&BindPrincipal::Reserved {
                    module_id: "fixture-sender".into()
                }),
                SenderList::Accepted(&[]),
            )
            .unwrap());
        assert!(doctor_restore(&rig.state).unwrap().is_none());
    }
}

#[test]
fn startup_without_a_pointer_never_opens_a_checkpoint() {
    let rig = Rig::new(false);
    let lock = acquire(&rig.state).unwrap();
    let (seen, _observer) = reads();
    assert!(load_send_checkpoint(&lock).unwrap().is_none());
    assert_eq!(*seen.borrow(), [READ_POINTER]);
    assert!(doctor_restore(&rig.state).unwrap().is_none());
    assert_eq!(*seen.borrow(), [READ_POINTER, READ_POINTER]);
}

async fn installed() -> (Rig, Chat) {
    let rig = Rig::new(true);
    let key = deployment(Cipher::None);
    let local = Chat::create(
        &rig.live(),
        "local",
        &key,
        &super::chats::delivered("saved"),
    )
    .await;
    Chat::create(&rig.entry(), "backup", &key, &[]).await;
    rig.seal();
    rig.place().await.unwrap();
    rig.start(&Attempt::default()).await.unwrap();
    (rig, local)
}

#[tokio::test]
async fn startup_after_the_install_hook_reopens_only_the_published_send_list() {
    let (rig, local) = installed().await;
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    {
        let _cut = cut_at("before startup send checkpoint load");
        assert_eq!(load_send_checkpoint(&lock).err(), Some(STOP));
    }
    drop(lock);
    rig.start(&Attempt::default()).await.unwrap();
    let lock = acquire(&rig.state).unwrap();
    let (seen, _observer) = reads();
    let proof = load_send_checkpoint(&lock).unwrap().unwrap();
    assert_eq!(*seen.borrow(), [READ_POINTER, READ_CHECKPOINT]);
    let sender = BindPrincipal::Reserved {
        module_id: "fixture-sender".into(),
    };
    assert!(proof
        .select_names(local.triple(), None, None)
        .matches_send(
            &SendKey::SendId("saved".into()),
            Some(&sender),
            SenderList::Accepted(&[]),
        )
        .unwrap());
    assert!(doctor_restore(&rig.state).unwrap().is_none());
    assert_eq!(snapshot(&rig.state), before);
}

#[tokio::test]
async fn startup_and_doctor_refuse_an_unverifiable_pointer_without_falling_back() {
    let (rig, _) = installed().await;
    let (foreign, _) = installed().await;
    let lock = acquire(&rig.state).unwrap();
    let pointer = rig.state.join(POINTER);
    let original_pointer = fs::read(&pointer).unwrap();
    let seal: serde_json::Value = serde_json::from_slice(&original_pointer).unwrap();
    let id = seal["seal"]["exchange"].as_str().unwrap();
    let checkpoint = rig.state.join(format!("restore-sends/{id}.bin"));
    let original_list = fs::read(&checkpoint).unwrap();
    for damage in [
        "unreadable pointer",
        "no exchange time",
        "short list",
        "changed byte",
        "missing list",
        "foreign pointer",
    ] {
        fs::write(&pointer, &original_pointer).unwrap();
        fs::write(&checkpoint, &original_list).unwrap();
        let expected = match damage {
            "unreadable pointer" => {
                fs::write(&pointer, b"not a pointer").unwrap();
                vec![READ_POINTER]
            }
            "no exchange time" => {
                let mut missing = seal.clone();
                missing
                    .as_object_mut()
                    .unwrap()
                    .remove("exchanged_at_ms")
                    .unwrap();
                fs::write(&pointer, serde_json::to_vec(&missing).unwrap()).unwrap();
                vec![READ_POINTER]
            }
            "short list" => {
                fs::write(&checkpoint, &original_list[..original_list.len() - 1]).unwrap();
                vec![READ_POINTER, READ_CHECKPOINT]
            }
            "changed byte" => {
                let mut changed = original_list.clone();
                *changed.last_mut().unwrap() ^= 1;
                fs::write(&checkpoint, changed).unwrap();
                vec![READ_POINTER, READ_CHECKPOINT]
            }
            "missing list" => {
                fs::remove_file(&checkpoint).unwrap();
                vec![READ_POINTER, READ_CHECKPOINT]
            }
            "foreign pointer" => {
                fs::copy(foreign.state.join(POINTER), &pointer).unwrap();
                vec![READ_POINTER, READ_CHECKPOINT]
            }
            _ => unreachable!(),
        };
        let before = snapshot(&rig.state);
        let (seen, _observer) = reads();
        assert!(load_send_checkpoint(&lock).is_err(), "{damage}");
        assert_eq!(*seen.borrow(), expected, "{damage}");
        assert!(
            doctor_restore(&rig.state).unwrap() == Some(DoctorMarker::Restore),
            "{damage}"
        );
        assert_eq!(
            *seen.borrow(),
            [expected.clone(), expected].concat(),
            "{damage}"
        );
        assert_eq!(snapshot(&rig.state), before, "{damage}");
    }
}
