use super::*;
use broca_session_loop::writer::Writer;
use broca_session_store::backend::LocalBackend;
use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;

const WORKER: &str = "fixture-private-worker-7d1";
const OLD_FONSO_SESSION: &str = "fixture-private-old-fonso-session-45c";
const NEW_FONSO_SESSION: &str = "fixture-private-new-fonso-session-8b2";
const FOLDER: &str = "/fixture-private-project-folder-ddf";
const PREDECESSOR: &str = "fixture-private-predecessor-sender-c26";
const SUCCESSOR: &str = "fixture-private-successor-sender-997";
const WORKER_ID: &str = "fixture-private-worker-send-id-4ad";
const PENDING_ID: &str = "fixture-private-pending-send-id-759";
const SHARED_ID: &str = "fixture-private-send-id-in-two-namespaces-cb3";
const LATER_ID: &str = "fixture-private-next-send-id-702";
const NEW_ID: &str = "fixture-private-not-yet-accepted-send-id-c50";

fn subject(session: &str) -> SessionTriple {
    SessionTriple {
        project_root: FOLDER.into(),
        session: session.into(),
        ..chat()
    }
}

async fn collect_local(
    service: &Path,
    address: &str,
    subject: &SessionTriple,
    agent: Option<&OpeningAgentId>,
    key: &DeploymentKey,
    sends: &[(&str, &str)],
    pending: Option<&str>,
) -> Fingerprints {
    let backend = LocalBackend::for_state_root(service.join("store"), service);
    let address = SessionAddr(address.into());
    let mut session = Session::create_with_opening_agent_id(
        &backend,
        address.clone(),
        subject.clone(),
        key,
        false,
        agent.cloned(),
    )
    .await
    .unwrap();
    for (i, (id, sender)) in sends.iter().enumerate() {
        let run = format!("fixture-private-run-{i}");
        session
            .append(&[sent(&run, id, sender), end(&run)], true)
            .await
            .unwrap();
    }
    session.seal(None, 42).await.unwrap();
    assert!(session.head().ledger_dir.is_some());
    if let Some(id) = pending {
        session.append(&[queued(id)], true).await.unwrap();
        assert_eq!(session.operations().queue.len(), 1);
    }
    session.close().await.unwrap();
    let view = Session::view(&backend, address, subject, key)
        .await
        .unwrap();
    Fingerprints::collect(&view).await.unwrap()
}

async fn close_reopen(snapshot: Snapshot, path: &Path, private: &[&str]) -> Snapshot {
    let (reopened, logs) = broca_test_support::capture_logs(async {
        let length = snapshot.checkpoint_len().unwrap();
        {
            let mut writer = BufWriter::new(File::create(path).unwrap());
            snapshot.write_checkpoint(&mut writer).unwrap();
            writer.flush().unwrap();
        }
        drop(snapshot);
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(bytes.len() as u64, length);
        for secret in private {
            assert!(!bytes
                .windows(secret.len())
                .any(|bytes| bytes == secret.as_bytes()));
        }
        Snapshot::read_checkpoint(BufReader::new(File::open(path).unwrap()), length).unwrap()
    })
    .await;
    assert!(logs.is_empty());
    reopened
}

#[tokio::test]
async fn outgoing_checkpoint_reopens_plain_and_encrypted_collections_across_exchanges() {
    for key in [
        DeploymentKey::unloaded(None),
        DeploymentKey::new(1, &[7; 32]),
    ] {
        let root = broca_test_support::scratch_root().join(format!(
            "outgoing-checkpoint-{}",
            broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
        ));
        let old_service = root.join("fixture-private-outgoing-service-b36");
        let current_service = root.join("next-service");
        let worker = subject(WORKER);
        let old_fonso = subject(OLD_FONSO_SESSION);
        let new_fonso = subject(NEW_FONSO_SESSION);
        // The Fonso name deliberately has the same bytes as the worker's reference.
        let agent = OpeningAgentId::new(&SessionReference::of(&worker).0).unwrap();
        let private = [
            WORKER,
            OLD_FONSO_SESSION,
            NEW_FONSO_SESSION,
            FOLDER,
            PREDECESSOR,
            SUCCESSOR,
            WORKER_ID,
            PENDING_ID,
            SHARED_ID,
            LATER_ID,
            NEW_ID,
            agent.as_str(),
            old_service.to_str().unwrap(),
            "0123456789abcdef",
            "fixture-private-run-0",
        ];
        let old = Snapshot::for_exchange(
            exchange(10),
            [
                collect_local(
                    &old_service,
                    "0123456789abcdef",
                    &worker,
                    None,
                    &key,
                    &[(WORKER_ID, PREDECESSOR)],
                    None,
                )
                .await,
                collect_local(
                    &old_service,
                    "1234567890abcdef",
                    &old_fonso,
                    Some(&agent),
                    &key,
                    &[(SHARED_ID, PREDECESSOR), (SHARED_ID, "another-sender")],
                    Some(PENDING_ID),
                )
                .await,
            ],
        );
        let original_history = old.history_for_creation(&worker, 1);
        broca_test_support::remove_rig_dir(&old_service);
        assert!(!old_service.exists());
        let old = close_reopen(old, &root.join("checkpoint-first.bin"), &private).await;
        assert_eq!(old.history_for_creation(&worker, 1), original_history);

        let current = Snapshot::for_exchange(
            exchange(12),
            [collect_local(
                &current_service,
                "1234567890abcdef",
                &new_fonso,
                Some(&agent),
                &key,
                &[(LATER_ID, SUCCESSOR), (SHARED_ID, PREDECESSOR)],
                None,
            )
            .await],
        );
        let current_history = current.history_for_creation(&worker, 1);
        assert_ne!(original_history, current_history);
        let union = close_reopen(
            old.union(&current).unwrap(),
            &root.join("checkpoint-second.bin"),
            &private,
        )
        .await;
        assert_eq!(union.exchange_id(), exchange(12));
        assert_eq!(union.history_for_creation(&worker, 1), current_history);
        assert!(union.covers_reference(&old_fonso));
        assert!(union.covers_reference(&new_fonso));
        let latest = union
            .union(&Snapshot::for_exchange(exchange(13), []))
            .unwrap();
        assert_eq!(latest.exchange_id(), exchange(13));
        assert_ne!(latest.history_for_creation(&worker, 1), current_history);
        assert_coverage(&latest, &agent, &worker, &new_fonso);
        broca_test_support::remove_rig_dir(&root);
    }
}

fn assert_coverage(
    snapshot: &Snapshot,
    agent: &OpeningAgentId,
    worker: &SessionTriple,
    new_fonso: &SessionTriple,
) {
    let declared = json!({"senders": [
        {"module": PREDECESSOR},
        {"module": SUCCESSOR, "succeeds": PREDECESSOR},
    ]});
    let declared =
        cortexkit_role_llm_runner::delivery_order::plan_senders(declared.as_object().unwrap())
            .unwrap();
    let check = |selected: &Selected, id: &str, module: &str| {
        selected
            .matches_send(
                &SendKey::SendId(id.into()),
                Some(&sender(module)),
                SenderList::Accepted(&declared),
            )
            .unwrap()
    };

    let worker = snapshot.select_names(worker, None, None);
    assert!(
        check(&worker, WORKER_ID, SUCCESSOR),
        "the worker keeps its predecessor's receipt"
    );
    assert!(
        !check(&worker, SHARED_ID, SUCCESSOR),
        "same name bytes do not cross domains"
    );

    let unrelated = subject("unrelated-worker");
    let unrelated_selection = snapshot.select_names(&unrelated, None, None);
    assert!(!snapshot.covers_reference(&unrelated));
    assert!(!check(&unrelated_selection, WORKER_ID, SUCCESSOR));
    let only_fonso = snapshot
        .with_incoming(&unrelated_selection, None, Some(agent))
        .unwrap();
    assert!(!check(&only_fonso, WORKER_ID, SUCCESSOR));
    assert!(
        check(&only_fonso, SHARED_ID, "another-sender"),
        "an older sender namespace survives under the Fonso name"
    );

    let base = snapshot.select_names(new_fonso, None, None);
    assert!(!check(&base, PENDING_ID, "owner"));
    assert!(check(&base, LATER_ID, SUCCESSOR));
    let before = snapshot.group_key_hashes();
    let moved = snapshot.with_incoming(&base, None, Some(agent)).unwrap();
    assert_eq!(snapshot.group_key_hashes(), before + 1);
    assert!(
        check(&moved, PENDING_ID, "owner"),
        "a displaced pending ID follows its Fonso"
    );
    assert!(check(&moved, SHARED_ID, SUCCESSOR));
    assert!(!check(&moved, SHARED_ID, "owner"));
    assert!(!check(&moved, NEW_ID, SUCCESSOR));
}
