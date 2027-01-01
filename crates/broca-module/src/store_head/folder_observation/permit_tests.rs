use super::{tests::*, *};
use crate::store_head::folder_claim::retirement::{RetirementError, RetirementGuard};
use std::path::Path;
use tokio::sync::oneshot;

impl Rig {
    async fn shared() -> Self {
        let Self {
            path,
            identity,
            kernel,
            lifetime,
        } = Self::new().await;
        drop(lifetime);
        let lifetime =
            kernel.identify(kernel.claim_bind(&identity.bind).unwrap(), identity.clone());
        Self {
            path,
            identity,
            kernel,
            lifetime,
        }
    }

    async fn hear(&self, epoch: u64, workdir: Option<&Path>) -> Result<(), Refusal> {
        let claim = self.kernel.claim_bind(&self.identity.bind)?;
        let lifetime = self.kernel.identify(claim, self.identity.clone());
        let ticket = self.kernel.begin(self.identity.clone(), &lifetime).await?;
        self.kernel
            .hear_owner(
                ticket,
                AnswerStamp {
                    epoch,
                    head: false,
                    workdir: workdir.map(Path::to_owned),
                },
            )
            .await
    }

    async fn permit(&self, path: &Path) -> StartPermit {
        self.kernel
            .check_start(self.begin().await, live(7, Some(path)), Start::Existing)
            .await
            .unwrap()
            .1
    }
}

#[tokio::test]
async fn folder_owner_saved_during_probe_prevents_old_start_permit() {
    let mut rig = Rig::shared().await;
    let old = rig.dir("old");
    let new = rig.dir("new");
    let (arrive, arrived) = oneshot::channel();
    let (continue_probe, wait) = oneshot::channel();
    let hook = std::sync::Mutex::new(Some((arrive, wait)));
    rig.kernel.probe_hook = Some(Arc::new(move |probe| {
        let gate = hook.lock().unwrap().take();
        Box::pin(async move {
            if let Some((arrive, wait)) = gate {
                arrive.send(()).unwrap();
                wait.await.unwrap();
            }
            probe
        })
    }));
    let kernel = rig.kernel.clone();
    let ticket = rig.begin().await;
    let launched = tokio::spawn(async move {
        kernel
            .check_start(ticket, live(7, Some(&old)), Start::Existing)
            .await
    });
    broca_test_support::wait_for("directory opened", arrived, || {
        "start did not open folder".into()
    })
    .await
    .unwrap();
    rig.hear(8, Some(&new)).await.unwrap();
    continue_probe.send(()).unwrap();
    assert!(matches!(launched.await.unwrap(), Err(Refusal::Retry)));
    assert_eq!(rig.offline().await, Ok(Selected::Path(new)));
}

#[tokio::test]
async fn folder_owner_saves_new_epoch_before_older_start_is_applied() {
    let rig = Rig::shared().await;
    let old = rig.dir("old");
    let new = rig.dir("new");
    let mut permit = rig.permit(&old).await;
    rig.hear(8, Some(&new)).await.unwrap();
    assert!(rig.lifetime.shared.older_start_pending(8).unwrap());
    assert!(!rig.lifetime.shared.older_start_pending(7).unwrap());
    permit.before_append().unwrap();
    assert!(rig.lifetime.shared.older_start_pending(8).unwrap());
    permit.applied();
    assert!(!rig.lifetime.shared.older_start_pending(8).unwrap());
    assert!(matches!(
        rig.hear(7, Some(&old)).await,
        Err(Refusal::Unverifiable)
    ));
    assert_eq!(rig.offline().await, Ok(Selected::Path(new.clone())));
    let reopened = rig.reopen().await;
    assert_eq!(reopened.offline().await, Ok(Selected::Path(new)));
}

#[tokio::test]
async fn folder_owner_reads_at_different_epochs_cannot_restore_an_old_row() {
    let rig = Rig::shared().await;
    let old = rig.dir("old");
    let new = rig.dir("new");
    let start = rig.begin().await;
    let older_read = rig.begin().await;
    let newer_read = rig.begin().await;
    rig.kernel
        .hear_owner(
            newer_read,
            AnswerStamp {
                epoch: 9,
                head: false,
                workdir: Some(new.clone()),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        rig.kernel
            .hear_owner(
                older_read,
                AnswerStamp {
                    epoch: 8,
                    head: false,
                    workdir: Some(old.clone())
                }
            )
            .await,
        Err(Refusal::Retry | Refusal::Unverifiable)
    ));
    assert!(matches!(
        rig.kernel
            .check_start(start, live(7, Some(&old)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    ));
    assert_eq!(rig.offline().await, Ok(Selected::Path(new)));
}

#[tokio::test]
async fn folder_barrier_differentiates_safe_abort_from_unresolved_append() {
    let rig = Rig::shared().await;
    let old = rig.dir("old");
    drop(rig.permit(&old).await);
    assert!(!rig.lifetime.shared.older_start_pending(8).unwrap());
    let mut permit = rig.permit(&old).await;
    permit.before_append().unwrap();
    permit.append_refused();
    drop(permit);
    assert!(!rig.lifetime.shared.older_start_pending(8).unwrap());
    let mut permit = rig.permit(&old).await;
    permit.before_append().unwrap();
    drop(permit);
    assert_eq!(
        rig.lifetime.shared.older_start_pending(8),
        Err(Refusal::Retry)
    );
    rig.lifetime.shared.reopened();
    assert!(!rig.lifetime.shared.older_start_pending(8).unwrap());
}

#[tokio::test]
async fn folder_retirement_cannot_publish_past_a_held_production_start_permit() {
    let rig = Rig::shared().await;
    let old = rig.dir("old");
    let permit = rig.permit(&old).await;
    let Rig {
        path,
        identity,
        kernel,
        lifetime,
    } = rig;
    drop(lifetime);
    let retire = || RetirementGuard::retire(Some(&kernel.store), &path, &identity.bind, false);
    assert!(matches!(retire(), Err(RetirementError::Temporary)));
    drop(permit);
    let retired = retire().unwrap();
    assert!(matches!(
        kernel.claim_bind(&identity.bind),
        Err(Refusal::Retry)
    ));
    retired.invalidate();
    drop(retired);
    let successor = Rig::open(path, identity).await;
    assert_eq!(successor.offline().await, Err(Refusal::Wait));
}

#[tokio::test]
async fn folder_retirement_closes_the_gate_before_waiting_for_a_live_start() {
    let rig = Rig::shared().await;
    let old = rig.dir("old");
    let permit = rig.permit(&old).await;
    let Rig {
        path,
        identity,
        kernel,
        lifetime,
    } = rig;
    let ticket = kernel.begin(identity.clone(), &lifetime).await.unwrap();
    let writer = tokio::task::spawn_blocking({
        let kernel = kernel.clone();
        let path = path.clone();
        let bind = identity.bind.clone();
        move || {
            let guard = RetirementGuard::retire(Some(&kernel.store), &path, &bind, true).unwrap();
            guard.invalidate();
        }
    });
    broca_test_support::wait_until("retirement starts refusing new folder claims", || async {
        kernel
            .claim_bind(&identity.bind)
            .err()
            .ok_or_else(|| "the gate is still open".to_owned())
            .map(|_| ())
    })
    .await;
    assert!(!writer.is_finished());
    assert!(matches!(
        kernel
            .check_start(ticket, live(7, Some(&old)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    ));
    drop(lifetime);
    assert!(!writer.is_finished());
    drop(permit);
    writer.await.unwrap();
    let successor = Rig::open(path, identity).await;
    assert_eq!(successor.offline().await, Err(Refusal::Wait));
}

#[tokio::test]
async fn folder_observation_requires_the_rollback_floor_before_its_first_row() {
    use broca_records::floor::{covers_on_disk, FEATURE_FLOOR_FILENAME, MODEL_CHANGE_FEATURE};
    let mut rig = Rig::shared().await;
    let dir = rig.dir("local");
    let floor = rig.path.with_file_name(FEATURE_FLOOR_FILENAME);
    assert!(!covers_on_disk(&floor, &[MODEL_CHANGE_FEATURE]).unwrap());
    rig.kernel.write_floor = Some(super::floor::WriteFloor::new(&rig.path));
    std::fs::create_dir(&floor).unwrap();
    assert_eq!(rig.hear(8, Some(&dir)).await, Err(Refusal::Retry));
    assert!(matches!(
        rig.kernel.store.read_folder_observation(&rig.identity),
        Ok(FolderRead::Absent)
    ));
    std::fs::remove_dir(&floor).unwrap();
    rig.hear(8, Some(&dir)).await.unwrap();
    assert!(covers_on_disk(&floor, &[MODEL_CHANGE_FEATURE]).unwrap());
    assert_eq!(rig.row().await.value.stamp.unwrap().workdir, Some(dir));
}
