use super::*;

#[tokio::test]
async fn start_requests_the_installed_backup_key_but_not_the_kept_backup_key() {
    let rig = Rig::new(false);
    let local_key = deployment(Cipher::XChaCha20Poly1305);
    let installed_key = DeploymentKey::new(42, &[6; 32]);
    let kept_backup_key = DeploymentKey::new(73, &[8; 32]);
    let kept = Chat::create(&rig.entry(), "kept", &local_key, &[]).await;
    fs::create_dir_all(&rig.state).unwrap();
    copy(&rig.entry(), &rig.live());
    rewrap_backup_head(&rig, &kept, &local_key, &kept_backup_key);
    let placed = Chat::create(&rig.entry(), "placed", &installed_key, &[]).await;
    let expected = [vec![local_key.id()], vec![installed_key.id()]]
        .into_iter()
        .collect();
    assert!(local_key.install(installed_key));

    rig.seal();
    rig.place().await.unwrap();
    let provide_keys = || Ok(keys(&local_key));
    let attempt = Attempt {
        keys: Some(&provide_keys),
        ..Attempt::default()
    };
    rig.start(&attempt).await.unwrap();
    assert_eq!(attempt.required.get(), Some(&expected));
    assert_eq!(kept.head(&rig.live(), &local_key).history_identity, None);
    assert!(placed
        .head(&rig.live(), &local_key)
        .history_identity
        .is_some());
}
