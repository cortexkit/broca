use std::path::Path;

use super::*;

cipher_tests!(upload_links_stay_with_the_installation);

async fn upload_links_stay_with_the_installation(cipher: Cipher) {
    let source = side(
        vec![super::super::super::super::tests::text_step("a1", "seen")],
        cipher,
    )
    .await;
    let mut destination = side(Vec::new(), cipher).await;
    destination.key = source.key.clone();
    std::fs::write(origin(&source), ORIGIN).unwrap();
    std::fs::write(origin(&destination), [0x73; 16]).unwrap();

    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/png").unwrap();
    let mut writer = plant(
        &source,
        &source.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        reference.clone(),
        &png,
    )
    .await;
    writer.seal(None, 1_000).await.unwrap();
    assert!(writer.head().id_index.is_some());
    writer.close().await.unwrap();

    // Transport the exact chat, including the ledger index and objects, but not the
    // installation's separate upload staging root. No session writer or lease is open.
    let address = broca_core::session_addr(&source.key);
    for stream in ["heads", "logs", "objects"] {
        let relative = Path::new(stream).join(&address);
        copy_saved_store(
            &StorageClass::Ordinary
                .store_root(&source.dir)
                .join(&relative),
            &StorageClass::Ordinary
                .store_root(&destination.dir)
                .join(&relative),
        );
    }
    destination.registry = registry_at(&destination.dir, Vec::new(), cipher).await;
    assert_eq!(destination.stored_mode(), cipher);
    let medium = destination
        .media_read(json!({"sha256": reference.sha256, "offset": 0, "length": png.len()}))
        .await
        .unwrap();
    assert_eq!(medium["data"], base64(&png));

    for operation in OPERATIONS {
        operation.assert_gone(
            operation
                .call(&destination.registry, &destination.key, ID)
                .await,
            ID,
            "unknown_upload",
        );
        operation.assert_linked(
            operation.call(&source.registry, &source.key, ID).await,
            ID,
            &png,
            "image/jpeg",
        );
    }
    assert_send_refused(&destination, &destination.registry, ID, "unknown_upload").await;
    let sent = source.send("local", photo("must not send", &[ID])).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    source.idle().await;
    for installation in [&source, &destination] {
        assert!(!installation
            .dir
            .join("media-uploads/refs")
            .join(ID)
            .exists());
        assert!(!installation
            .dir
            .join("media-uploads/objects")
            .join(ID)
            .exists());
    }
}

fn copy_saved_store(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for child in std::fs::read_dir(from).unwrap() {
        let child = child.unwrap();
        let dest = to.join(child.file_name());
        if child.file_type().unwrap().is_dir() {
            copy_saved_store(&child.path(), &dest);
        } else {
            std::fs::copy(child.path(), dest).unwrap();
        }
    }
}
