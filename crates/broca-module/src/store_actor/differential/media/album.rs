use std::io::{BufWriter, Write};

use broca_session_store::backend::SessionAddr;
use broca_session_store::session::{Carry, Session};

use super::*;
use crate::store_import::{ImportCommand, ImportRoots, StoreCommand, StoreOutcome};

const MIB: usize = 1024 * 1024;
const CIPHER: Cipher = Cipher::XChaCha20Poly1305;

fn photo(index: u32) -> Vec<u8> {
    let mut image = bytes_of(PNG);
    let image_len = image.len();
    let iend = image.split_off(image_len - 12);
    // A valid ancillary PNG chunk makes each digest distinct and pads the first two images to
    // 3 MiB, so the test measures a real 2 MiB reply alongside the scan.
    let filler_len = if index < 2 {
        3 * MIB - image_len - 12
    } else {
        4
    };
    image.extend_from_slice(&(filler_len as u32).to_be_bytes());
    let crc_start = image.len();
    image.extend_from_slice(b"raNd");
    image.extend_from_slice(&index.to_le_bytes());
    image.resize(crc_start + 4 + filler_len, 0);
    let mut crc = u32::MAX;
    for &byte in &image[crc_start..] {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0xedb8_8320 } else { 0 };
        }
    }
    image.extend_from_slice(&(!crc).to_be_bytes());
    image.extend_from_slice(&iend);
    image
}

async fn sealed_album(images: u32, text_bytes: usize) -> (Side, LineageRegistry, u64) {
    let store = side(Vec::new(), CIPHER).await;
    let folder = store.dir.join("imports");
    std::fs::create_dir_all(&folder).unwrap();
    let path = folder.join("head.json");
    let mut export = BufWriter::new(std::fs::File::create(&path).unwrap());
    write!(export, r#"{{"info":{{"id":"ses_head"}},"messages":["#).unwrap();
    let mut state = 1_u64;
    let mut text = vec![0; text_bytes];
    for i in 0..images {
        if i != 0 {
            write!(export, ",").unwrap();
        }
        // Incompressible message text makes a large sealed transcript, not a large media object.
        for byte in &mut text {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
                [state as usize & 63];
        }
        write!(
            export,
            r#"{{"id":"msg_u{i}","type":"user","time":{{"created":{}}},"text":""#,
            i * 3 + 1000
        )
        .unwrap();
        export.write_all(&text).unwrap();
        write!(
            export,
            r#"","files":[{{"mime":"image/png","data":"{}"}}]}},{{"id":"msg_a{i}","type":"assistant","time":{{"created":{},"completed":{}}},"content":[{{"type":"text","text":"Seen."}}]}}"#,
            base64(&photo(i)), i * 3 + 1001, i * 3 + 1002,
        )
        .unwrap();
    }
    write!(export, "]}}").unwrap();
    export.flush().unwrap();
    drop(export);
    let params = serde_json::from_value(json!({
        "import_id": "imp-album",
        "source": {"harness": "opencode2", "path": path.display().to_string(),
            "session": "ses_head", "sha256": digest(&std::fs::read(&path).unwrap())},
        "origin": {"kind": "import", "source_ref": "synthetic:ses_head"},
    }))
    .unwrap();
    let command = StoreCommand::Import(Box::new(ImportCommand {
        params,
        principal: core(),
        scope: Some(session_scope()),
        roots: Arc::new(ImportRoots::new(vec![folder.clone()], Some(folder))),
        now_ms: 9_000,
    }));
    let outcome = store
        .registry
        .route_store_command(&store.key, command)
        .await
        .unwrap();
    assert!(matches!(outcome, StoreOutcome::Imported(_)), "{outcome:?}");
    assert!(store.registry.stop_and_seal().await);
    let addr = SessionAddr(broca_core::session_addr(&store.key));
    let class = broca_records::session_storage::session_storage_class(&store.dir, &addr.0)
        .unwrap()
        .unwrap();
    let runtime = store.registry.store_runtime().unwrap();
    let mut session = Session::load(
        runtime.backend(class),
        addr,
        &crate::store_open::triple(&store.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let sealed = session
        .seal_at_entry(u64::from(images) * 2, &Carry::default(), 10_000)
        .await
        .unwrap()
        .unwrap();
    session.close().await.unwrap();
    let restarted = registry_at(&store.dir, Vec::new(), CIPHER).await;
    assert!(restarted.open_handle(&store.key).is_none());
    (store, restarted, sealed.transcript_bytes)
}

#[test]
fn cold_media_read_does_not_hold_the_sealed_transcript() {
    let group = broca_test_support::alloc::Group::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap();
    runtime.block_on(Box::pin(async {
        let (store, restarted, transcript_bytes) = sealed_album(96, 352 * 1024).await;
        // The old reader retained every decoded record, so even this reduced fixture exceeded
        // the bound. The new one needs a few 352 KiB block buffers, a small view and index, and
        // the verified 3 MiB object plus its 2 MiB chunk encoded and copied for the reply.
        const PEAK_BOUND: isize = 16 * MIB as isize;
        assert!(transcript_bytes > PEAK_BOUND as u64);
        let image = photo(0);
        let params = json!({"sha256": digest(&image), "offset": 0, "length": 2 * MIB});
        let counting = group.start();
        let reply = ServeHandler::media_read(&restarted, &store.key, params)
            .await
            .unwrap();
        let peak = counting.read().peak;
        drop(counting);
        eprintln!("cold media peak {peak} bytes; sealed transcript {transcript_bytes} bytes");
        assert!(peak < PEAK_BOUND, "cold media read peaked at {peak} bytes");
        assert_eq!(reply["data"], base64(&image[..2 * MIB]));
        assert!(restarted.open_handle(&store.key).is_none());
        assert!(restarted.stop_and_seal().await);
    }));
}

#[tokio::test]
async fn cold_digests_in_an_imported_album_share_one_scan() {
    const IMAGES: u32 = 8;
    let (store, restarted, _) = sealed_album(IMAGES, 24 * 1024).await;
    for index in 0..IMAGES {
        let image = photo(index);
        let sha256 = digest(&image);
        for (chunk, bytes) in image.chunks(2 * MIB).enumerate() {
            let params =
                json!({"sha256": sha256, "offset": chunk * 2 * MIB, "length": bytes.len()});
            let reply = ServeHandler::media_read(&restarted, &store.key, params)
                .await
                .unwrap();
            assert_eq!(
                reply,
                json!({"data": base64(bytes), "mime": "image/png", "size": image.len()})
            );
        }
    }
    let missing = digest(b"never imported");
    let refused = ServeHandler::media_read(
        &restarted,
        &store.key,
        json!({"sha256": missing, "offset": 0, "length": 1}),
    )
    .await
    .unwrap_err();
    assert!(matches!(refused, crate::serve::ServeError::Upload(error)
        if error == broca_core::media_uploads::UploadError::new("unknown_media", &missing)));
    let cache = restarted.memory_report().await.media_indices.unwrap();
    assert_eq!(
        cache.loads,
        Some(1),
        "one scan for every digest and the miss"
    );
    assert_eq!(cache.hits, Some(u64::from(IMAGES)));
    assert_eq!(cache.entries, 1);
    assert!(
        cache.estimated_bytes < MIB as u64,
        "the cache holds only metadata"
    );
    assert!(restarted.open_handle(&store.key).is_none());
    assert!(restarted.stop_and_seal().await);
}
