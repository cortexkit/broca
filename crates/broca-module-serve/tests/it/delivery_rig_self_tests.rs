//! Self-tests of the delivery rig, run once in the `it` integration test binary.

use crate::delivery_rig::{normalize_snapshot_bytes, normalize_store_ids};

#[test]
fn store_id_normalization_replaces_only_whole_minted_ids() {
    assert_eq!(
        normalize_store_ids(
            r#"{"key":"0123456789abcdef0123456789abcdef:g0123456789abcdef.11","text":"0123456789abcdef0123456789abcdef:g0123456789abcdef.11 stays"}"#
        ),
        r#"{"key":"@SESSION_ID@:g@GENERATION@.11","text":"0123456789abcdef0123456789abcdef:g0123456789abcdef.11 stays"}"#
    );
    assert_eq!(
        normalize_store_ids(
            r#"{"mid":"g0123456789abcdef.17","call_key":"0123456789abcdef0123456789abcdef:11","text":"g0123456789abcdef.17 stays","short":"g0123.1"}"#
        ),
        r#"{"mid":"g@GENERATION@.17","call_key":"@SESSION_ID@:11","text":"g0123456789abcdef.17 stays","short":"g0123.1"}"#
    );
}

#[test]
fn snapshot_cursor_normalization_preserves_order_and_message_digests() {
    let body = br#"{"cursor":{"wal_seq":1,"sub_index":0,"incarnation":"lineage","digest":"0123456789abcdef"},"result":{"head":{"wal_seq":2,"sub_index":0,"incarnation":"lineage","digest":"0123456789abcdef"},"message":{"digest":"0123456789abcdef","head":{"wal_seq":3,"digest":"0123456789abcdef"}}}}"#;
    assert_eq!(
        normalize_snapshot_bytes(body, "run-id", "lineage"),
        r#"{"cursor":{"wal_seq":1,"sub_index":0,"incarnation":"@LINEAGE_ID@","digest":"@CURSOR_DIGEST@"},"result":{"head":{"wal_seq":2,"sub_index":0,"incarnation":"@LINEAGE_ID@","digest":"@CURSOR_DIGEST@"},"message":{"digest":"0123456789abcdef","head":{"wal_seq":3,"digest":"0123456789abcdef"}}}}"#
    );
}

#[cfg(test)]
mod subscription_tests {
    use crate::delivery_rig::{
        collect_subscription_frames, collect_subscription_frames_at, result, Rig, Script, Step,
    };
    use std::future::Future;
    use std::task::Poll;
    use std::{sync::Arc, time::Duration};
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::write_frame;

    #[tokio::test]
    async fn failure_dump_includes_module_log_and_scripted_provider_output() {
        const CHILD: &str = "BROCA_DELIVERY_DIAGNOSTICS_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let mut rig = Rig::start("failure-dump-evidence").await;
            println!("RIG_DIR={}", rig.dir.display());
            let _diagnostics = rig.failure_diagnostics();
            rig.script
                .module_log
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .in_scope(|| {
                    tracing::error!("BROCA_MODULE_LOG_MARKER");
                });
            rig.script
                .push(&[Step::Text("SCRIPTED_PROVIDER_OUTPUT_MARKER")]);
            result(&rig.send("dump-evidence", "hello", None).await);
            rig.wait_for_finished(1).await;
            panic!("intentional failure to verify in-process diagnostics");
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "delivery_rig_self_tests::subscription_tests::failure_dump_includes_module_log_and_scripted_provider_output",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(!output.status.success(), "child must fail deliberately");
        let stderr = String::from_utf8_lossy(&output.stderr);
        for marker in [
            "BROCA_MODULE_LOG_MARKER",
            "SCRIPTED_PROVIDER_OUTPUT_MARKER",
            "RunEnd",
        ] {
            assert!(stderr.contains(marker), "missing {marker}: {stderr}");
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        // libtest prints `test <name> ... ` without a newline before the child's own output, so
        // the marker can sit mid-line rather than at its start.
        let dir = stdout
            .lines()
            .find_map(|line| line.split_once("RIG_DIR=").map(|(_, dir)| dir.trim()))
            .unwrap_or_else(|| panic!("child printed no RIG_DIR= line: {stdout}"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn display_barrier_keeps_control_prefix_and_releases_only_on_display_reset() {
        let script = Arc::new(Script::default());
        script.hold_model(true);
        let held = script.clone();
        let (mut reader, mut writer) = tokio::io::duplex(4096);
        let quiet = Duration::from_millis(500);
        let collect = collect_subscription_frames_at(
            &mut reader,
            9,
            quiet,
            Some(move || held.hold_model(false)),
            |frame| {
                serde_json::from_slice::<serde_json::Value>(&frame.body).is_ok_and(|body| {
                    body["kind"] == "display" && body["event"]["type"] == "display_reset"
                })
            },
        );
        tokio::pin!(collect);
        let control = Frame::build(
            FrameType::StreamData,
            Flags::new(false, Priority::Interactive, false),
            8,
            8,
            9,
            br#"{"kind":"control","event":{"type":"display_reset"}}"#.to_vec(),
        )
        .unwrap();
        write_frame(&mut writer, &control).await.unwrap();
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(collect.as_mut().poll(cx).is_pending())).await
        );
        assert!(
            *script.hold_model.lock().unwrap(),
            "control replay is not the display barrier"
        );
        let reset = Frame::build(
            FrameType::StreamData,
            Flags::new(false, Priority::Background, false),
            8,
            8,
            9,
            br#"{"kind":"display","event":{"type":"display_reset"}}"#.to_vec(),
        )
        .unwrap();
        write_frame(&mut writer, &reset).await.unwrap();
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(collect.as_mut().poll(cx).is_pending())).await
        );
        assert!(!*script.hold_model.lock().unwrap());
        tokio::time::advance(quiet).await;
        let frames = collect.await;
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].body, control.body);
        assert_eq!(frames[1].body, reset.body);
    }

    #[tokio::test(start_paused = true)]
    async fn attach_waits_for_first_replay_before_starting_quiet_window() {
        let script = Arc::new(Script::default());
        script.hold_model(true);
        let held = script.clone();
        let (mut reader, mut writer) = tokio::io::duplex(4096);
        let quiet = Duration::from_millis(500);
        let collect = collect_subscription_frames(
            &mut reader,
            9,
            quiet,
            Some(move || held.hold_model(false)),
        );
        tokio::pin!(collect);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(collect.as_mut().poll(cx).is_pending())).await
        );

        // No replay can arrive until this test writes it; only the virtual clock advances.
        tokio::time::advance(quiet * 2).await;
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(collect.as_mut().poll(cx).is_pending())).await,
            "quiet collection ended before attachment; hold_model={}",
            script.hold_model.lock().unwrap()
        );
        assert!(*script.hold_model.lock().unwrap());
        let replay = Frame::build(
            FrameType::StreamData,
            Flags::new(false, Priority::Interactive, false),
            8,
            8,
            9,
            b"replayed StepStarted".to_vec(),
        )
        .unwrap();
        write_frame(&mut writer, &replay).await.unwrap();
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(collect.as_mut().poll(cx).is_pending())).await
        );
        assert!(
            !*script.hold_model.lock().unwrap(),
            "replay must release the held model"
        );
        tokio::time::advance(quiet).await;
        assert_eq!(
            collect.await.len(),
            1,
            "quiet collection still ends after attachment"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn collection_without_attach_can_end_without_frames() {
        let (mut reader, _writer) = tokio::io::duplex(4096);
        assert!(collect_subscription_frames(
            &mut reader,
            9,
            Duration::from_millis(500),
            None::<fn()>,
        )
        .await
        .is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn missing_attachment_replay_hits_shared_hang_guard() {
        let (mut reader, _writer) = tokio::io::duplex(4096);
        let collection = tokio::spawn(async move {
            collect_subscription_frames(
                &mut reader,
                9,
                Duration::from_millis(500),
                Some(|| panic!("model must not be released without replay")),
            )
            .await
        });
        let error = collection
            .await
            .expect_err("missing replay must trip the hang guard");
        let panic = error.into_panic();
        let message = panic.downcast_ref::<String>().unwrap();
        assert!(
            message.contains("timed out waiting for subscription attachment replay"),
            "{message}"
        );
    }
}
